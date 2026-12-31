/**
 * @file lib/cron.js
 * @brief Periodic cron scheduler for cleanups and snapshots.
 */

'use strict';

const fs = require('fs');
const path = require('path');
const db = require('./db');
const weather = require('./weather');
const config = require('./config');
const { getLocalParts, parseLocalTimeInTimezone } = require('./utils');
const { getLogger } = require('./logger');
const log = getLogger('cron');
const meshRecovery = require('./mesh-recovery');
const { pruneAllSnapshots } = require('./snapshot-cleanup');
const moldDetector = require('./mold-detector');
const valveExercise = require('./valve-exercise');

let _broadcastTimeFn = null;
let _broadcastRfKeyFn = null;
let _pushZoneOverlayDeleteFn = null;
let _pushScheduleTransitionFn = null;
let _mqttPublisher = null;
let _mqttHaDiscovery = null;
let _onStateChangeFn = null;
let _waitForAckFn = null;

const _intervals = [];
const _timeouts = [];

/**
 * Zone pushes that have not been confirmed yet, one per zone: "H:Z" -> { type, homeId, zoneId, attempts, waiting }.
 * Every retry rebuilds the frame from the current state, so only the kind of push is kept.
 */
const _pendingPushes = new Map();
const MAX_PUSH_ATTEMPTS = 10;
// Longer than the transport's own retransmissions (about 185 s), which reject first.
const PUSH_ACK_TIMEOUT_MS = 200 * 1000;

function queueZonePush(type, homeId, zoneId) {
    const key = `${homeId}:${zoneId}`;
    const previous = _pendingPushes.get(key);
    // A resume that never arrived still has to be a resume: only that frame ends the override on the valve.
    const kind = previous?.type === 'pushZoneOverlayDelete' ? previous.type : type;
    const push = { type: kind, homeId, zoneId, attempts: 0, waiting: false };
    _pendingPushes.set(key, push);
    return sendZonePush(key, push);
}

/** Is this push still wanted? Not if the room was taken back, or an override now owns the valve. */
async function isPushStillWanted({ homeId, zoneId }) {
    if (config.externalScheduler) {
        const [zones] = await db.getPool().execute('SELECT server_schedule_enabled FROM zones WHERE id = ? AND home_id = ?', [zoneId, homeId]);
        if (Number(zones[0]?.server_schedule_enabled) !== 1) return false;
    }
    return !(await db.getZoneOverlay(homeId, zoneId));
}

async function sendZonePush(key, push) {
    const settle = () => { if (_pendingPushes.get(key) === push) _pendingPushes.delete(key); };
    const failed = (reason) => {
        push.waiting = false;
        push.attempts += 1;
        if (push.attempts >= MAX_PUSH_ATTEMPTS) {
            log('warn', `${push.type} for H:${push.homeId} Z:${push.zoneId} abandoned after ${push.attempts} attempts: ${reason}`);
            settle();
        } else {
            log('warn', `${push.type} for H:${push.homeId} Z:${push.zoneId} not confirmed, will retry: ${reason}`);
        }
    };

    push.waiting = true;
    try {
        if (!(await isPushStillWanted(push))) return settle();
        const fn = (push.type === 'pushZoneOverlayDelete' ? _pushZoneOverlayDeleteFn : _pushScheduleTransitionFn)
            || _pushZoneOverlayDeleteFn;
        if (!fn) return settle();

        const result = await fn(push.homeId, push.zoneId);
        if (result?.bridgeConnected === false) {
            // Nothing was sent. Keep it without counting an attempt: the bridge can be away for hours.
            push.waiting = false;
            return;
        }
        if (!_waitForAckFn || !result?.mids?.length) return settle();

        // Not awaited: a sleeping valve must not hold up the other rooms.
        Promise.all(result.mids.map(mid => _waitForAckFn(mid, PUSH_ACK_TIMEOUT_MS))).then(acks => {
            if (acks.every(ack => ack.ok)) settle();
            else failed('rejected by the device');
        }).catch(err => {
            if (err.code === 'COMMAND_SUPERSEDED') settle();
            else failed(err.message);
        });
    } catch (err) {
        failed(err.message);
    }
}

async function processPendingPushes() {
    if (db.isOffline()) return;
    for (const [key, push] of [..._pendingPushes]) {
        if (!push.waiting) await sendZonePush(key, push);
    }
}

/**
 * Initialize and start the cron service
 * @param {Object} opts
 * @param {Function} opts.broadcastTime - Function to broadcast time to all bridges
 * @param {Function} opts.pushZoneOverlayDelete - Function to resume schedule for a zone
 * @param {Function} [opts.waitForAck] - Resolves when the device acknowledges a message id
 */
function start({ broadcastTime, broadcastRfKey, pushZoneOverlayDelete, pushScheduleTransition, mqttPublisher, mqttHaDiscovery, onStateChange, waitForAck }) {
    _broadcastTimeFn = broadcastTime;
    _broadcastRfKeyFn = broadcastRfKey;
    _pushZoneOverlayDeleteFn = pushZoneOverlayDelete;
    _pushScheduleTransitionFn = pushScheduleTransition;
    _mqttPublisher = mqttPublisher;
    _mqttHaDiscovery = mqttHaDiscovery;
    _onStateChangeFn = onStateChange;
    _waitForAckFn = waitForAck;

    log('info', 'Cron service started');

    // 1. Device Disconnect Check (Every 1 minute)
    _intervals.push(setInterval(checkInactiveDevices, 60 * 1000));

    // 1b. Clear stale MQTT HVAC live readings (Every 1 minute).
    // The home list is cached, so this stays quiet while every home is on device.
    _intervals.push(setInterval(() => {
        require('./mqtt-hvac').clearStaleHomes(db, _mqttPublisher).catch(e => log('debug', `[cron] HVAC MQTT stale clear error: ${e.message}`));
    }, 60 * 1000));

    // 2. Zone Maintenance (Every 1 minute)
    // Handles overlay expiry and schedule transitions. In external scheduler mode it only
    // looks at the rooms handed over with zones.server_schedule_enabled.
    _intervals.push(setInterval(checkZones, 60 * 1000));

    // 3. Time Sync (Every 4 hours)
    _intervals.push(setInterval(syncTime, 4 * 60 * 60 * 1000));

    // 4. RF Key Broadcast (Daily)
    scheduleDailyRfKeySync();

    // 5. Database Cleanup (Every 24 hours)
    _intervals.push(setInterval(runCleanup, 24 * 60 * 60 * 1000));

    // 6. Weather Update (Every 1 hour)
    _intervals.push(setInterval(async () => {
        await weather.updateAllHomesWeather();
        if (_mqttPublisher) {
            try {
                const pool = db.getPool();
                const [homes] = await pool.execute('SELECT id FROM homes');
                for (const home of homes) {
                    await _mqttPublisher.publishHomeTelemetry(home.id).catch(e => log('debug', `[cron] Telemetry publish failed for home ${home.id}: ${e.message}`));
                    await moldDetector.syncHomeMoldState(home.id, pool).catch(e => log('warn', `[cron] Mold sync failed for home ${home.id}: ${e.message}`));
                }
            } catch (err) {
                log('error', `Failed to publish telemetry / sync mold after weather update: ${err.message}`);
            }
        }
    }, 60 * 60 * 1000));

    // 7. Unconfirmed zone pushes (Every 30 seconds)
    _intervals.push(setInterval(processPendingPushes, 30 * 1000));

    // 8. HA Discovery re-publish (Every 24 hours backup)
    _intervals.push(setInterval(() => {
        if (_mqttHaDiscovery) {
            log('debug', 'Periodic HA Discovery republishing...');
            _mqttHaDiscovery.publishAllDiscovery().catch(e => log('debug', `[cron] Discovery publish failed: ${e.message}`));
        }
    }, 24 * 60 * 60 * 1000));

    // 9. Auto-presence evaluation (Every 1 minute)
    if (!config.externalScheduler) _intervals.push(setInterval(evaluateAllHomesPresence, 60 * 1000));

    // 10. Flow Temperature Optimization (Every 5 minutes)
    const flowOptimizer = require('./flow-optimizer');
    _intervals.push(setInterval(async () => {
        try {
            await flowOptimizer.evaluateAllHomes();
        } catch (err) {
            log('error', `Flow temperature optimization cycle error: ${err.message}`);
        }
    }, 5 * 60 * 1000));

    // 11. Mesh Recovery Escalation Check (Every 1 minute)
    _intervals.push(setInterval(() => {
        meshRecovery.checkFallbackEscalation().catch(e => log('debug', `[cron] Fallback escalation error: ${e.message}`));
    }, 60 * 1000));

    // 12. Proactive Route Keep-Alive (Every 15 minutes)
    _intervals.push(setInterval(() => {
        meshRecovery.runProactiveKeepAlive().catch(e => log('debug', `[cron] Keep-alive error: ${e.message}`));
    }, 15 * 60 * 1000));

    // 13. Auto Schedule Profile Check (Every 1 hour)
    if (!config.externalScheduler) _intervals.push(setInterval(evaluateAllHomesAutoProfiles, 60 * 60 * 1000));

    // 14. Monthly Anti-Seize Valve Exercise Check (Every 1 hour)
    _intervals.push(setInterval(() => {
        valveExercise.checkMonthlyValveExercise(db.getPool(), _mqttPublisher).catch(e => log('debug', `[cron] Valve exercise error: ${e.message}`));
    }, 60 * 60 * 1000));

    // Prevent cron intervals from keeping the process alive during crash paths
    for (const id of _intervals) id.unref();

    // Initial run. The schedule tasks follow the same externalScheduler gate as
    // their intervals. checkZones applies its own per-room gate, so a restart never
    // applies the internal schedule to zones the external scheduler holds.
    checkInactiveDevices();
    checkZones().then(resumeHandedOverRooms);
    if (!config.externalScheduler) {
        evaluateAllHomesPresence().catch(() => { });
        evaluateAllHomesAutoProfiles().catch(() => { });
    }
    valveExercise.checkMonthlyValveExercise(db.getPool(), _mqttPublisher).catch(() => { });

    (async () => {
        await weather.updateAllHomesWeather();
        if (_mqttPublisher) {
            try {
                const pool = db.getPool();
                const [homes] = await pool.execute('SELECT id FROM homes');
                for (const home of homes) {
                    await _mqttPublisher.publishHomeTelemetry(home.id).catch(e => log('debug', `[cron] Initial telemetry publish failed for home ${home.id}: ${e.message}`));
                }
            } catch (e) {
                log('error', `Initial weather telemetry publish failed: ${e.message}`);
            }
        }
    })();

    cleanupLogs().catch(() => { });
}

/**
 * Marks devices offline if they haven't sent data for > 20 minutes
 */
async function checkInactiveDevices() {
    if (db.isOffline()) return;
    try {
        const pool = db.getPool();
        const twentyMinsAgo = new Date(Date.now() - 20 * 60000).toISOString();

        // Find devices that are about to be marked offline
        const [inactiveDevices] = await pool.execute(`
            SELECT serial_no FROM devices
            WHERE connection_state = 1 
              AND last_contact < ?
        `, [twentyMinsAgo]);

        if (inactiveDevices.length > 0) {
            const [result] = await pool.execute(`
                UPDATE devices
                SET connection_state = 0
                WHERE connection_state = 1 
                  AND last_contact < ?
            `, [twentyMinsAgo]);

            log('info', `Marked ${result.affectedRows} devices offline due to inactivity (20m timeout)`);

            if (_mqttPublisher) {
                for (const dev of inactiveDevices) {
                    _mqttPublisher.publishDeviceAvailability(dev.serial_no, false).catch(e => log('debug', `[cron] Publish offline failed for ${dev.serial_no}: ${e.message}`));
                }
            }
        }
    } catch (err) {
        log('error', `checkInactiveDevices error: ${err.message}`);
    }
}

/**
 * Performs maintenance for all zones:
 * - Overlay expiry
 * - Schedule transition detection
 */
async function checkZones() {
    if (db.isOffline()) return;
    try {
        const pool = db.getPool();
        const [zones] = await pool.execute('SELECT id, home_id, type, heating_type, underfloor_mass, early_start_enabled, last_schedule_transition_at, last_early_start_at, open_window_active, open_window_expiry FROM zones'
            + (config.externalScheduler ? ' WHERE server_schedule_enabled = 1' : ''));
        if (zones.length === 0) return;
        const [overlays] = await pool.execute('SELECT zone_id, home_id, termination_expiry, termination_type FROM zone_overlays');
        const overlaysMap = new Map(overlays.map(o => [`${o.home_id}:${o.zone_id}`, o]));

        // Process zones in parallel batches of 5 to reduce total query time
        const BATCH_SIZE = 5;
        for (let i = 0; i < zones.length; i += BATCH_SIZE) {
            const batch = zones.slice(i, i + BATCH_SIZE);
            await Promise.all(batch.map(zone => maintenanceZone(zone.home_id, zone.id, zone, overlaysMap.get(`${zone.home_id}:${zone.id}`))));
        }

        // Check and sync pending offline schedules
        if (!config.externalScheduler) await checkAndSyncOfflineSchedules();
    } catch (err) {
        log('error', `checkZones error: ${err.message}`);
    }
}

/**
 * After a restart, tell every handed-over room to follow its schedule. A push that was still
 * waiting when the process stopped is lost, and the block change it carried is already recorded.
 */
async function resumeHandedOverRooms() {
    if (!config.externalScheduler || db.isOffline()) return;
    try {
        const [zones] = await db.getPool().execute('SELECT id, home_id FROM zones WHERE server_schedule_enabled = 1');
        for (const zone of zones) await queueZonePush('pushZoneOverlayDelete', zone.home_id, zone.id);
    } catch (err) {
        log('error', `resumeHandedOverRooms error: ${err.message}`);
    }
}

/**
 * Sync offline schedules if a schedule change is pending
 */
async function checkAndSyncOfflineSchedules() {
    try {
        const pool = db.getPool();
        // Query zones that have offline schedule enabled and have pending schedule updates
        const [pendingZones] = await pool.execute(`
            SELECT id, home_id, name FROM zones
            WHERE offline_schedule_enabled = 1
              AND (offline_schedule_synced_at IS NULL OR last_schedule_change_at > offline_schedule_synced_at)
        `);

        if (pendingZones.length === 0) return;

        // Lazy require: command-api depends on db → cron (circular). Must be deferred.
        const commandApi = require('./command-api');

        for (const zone of pendingZones) {
            const tzName = await db.getHomeTimezone(zone.home_id, zone.id);
            const { hour } = getLocalParts(new Date(), tzName);

            if (hour >= 2 && hour < 5) {
                log('debug', `Syncing offline schedule for Home ${zone.home_id}, Zone ${zone.id} (${zone.name}) during the night (local hour: ${hour})`);
                try {
                    await commandApi.pushOfflineScheduleSync(zone.home_id, zone.id);
                } catch (syncErr) {
                    log('error', `Failed to sync offline schedule for Home ${zone.home_id}, Zone ${zone.id}: ${syncErr.message}`);
                }
            } else {
                log('debug', `Offline schedule update pending for Home ${zone.home_id}, Zone ${zone.id} (${zone.name}), waiting for night time (current local hour: ${hour})`);
            }
        }
    } catch (err) {
        log('error', `checkAndSyncOfflineSchedules error: ${err.message}`);
    }
}

/** Measurement fields of a zone that follows its schedule. */
const NO_OVERLAY = Object.freeze({ field_6240: 0, field_6260: 0, field_6280: null, field_6440: 0 });

/**
 * Maintenance for a single zone
 */
async function maintenanceZone(homeId, zoneId, zoneData, initialOverlay) {
    try {
        const pool = db.getPool();
        let changed = false;
        const now = new Date();

        let hasOverlay = !!initialOverlay;
        let overlayExpired = false;

        // 1. Check Overlay Expiry
        if (hasOverlay && initialOverlay.termination_expiry) {
            const expiry = new Date(initialOverlay.termination_expiry);
            if (!isNaN(expiry.getTime()) && expiry <= now) {
                // Matching the expiry leaves alone an override that replaced this one in the meantime.
                const [deleted] = await pool.execute(
                    'DELETE FROM zone_overlays WHERE zone_id = ? AND home_id = ? AND termination_expiry = ?',
                    [zoneId, homeId, initialOverlay.termination_expiry]
                );
                if (deleted.affectedRows > 0) {
                    log('info', `Overlay for Home ${homeId}, Zone ${zoneId} expired (${initialOverlay.termination_expiry}). Reverting to schedule.`);
                    const scheduled = await db.getZoneScheduleState(homeId, zoneId);
                    // Clear the override in the stored state too: pushes and the state served to the
                    // valve start from the last measurement, and would repeat the old override.
                    await db.insertMergedZoneMeasurement(homeId, zoneId, {
                        ...NO_OVERLAY,
                        field_6200: scheduled.targetTemp,
                        field_61e0: scheduled.enabled,
                        tado_mode: 'SCHEDULE'
                    });
                    changed = true;
                    hasOverlay = false;
                    overlayExpired = true;
                }
            }
        }

        // Check Open Window expiry
        if (zoneData.open_window_active === 1 && zoneData.open_window_expiry) {
            const owExpiry = new Date(zoneData.open_window_expiry);
            if (!isNaN(owExpiry.getTime()) && owExpiry <= now) {
                log('info', `Open Window for Home ${homeId}, Zone ${zoneId} expired (${zoneData.open_window_expiry}). Deactivating.`);
                await db.updateZoneOpenWindow(homeId, zoneId, false);
                // Push OWD cancel to devices
                // Lazy require: command-api depends on db → cron (circular). Must be deferred.
                const commandApi = require('./command-api');
                try {
                    await commandApi.pushOpenWindowCancel(homeId, zoneId);
                } catch (pushErr) {
                    log('warn', `OWD cancel push failed after expiry: ${pushErr.message}`);
                }
                // Refresh zoneData properties for subsequent steps
                zoneData.open_window_active = 0;
                zoneData.open_window_expiry = null;
            }
        }

        // Fetch home state for Away mode check
        const home = await db.getHome(homeId);
        const isAway = home && (home.presence === 'AWAY' || home.field_6160 === 0);
        const isProxied = home && home.is_proxied;

        // 2. Early Start Detection (Adaptive look-ahead: 30m radiators, 75m dry UFH, 150m screed UFH)
        // Off in external scheduler mode: the plan already contains its own preheat.
        if (!config.externalScheduler && !isAway && !hasOverlay && zoneData.type === 'HEATING' && zoneData.early_start_enabled === 1) {
            const nextBlock = await db.getNextScheduleBlock(homeId, zoneId);
            if (nextBlock) {
                const tzName = await db.getHomeTimezone(homeId, zoneId);
                const now = new Date();
                const { dateStr } = getLocalParts(now, tzName);
                const nextStartLocal = parseLocalTimeInTimezone(`${dateStr} ${nextBlock.startTime}`, tzName);
                const nextDiffMin = Math.round((nextStartLocal.getTime() - now.getTime()) / 60000);

                let maxLookaheadMin = 30;
                if (zoneData.heating_type === 'UNDERFLOOR') {
                    maxLookaheadMin = (zoneData.underfloor_mass === 'DRY_SYSTEM') ? 75 : 150;
                }

                if (nextDiffMin > 0 && nextDiffMin <= maxLookaheadMin) {
                    const lastEarly = zoneData.last_early_start_at || null;

                    if (lastEarly !== nextBlock.startTime) {
                        const targetTemp = nextBlock.setting?.temperature?.celsius ?? null;
                        const powerState = nextBlock.setting?.power || 'ON';

                        log('info', `Early start detected for Home ${homeId}, Zone ${zoneId} (${zoneData.heating_type || 'RADIATOR'}, lookahead=${maxLookaheadMin}m). Starting transition to ${targetTemp !== null ? targetTemp + ' °C' : powerState} (Next block starts at ${nextBlock.startTime})`);

                        await db.insertMergedZoneMeasurement(homeId, zoneId, {
                            field_6200: targetTemp,
                            tado_mode: 'SCHEDULE'
                        });

                        await pool.execute('UPDATE zones SET last_early_start_at = ? WHERE id = ? AND home_id = ?', [nextBlock.startTime, zoneId, homeId]);
                        changed = true;
                    }
                }
            }
        }

        // 3. Schedule Transition Detection
        const lastTransition = zoneData.last_schedule_transition_at ? new Date(zoneData.last_schedule_transition_at) : null;
        const currentBlock = await db.getCurrentScheduleBlock(homeId, zoneId);

        if (currentBlock) {
            const blockStartLocal = currentBlock.startDateTimeLocal;

            // Detection: Has a new block started since our last persistent transition record?
            // This also handles catch-up on server restart.
            if (!lastTransition || lastTransition < blockStartLocal) {
                const isDhw = (String(zoneId) === '0' || zoneData.type === 'HOT_WATER' || currentBlock.setting?.type === 'HOT_WATER');
                const isPowerOff = (currentBlock.setting?.power === 'OFF');
                const zoneEnabled = isPowerOff ? 0 : 1;
                const targetTemp = (isDhw && isPowerOff) ? 0.0 : (currentBlock.setting?.temperature?.celsius ?? (isDhw ? 60.0 : 15.0));
                log('info', `Schedule transition detected for Home ${homeId}, Zone ${zoneId}: ${targetTemp} °C (New block started at ${currentBlock.startTime}, power=${currentBlock.setting?.power || 'ON'})`);

                // Merged into the latest measurement. An active override keeps its own fields: clearing
                // them here made Home Assistant show the schedule while the valve still held the override.
                await db.insertMergedZoneMeasurement(homeId, zoneId, {
                    field_6200: targetTemp,
                    tado_mode: 'SCHEDULE',
                    ...(hasOverlay ? {} : { ...NO_OVERLAY, field_61e0: zoneEnabled })
                });

                if (isDhw) {
                    await pool.execute('UPDATE heating_systems SET field_045b = ? WHERE home_id = ?', [targetTemp, homeId]);
                }

                // Update persistent transition tracker
                await pool.execute('UPDATE zones SET last_schedule_transition_at = ? WHERE id = ? AND home_id = ?', [new Date().toISOString(), zoneId, homeId]);

                // Force a push during nominal block start to ensure parity,
                // even if an Early Start already transitioned the temperature.
                if (!hasOverlay) {
                    changed = true;
                    log('debug', `Forcing redundant follow-up push for H:${homeId} Z:${zoneId} at nominal block start`);
                }
            }
        }

        // 3. Trigger WS Push if something changed
        if (changed) {
            if (typeof _onStateChangeFn === 'function') {
                _onStateChangeFn(homeId, 'zone-state', { zoneId });
            }

            // Tell Home Assistant now, instead of at the zone's next temperature report.
            if (_mqttPublisher) {
                await _mqttPublisher.publishLatestZoneState(homeId, zoneId)
                    .catch(e => log('debug', `[cron] Zone state publish failed for H:${homeId} Z:${zoneId}: ${e.message}`));
            }
            // Only the overlay delete carries the resume flag (0x6440) that ends an override on the valve.
            await queueZonePush(overlayExpired ? 'pushZoneOverlayDelete' : 'pushScheduleTransition', homeId, zoneId);
        }

    } catch (err) {
        log('error', `maintenanceZone ${zoneId} error: ${err.message}`);
    }
}

/**
 * Periodically broadcasts time to all bridges
 */
function syncTime() {
    if (typeof _broadcastTimeFn === 'function') {
        log('info', 'Firing scheduled Time Broadcast to bridges...');
        _broadcastTimeFn();
    }
}

/**
 * Schedules RF Key broadcast daily
 */
function scheduleDailyRfKeySync() {
    const now = new Date();
    const next = new Date(now);
    next.setUTCHours(3, 15, 0, 0);
    if (next <= now) {
        next.setUTCDate(next.getUTCDate() + 1);
    }
    const msUntilNext = next.getTime() - now.getTime();

    log('info', `Scheduled next RF Key Broadcast for ${next.toISOString()} (in ${Math.round(msUntilNext / 1000 / 60)} minutes)`);

    const timer = setTimeout(() => {
        syncRfKey();
        const intervalTimer = setInterval(syncRfKey, 24 * 60 * 60 * 1000);
        if (intervalTimer.unref) intervalTimer.unref();
        _intervals.push(intervalTimer);
    }, msUntilNext);

    if (timer.unref) timer.unref();
    _timeouts.push(timer);
}

/**
 * Periodically broadcasts RF Key refresh
 */
function syncRfKey() {
    if (typeof _broadcastRfKeyFn === 'function') {
        log('info', 'Firing scheduled RF Key Broadcast to devices...');
        _broadcastRfKeyFn();
    }
}

/**
 * Deletes debug.{date}.log files older than 7 days
 */
async function cleanupLogs() {
    try {
        const logDir = path.join(__dirname, '../log');
        try {
            await fs.promises.access(logDir);
        } catch {
            return;
        }

        const files = await fs.promises.readdir(logDir);
        const now = new Date();
        const sevenDaysAgo = new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);

        let count = 0;
        for (const file of files) {
            // Match debug.YYYY-MM-DD.log or similar rotated logs. 
            // Exclude active debug.log and debug.local.log
            if (file.startsWith('debug.') && file.endsWith('.log') && file !== 'debug.log' && file !== 'debug.local.log') {
                const filePath = path.join(logDir, file);
                const stats = await fs.promises.stat(filePath);
                if (stats.mtime < sevenDaysAgo) {
                    await fs.promises.unlink(filePath).catch(() => { });
                    count++;
                }
            }
        }

        if (count > 0) {
            log('info', `Cleaned up ${count} old log files (>7 days)`);
        }
    } catch (err) {
        log('error', `cleanupLogs error: ${err.message}`);
    }
}

/**
 * Runs database retention cleanup
 */
async function runCleanup() {
    if (db.isOffline()) return;
    try {
        const pool = db.getPool();
        log('info', 'Running database cleanup...');

        const now = new Date();
        const deviceDays = config.cleanupDeviceMeasurementsDays || 30;
        const zoneDays = config.cleanupZoneMeasurementsDays || 390;
        const circuitDays = config.cleanupCircuitMeasurementsDays || 390;
        const weatherDays = config.cleanupHomeWeatherDays || 390;

        const deviceCutoff = new Date(now.getTime() - deviceDays * 24 * 60 * 60 * 1000).toISOString();
        const zoneCutoff = new Date(now.getTime() - zoneDays * 24 * 60 * 60 * 1000).toISOString();
        const circuitCutoff = new Date(now.getTime() - circuitDays * 24 * 60 * 60 * 1000).toISOString();
        const weatherCutoff = new Date(now.getTime() - weatherDays * 24 * 60 * 60 * 1000).toISOString();
        const nowStr = now.toISOString();

        const [res1] = await pool.execute('DELETE FROM device_measurements WHERE timestamp < ?', [deviceCutoff]);
        if (res1.affectedRows > 0) log('info', `Cleaned up ${res1.affectedRows} old device measurements`);

        const [res2] = await pool.execute('DELETE FROM zone_measurements WHERE timestamp < ?', [zoneCutoff]);
        if (res2.affectedRows > 0) log('info', `Cleaned up ${res2.affectedRows} old zone measurements`);

        const [resCircuit] = await pool.execute('DELETE FROM circuit_measurements WHERE timestamp < ?', [circuitCutoff]);
        if (resCircuit.affectedRows > 0) log('info', `Cleaned up ${resCircuit.affectedRows} old circuit measurements`);

        const [res4] = await pool.execute('DELETE FROM home_weather WHERE timestamp < ?', [weatherCutoff]);
        if (res4.affectedRows > 0) log('info', `Cleaned up ${res4.affectedRows} old home weather records`);

        const [resFlow] = await pool.execute('DELETE FROM flow_temperature_history WHERE timestamp < ?', [new Date(now.getTime() - 90 * 24 * 60 * 60 * 1000).toISOString()]);
        if (resFlow.affectedRows > 0) log('info', `Cleaned up ${resFlow.affectedRows} old flow temperature history records`);

        const [res3] = await pool.execute('DELETE FROM oauth_auth_codes WHERE expires_at < ?', [nowStr]);
        if (res3.affectedRows > 0) log('info', `Cleaned up ${res3.affectedRows} expired OAuth auth codes`);

        // Prune old balancing and PID tuning snapshots (keep max 5, max 3 days retention)
        await pruneAllSnapshots(5, 3);

        log('info', 'Cleanup complete');

        // Also cleanup logs
        await cleanupLogs();
    } catch (err) {
        log('error', `runCleanup error: ${err.message}`);
    }
}

/**
 * Periodically evaluates presence for all homes to handle stale geofence devices
 */
async function evaluateAllHomesPresence() {
    if (db.isOffline()) return;
    try {
        const pool = db.getPool();
        const [homes] = await pool.execute('SELECT id FROM homes');
        // Lazy require: presence-helper depends on db → cron (circular). Must be deferred.
        const presenceHelper = require('./presence-helper');
        for (const home of homes) {
            await presenceHelper.evaluateHomePresence(home.id).catch(e => log('debug', `[cron] Evaluate presence failed for home ${home.id}: ${e.message}`));
        }
    } catch (err) {
        log('error', `evaluateAllHomesPresence error: ${err.message}`);
    }
}

async function evaluateAllHomesAutoProfiles() {
    if (db.isOffline()) return;
    try {
        const pool = db.getPool();
        const [homes] = await pool.execute('SELECT id FROM homes');
        if (homes.length === 0) return;

        const dbScheduleProfiles = require('./db-schedule-profiles');
        for (const home of homes) {
            await dbScheduleProfiles.evaluateAutoScheduleProfiles(home.id).catch(e => {
                log('debug', `[cron] Auto schedule profile evaluation failed for home ${home.id}: ${e.message}`);
            });
        }
    } catch (err) {
        log('error', `evaluateAllHomesAutoProfiles error: ${err.message}`);
    }
}

function stop() {
    for (const id of _intervals) clearInterval(id);
    for (const id of _timeouts) clearTimeout(id);
    _intervals.length = 0;
    _timeouts.length = 0;
    _pendingPushes.clear();
    log('info', 'Cron service stopped');
}

module.exports = { start, stop };