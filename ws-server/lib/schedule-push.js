/**
 * @file lib/schedule-push.js
 * @brief Makes sure a room that follows the server's schedule ends up on it at the valve.
 *
 * Block changes and resumes are sent until the valve confirms them. A resume is never given up:
 * it is the only frame that ends an override on the valve.
 */

'use strict';

const db = require('./db');
const config = require('./config');
const { OVERLAY_MODE } = require('./overlay-codes');
const { getLogger } = require('./logger');
const log = getLogger('cron');

const RESUME = 'pushZoneOverlayDelete';

/**
 * Zone pushes that have not been confirmed yet, one per zone:
 * "H:Z" -> { type, homeId, zoneId, attempts, waiting, retryAt }.
 * Every retry rebuilds the frame from the current state, so only the kind of push is kept.
 */
const _pending = new Map();
/** "H:Z" -> when the valve last confirmed a resume. */
const _resumedAt = new Map();

const FAST_ATTEMPTS = 10;
const SLOW_RETRY_MS = 15 * 60 * 1000;
// Longer than the transport's own retransmissions (about 185 s), which reject first.
const ACK_TIMEOUT_MS = 200 * 1000;
// A report the valve sent before it got the resume can still arrive this long after.
const LATE_REPORT_MS = 3 * 60 * 1000;

let _pushResume = null;
let _pushTransition = null;
let _waitForAck = null;

function start({ pushZoneOverlayDelete, pushScheduleTransition, waitForAck }) {
    _pushResume = pushZoneOverlayDelete;
    _pushTransition = pushScheduleTransition;
    _waitForAck = waitForAck;
}

function stop() {
    _pending.clear();
    _resumedAt.clear();
    _pushResume = _pushTransition = _waitForAck = null;
}

const keyOf = (homeId, zoneId) => `${homeId}:${zoneId}`;

function track(type, homeId, zoneId) {
    const key = keyOf(homeId, zoneId);
    // A resume that never arrived still has to be a resume: only that frame ends the override on the valve.
    const kind = _pending.get(key)?.type === RESUME ? RESUME : type;
    const push = { type: kind, homeId, zoneId, attempts: 0, waiting: false, retryAt: 0 };
    _pending.set(key, push);
    return push;
}

function queue(type, homeId, zoneId) {
    return send(track(type, homeId, zoneId));
}

async function followsServerSchedule(homeId, zoneId) {
    if (!config.externalScheduler) return true;
    const [zones] = await db.getPool().execute('SELECT server_schedule_enabled FROM zones WHERE id = ? AND home_id = ?', [zoneId, homeId]);
    return Number(zones[0]?.server_schedule_enabled) === 1;
}

/** Is this push still wanted? Not if the room was taken back, or an override now owns the valve. */
async function isStillWanted({ homeId, zoneId }) {
    return await followsServerSchedule(homeId, zoneId) && !(await db.getZoneOverlay(homeId, zoneId));
}

function settle(push, confirmed = false) {
    const key = keyOf(push.homeId, push.zoneId);
    if (_pending.get(key) !== push) return;
    _pending.delete(key);
    if (confirmed && push.type === RESUME) _resumedAt.set(key, Date.now());
}

function failed(push, reason) {
    push.waiting = false;
    push.attempts += 1;
    const slow = push.attempts >= FAST_ATTEMPTS;
    if (slow) push.retryAt = Date.now() + SLOW_RETRY_MS;
    if (push.attempts <= FAST_ATTEMPTS) {
        log('warn', `${push.type} for H:${push.homeId} Z:${push.zoneId} not confirmed, will retry${slow ? ` every ${SLOW_RETRY_MS / 60000} min` : ''}: ${reason}`);
    }
}

function followUp(push, result) {
    if (result?.bridgeConnected === false) {
        // Nothing was sent. Keep it without counting an attempt: the bridge can be away for hours.
        push.waiting = false;
        return;
    }
    if (!_waitForAck || !result?.mids?.length) return settle(push);

    push.waiting = true;
    // Not awaited: a sleeping valve must not hold up the other rooms.
    Promise.all(result.mids.map(mid => _waitForAck(mid, ACK_TIMEOUT_MS))).then(acks => {
        if (acks.every(ack => ack.ok)) settle(push, true);
        else failed(push, 'rejected by the device');
    }).catch(err => {
        // Another message to the valve took its place, and may not carry the resume flag. Send it again;
        // if that message was a new override, the next try finds it and stops.
        if (err.code === 'COMMAND_SUPERSEDED') push.waiting = false;
        else failed(push, err.message);
    });
}

async function send(push) {
    push.waiting = true;
    try {
        if (!(await isStillWanted(push))) return settle(push);
        const fn = (push.type === RESUME ? _pushResume : _pushTransition) || _pushResume;
        if (!fn) return settle(push);
        followUp(push, await fn(push.homeId, push.zoneId, { tracked: true }));
    } catch (err) {
        failed(push, err.message);
    }
}

/** Send what is still waiting. Called every minute. */
async function retry() {
    if (db.isOffline()) return;
    for (const push of [..._pending.values()]) {
        if (!push.waiting && Date.now() >= push.retryAt) await send(push);
    }
}

/**
 * A command cleared an override and its resume has just been sent: follow it like the scheduler's own.
 * The REST API runs in a child process that never sees the acknowledgement, so it tells the parent.
 */
async function resumeSent(homeId, zoneId, result) {
    if (process.env.IS_CHILD_PROCESS === 'true') {
        if (typeof process.send === 'function') process.send({ type: 'ZONE_RESUME_SENT', homeId, zoneId });
        return;
    }
    if (!_pushResume || !(await followsServerSchedule(homeId, zoneId))) return;
    followUp(track(RESUME, homeId, zoneId), result);
}

/** The REST API process sent a resume: send one from here too, where its acknowledgement can be followed. */
async function resumeSentByApi(homeId, zoneId) {
    if (_pushResume && await followsServerSchedule(homeId, zoneId)) await queue(RESUME, homeId, zoneId);
}

/**
 * Does this valve report only repeat the override that has just ended? The valve sends such a report
 * when it has not had the resume yet. Stored as it is, it would become a new permanent override.
 * A different setpoint, or the same one well after the resume, is someone setting the valve.
 */
async function isEndedOverride(homeId, zoneId, fields) {
    const mode = Number(fields['0x6240']);
    if (!(mode > 0) || homeId == null || zoneId == null) return false;
    const key = keyOf(homeId, zoneId);
    const unconfirmed = _pending.get(key)?.type === RESUME;
    if (!unconfirmed && !(Date.now() - _resumedAt.get(key) < LATE_REPORT_MS)) return false;
    if (!(await isStillWanted({ homeId, zoneId }))) return false;

    const [rows] = await db.getPool().execute(
        'SELECT field_6240, field_6280 FROM zone_measurements WHERE zone_id = ? AND home_id = ? AND field_6240 > 0 ORDER BY id DESC LIMIT 1',
        [zoneId, homeId]
    );
    if (rows.length === 0) return false;
    const ended = rows[0];
    const reportedOff = mode === OVERLAY_MODE.OFF;
    if (reportedOff || Number(ended.field_6240) === OVERLAY_MODE.OFF) {
        return reportedOff && Number(ended.field_6240) === OVERLAY_MODE.OFF;
    }
    return Math.abs(Number(ended.field_6280) - Number(fields['0x6280'])) < 0.01;
}

const OVERRIDE_FIELDS = ['0x6240', '0x6260', '0x6280', '0x6440', '0x61e0', '0x6200'];

/**
 * The fields of a valve report that may be stored. For a report of an ended override that is
 * everything but the override, and the valve is told again to follow the schedule.
 */
async function acceptReport(homeId, zoneId, fields) {
    if (!(await isEndedOverride(homeId, zoneId, fields))) return fields;
    log('info', `Zone ${zoneId} still reports the override that ended; sending the resume again`);
    await queue(RESUME, homeId, zoneId);
    return Object.fromEntries(Object.entries(fields).filter(([field]) => !OVERRIDE_FIELDS.includes(field)));
}

module.exports = { start, stop, queue, retry, resumeSent, resumeSentByApi, acceptReport };
