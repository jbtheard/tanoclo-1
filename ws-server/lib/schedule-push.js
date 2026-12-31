/**
 * @file lib/schedule-push.js
 * @brief Makes sure a room that follows the server's schedule ends up on it at the valve.
 *
 * Block changes and resumes are sent until the valve confirms them. A resume is never given up:
 * it is the only frame that ends an override on the valve.
 *
 * All of this lives in the main process. The REST API runs in a child process with its own
 * transport, so it reports what it does here ("SCHEDULE_PUSH" messages, see fromApi).
 */

'use strict';

const db = require('./db');
const config = require('./config');
const transport = require('./coap-transport');
const { OVERLAY_MODE, endsAtNextBlock } = require('./overlay-codes');
const { getLogger } = require('./logger');
const log = getLogger('cron');

const RESUME = 'pushZoneOverlayDelete';

/**
 * Zone pushes that have not been confirmed yet, one per zone: "H:Z" -> { type, homeId, zoneId,
 * since, attempts, waiting, retryAt, mids, valveConfirmed }.
 * Every retry rebuilds the frame from the current state, so only the kind of push is kept.
 */
const _pending = new Map();
/** "H:Z" -> when an override was last cleared, or its resume last confirmed. */
const _endedAt = new Map();

const FAST_ATTEMPTS = 10;
const SLOW_RETRY_MS = 15 * 60 * 1000;
// Longer than the transport's own retransmissions (about 185 s), which reject first.
const ACK_TIMEOUT_MS = 200 * 1000;
// A report the valve sent before it got the resume can still arrive this long after.
const LATE_REPORT_MS = 2 * 60 * 1000;
// How far back an override can have been set that the valve may still hold.
const LOOKBACK_MS = 24 * 60 * 60 * 1000;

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
    _endedAt.clear();
    _pushResume = _pushTransition = _waitForAck = null;
}

const keyOf = (homeId, zoneId) => `${Number(homeId)}:${Number(zoneId)}`;

function track(type, homeId, zoneId) {
    const key = keyOf(homeId, zoneId);
    const previous = _pending.get(key);
    // A resume that never arrived still has to be a resume: only that frame ends the override on the valve.
    const owed = previous?.type === RESUME;
    const push = {
        type: owed ? RESUME : type, homeId, zoneId, since: owed ? previous.since : Date.now(),
        attempts: 0, waiting: false, retryAt: 0, mids: [], valveConfirmed: false
    };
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

function settle(push) {
    const key = keyOf(push.homeId, push.zoneId);
    if (_pending.get(key) === push) _pending.delete(key);
}

function failed(push, reason) {
    push.waiting = false;
    push.attempts += 1;
    const slow = push.attempts >= FAST_ATTEMPTS;
    if (slow) push.retryAt = Date.now() + SLOW_RETRY_MS;
    if (push.attempts <= FAST_ATTEMPTS) {
        log('warn', `${push.type} for H:${push.homeId} Z:${push.zoneId} not confirmed (${push.attempts}${slow ? `, now every ${SLOW_RETRY_MS / 60000} min` : ''}): ${reason}`);
    }
}

function followUp(push, result) {
    if (result?.withdrawn) return settle(push);
    if (result?.bridgeConnected === false) {
        // Nothing was sent. Keep it without counting an attempt: the bridge can be away for hours.
        push.waiting = false;
        return;
    }
    if (!_waitForAck) return settle(push);
    if (!result?.mids?.length) return failed(push, 'no device to send to');

    push.waiting = true;
    push.mids = result.mids;
    const confirmed = () => {
        push.valveConfirmed = true;
        if (push.type === RESUME) _endedAt.set(keyOf(push.homeId, push.zoneId), Date.now());
    };
    // Not awaited: a sleeping valve must not hold up the other rooms.
    Promise.all(result.mids.map(async mid => {
        const ack = await _waitForAck(mid, ACK_TIMEOUT_MS);
        if (!ack.ok) throw new Error('rejected by the device');
        if (mid === result.leaderMid || result.mids.length === 1) confirmed();
    })).then(() => settle(push)).catch(err => {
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
        // Asked again just before the frame goes out: building it takes several queries.
        followUp(push, await fn(push.homeId, push.zoneId, { tracked: true, stillWanted: () => isStillWanted(push) }));
    } catch (err) {
        failed(push, err.message);
    }
}

/** Send what is still waiting. Called every 30 seconds. */
async function retry() {
    if (db.isOffline()) return;
    for (const push of [..._pending.values()]) {
        if (!push.waiting && Date.now() >= push.retryAt) await send(push);
    }
}

const inApiProcess = () => process.env.IS_CHILD_PROCESS === 'true' && typeof process.send === 'function';

function tellMain(action, homeId, zoneId) {
    process.send({ type: 'SCHEDULE_PUSH', action, homeId: Number(homeId), zoneId: Number(zoneId) });
}

/** What the REST API process did, seen from the main process. */
async function fromApi({ action, homeId, zoneId }) {
    if (action === 'ending') overrideEnding(homeId, zoneId);
    else if (action === 'override') await overrideSet(homeId, zoneId);
    else if (action === 'resume' && _pushResume) await queue(RESUME, homeId, zoneId);
}

/** Call before removing an override, so that a valve report arriving meanwhile is not taken for a new one. */
function overrideEnding(homeId, zoneId) {
    if (inApiProcess()) tellMain('ending', homeId, zoneId);
    else _endedAt.set(keyOf(homeId, zoneId), Date.now());
}

async function clearOverride(homeId, zoneId) {
    overrideEnding(homeId, zoneId);
    await db.deleteZoneOverlay(homeId, zoneId);
}

/**
 * A new override is stored: stop a resume that is still being repeated, or it would cancel the override.
 * Not in a room an external scheduler owns: late valve reports are not told apart there, and one of
 * them must not stop that room's resume.
 */
async function overrideSet(homeId, zoneId) {
    if (inApiProcess()) return tellMain('override', homeId, zoneId);
    const push = _pending.get(keyOf(homeId, zoneId));
    if (!push || !(await followsServerSchedule(homeId, zoneId))) return;
    settle(push);
    transport.cancelZoneStates(push.mids);
}

/**
 * In the REST API process, leave the resume of a room on the server's schedule to the main process.
 * @returns {Promise<boolean>} true if the main process sends it
 */
async function handOverResume(homeId, zoneId) {
    if (!inApiProcess() || !(await followsServerSchedule(homeId, zoneId))) return false;
    // The main process cannot stop an override this process is still repeating.
    transport.cancelZone(homeId, zoneId);
    tellMain('resume', homeId, zoneId);
    return true;
}

/** A command cleared an override and its resume has just been sent: follow it like the scheduler's own. */
function resumeSent(homeId, zoneId, result) {
    if (_pushResume) followUp(track(RESUME, homeId, zoneId), result);
}

/**
 * Does this valve report only repeat an override that has ended? The valve sends such a report when it
 * has not had the resume yet. Stored as it is, it would become a new permanent override.
 *
 * The valve may have missed later overrides too, so any it was sent in the last day counts. One it was
 * never sent, or any once the resume has been confirmed for a while, is someone setting the valve.
 */
async function isEndedOverride(homeId, zoneId, fields) {
    const mode = Number(fields['0x6240']);
    if (!(mode > 0) || homeId == null || zoneId == null) return false;
    const key = keyOf(homeId, zoneId);
    const push = _pending.get(key);
    const unconfirmed = push?.type === RESUME && !push.valveConfirmed;
    const endedAt = unconfirmed ? push.since : _endedAt.get(key);
    if (!unconfirmed && !(Date.now() - endedAt < LATE_REPORT_MS)) return false;
    if (!(await isStillWanted({ homeId, zoneId }))) return false;

    const since = new Date(endedAt - LOOKBACK_MS).toISOString().replace('T', ' ').replace(/\.\d+Z$/, '');
    const [sent] = await db.getPool().execute(
        'SELECT field_6240, field_6280 FROM zone_measurements WHERE zone_id = ? AND home_id = ? AND field_6240 = ? AND timestamp >= ? GROUP BY field_6240, field_6280',
        [zoneId, homeId, mode, since]
    );
    const reported = fields['0x6280'];
    // An override that is off is stored with a placeholder temperature, but sent and reported without one.
    if (mode === OVERLAY_MODE.OFF || reported == null) return sent.length > 0;
    return sent.some(({ field_6280: celsius }) => celsius != null && Math.abs(Number(celsius) - Number(reported)) < 0.01);
}

const OVERRIDE_FIELDS = ['0x6240', '0x6260', '0x6280', '0x6440', '0x61e0', '0x6200'];

/**
 * The fields of a valve report that may be stored. For a report of an ended override that is
 * everything but the override, and the valve is told again to follow the schedule.
 */
async function acceptReport(homeId, zoneId, fields) {
    if (!(await isEndedOverride(homeId, zoneId, fields))) return fields;
    const push = _pending.get(keyOf(homeId, zoneId));
    if (push?.type !== RESUME) await queue(RESUME, homeId, zoneId);
    else if (!push.waiting) await send(push);
    log('info', `Zone ${zoneId} still reports an override that ended; the resume is sent again`);
    return Object.fromEntries(Object.entries(fields).filter(([field]) => !OVERRIDE_FIELDS.includes(field)));
}

/**
 * Should this new override get the start of the next block as its expiry? "Until next schedule change"
 * (TADO_MODE) only means something in a room that follows the server's schedule.
 */
async function expiresAtNextBlock(homeId, zoneId, terminationType) {
    if (terminationType === 'NEXT_TIME_BLOCK') return true;
    return endsAtNextBlock(terminationType) && await followsServerSchedule(homeId, zoneId);
}

module.exports = {
    start, stop, queue, retry, fromApi, overrideEnding, clearOverride, overrideSet,
    handOverResume, resumeSent, acceptReport, expiresAtNextBlock
};
