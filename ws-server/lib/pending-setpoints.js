/**
 * @file lib/pending-setpoints.js
 * @brief Latest zone setpoint that has not yet been written to MariaDB.
 *
 * A global lock (backup, OPTIMIZE) fills the mysql2 pool and the driver throws
 * "Queue limit reached." The command subscriber used to log that and drop the
 * dial. This map keeps one record per zone, outside the pool, until a probe
 * shows the database is accepting queries again. It does not survive a process
 * restart, and it is dropped after four hours.
 */

'use strict';

const MAX_AGE_MS = 4 * 60 * 60 * 1000;

/** @type {Map<string, {homeId: number, zoneId: number, temperature: number|null, preset: string|null, generation: number, updatedAt: number}>} */
const pending = new Map();

function key(homeId, zoneId) {
    return homeId + ':' + zoneId;
}

/**
 * @param {number} homeId
 * @param {number} zoneId
 * @param {{temperature?: number, preset?: string}} patch
 * @returns {{key: string, generation: number}}
 */
function remember(homeId, zoneId, patch) {
    const id = key(homeId, zoneId);
    const prev = pending.get(id);
    const next = {
        homeId,
        zoneId,
        temperature: patch.temperature !== undefined ? patch.temperature : (prev ? prev.temperature : null),
        preset: patch.preset !== undefined ? patch.preset : (prev ? prev.preset : null),
        generation: prev ? prev.generation + 1 : 1,
        updatedAt: Date.now()
    };
    pending.set(id, next);
    return { key: id, generation: next.generation };
}

function current(homeId, zoneId) {
    return pending.get(key(homeId, zoneId)) || null;
}

function clearIfCurrent(token) {
    if (!token) return false;
    const row = pending.get(token.key);
    if (!row || row.generation !== token.generation) return false;
    pending.delete(token.key);
    return true;
}

function list() {
    return [...pending.values()];
}

function expireOld(now = Date.now()) {
    for (const [id, row] of pending) {
        if (now - row.updatedAt > MAX_AGE_MS) pending.delete(id);
    }
}

function displayedTarget(measured, row) {
    if (row && row.temperature !== null && row.temperature !== undefined && Number.isFinite(Number(row.temperature))) {
        return Number(row.temperature);
    }
    return measured;
}

function displayedPreset(measured, row) {
    if (row && row.preset) return row.preset;
    return measured;
}

function isDatabaseUnavailable(err) {
    const message = String(err && err.message ? err.message : err || '');
    return message.includes('Queue limit reached')
        || message.includes('Lock wait timeout')
        || message.includes('max_statement_time exceeded')
        || message.includes('Query inactivity timeout');
}

/**
 * mysql2/promise Pool hides the free-connection list on the callback pool.
 * An unknown shape returns null so the caller still runs a timed probe.
 * @param {object} pool
 * @returns {number|null}
 */
function freeConnectionCount(pool) {
    const candidates = [pool, pool && pool.pool, pool && pool.pool && pool.pool.pool];
    for (const candidate of candidates) {
        if (candidate && Array.isArray(candidate._freeConnections)) {
            return candidate._freeConnections.length;
        }
    }
    return null;
}

function resetForTests() {
    pending.clear();
}

module.exports = {
    MAX_AGE_MS,
    remember,
    current,
    clearIfCurrent,
    list,
    expireOld,
    displayedTarget,
    displayedPreset,
    isDatabaseUnavailable,
    freeConnectionCount,
    resetForTests,
    key
};
