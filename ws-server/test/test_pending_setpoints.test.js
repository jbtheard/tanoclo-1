/**
 * @file test/test_pending_setpoints.test.js
 * @brief The in-memory setpoint record and the target a telemetry publish should show.
 */

'use strict';

const pending = require('../lib/pending-setpoints');

describe('pending setpoints', () => {
    beforeEach(() => pending.resetForTests());

    test('keeps the latest temperature and preset for one zone', () => {
        const first = pending.remember(173034, 4, { temperature: 25 });
        const second = pending.remember(173034, 4, { temperature: 20, preset: 'Until cancelled' });
        expect(pending.current(173034, 4)).toMatchObject({ temperature: 20, preset: 'Until cancelled' });
        expect(pending.clearIfCurrent(first)).toBe(false);
        expect(pending.clearIfCurrent(second)).toBe(true);
        expect(pending.current(173034, 4)).toBeNull();
    });

    test('a held target is what the climate card shows over a stale measurement', () => {
        const row = pending.remember(1, 4, { temperature: 20, preset: 'Until cancelled' });
        expect(pending.displayedTarget(13, pending.current(1, 4))).toBe(20);
        expect(pending.displayedPreset('none', pending.current(1, 4))).toBe('Until cancelled');
        pending.clearIfCurrent(row);
        expect(pending.displayedTarget(13, null)).toBe(13);
        expect(pending.displayedPreset('none', null)).toBe('none');
    });

    test('recognises the pool and lock failures that must be retried', () => {
        expect(pending.isDatabaseUnavailable(new Error('Queue limit reached.'))).toBe(true);
        expect(pending.isDatabaseUnavailable(new Error('Lock wait timeout exceeded'))).toBe(true);
        expect(pending.isDatabaseUnavailable(new Error('max_statement_time exceeded'))).toBe(true);
        expect(pending.isDatabaseUnavailable(new Error('fixture write failure'))).toBe(false);
    });

    test('drops a record that has been waiting for four hours', () => {
        pending.remember(1, 4, { temperature: 20 });
        const row = pending.current(1, 4);
        row.updatedAt = Date.now() - pending.MAX_AGE_MS - 1;
        pending.expireOld();
        expect(pending.current(1, 4)).toBeNull();
    });

    test('a pool with no free connection is not probed', () => {
        expect(pending.freeConnectionCount({ pool: { _freeConnections: [] } })).toBe(0);
        expect(pending.freeConnectionCount({ pool: { _freeConnections: [{}] } })).toBe(1);
        expect(pending.freeConnectionCount({})).toBeNull();
    });
});
