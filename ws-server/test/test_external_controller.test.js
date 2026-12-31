'use strict';

const config = require('../lib/config');
const cron = require('../lib/cron');
const flowOptimizer = require('../lib/flow-optimizer');
const owd = require('../lib/owd-detector');

test.each([false, true])('cron keeps maintenance when external controller is %s', external => {
    const previous = config.externalScheduler;
    vi.useFakeTimers();
    const intervals = vi.spyOn(global, 'setInterval');
    config.externalScheduler = external;
    try {
        cron.start({});
        const callbacks = intervals.mock.calls.map(([callback]) => callback.name);
        expect(callbacks).toContain('checkInactiveDevices');
        expect(callbacks).toContain('runCleanup');
        // checkZones always runs: in external mode it reads only the rooms handed over to it.
        expect(callbacks).toContain('checkZones');
        for (const task of ['evaluateAllHomesPresence', 'evaluateAllHomesAutoProfiles']) {
            expect(callbacks.includes(task)).toBe(!external);
        }
    } finally {
        cron.stop();
        config.externalScheduler = previous;
        intervals.mockRestore();
        vi.useRealTimers();
    }
});

async function startupQueries(external) {
    const db = require('../lib/db');
    const previous = config.externalScheduler;
    const sql = [];
    const pool = { execute: vi.fn(async query => { sql.push(String(query)); return [[], []]; }) };
    const offline = vi.spyOn(db, 'isOffline').mockReturnValue(false);
    const getPool = vi.spyOn(db, 'getPool').mockReturnValue(pool);
    vi.useFakeTimers();
    config.externalScheduler = external;
    try {
        cron.start({});
        for (let i = 0; i < 20; i++) await Promise.resolve();
        return {
            zones: sql.filter(q => q.includes('last_schedule_transition_at')),
            homes: sql.filter(q => q.trim() === 'SELECT id FROM homes').length
        };
    } finally {
        cron.stop();
        config.externalScheduler = previous;
        offline.mockRestore();
        getPool.mockRestore();
        vi.useRealTimers();
    }
}

test('external scheduler mode limits the boot-time schedule pass to handed-over rooms', async () => {
    const internal = await startupQueries(false);
    const external = await startupQueries(true);
    // checkZones reads zones once; presence and auto profiles each list homes.
    expect(internal.zones).toHaveLength(1);
    expect(internal.zones[0]).not.toContain('server_schedule_enabled');
    expect(external.zones).toHaveLength(1);
    expect(external.zones[0]).toMatch(/WHERE server_schedule_enabled = 1$/);
    expect(internal.homes - external.homes).toBe(2);
});

test('external controller mode suppresses reactive control before it reads the database', async () => {
    const previous = config.externalController;
    const db = { getPool: vi.fn(() => { throw new Error('Unexpected database access'); }) };
    vi.useFakeTimers();
    config.externalController = true;
    try {
        flowOptimizer.init(db);
        const timerCount = vi.getTimerCount();
        flowOptimizer.scheduleEvaluation(1);
        expect(vi.getTimerCount()).toBe(timerCount);
        await flowOptimizer.evaluateAllHomes();
        await owd.evaluate(1, 10, { temperature: 19 });
        expect(db.getPool).not.toHaveBeenCalled();
    } finally {
        config.externalController = previous;
        vi.useRealTimers();
    }
});
