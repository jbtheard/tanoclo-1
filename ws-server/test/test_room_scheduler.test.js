/**
 * @file test/test_room_scheduler.test.js
 * @brief Rooms handed to the server's schedule while an external scheduler holds the others.
 */

'use strict';

const { createWorld } = require('./helpers_room_scheduler');

const DAY = [['00:00', 16], ['07:00', 20], ['09:00', 17]];
let world;
afterEach(() => { if (world) world.close(); world = null; });

describe('per-room schedule gate', () => {
    test('a block change reaches the valve of a handed-over room only', async () => {
        world = createWorld({
            now: '2027-01-04T06:58:30Z',
            zones: [{ id: 1, blocks: DAY, server_schedule_enabled: 1 }, { id: 2, blocks: DAY }]
        });
        await world.start();
        await world.minutes(3);
        expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6200': 20, '0x6240': 0 });
        expect(world.framesFor(2)).toEqual([]);
        expect(world.latest(2)).toBeUndefined();
    });

    test('a room that is not handed over keeps its timed override past the expiry', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones: [{ id: 2, blocks: DAY }] });
        world.setOverlay(2, 25, { type: 'TIMER', minutes: 5 });
        await world.start();
        await world.minutes(8);
        expect(world.overlays.has(2)).toBe(true);
        expect(world.framesFor(2)).toEqual([]);
    });

    test('early start stays off for a handed-over room', async () => {
        world = createWorld({
            now: '2027-01-04T06:40:00Z',
            zones: [{
                id: 1, blocks: DAY, server_schedule_enabled: 1, early_start_enabled: 1,
                last_schedule_transition_at: '2027-01-04T00:00:30.000Z'
            }]
        });
        await world.start();
        await world.minutes(5);
        expect(world.zones.get(1).last_early_start_at).toBeNull();
    });

    test('an expired open window closes for a handed-over room', async () => {
        world = createWorld({
            now: '2027-01-04T10:00:00Z',
            zones: [{ id: 1, blocks: DAY, server_schedule_enabled: 1, open_window_active: 1, open_window_expiry: '2027-01-04T10:02:00.000Z' }]
        });
        await world.start();
        await world.minutes(4);
        expect(world.zones.get(1).open_window_active).toBe(0);
    });
});

describe('block change under an override', () => {
    test('the published state still shows the override', async () => {
        world = createWorld({
            now: '2027-01-04T06:58:30Z',
            zones: [{ id: 1, blocks: DAY, server_schedule_enabled: 1, last_schedule_transition_at: '2027-01-04T00:00:30.000Z' }]
        });
        world.setOverlay(1, 22);
        await world.start();
        await world.minutes(3);
        expect(world.latest(1)).toMatchObject({ field_6240: 2, field_6280: 22, field_6260: 1, field_6200: 20 });
        expect(world.framesFor(1)).toEqual([]);
    });
});

describe('timed override expiry', () => {
    const zones = [{ id: 1, blocks: DAY, server_schedule_enabled: 1, last_schedule_transition_at: '2027-01-04T09:00:30.000Z' }];
    const RESUME = { '0x6240': 0, '0x6440': 1, '0x6200': 17 };

    test('the valve is told to resume the schedule', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 5 });
        await world.start();
        await world.minutes(7);
        expect(world.framesFor(1)).toHaveLength(1);
        expect(world.framesFor(1)[0]).toMatchObject(RESUME);
        expect(world.framesFor(1)[0]).not.toHaveProperty('0x6280');
        expect(world.latest(1)).toMatchObject({ field_6240: 0, field_6280: null, field_6260: 0, field_6200: 17 });
    });

    test('Home Assistant is told at once', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 5 });
        await world.start();
        await world.minutes(7);
        expect(world.published.at(-1)).toMatchObject({ zone: 1, field_6240: 0, field_6200: 17 });
    });

    test('an override replaced at the moment it expires survives', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 5 });
        world.beforeOverlayDelete = () => { world.beforeOverlayDelete = null; world.setOverlay(1, 21); };
        await world.start();
        await world.minutes(7);
        expect(world.overlays.get(1)?.setting_temp_celsius).toBe(21);
        expect(world.framesFor(1)).toEqual([]);
        expect(world.latest(1).field_6240).toBe(2);
    });

    test('a waiting resume is dropped when the room is taken back', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 5 });
        world.disconnectBridge();
        await world.start();
        await world.minutes(7);
        world.zones.get(1).server_schedule_enabled = 0;
        world.connectBridge();
        await world.minutes(3);
        expect(world.framesFor(1)).toEqual([]);
    });

    test('a resume due while the bridge is away is sent when it returns, however long that takes', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 5 });
        world.disconnectBridge();
        await world.start();
        await world.minutes(45);
        expect(world.framesFor(1)).toEqual([]);
        world.connectBridge();
        await world.minutes(1);
        expect(world.framesFor(1).at(-1)).toMatchObject(RESUME);
    });

    test('a resume the valve never acknowledged is sent again', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        world.autoAck = false;
        await world.start();
        await world.minutes(3);
        const firstMid = world.framesFor(1)[0].mid;
        world.autoAck = true;
        await world.minutes(6);
        expect(world.framesFor(1).at(-1)).toMatchObject(RESUME);
        expect(world.framesFor(1).at(-1).mid).not.toBe(firstMid);
        const count = world.framesFor(1).length;
        await world.minutes(10);
        expect(world.framesFor(1)).toHaveLength(count);
    });

    test('a valve that stays silent for hours still gets the resume, at a slower pace', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        world.autoAck = false;
        await world.start();
        await world.minutes(120);
        const mids = () => new Set(world.framesFor(1).map(f => f.mid)).size;
        const before = mids();
        await world.minutes(60);
        expect(mids() - before).toBeGreaterThanOrEqual(2);
        expect(mids() - before).toBeLessThanOrEqual(4);
        world.autoAck = true;
        await world.minutes(20);
        expect(world.framesFor(1).at(-1)).toMatchObject(RESUME);
        const count = world.framesFor(1).length;
        await world.minutes(60);
        expect(world.framesFor(1)).toHaveLength(count);
    });

    test('a block change after many failed tries still ends the override', async () => {
        world = createWorld({
            now: '2027-01-04T05:00:00Z', zones: [{ ...zones[0], last_schedule_transition_at: '2027-01-04T00:00:30.000Z' }]
        });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        world.autoAck = false;
        await world.start();
        await world.minutes(118);
        world.autoAck = true;
        await world.minutes(6);
        expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6240': 0, '0x6440': 1, '0x6200': 20 });
    });

    test('a resume replaced by another message before the valve confirmed it is sent again', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        world.autoAck = false;
        await world.start();
        await world.minutes(2);
        world.autoAck = true;
        await world.pushTransition(1);
        await world.minutes(3);
        expect(world.framesFor(1).at(-1)).toMatchObject(RESUME);
    });

    test('a new override set while the resume waits is not cancelled', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 5 });
        world.disconnectBridge();
        await world.start();
        await world.minutes(7);
        world.setOverlay(1, 21);
        world.connectBridge();
        await world.minutes(3);
        expect(world.framesFor(1).filter(f => f['0x6240'] === 0)).toEqual([]);
        expect(world.overlays.get(1).setting_temp_celsius).toBe(21);
    });
});

describe('block change with the bridge away', () => {
    test('the block that is current when the bridge returns is sent', async () => {
        world = createWorld({
            now: '2027-01-04T06:58:30Z',
            zones: [{ id: 1, blocks: DAY, server_schedule_enabled: 1, last_schedule_transition_at: '2027-01-04T00:00:30.000Z' }]
        });
        world.disconnectBridge();
        await world.start();
        await world.minutes(30);
        world.connectBridge();
        await world.minutes(1);
        expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6200': 20, '0x6240': 0 });
    });
});

describe('server restart', () => {
    const scheduled = { blocks: DAY, last_schedule_transition_at: '2027-01-04T09:00:30.000Z' };

    test('handed-over rooms are told to follow the schedule once the bridge is back', async () => {
        world = createWorld({
            now: '2027-01-04T10:00:00Z',
            zones: [{ id: 1, ...scheduled, server_schedule_enabled: 1 }, { id: 2, ...scheduled }]
        });
        world.setFollowing(1, 17);
        world.setFollowing(2, 17);
        world.disconnectBridge();
        await world.start();
        await world.minutes(5);
        world.connectBridge();
        await world.minutes(5);
        expect(world.framesFor(1)).toHaveLength(1);
        expect(world.framesFor(1)[0]).toMatchObject({ '0x6240': 0, '0x6440': 1, '0x6200': 17 });
        expect(world.framesFor(2)).toEqual([]);
    });

    test('an active override is left alone', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones: [{ id: 1, ...scheduled, server_schedule_enabled: 1 }] });
        world.setOverlay(1, 22);
        await world.start();
        await world.minutes(5);
        expect(world.framesFor(1)).toEqual([]);
        expect(world.overlays.has(1)).toBe(true);
    });
});

test('a block that runs past midnight is not started again every minute', async () => {
    world = createWorld({
        now: '2027-01-04T23:58:30Z',
        zones: [{
            id: 1, blocks: [['06:30', 20], ['22:00', 16]], server_schedule_enabled: 1,
            last_schedule_transition_at: '2027-01-04T22:00:30.000Z'
        }]
    });
    await world.start();
    await world.minutes(1);
    const atMidnight = world.framesFor(1).length;
    await world.minutes(20);
    expect(world.framesFor(1)).toHaveLength(atMidnight);
});

describe('override cleared by a command', () => {
    const scheduled = { blocks: DAY, last_schedule_transition_at: '2027-01-04T09:00:30.000Z' };
    const clears = [['mode', 'auto'], ['preset_mode', 'schedule'], ['overlay_clear', '']];

    test.each(clears)('%s %s is sent again until the valve confirms it', async (command, payload) => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones: [{ id: 1, ...scheduled, server_schedule_enabled: 1 }] });
        world.setOverlay(1, 25);
        await world.start();
        world.autoAck = false;
        await world.command(1, command, payload);
        const firstMid = world.framesFor(1).at(-1).mid;
        await world.minutes(2);
        world.autoAck = true;
        await world.minutes(6);
        expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6240': 0, '0x6440': 1, '0x6200': 17 });
        expect(world.framesFor(1).at(-1).mid).not.toBe(firstMid);
    });

    test('a clear while the bridge is away is sent when it returns', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones: [{ id: 1, ...scheduled, server_schedule_enabled: 1 }] });
        world.setOverlay(1, 25);
        await world.start();
        world.disconnectBridge();
        await world.command(1, 'preset_mode', 'schedule');
        await world.minutes(30);
        world.connectBridge();
        await world.minutes(1);
        expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6240': 0, '0x6440': 1 });
    });

    test('a confirmed clear is sent once', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones: [{ id: 1, ...scheduled, server_schedule_enabled: 1 }] });
        world.setOverlay(1, 25);
        await world.start();
        await world.command(1, 'preset_mode', 'schedule');
        await world.minutes(30);
        expect(world.framesFor(1)).toHaveLength(1);
    });

    test('a room Home Assistant still owns gets no retries', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones: [{ id: 2, ...scheduled }] });
        world.setOverlay(2, 25);
        await world.start();
        world.disconnectBridge();
        await world.command(2, 'preset_mode', 'schedule');
        await world.minutes(5);
        world.connectBridge();
        await world.minutes(5);
        expect(world.framesFor(2)).toEqual([]);
    });
});

describe('override until the next schedule change', () => {
    test.each([['preset_mode', 'Until next schedule change'], ['mode', 'next_schedule']])('%s %s ends at the next block', async (command, payload) => {
        world = createWorld({
            now: '2027-01-04T06:30:00Z',
            zones: [{ id: 1, blocks: DAY, server_schedule_enabled: 1, last_schedule_transition_at: '2027-01-04T00:00:30.000Z' }]
        });
        world.setOverlay(1, 22);
        await world.start();
        await world.command(1, command, payload);
        await world.minutes(25);
        expect(world.overlays.has(1)).toBe(true);
        await world.minutes(8);
        expect(world.overlays.has(1)).toBe(false);
        expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6240': 0, '0x6440': 1, '0x6200': 20 });
    });
});

describe('valve report that crosses the resume', () => {
    const zones = [{ id: 1, blocks: DAY, server_schedule_enabled: 1, last_schedule_transition_at: '2027-01-04T09:00:30.000Z' }];

    test('the ended override does not come back', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        await world.start();
        await world.minutes(3);
        const count = world.framesFor(1).length;
        await world.valveReports(1, 25);
        expect(world.overlays.has(1)).toBe(false);
        expect(world.latest(1)).toMatchObject({ field_6240: 0, field_6280: null, field_6260: 0, field_6200: 17 });
        expect(world.framesFor(1).length).toBeGreaterThan(count);
        expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6240': 0, '0x6440': 1 });
    });

    test('a valve that comes back hours later still holding it is told at once', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        world.autoAck = false;
        await world.start();
        await world.minutes(180);
        world.autoAck = true;
        const mid = world.framesFor(1).at(-1).mid;
        await world.valveReports(1, 25);
        expect(world.overlays.has(1)).toBe(false);
        expect(world.framesFor(1).at(-1).mid).not.toBe(mid);
    });

    test('a different temperature set on the valve is a new override', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        await world.start();
        await world.minutes(3);
        await world.valveReports(1, 21, 2);
        expect(world.overlays.get(1)).toMatchObject({ setting_temp_celsius: 21, termination_type: 'MANUAL' });
    });

    test('the same temperature set on the valve later is a new override', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        await world.start();
        await world.minutes(15);
        await world.valveReports(1, 25, 2);
        expect(world.overlays.has(1)).toBe(true);
    });

    test('a room Home Assistant still owns keeps what its valve reports', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones: [{ ...zones[0], server_schedule_enabled: 0 }] });
        world.setOverlay(1, 25);
        await world.start();
        await world.command(1, 'preset_mode', 'schedule');
        await world.valveReports(1, 25, 2);
        expect(world.overlays.has(1)).toBe(true);
    });
});

describe('override and resume that cross each other', () => {
    const room = { id: 1, blocks: DAY, server_schedule_enabled: 1, last_schedule_transition_at: '2027-01-04T09:00:30.000Z' };
    const start = async (overrides = {}) => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones: [{ ...room, ...overrides }] });
        await world.start();
        await world.minutes(1);
    };

    test('a valve that missed the last override does not bring an earlier one back', async () => {
        await start();
        world.setOverlay(1, 25);
        world.autoAck = false;
        await world.command(1, 'target_temperature', '22');
        await world.command(1, 'preset_mode', 'schedule');
        await world.valveReports(1, 25, 2);
        expect(world.overlays.has(1)).toBe(false);
    });

    test('an override set on the valve is not cancelled by a resume still being repeated', async () => {
        await start();
        world.setOverlay(1, 25);
        world.autoAck = false;
        await world.command(1, 'preset_mode', 'schedule');
        await world.valveReports(1, 21, 2);
        const count = world.framesFor(1).length;
        await world.minutes(10);
        expect(world.framesFor(1)).toHaveLength(count);
        expect(world.overlays.get(1).setting_temp_celsius).toBe(21);
    });

    test('an override set while a retry is being prepared wins', async () => {
        await start();
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        let armed = true;
        world.beforeDeviceRead = async () => {
            if (!armed) return;
            armed = false;
            world.setOverlay(1, 23);
        };
        await world.minutes(5);
        expect(world.overlays.get(1).setting_temp_celsius).toBe(23);
        expect(world.framesFor(1).filter(f => f['0x6440'] === 1)).toHaveLength(1); // the one at start
    });

    test('a manual override on the valve at the temperature of the timer that just ended is kept', async () => {
        await start();
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        await world.minutes(3);
        await world.valveReports(1, 25, 2);
        expect(world.overlays.get(1)).toMatchObject({ setting_temp_celsius: 25, termination_type: 'MANUAL' });
    });

    test.each([['timer', async () => { }], ['command', () => world.command(1, 'preset_mode', 'schedule')]])(
        'a report in the middle of clearing the override by %s is not stored', async (how, clear) => {
            await start();
            world.setOverlay(1, 25, { type: 'TIMER', minutes: how === 'timer' ? 1 : 60 });
            world.afterOverlayDelete = () => { world.afterOverlayDelete = null; world.valveReports(1, 25, 3); };
            await clear();
            await world.minutes(3);
            expect(world.overlays.has(1)).toBe(false);
            expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6240': 0, '0x6440': 1 });
        });

    test('an ended override without a temperature does not come back', async () => {
        await start();
        world.setOverlay(1, null, { type: 'TIMER', minutes: 1 });
        await world.minutes(3);
        await world.valveReports(1, undefined, 3);
        expect(world.overlays.has(1)).toBe(false);
    });

    test('reports without acknowledgements do not cause a stream of new resumes', async () => {
        await start();
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        world.autoAck = false;
        await world.minutes(3);
        for (let i = 0; i < 60; i++) {
            await world.valveReports(1, 25);
            await world.minutes(1);
        }
        expect(new Set(world.framesFor(1).map(f => f.mid)).size).toBeLessThanOrEqual(22);
    });

    test('a resume with no device to send to is sent once there is one', async () => {
        await start();
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        world.noDevices = true;
        await world.minutes(5);
        world.noDevices = false;
        await world.minutes(20);
        expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6240': 0, '0x6440': 1, '0x6200': 17 });
        expect(world.framesFor(1).length).toBeGreaterThan(1);
    });

    test('a hot water override that was off, reported without a temperature, does not come back', async () => {
        await start();
        world.setOverlay(1, 5, { type: 'TIMER', minutes: 1 });
        await world.minutes(3);
        await world.valveReports(1, undefined, 3);
        expect(world.overlays.has(1)).toBe(false);
    });

    test('a late report does not stop the resume of a room Home Assistant still owns', async () => {
        await start({ server_schedule_enabled: 0 });
        world.setOverlay(1, 25);
        world.autoAck = false;
        await world.command(1, 'preset_mode', 'schedule');
        await world.valveReports(1, 25, 2);
        await world.minutes(5);
        expect(world.framesFor(1)).toHaveLength(6); // one, and the transport's five repeats
    });

    test('a second device that never answers does not make the room ignore its valve', async () => {
        await start();
        world.driver = 'BU99';
        world.setOverlay(1, 25);
        await world.command(1, 'preset_mode', 'schedule');
        await world.minutes(60);
        await world.valveReports(1, 25, 2);
        expect(world.overlays.has(1)).toBe(true);
    });

    test('a timer after "Until next schedule change" lasts its own time', async () => {
        await start({ default_overlay_duration: 1800 });
        world.setOverlay(1, 22);
        await world.command(1, 'preset_mode', 'Until next schedule change');
        await world.command(1, 'preset_mode', 'timer');
        expect(world.overlays.get(1).termination_duration_seconds).toBe(1800);
    });

    test('a room Home Assistant still owns gets no expiry on "Until next schedule change"', async () => {
        await start({ server_schedule_enabled: 0 });
        world.setOverlay(1, 22);
        await world.command(1, 'preset_mode', 'Until next schedule change');
        expect(world.overlays.get(1)).toMatchObject({ termination_expiry: null, termination_duration_seconds: null });
    });
});
