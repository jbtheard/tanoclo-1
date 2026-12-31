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

    test('a silent valve is not retried for ever', async () => {
        world = createWorld({ now: '2027-01-04T10:00:00Z', zones });
        world.setOverlay(1, 25, { type: 'TIMER', minutes: 1 });
        world.autoAck = false;
        await world.start();
        await world.minutes(90);
        const count = world.framesFor(1).length;
        await world.minutes(60);
        expect(world.framesFor(1)).toHaveLength(count);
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
