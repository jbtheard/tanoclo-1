/**
 * @file test/test_schedule_push.test.js
 * @brief A resume sent by the REST API process is followed by the main process.
 */

'use strict';

const { createWorld, HOME } = require('./helpers_room_scheduler');
const commandApi = require('../lib/command-api');
const schedulePush = require('../lib/schedule-push');
const { restoreSnapshot } = require('../lib/state-restore');
const db = require('../lib/db');

const BLOCKS = [['00:00', 17]];
const RESUME = { '0x6240': 0, '0x6440': 1, '0x6200': 17 };
const savedSend = process.send;
let world;

function createRoom(flag) {
    world = createWorld({
        now: '2027-01-04T10:00:00Z',
        zones: [{ id: 1, blocks: BLOCKS, server_schedule_enabled: flag, last_schedule_transition_at: '2027-01-04T00:00:30.000Z' }]
    });
    world.setFollowing(1, 17);
}

afterEach(() => {
    delete process.env.IS_CHILD_PROCESS;
    process.send = savedSend;
    if (world) world.close();
    world = null;
});

test('the API process hands its resume to the main process', async () => {
    createRoom(1);
    const sent = [];
    process.env.IS_CHILD_PROCESS = 'true';
    process.send = message => sent.push(message);
    await commandApi.pushZoneOverlayDelete(HOME, 1);
    expect(sent).toEqual([{ type: 'SCHEDULE_PUSH', action: 'resume', homeId: HOME, zoneId: 1 }]);
    expect(world.framesFor(1)).toEqual([]);
});

test('the main process sends it until the valve confirms it', async () => {
    createRoom(1);
    await world.start();
    await world.minutes(5);
    const count = world.framesFor(1).length;
    world.disconnectBridge();
    await schedulePush.fromApi({ action: 'resume', homeId: HOME, zoneId: 1 });
    await world.minutes(10);
    expect(world.framesFor(1)).toHaveLength(count);
    world.connectBridge();
    await world.minutes(10);
    expect(world.framesFor(1)).toHaveLength(count + 1);
    expect(world.framesFor(1).at(-1)).toMatchObject(RESUME);
});

test('the main process leaves a room of Home Assistant alone', async () => {
    createRoom(0);
    await world.start();
    await schedulePush.fromApi({ action: 'resume', homeId: HOME, zoneId: 1 });
    await world.minutes(5);
    expect(world.framesFor(1)).toEqual([]);
});

test('the API process still sends the resume of a room Home Assistant owns', async () => {
    createRoom(0);
    process.env.IS_CHILD_PROCESS = 'true';
    process.send = () => { };
    await commandApi.pushZoneOverlayDelete(HOME, 1);
    expect(world.framesFor(1)).toHaveLength(1);
});

test('an override set through the API stops the resume the main process is repeating', async () => {
    createRoom(1);
    await world.start();
    await world.minutes(5);
    world.autoAck = false;
    await schedulePush.fromApi({ action: 'resume', homeId: HOME, zoneId: 1 });
    world.setOverlay(1, 23);
    await schedulePush.fromApi({ action: 'override', homeId: HOME, zoneId: 1 });
    const count = world.framesFor(1).length;
    await world.minutes(20);
    expect(world.framesFor(1)).toHaveLength(count);
});

test('the API process reports an override it sends', async () => {
    createRoom(1);
    const sent = [];
    process.env.IS_CHILD_PROCESS = 'true';
    process.send = message => sent.push(message.action);
    await commandApi.pushZoneOverlay(HOME, 1, { power: 'ON', temperature: { celsius: 22 } }, { type: 'MANUAL' });
    expect(sent).toEqual(['override']);
});

test('clearing an override through the API stops the override the API process is still repeating', async () => {
    createRoom(1);
    process.env.IS_CHILD_PROCESS = 'true';
    process.send = () => { };
    world.autoAck = false;
    await commandApi.pushZoneOverlay(HOME, 1, { power: 'ON', temperature: { celsius: 23 } }, { type: 'MANUAL' });
    expect(world.framesFor(1)).toHaveLength(1);
    await commandApi.pushZoneOverlayDelete(HOME, 1);
    await world.minutes(5);
    expect(world.framesFor(1)).toHaveLength(1);
});

test('restoring a snapshot in which the room followed its schedule ends the override', async () => {
    createRoom(1);
    await world.start();
    await world.minutes(1);
    world.setOverlay(1, 25);
    vi.spyOn(db, 'getSnapshotById').mockResolvedValue({
        home_id: HOME, snapshot_json: JSON.stringify({ zones: { 1: { state: { fields: { '0x6240': 0 } } } } })
    });
    const count = world.framesFor(1).length;
    process.env.IS_CHILD_PROCESS = 'true';
    process.send = message => {
        delete process.env.IS_CHILD_PROCESS;
        schedulePush.fromApi(message);
    };
    const restored = restoreSnapshot(HOME, 7);
    await world.minutes(2);
    expect((await restored).errors ?? []).toEqual([]);
    expect(world.overlays.has(1)).toBe(false);
    expect(world.framesFor(1).length).toBeGreaterThan(count);
    expect(world.framesFor(1).at(-1)).toMatchObject({ '0x6240': 0, '0x6440': 1 });
});
