/**
 * @file test/test_server_schedule_command.test.js
 * @brief MQTT command that hands one room to the server's schedule, and takes it back.
 */

'use strict';

const mqttCommands = require('../lib/mqtt-commands');

let updates, published, block, send;

beforeEach(() => {
    updates = [];
    published = [];
    block = { startTime: '07:00', setting: { temperature: { celsius: 20 } } };
    const execute = vi.fn(async (sql, params) => {
        if (/^UPDATE zones SET server_schedule_enabled/.test(sql)) updates.push(params);
        if (/^SELECT \* FROM zones|^SELECT .* FROM zones/.test(sql)) return [[{ id: 3, home_id: 1, type: 'HEATING' }]];
        return [[]];
    });
    const db = { getPool: () => ({ execute }), getCurrentScheduleBlock: async () => block };
    const handlers = new Map();
    const client = {
        subscribe: (filter, handler) => handlers.set(filter, handler),
        publish: (topic, value) => published.push([topic, value])
    };
    mqttCommands.init(client, db, {}, {}, () => { }, null);
    send = payload => handlers.get('tado/tanoclo/h/+/+/+/set/#')('tado/tanoclo/h/1/z/3/set/server_schedule', payload);
});

const STATE = 'tado/tanoclo/h/1/z/3/server_schedule';

test.each([['ON', 1], ['OFF', 0]])('%s stores the flag and reports it', async (payload, stored) => {
    await send(payload);
    expect(updates).toEqual([[stored, 3, 1]]);
    expect(published).toContainEqual([STATE, payload]);
});

test('a room without a schedule cannot be handed over', async () => {
    block = null;
    await send('ON');
    // Stored as well as reported: the flag may already have been on.
    expect(updates).toEqual([[0, 3, 1]]);
    expect(published).toContainEqual([STATE, 'OFF']);
});

test('an unknown payload changes nothing', async () => {
    await send('');
    await send('toggle');
    expect(updates).toEqual([]);
    expect(published).toEqual([]);
});
