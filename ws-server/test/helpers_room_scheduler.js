/**
 * @file test/helpers_room_scheduler.js
 * @brief One heating zone in memory, driven by the real cron, DB helpers and CoAP commands.
 *
 * Tests read what would reach the valve (decoded z/s frames), not what is published to HA.
 */

'use strict';

const db = require('../lib/db');
const config = require('../lib/config');
const cron = require('../lib/cron');
const meshRecovery = require('../lib/mesh-recovery');
const commandApi = require('../lib/command-api');
const transport = require('../lib/coap-transport');
const wsBridge = require('../lib/ws-bridge');
const mqttCommands = require('../lib/mqtt-commands');
const zoneHandlers = require('../lib/handlers/zone-handlers');
const coapHelpers = require('../lib/handlers/coap-helpers');
const coap = require('../lib/coap');
const tlv = require('../lib/tlv');

const HOME = 1;
const MINUTE = 60 * 1000;

function decodeZoneState(frame) {
    const msg = coap.parse(wsBridge.parse(frame).coapBytes);
    if (coap.uriPath(msg) !== 'z/s') return null;
    const state = { mid: msg.mid };
    for (const { fid, rawHex } of tlv.decode(msg.payload).items) {
        const value = parseInt(rawHex, 16);
        const scale = commandApi.ZS_SCHEMA[fid]?.scale;
        state[fid] = scale ? Math.round(value * scale * 100) / 100 : value;
    }
    const query = msg.options.find(o => o.num === coap.OPT_URI_QUERY);
    state.zone = Number(query.value.toString().slice(3));
    return state;
}

/** Blocks are [start, celsius] pairs that repeat every day. */
function createWorld({ now, external = true, zones }) {
    vi.useFakeTimers({ now: new Date(now) });
    const world = { frames: [], measurements: [], overlays: new Map(), zones: new Map(), published: [], autoAck: true };
    const clients = new Map();

    for (const z of zones) {
        world.zones.set(z.id, {
            id: z.id, home_id: HOME, name: `Room ${z.id}`, type: 'HEATING', heating_type: 'RADIATOR',
            early_start_enabled: 0, open_window_active: 0, open_window_expiry: null,
            last_schedule_transition_at: null, last_early_start_at: null,
            measuring_device_serial: `VA${z.id}`, server_schedule_enabled: 0, ...z
        });
    }
    const isoNow = () => new Date().toISOString().replace('T', ' ').replace(/\.\d+Z$/, '');
    const MEASUREMENT_COLUMNS = ['home_id', 'zone_id', 'timestamp', 'field_012d', 'field_0135', 'field_40a0', 'link_state',
        'tado_mode', 'field_61e0', 'field_6160', 'field_6240', 'field_6280', 'field_6200', 'field_6260',
        'field_6020', 'field_6180', 'field_62e0', 'field_6440', 'open_window_detected'];

    async function execute(sql, params = []) {
        const q = String(sql).replace(/\s+/g, ' ').trim();
        if (/^SELECT .* FROM zones WHERE offline_schedule_enabled/.test(q)) return [[]];
        if (/^SELECT .* FROM zones WHERE id = \?/.test(q)) {
            const zone = world.zones.get(Number(params[0]));
            return [zone ? [{ ...zone }] : []];
        }
        if (/^SELECT .* FROM zones( WHERE server_schedule_enabled = 1)?$/.test(q)) {
            const rows = [...world.zones.values()].map(z => ({ ...z }));
            return [q.includes('WHERE') ? rows.filter(z => z.server_schedule_enabled === 1) : rows];
        }
        const update = q.match(/^UPDATE zones SET (\w+) ?= ?\? WHERE id ?= ?\?/);
        if (update) {
            world.zones.get(Number(params[1]))[update[1]] = params[0];
            return [{ affectedRows: 1 }];
        }
        if (/^UPDATE zones SET open_window_active = 0/.test(q)) {
            Object.assign(world.zones.get(Number(params[0])), { open_window_active: 0, open_window_expiry: null });
            return [{ affectedRows: 1 }];
        }
        if (/^SELECT .* FROM zone_overlays$/.test(q)) return [[...world.overlays.values()].map(o => ({ ...o }))];
        if (/^SELECT .* FROM zone_overlays WHERE zone_id ?= ?\?/.test(q)) {
            const row = world.overlays.get(Number(params[0]));
            return [row ? [{ ...row }] : []];
        }
        if (/^INSERT INTO zone_overlays/.test(q)) {
            const [zone_id, home_id, setting_type, setting_power, setting_temp_celsius, setting_temp_fahrenheit,
                termination_type, termination_duration_seconds, termination_expiry] = params;
            world.overlays.set(Number(zone_id), { zone_id, home_id, setting_type, setting_power, setting_temp_celsius,
                setting_temp_fahrenheit, termination_type, termination_duration_seconds, termination_expiry });
            return [{ affectedRows: 1 }];
        }
        if (/^DELETE FROM zone_overlays/.test(q)) {
            if (world.beforeOverlayDelete) world.beforeOverlayDelete();
            if (world.afterOverlayDelete) setTimeout(world.afterOverlayDelete, 0);
            const row = world.overlays.get(Number(params[0]));
            if (row && (!q.includes('termination_expiry') || row.termination_expiry === params[2])) {
                world.overlays.delete(Number(params[0]));
                return [{ affectedRows: 1 }];
            }
            return [{ affectedRows: 0 }];
        }
        if (/^SELECT field_6240, field_6280 FROM zone_measurements/.test(q)) {
            const [zone, , mode, since] = params;
            return [world.measurements.filter(m => m.zone_id === Number(zone) && Number(m.field_6240) === mode && m.timestamp >= since)
                .map(m => ({ field_6240: m.field_6240, field_6280: m.field_6280 }))];
        }
        if (/FROM zone_measurements/.test(q)) {
            const rows = world.measurements.filter(m => m.zone_id === Number(params[0]) &&
                (!q.includes('field_6240 IS NOT NULL') || m.field_6240 !== null));
            if (!rows.length) return [[]];
            const row = rows[rows.length - 1];
            // Return only the selected columns, as MariaDB does.
            const columns = q.match(/^SELECT (.*?) FROM/)[1];
            return [[columns === '*' ? { ...row } : Object.fromEntries(columns.split(',').map(c => [c.trim(), row[c.trim()]]))]];
        }
        if (/^INSERT INTO zone_measurements/.test(q)) {
            world.measurements.push(Object.fromEntries(MEASUREMENT_COLUMNS.map((c, i) => [c, params[i]])));
            return [{ affectedRows: 1 }];
        }
        if (/FROM homes WHERE id = \?/.test(q)) return [[{ id: HOME, presence: 'HOME', date_time_zone: 'Europe/London', is_proxied: 0 }]];
        if (/^SELECT .* FROM zone_timetables/.test(q)) return [[{ id: Number(params[0]), type: 'ONE_DAY' }]];
        if (/FROM schedule_blocks/.test(q)) {
            const upcoming = q.includes('start_time > ?');
            const until = upcoming ? params[1] : (q.includes('start_time <= ?') ? params[5] : null);
            let blocks = world.zones.get(params[0]).blocks.map(([start, celsius], i) => ({
                id: i, day_type: 'MONDAY_TO_SUNDAY', start_time: start, setting_type: 'HEATING',
                setting_power: 'ON', setting_temp_celsius: celsius, setting_temp_fahrenheit: null
            }));
            if (until) blocks = blocks.filter(b => upcoming ? b.start_time > until : b.start_time <= until);
            const block = q.includes('start_time ASC') ? blocks[0] : blocks[blocks.length - 1];
            return [block ? [block] : []];
        }
        if (/FROM heating_circuits/.test(q)) return [world.driver ? [{ number: 1, driver_serial_no: world.driver }] : []];
        if (/FROM devices d/.test(q)) {
            if (world.beforeDeviceRead) await world.beforeDeviceRead();
            if (world.noDevices) return [[]];
            const id = Number(params[1]);
            const driver = world.driver
                ? [{ serial_no: world.driver, home_id: HOME, zone_id: id, ipv6_address: 'fd00::99', udp_port: 5683 }] : [];
            return [[...driver, { serial_no: `VA${id}`, home_id: HOME, zone_id: id, ipv6_address: `fd00::${id}`, udp_port: 5683 }]];
        }
        return [[]];
    }

    const pool = db.getPool();
    vi.spyOn(pool, 'execute').mockImplementation(execute);
    vi.spyOn(pool, 'query').mockImplementation(async () => [[]]);
    vi.spyOn(db, 'isOffline').mockReturnValue(false);
    // These keep module-level timestamps, which the fake clock would leave in the future for other test files.
    vi.spyOn(meshRecovery, 'runProactiveKeepAlive').mockResolvedValue();
    vi.spyOn(meshRecovery, 'checkFallbackEscalation').mockResolvedValue();

    const previousExternal = config.externalScheduler;
    config.externalScheduler = external;
    transport.clearPendingRetries();
    transport.setDownlinkPacingMs(0);
    commandApi.initialize({
        clients, log: () => { }, broadcastTime: () => { },
        sendToDevice(bridgeId, frame) {
            const state = decodeZoneState(frame);
            if (!state) return;
            state.toDriver = wsBridge.ipv6ToBytes(wsBridge.parse(frame).ipv6).equals(wsBridge.ipv6ToBytes('fd00::99'));
            world.frames.push(state);
            if (world.autoAck && !state.toDriver) setTimeout(() => transport.handleAckReceived(state.mid, { deviceId: 'VA', coapMsg: { code: 0x44 } }), 100);
        }
    });

    world.connectBridge = () => clients.set('IB1', { homeId: HOME });
    world.disconnectBridge = () => clients.clear();
    world.connectBridge();
    world.minutes = n => vi.advanceTimersByTimeAsync(n * MINUTE);
    world.framesFor = zone => world.frames.filter(f => f.zone === zone);
    world.latest = zone => world.measurements.filter(m => m.zone_id === zone).at(-1);
    /** The last report of a room that follows its schedule. */
    world.setFollowing = (zone, celsius) => world.measurements.push({
        ...Object.fromEntries(MEASUREMENT_COLUMNS.map(c => [c, null])), home_id: HOME, zone_id: zone, timestamp: isoNow(),
        field_012d: 18.5, field_61e0: 1, field_6160: 1, field_6240: 0, field_6200: celsius, field_6260: 0, field_6020: 1,
        link_state: 'ONLINE', tado_mode: 'HOME'
    });
    /** What a timed or manual override leaves behind: the row, and the state HA last set. */
    world.setOverlay = (zone, celsius, { type = 'MANUAL', minutes = null } = {}) => {
        world.overlays.set(zone, {
            zone_id: zone, home_id: HOME, setting_type: 'HEATING', setting_power: 'ON', setting_temp_celsius: celsius,
            termination_type: type, termination_duration_seconds: minutes ? minutes * 60 : null,
            termination_expiry: minutes ? new Date(Date.now() + minutes * MINUTE).toISOString() : null
        });
        world.measurements.push({
            ...Object.fromEntries(MEASUREMENT_COLUMNS.map(c => [c, null])), home_id: HOME, zone_id: zone, timestamp: isoNow(),
            field_012d: 18.5, field_61e0: 1, field_6160: 1, field_6240: type === 'MANUAL' ? 2 : 3,
            field_6280: celsius, field_6200: celsius, field_6260: 1, field_6020: 1, link_state: 'ONLINE', tado_mode: 'HOME'
        });
    };
    const quietPublisher = {
        publishZoneStateTelemetry: async () => { }, publishZoneTelemetry: async () => { }
    };
    vi.spyOn(coapHelpers, 'sendCoAPAck').mockImplementation(() => { });
    zoneHandlers.init({ db, coap, tlv, config, ZS_SCHEMA: commandApi.ZS_SCHEMA, mqttPublisher: null, ipv6ToDevice: new Map() });
    /** What the valve reports by itself: 'z/s' with an override on it. */
    world.valveReports = async (zone, celsius, mode = 3) => {
        await zoneHandlers.handleZoneState({}, {}, { code: coap.CODE_PUT }, {
            fields: { '0x61e0': 1, '0x6200': 17, '0x6240': mode, '0x6260': 1, '0x6280': celsius }
        }, {}, { homeId: HOME, zoneId: zone });
        await vi.advanceTimersByTimeAsync(1000);
    };
    /** Another part of the server writes the room's state to the valve, without the resume flag. */
    world.pushTransition = zone => commandApi.pushScheduleTransition(HOME, zone);
    const subscribers = new Map();
    mqttCommands.init({ subscribe: (topic, fn) => subscribers.set(topic, fn), publish() { } },
        db, commandApi, quietPublisher, () => { }, () => { });
    /** A command from Home Assistant, through the real subscriber. */
    world.command = (zone, command, payload) =>
        subscribers.get('tado/tanoclo/h/+/+/+/set/#')(`tado/tanoclo/h/${HOME}/z/${zone}/set/${command}`, payload);
    world.start = async () => {
        cron.start({
            broadcastTime: () => { }, broadcastRfKey: () => { },
            pushZoneOverlayDelete: commandApi.pushZoneOverlayDelete,
            pushScheduleTransition: commandApi.pushScheduleTransition,
            waitForAck: commandApi.waitForAck,
            mqttPublisher: {
                publishHomeTelemetry: async () => { },
                publishOpenWindow: async () => { },
                publishLatestZoneState: async (homeId, zone) => { world.published.push({ zone, ...world.latest(zone) }); }
            }
        });
        await vi.advanceTimersByTimeAsync(0);
    };
    world.close = () => {
        cron.stop();
        transport.clearPendingRetries();
        config.externalScheduler = previousExternal;
        vi.restoreAllMocks();
        vi.clearAllTimers();
        vi.useRealTimers();
    };
    return world;
}

module.exports = { createWorld, HOME };
