const assert = require('node:assert');
const fs = require('node:fs');
const Module = require('node:module');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');

// In a redundant pair of js-controller with a database on each host the instances give each other what one is missing.
// Two instances with their own databases of a real InfluxDB, js-controller is replaced. The settings of the database come
// from the same variables as in the other tests, the port from INFLUXDB_PORT. Skipped if there is no InfluxDB.

const MINUTE = 60_000;
const isVersion2 = !!process.env.INFLUXDB2;
const DATABASE = {
    dbversion: isVersion2 ? '2.x' : '1.x',
    host: (!isVersion2 && process.env.INFLUX_DB1_HOST) || 'localhost',
    port: parseInt(process.env.INFLUXDB_PORT, 10) || 8086,
    protocol: 'http',
    organization: process.env.INFLUXDB2_ORG || 'test-org',
    token: process.env.INFLUXDB2_TOKEN || 'test-token',
};
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

class FakeAdapter {
    constructor(options) {
        this.options = options;
        this.config = {};
        this.namespace = 'influxdb.0';
        this.instance = 0;
        this.logs = [];
        const push = level => message => this.logs.push(`${level}: ${message}`);
        this.log = { silly() {}, debug() {}, info: push('info'), warn: push('warn'), error: push('error') };
    }
    on() {}
    setState() {}
    sendTo(_from, _command, message, callback) {
        callback?.(message);
    }
    subscribeForeignStates() {}
    unsubscribeForeignStates() {}
    async subscribeForeignObjectsAsync() {}
    async getForeignObjectAsync() {
        return { common: { defaultHistory: 'influxdb.0' }, native: {} };
    }
    async getObjectViewAsync() {
        return { rows: this.ids.map(id => ({ id, value: { 'influxdb.0': { enabled: true, ...this.custom } } })) };
    }
    async getForeignStateAsync() {
        return null;
    }
}

let dataDir;

function loadAdapterFactory() {
    const stubs = {
        '@iobroker/adapter-core': { Adapter: FakeAdapter, getAbsoluteDefaultDataDir: () => dataDir },
        '@iobroker/plugin-docker': { DockerManagerOfOwnContainers: class {} },
    };
    const mainPath = require.resolve('../build/main.js');
    const originalLoad = Module._load;
    delete require.cache[mainPath];
    Module._load = function (request, ...rest) {
        return Object.prototype.hasOwnProperty.call(stubs, request)
            ? stubs[request]
            : originalLoad.call(this, request, ...rest);
    };
    try {
        return require(mainPath);
    } finally {
        Module._load = originalLoad;
        delete require.cache[mainPath];
    }
}

const isReachable = () =>
    new Promise(resolve => {
        const socket = net.connect(DATABASE.port, DATABASE.host);
        socket.setTimeout(2_000, () => socket.destroy(new Error('timeout')));
        socket.on('error', () => resolve(false));
        socket.on('connect', () => {
            socket.destroy();
            resolve(true);
        });
    });

for (const usetags of [false, true]) {
    describe(`Test redundancy: a database on each host, ${usetags ? 'tags' : 'fields'}`, function () {
        this.timeout(60_000);
        let createAdapter;
        let started;
        let databases;
        let now;
        let counter = 0;
        let ids;

        before(async function () {
            if (!(await isReachable())) {
                return this.skip();
            }
            dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'influxdb-sync-'));
            createAdapter = loadAdapterFactory();
        });

        after(() => dataDir && fs.rmSync(dataDir, { recursive: true, force: true }));

        beforeEach(function () {
            now = Date.now();
            started = [];
            databases = {};
            const suffix = `${now}_${counter++}`;
            ids = [`test.0.number${suffix}`, `test.0.text${suffix}`, `test.0.flag${suffix}`];
            databases.a = `iob_sync_a_${suffix}`;
            databases.b = `iob_sync_b_${suffix}`;
        });

        afterEach(async () => {
            for (const adapter of started) {
                // two of them can have the same one
                await adapter._client?.dropDatabase(adapter.config.dbname).catch(() => {});
                await stop(adapter);
            }
        });

        const stop = adapter => new Promise(resolve => adapter.options.unload(resolve));

        /**
         * Start the instance on one of the hosts
         *
         * @param host name of the host
         * @param config settings of the instance
         */
        async function start(host, config = {}) {
            const adapter = createAdapter({});
            started.push(adapter);
            adapter.config = {
                changesMinDelta: 0,
                dbname: databases[host],
                seriesBufferMax: 0,
                usetags,
                ...DATABASE,
                ...config,
            };
            adapter.updateGrafanaSettings = async () => false;
            adapter.registerUsedPorts = async () => {};
            adapter.ids = ids;
            adapter.custom = {};
            adapter.redundancy = {
                role: host === 'a' ? 'master' : 'slave',
                receiveCommands: () => {},
                whenActive: async () => {},
                takeChanges: () => ({}),
                isHostSpecific: setting => setting === 'dbname',
                syncRecords: store => (adapter.store ||= store),
                changeRecords: () => {},
            };
            await adapter.options.ready();
            for (let i = 0; i < 100 && !adapter.logs.some(line => line.includes('Connected!')); i++) {
                await delay(50);
            }
            assert.ok(adapter.store, adapter.logs.join('\n'));
            return adapter;
        }

        const json = value => JSON.parse(JSON.stringify(value));

        /** Do what js-controller does with everything one host is missing */
        async function sync(from, to, { start: first = 0, end = Date.now(), limit = 3 } = {}) {
            let parts = 0;
            for (const series of json(await from.store.getSeries())) {
                for (let next = first; ;) {
                    const values = json(await from.store.read(series.id, next, end, limit));
                    parts++;
                    if (values.length) {
                        await to.store.write(series, values);
                    }
                    if (values.length < limit) {
                        break;
                    }
                    next = values.at(-1).ts > next ? values.at(-1).ts : next + 1;
                }
            }
            return parts;
        }

        const read = async (adapter, id) =>
            (await adapter.readRawEntries(id, { sort: 'asc', limit: 5_000, offset: 0, noTotal: true })).entries;
        const noErrors = (...adapters) =>
            assert.deepStrictEqual(
                adapters.flatMap(({ logs }) => logs.filter(line => /^(error|warn)/.test(line))),
                [],
            );
        const change = (ts, val, more = {}) => ({
            val,
            ts,
            lc: ts,
            ack: true,
            q: 0,
            from: 'system.adapter.javascript.0',
            ...more,
        });

        it('gives the other host everything, also what is in the buffer', async function () {
            const a = await start('a', { seriesBufferMax: 6 });
            const b = await start('b');
            assert.ok(b.store.isNew());
            const states = [1, 2.5, 3, 4, 5, 6, 7, 8].map((val, i) => change(now - MINUTE + i * 1_000, val));
            states[2].ack = false;
            states[3].q = 0x42;
            states[4].from = 'system.adapter.admin.0';
            states[5].from = 'system.adapter.it\'s "strange", \\ and = more';
            for (const state of states) {
                a.options.stateChange(ids[0], state);
            }
            a.options.stateChange(ids[1], change(now - 5_000, 'text with "quotes", \\ and = more'));
            a.options.stateChange(ids[2], change(now - 4_000, true));
            a.options.stateChange(ids[2], change(now - 3_000, false));
            await delay(300);
            assert.ok(a._seriesBufferCounter > 0, 'something is in the buffer');
            await sync(a, b);
            for (const id of ids) {
                const values = await read(b, id);
                assert.deepStrictEqual(values, await read(a, id));
                assert.ok(values.length);
            }
            assert.deepStrictEqual(
                (await read(b, ids[0])).map(({ ts, val, ack, q, from }) => ({ ts, val, ack, q, from })),
                states.map(({ ts, val, ack, q, from }) => ({ ts, val, ack, q, from })),
            );
            // once more changes nothing
            await sync(a, b);
            assert.strictEqual((await read(b, ids[0])).length, states.length);
            noErrors(a, b);
            assert.ok(!(await start('b')).store.isNew());
        });

        it('fills the time a host was off', async function () {
            const a = await start('a');
            const b = await start('b');
            const at = seconds => now - MINUTE + seconds * 1_000;
            for (const second of [1, 2, 3, 4, 5, 6]) {
                a.options.stateChange(ids[0], change(at(second), second));
                if (second < 3 || second > 4) {
                    b.options.stateChange(ids[0], change(at(second), second));
                }
            }
            // that what is different outside of this time stays as it is
            b.options.stateChange(ids[0], change(at(1.5), 1.5));
            await delay(300);
            await sync(a, b, { start: at(2.5), end: at(4.5) });
            assert.deepStrictEqual(
                (await read(b, ids[0])).map(({ val }) => val),
                [1, 1.5, 2, 3, 4, 5, 6],
            );
            noErrors(a, b);
        });

        it('finds old values, and reads many in parts', async function () {
            const a = await start('a');
            const b = await start('b');
            const day = 24 * 60 * MINUTE;
            const states = [change(now - 3_000 * day, 1), change(now - 400 * day, 2), change(now - 399 * day, 3)];
            for (let i = 0; i < 2_500; i++) {
                states.push(change(now - 10 * day + i * 1_000, i));
            }
            await a.store.write({ id: ids[0] }, states);
            const begin = Date.now();
            const parts = await sync(a, b, { limit: 1_000 });
            assert.ok(parts <= 4, `${parts} parts`);
            assert.ok(Date.now() - begin < 10_000, `${Date.now() - begin} ms`);
            assert.deepStrictEqual(
                (await read(b, ids[0])).map(({ ts, val }) => [ts, val]),
                states.map(({ ts, val }) => [ts, val]),
            );
            noErrors(a, b);
        });

        it('changes both databases with messages', async function () {
            const a = await start('a');
            const b = await start('b');
            const states = [1, 2, 3].map(val => change(now - MINUTE + val * 1_000, val));
            for (const adapter of [a, b]) {
                await adapter.store.write({ id: ids[0] }, states);
                await adapter.store.write({ id: ids[1] }, [change(now - MINUTE, 'x')]);
            }
            await b.store.applyChange({ command: 'delete', message: [{ id: ids[0], state: { ts: states[1].ts } }] });
            await b.store.applyChange({
                command: 'update',
                message: { id: ids[0], state: { ts: states[2].ts, val: 33, ack: true } },
            });
            await b.store.applyChange({ command: 'dropMeasurements', message: [ids[1]] });
            await delay(300);
            assert.deepStrictEqual(
                (await read(b, ids[0])).map(({ val }) => val),
                [1, 33],
            );
            assert.deepStrictEqual(await read(b, ids[1]), []);
            assert.strictEqual((await read(a, ids[0])).length, 3);
            noErrors(a, b);
        });
    });
}
