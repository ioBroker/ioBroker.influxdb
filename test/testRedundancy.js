const assert = require('node:assert');
const fs = require('node:fs');
const Module = require('node:module');
const os = require('node:os');
const path = require('node:path');

// In a redundant pair of js-controller the instance runs on both hosts. With a database on every host both write all the
// time. With a common one only the master does, and the other host adds what the master had only in its memory.
// adapter-core and the database are replaced, so neither js-controller nor InfluxDB is needed.

const ID = 'javascript.0.test';
const SECOND = 1_000;
const MINUTE = 60_000;

/** A change of a state. Without `lc` the value is a new one */
const change = (ts, val, lc = ts) => ({ val, ts, lc, ack: true, q: 0, from: 'system.adapter.javascript.0' });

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
    sendTo(...args) {
        this.sent?.push(args);
    }
    subscribeForeignStates() {}
    unsubscribeForeignStates() {}
    async subscribeForeignObjectsAsync() {}
    async getForeignObjectAsync() {
        return { common: { defaultHistory: 'influxdb.0' }, native: {} };
    }
    async getObjectViewAsync() {
        const rows = Object.entries(this.custom).map(([id, custom]) => ({
            id,
            value: { 'influxdb.0': { enabled: true, ...custom } },
        }));
        return { rows };
    }
    async getForeignStateAsync(id) {
        return structuredClone(this.states[id]);
    }
}

/** Points per time, like in InfluxDB: a second one at the same time replaces the first one */
let database;
let isAvailable;
/** Called while the retention is set: the instance is connected already, but has not finished the start */
let whileConnecting;

class FakeDatabase {
    async query(query) {
        return query === 'SHOW MEASUREMENTS' ? Object.keys(database).map(name => ({ name })) : [];
    }
    getHostsAvailable() {
        return 1;
    }
    async getDatabaseNames() {
        if (!isAvailable) {
            throw new Error('connect ECONNREFUSED');
        }
        return ['iobroker'];
    }
    async applyRetentionPolicyToDB() {
        await whileConnecting?.();
    }
    async ping() {
        return [{ online: true }];
    }
    async writeSeries(series) {
        for (const [id, points] of Object.entries(series)) {
            points.forEach(point => this.writePoints(id, [point]));
        }
    }
    async writePoints(id, points) {
        for (const { time, value } of points) {
            (database[id] ||= new Map()).set(time, value);
        }
    }
    async writePoint(id, point) {
        await this.writePoints(id, [point]);
    }
}

let dataDir;

function loadAdapterFactory() {
    const stubs = {
        '@iobroker/adapter-core': { Adapter: FakeAdapter, getAbsoluteDefaultDataDir: () => dataDir },
        '@iobroker/plugin-docker': { DockerManagerOfOwnContainers: class {} },
        './lib/DatabaseInfluxDB1x': { default: FakeDatabase, __esModule: true },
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

const wait = () => new Promise(resolve => setTimeout(resolve, 20));

describe('Test redundancy', function () {
    let createAdapter;
    let adapter;
    let now;

    before(function () {
        dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'influxdb-pair-'));
        createAdapter = loadAdapterFactory();
    });

    after(() => fs.rmSync(dataDir, { recursive: true, force: true }));

    beforeEach(function () {
        now = Date.now();
        database = {};
        isAvailable = true;
        whileConnecting = null;
        adapter = null;
        fs.readdirSync(dataDir).forEach(file => fs.rmSync(path.join(dataDir, file)));
    });

    afterEach(async () => {
        await stop();
    });

    async function stop() {
        const current = adapter;
        adapter = null;
        await new Promise(resolve => (current ? current.options.unload(resolve) : resolve()));
    }

    /**
     * Start the instance on a host of a pair
     *
     * @param remembered what js-controller has remembered, if it was the slave
     * @param options what is different
     * @param options.settings settings of the datapoint
     * @param options.config settings of the instance
     * @param options.role role of the host
     * @param options.state the current state
     * @param options.hostSpecific settings that are different on both hosts
     */
    async function start(remembered, { settings = {}, config = {}, role = 'slave', state, hostSpecific = [] } = {}) {
        adapter = createAdapter({});
        adapter.config = {
            changesMinDelta: 0,
            dbversion: '1.x',
            host: '192.168.1.5',
            port: 8086,
            protocol: 'http',
            dbname: 'iobroker',
            seriesBufferMax: 200,
            ...config,
        };
        adapter.updateGrafanaSettings = async () => false;
        adapter.registerUsedPorts = async () => {};
        adapter.custom = { [ID]: settings };
        adapter.states = { [ID]: state ?? remembered?.states.at(-1) ?? change(now - 30 * MINUTE, 100) };
        adapter.steps = [];
        adapter.changes = [];
        const step = name => () => void adapter.steps.push(name);
        if (role) {
            adapter.redundancy = {
                role,
                sharedAddress: role === 'single' ? null : '192.168.1.10',
                receiveCommands: step('receiveCommands'),
                rememberChanges: async () => step('rememberChanges')(),
                whenActive: async () => {
                    step('whenActive')();
                    adapter.redundancy.role = 'master';
                },
                startContainers: async () => step('startContainers')(),
                isHostSpecific: setting => hostSpecific.includes(setting),
                syncRecords: store => (adapter.store ||= store),
                changeRecords: item => adapter.changes.push(item),
                takeChanges: () => (remembered ? { [ID]: structuredClone(remembered) } : {}),
            };
        }
        await adapter.options.ready();
        await wait();
        assert.deepStrictEqual(
            adapter.logs.filter(line => line.startsWith('error') && !line.includes('ECONNREFUSED')),
            [],
        );
    }

    const read = () => [...(database[ID] ?? [])].sort(([a], [b]) => a - b);
    const pairs = states => states.map(({ ts, val }) => [ts, val]);
    const list = (count, step = SECOND) =>
        Array.from({ length: count }, (_, i) => change(now - (count - i) * step, i + 1));

    it('the slave writes at once if every host has its own database', async function () {
        await start(null, { config: { host: 'localhost', seriesBufferMax: 0 } });
        assert.deepStrictEqual(adapter.steps, ['receiveCommands']);
        const states = list(3);
        states.forEach(state => adapter.options.stateChange(ID, structuredClone(state)));
        await wait();
        assert.deepStrictEqual(read(), pairs(states));
    });

    it('the slave waits if there is only one', async function () {
        for (const config of [{}, { host: '192.168.1.10' }]) {
            await start(null, { config });
            assert.deepStrictEqual(adapter.steps, ['rememberChanges', 'whenActive']);
            assert.ok(!adapter.store);
            await stop();
        }
    });

    it('knows that every host has its own database', async function () {
        await start(null, { hostSpecific: ['host'] });
        assert.deepStrictEqual(adapter.steps, ['receiveCommands']);
        assert.ok(adapter.store);
        await stop();
        // the login alone does not say anything about the database
        await start(null, { hostSpecific: ['user', 'password'] });
        assert.deepStrictEqual(adapter.steps, ['rememberChanges', 'whenActive']);
        await stop();
        await start(null, { role: 'master', config: { host: 'localhost' } });
        assert.ok(adapter.store);
        await stop();
        // the container has to run on the slave too
        await start(null, { config: { host: 'localhost', dockerInflux: { enabled: true } } }).catch(() => undefined);
        assert.deepStrictEqual(adapter.steps, ['receiveCommands', 'startContainers']);
    });

    it('tells the other host what a message changes', async function () {
        await start(null, { role: 'master', config: { host: 'localhost', seriesBufferMax: 0 } });
        const answers = [];
        adapter.sent = answers;
        const message = { id: ID, state: { ts: now, val: 5, ack: true } };
        await adapter.options.message({ command: 'storeState', message, from: 'script', callback: 1 });
        await adapter.options.message({ command: 'getEnabledDPs', message: {}, from: 'script', callback: 1 });
        assert.deepStrictEqual(adapter.changes, [{ command: 'storeState', message }]);
        assert.strictEqual(answers.length, 2);
        // what the other host was told is not sent back, and nobody waits for an answer
        await adapter.store.applyChange({ command: 'storeState', message: { ...message, id: 'other.0.x' } });
        assert.strictEqual(adapter.changes.length, 1);
        assert.strictEqual(answers.length, 2);
        assert.deepStrictEqual([...database['other.0.x']], [[now, 5]]);
    });

    it('knows until when everything is stored', async function () {
        await start(null, { config: { host: 'localhost' } });
        assert.ok(adapter.store.getStoredUntil() >= now);
        [3, 1, 2].forEach(i => adapter.options.stateChange(ID, change(now - i * SECOND, i)));
        await wait();
        assert.strictEqual(adapter.store.getStoredUntil(), now - 3 * SECOND - 1);
        assert.ok(adapter.store.getCompleteFrom() <= Date.now());
    });

    it('knows that the database is new, although the first value is written while the instance connects', async function () {
        const config = { host: 'localhost', seriesBufferMax: 0 };
        whileConnecting = async () => {
            adapter.options.stateChange(ID, change(now, 1));
            await wait();
            assert.deepStrictEqual(read(), [[now, 1]]);
        };
        await start(null, { config });
        await wait();
        assert.strictEqual(adapter.store.isNew(), true);
        await stop();
        // and the next time it is not new any more
        whileConnecting = null;
        await start(null, { config });
        assert.strictEqual(adapter.store.isNew(), false);
    });

    it('does not start if it was stopped while it waited on the slave', async function () {
        const waiting = start(null);
        adapter.redundancy.whenActive = async () => {
            await stopped;
            adapter.redundancy.role = 'master';
        };
        const current = adapter;
        const stopped = stop();
        await stopped;
        adapter = current;
        await waiting;
        adapter = null;
        assert.ok(!current._client, 'not connected');
    });

    it('refuses a value without a time like without a pair', async function () {
        await start(null, { role: 'master', config: { host: 'localhost', seriesBufferMax: 0 } });
        adapter.sent = [];
        const message = { id: ID, state: { val: 5, ack: true } };
        await adapter.options.message({ command: 'storeState', message, from: 'script', callback: 1 });
        assert.ok(adapter.sent[0][2].error, JSON.stringify(adapter.sent));
        assert.strictEqual(message.state.ts, undefined);
        assert.deepStrictEqual(read(), []);
    });

    it('a host without a pair works as before', async function () {
        for (const role of [null, 'single']) {
            await start(null, { role, config: { host: 'localhost', seriesBufferMax: 0 } });
            assert.ok(!adapter.steps.includes('receiveCommands'));
            assert.strictEqual(path.basename(adapter._cacheFile), 'influxdata.json');
            await stop();
        }
    });

    it('adds the values that were only in the buffer of the former master', async function () {
        const states = list(100);
        // written by the former master before it failed
        database[ID] = new Map(pairs(states.slice(0, 60)));
        await start({ since: now - 20 * MINUTE, states });
        assert.deepStrictEqual(read(), pairs(states), 'written without waiting for the next time');
        assert.ok(adapter.logs.some(line => line.includes('Continued 1 datapoints')));
        // and it goes on
        adapter.options.stateChange(ID, change(now + 1, 101));
        await stop();
        assert.strictEqual(JSON.parse(fs.readFileSync(path.join(dataDir, 'influxdata.json'))).seriesBufferCounter, 1);
    });

    it('does not write everything again without a buffer', async function () {
        const states = list(19 * 60);
        await start({ since: now - 20 * MINUTE, states }, { config: { seriesBufferMax: 0 } });
        const written = read();
        assert.ok(written.length >= 59 && written.length <= 61, String(written.length));
        assert.deepStrictEqual(written, pairs(states.slice(-written.length)));
    });

    it('writes everything it knows into a database that only runs on the master', async function () {
        const states = list(19 * 60);
        await start({ since: now - 20 * MINUTE, states }, { config: { seriesBufferMax: 0, host: '192.168.1.10' } });
        assert.deepStrictEqual(read(), pairs(states));
    });

    it('keeps the values while the database is not available', async function () {
        isAvailable = false;
        const states = list(10);
        await start({ since: now - 20 * MINUTE, states }, { config: { reconnectInterval: 30 } });
        assert.deepStrictEqual(read(), []);
        isAvailable = true;
        await new Promise(resolve => setTimeout(resolve, 100));
        assert.deepStrictEqual(read(), pairs(states));
    });

    it('knows the last value if only changes are stored', async function () {
        const settings = { changesOnly: true, disableSkippedValueLogging: true };
        const since = now - 5 * MINUTE;
        const before = change(since - 10, 1);
        const states = [
            change(now - 4 * SECOND, 1, before.ts),
            change(now - 3 * SECOND, 2),
            change(now - 2 * SECOND, 2, now - 3 * SECOND),
        ];
        await start({ since, states, before }, { settings });
        assert.deepStrictEqual(read(), [[now - 3 * SECOND, 2]]);
    });

    it('applies the debounce and the block time to the time between the changes', async function () {
        const at = seconds => now - 100 * SECOND + seconds * SECOND;
        const states = [change(at(0), 1), change(at(2), 2), change(at(30), 3), change(at(31), 4), change(at(60), 5)];
        await start({ since: now - 20 * MINUTE, states }, { settings: { debounceTime: 5_000 } });
        await stop();
        // the last one is not known to be stable yet
        assert.deepStrictEqual(read(), [
            [at(2), 2],
            [at(31), 4],
        ]);
        database = {};
        await start({ since: now - 20 * MINUTE, states }, { settings: { blockTime: 10_000 } });
        assert.deepStrictEqual(
            read().map(([, val]) => val),
            [1, 2, 3, 4, 5],
            'a blocked value is stored when the time is over',
        );
    });

    describe('with aggregation', function () {
        const settings = { aggregateInterval: 10, aggregateMethod: 'avg', aggregateGrace: 0 };
        const grid = ts => Math.floor(ts / 10_000) * 10_000;

        it('calculates the last intervals once more, as a whole', async function () {
            const end = grid(now) - 10_000;
            // 10 in the first half of each interval, 20 in the second one
            const states = [];
            for (let ts = end - 5 * MINUTE; ts < end; ts += 5_000) {
                states.push(change(ts, ts % 10_000 ? 20 : 10));
            }
            // what the former master has written must not be replaced by something else
            const old = end - 2 * MINUTE;
            database[ID] = new Map([[old, 15]]);
            await start({ since: now - 20 * MINUTE, states }, { settings, config: { seriesBufferMax: 0 } });
            const written = read().filter(([ts]) => ts < end);
            assert.ok(written.length >= 5 && written.length < 10, String(written.length));
            assert.deepStrictEqual(
                written.map(([, val]) => val),
                written.map(() => 15),
            );
        });

        it('knows the value of a state that does not change', async function () {
            const before = change(now - 60 * MINUTE, 7);
            await start(
                { since: now - 20 * MINUTE, states: [], before },
                { settings: { ...settings, aggregateMaxHold: 0 }, config: { seriesBufferMax: 0 }, state: before },
            );
            await new Promise(resolve => setTimeout(resolve, 300));
            const written = read();
            assert.ok(written.length >= 6, String(written.length));
            assert.ok(written.every(([ts, val]) => ts >= now - 80 * SECOND && val === 7));
        });

        it('knows when the first interval of its own is over', async function () {
            await start(null, { settings, config: { host: 'localhost', seriesBufferMax: 0 } });
            assert.ok(adapter.store.getCompleteFrom() > grid(Date.now()) + 10_000);
            assert.ok(adapter.store.getCompleteFrom() < Date.now() + 20_000);
            const begin = grid(Date.now());
            adapter.options.stateChange(ID, change(Date.now(), 1));
            await wait();
            assert.ok(Math.abs(adapter.store.getStoredUntil() - begin + 1) <= 10_000);
        });

        it('does not write an interval it only knows a part of', async function () {
            const since = grid(now) - 4 * 10_000 - 3_000;
            const states = [change(since + 1_000, 1), change(since + 4_000, 2)];
            await start({ since, states }, { settings, config: { seriesBufferMax: 0 } });
            await new Promise(resolve => setTimeout(resolve, 300));
            const written = read();
            assert.strictEqual(written[0][0], grid(since) + 10_000);
        });
    });

    it('has a buffer file of its own if every host has its own database', async function () {
        const common = path.join(dataDir, 'influxdata.json');
        const own = path.join(dataDir, 'influxdata_own.json');
        const buffer = val => JSON.stringify({ seriesBuffer: { [ID]: [{ value: val, time: now - val }] } });
        // copied from the master
        fs.writeFileSync(common, buffer(1));
        const config = { host: 'localhost' };
        await start(null, { config });
        assert.strictEqual(adapter._seriesBufferCounter, 0);
        adapter.options.stateChange(ID, change(now, 3));
        await stop();
        assert.ok(fs.existsSync(own));
        assert.strictEqual(fs.readFileSync(common, 'utf8'), buffer(1));

        // the master itself continues with the one of the time before
        fs.rmSync(own);
        await start(null, { config, role: 'master' });
        assert.strictEqual(adapter._seriesBufferCounter, 1);
        assert.ok(!fs.existsSync(common));
        await stop();
        // and without the pair it is the usual one again
        assert.ok(fs.existsSync(own));
        await start(null, { config, role: 'single' });
        assert.strictEqual(adapter._seriesBufferCounter, 1);
        assert.ok(!fs.existsSync(own));
    });
});
