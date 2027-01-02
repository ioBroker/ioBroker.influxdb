const assert = require('node:assert');
const Module = require('node:module');
const os = require('node:os');

// getHistory with a fake client: adapter-core is replaced, so no js-controller and no database is needed.
// - `id: '*'` (all states, as in the sql adapter) and a missing ID read the measurement "undefined" and answered an
//   empty result: InfluxDB keeps one measurement per state, so they are refused with an error now.
// - An aggregate without `start` computed the step as (end - undefined) / count = NaN, and the query failed with
//   "Invalid time value": like sql and history, the newest `count` values are read now.

const ID = 'javascript.0.test';

class FakeAdapter {
    constructor(options) {
        this.options = options;
        this.config = {};
        this.namespace = 'influxdb.0';
        this.log = { silly() {}, debug() {}, info() {}, warn() {}, error() {} };
    }
    on() {}
    setState() {}
    sendTo(_from, _command, message) {
        this.answers.push(message);
    }
}

function loadAdapterFactory() {
    const stubs = {
        '@iobroker/adapter-core': { Adapter: FakeAdapter, getAbsoluteDefaultDataDir: () => os.tmpdir() },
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

describe('getHistory: ID and start', function () {
    let createAdapter;

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    /** An adapter connected to a client that records every query and finds no values */
    function connected(dbversion) {
        const adapter = createAdapter({});
        adapter.answers = [];
        adapter.queries = [];
        adapter.config = { dbversion, organization: 'org', dbname: 'iobroker', round: 0 };
        adapter._connected = true;
        adapter._client = {
            getHostsAvailable: () => 1,
            query: async query => {
                adapter.queries.push(query);
                return [];
            },
            queries: async queries => {
                adapter.queries.push(...queries);
                return queries.map(() => []);
            },
        };
        return adapter;
    }

    /** getHistory answers after a timer (the buffer is stored first): wait for exactly one answer */
    async function getHistory(adapter, message) {
        await adapter.processMessage({
            command: 'getHistory',
            message,
            from: 'system.adapter.javascript.0',
            callback: {},
        });
        for (let i = 0; i < 100 && !adapter.answers.length; i++) {
            await new Promise(resolve => setTimeout(resolve, 10));
        }
        assert.strictEqual(adapter.answers.length, 1, `exactly one answer: ${JSON.stringify(adapter.answers)}`);
        return adapter.answers[0];
    }

    for (const dbversion of ['1.x', '2.x', '3.x']) {
        describe(`InfluxDB ${dbversion}`, function () {
            for (const [name, id] of [
                ['"*"', '*'],
                ['no ID', undefined],
                ['an empty ID', ''],
            ]) {
                it(`refuses ${name} with an error and queries nothing`, async function () {
                    const adapter = connected(dbversion);
                    const answer = await getHistory(adapter, { id, options: { sessionId: 7 } });
                    assert.ok(answer.error && typeof answer.error === 'string', JSON.stringify(answer));
                    assert.deepStrictEqual(answer.result, []);
                    assert.strictEqual(answer.sessionId, 7);
                    assert.deepStrictEqual(adapter.queries, []);
                });
            }

            for (const aggregate of ['average', 'max', 'total', 'percentile', 'integral']) {
                it(`answers ${aggregate} without start and reads the newest count values`, async function () {
                    const adapter = connected(dbversion);
                    const answer = await getHistory(adapter, { id: ID, options: { aggregate, count: 10 } });
                    assert.strictEqual(answer.error, undefined, JSON.stringify(answer));
                    assert.deepStrictEqual(answer.result, []);
                    assert.ok(adapter.queries.length, 'queried');
                    for (const query of adapter.queries) {
                        assert.ok(!/NaN|Invalid/.test(query), query);
                    }
                    const main = adapter.queries.find(q => q.includes('ORDER BY') || q.includes('sort('));
                    if (dbversion === '2.x') {
                        assert.ok(main.includes('sort(columns:["_time"], desc: true)'), main);
                        assert.ok(main.includes('limit(n: 10)'), main);
                        assert.ok(!main.includes('window('), main);
                    } else {
                        assert.ok(main.startsWith(`SELECT * from "${ID}"`), main);
                        assert.ok(main.includes('ORDER BY time DESC'), main);
                        assert.ok(!main.includes('GROUP BY'), main);
                        if (aggregate !== 'integral') {
                            assert.ok(main.includes('LIMIT 10'), main);
                        }
                    }
                });
            }

            it('still lets InfluxDB aggregate with a start', async function () {
                const adapter = connected(dbversion);
                const end = Date.UTC(2026, 10, 19, 12);
                const answer = await getHistory(adapter, {
                    id: ID,
                    options: { aggregate: 'average', start: end - 3_600_000, end, count: 60 },
                });
                assert.strictEqual(answer.error, undefined, JSON.stringify(answer));
                const main = adapter.queries.find(q => q.includes('ORDER BY') || q.includes('sort('));
                if (dbversion === '2.x') {
                    // the bool check finds no number in the fake client, so the values are read raw in the range
                    assert.ok(main.includes(`start: ${new Date(end - 3_600_000 - 60_000).toISOString()}`), main);
                } else {
                    assert.ok(main.includes(`SELECT mean(value) as val from "${ID}"`), main);
                    assert.ok(main.includes('GROUP BY time(60000ms)'), main);
                }
            });

            it('refuses a start or end that is no date, and takes a time stamp as text', async function () {
                let adapter = connected(dbversion);
                let answer = await getHistory(adapter, { id: ID, options: { aggregate: 'average', start: 'garbage' } });
                assert.ok(/Start date "garbage" is not a valid date/.test(answer.error), JSON.stringify(answer));
                assert.deepStrictEqual(adapter.queries, []);

                adapter = connected(dbversion);
                answer = await getHistory(adapter, { id: ID, options: { aggregate: 'average', end: 'garbage' } });
                assert.ok(/End date "garbage" is not a valid date/.test(answer.error), JSON.stringify(answer));
                assert.deepStrictEqual(adapter.queries, []);

                adapter = connected(dbversion);
                const end = Date.UTC(2026, 10, 19, 12);
                answer = await getHistory(adapter, {
                    id: ID,
                    options: { aggregate: 'onchange', start: String(end - 3_600_000), end: String(end) },
                });
                assert.strictEqual(answer.error, undefined, JSON.stringify(answer));
                const main = adapter.queries.find(q => q.includes('ORDER BY') || q.includes('sort('));
                assert.ok(main.includes(new Date(end - 3_600_000).toISOString()), main);
            });

            it('uses the limit if there is no count for none and onchange (#391)', async function () {
                const end = Date.UTC(2026, 10, 19, 12);
                for (const aggregate of ['none', 'onchange']) {
                    for (const [options, expected] of [
                        [{ limit: 3000 }, 3000],
                        [{}, 2000],
                        [{ limit: 3000, count: 20 }, 20],
                    ]) {
                        const adapter = connected(dbversion);
                        // without a start the newest values are read, and there the number is in the query
                        await getHistory(adapter, { id: ID, options: { aggregate, end, ...options } });
                        const main = adapter.queries.find(q => q.includes('ORDER BY') || q.includes('sort('));
                        assert.ok(
                            main.includes(dbversion === '2.x' ? `limit(n: ${expected})` : ` LIMIT ${expected}`),
                            main,
                        );
                    }
                }
            });

            it('answers ack and q with their types if they are stored as tags (#340)', async function () {
                const ts = Date.UTC(2026, 10, 19, 11);
                const adapter = connected(dbversion);
                adapter.config.usetags = true;
                const rows = [
                    { ack: 'false', q: '0' },
                    { ack: 'true', q: '64' },
                    { ack: false, q: 1 },
                ].map((row, i) => ({ ...row, val: i, value: i, _value: i, time: new Date(ts + i * 1000), from: 'x' }));
                const isMain = q => q.includes('ORDER BY') || q.includes('sort(');
                adapter._client.query = async q => (isMain(q) ? rows : []);
                adapter._client.queries = async queries => queries.map(q => (isMain(q) ? rows : []));
                const answer = await getHistory(adapter, {
                    id: ID,
                    options: { aggregate: 'none', ack: true, q: true, start: ts - 1000, end: ts + 60_000 },
                });
                assert.deepStrictEqual(
                    answer.result.filter(({ val }) => val !== null).map(({ val, ack, q }) => [val, ack, q]),
                    [
                        [0, false, 0],
                        [1, true, 64],
                        [2, false, 1],
                    ],
                    JSON.stringify(answer),
                );
            });

            it('rounds with the setting of the state, else with the setting of the instance', async function () {
                const ts = Date.UTC(2026, 10, 19, 11);
                const rows = [{ val: 1.23456, value: 1.23456, _value: 1.23456, time: new Date(ts), ack: true, q: 0 }];
                const isMain = q => q.includes('ORDER BY') || q.includes('sort(');
                const options = { aggregate: 'none', start: ts - 1000, end: ts + 60_000 };
                async function read(custom, requestRound) {
                    const adapter = connected(dbversion);
                    adapter.config.round = 10000; // 4 digits, as main() normalizes it
                    adapter._client.query = async q => (isMain(q) ? rows : []);
                    adapter._client.queries = async queries => queries.map(q => (isMain(q) ? rows : []));
                    adapter.subscribeForeignStates = () => {};
                    adapter.writeInitialValue = async () => {};
                    if (custom) {
                        adapter.onObjectChange(ID, {
                            common: { type: 'number', custom: { 'influxdb.0': { enabled: true, ...custom } } },
                        });
                    }
                    const answer = await getHistory(adapter, {
                        id: ID,
                        options: requestRound === undefined ? options : { ...options, round: requestRound },
                    });
                    assert.strictEqual(answer.error, undefined, JSON.stringify(answer));
                    return answer.result.filter(({ val }) => val !== null).map(({ val }) => val);
                }
                assert.deepStrictEqual(await read(undefined), [1.2346]);
                assert.deepStrictEqual(await read({ round: 2 }), [1.23]);
                assert.deepStrictEqual(await read({ round: '' }), [1.2346]);
                assert.deepStrictEqual(await read({ round: 2, aliasId: 'alias.0.test' }), [1.23]);
                assert.deepStrictEqual(await read({ round: 2 }, 1), [1.2]);
            });

            it('rounds a locally calculated total only once, after the aggregation', async function () {
                const ts = Date.UTC(2026, 10, 19, 11);
                const rows = [0, 1000].map(offset => ({
                    val: 0.14,
                    value: 0.14,
                    _value: 0.14,
                    time: new Date(ts + offset),
                    ack: true,
                    q: 0,
                }));
                const isMain = q => q.includes('ORDER BY') || q.includes('sort(');
                const adapter = connected(dbversion);
                adapter._client.query = async q => (isMain(q) ? rows : []);
                adapter._client.queries = async queries => queries.map(q => (isMain(q) ? rows : []));
                adapter.subscribeForeignStates = () => {};
                adapter.writeInitialValue = async () => {};
                adapter.onObjectChange(ID, {
                    common: { type: 'number', custom: { 'influxdb.0': { enabled: true, round: 1 } } },
                });
                const answer = await getHistory(adapter, {
                    id: ID,
                    options: { aggregate: 'total', intervalBorders: [ts - 1000, ts + 60_000] },
                });
                assert.strictEqual(answer.error, undefined, JSON.stringify(answer));
                const values = answer.result.filter(({ val }) => val !== null).map(({ val }) => val);
                assert.ok(values.length, JSON.stringify(answer));
                assert.ok(
                    values.every(val => val === 0.3),
                    JSON.stringify(answer),
                );
            });

            it('does not enable logging for an ID that is not enabled (#603)', async function () {
                const adapter = connected(dbversion);
                const pushed = [];
                adapter.pushHelper = async (id, state) => pushed.push({ id, state });
                const answer = await getHistory(adapter, {
                    id: ID,
                    options: { aggregate: 'onchange', enableDebugLogs: true },
                });
                assert.strictEqual(answer.error, undefined, JSON.stringify(answer));
                assert.ok(!Object.prototype.hasOwnProperty.call(adapter._influxDPs, ID), 'no entry in _influxDPs');

                await adapter.pushHistory(ID, { val: 1, ts: Date.now(), lc: Date.now(), ack: true, from: 'test' });
                await new Promise(resolve => setTimeout(resolve, 50));
                assert.deepStrictEqual(pushed, []);
            });
        });
    }

    it('takes the debounce time of the instance if the state has none', function () {
        for (const [debounceTime, expected] of [
            [undefined, 500],
            ['', 500],
            [0, 0],
            ['0', 0],
            [200, 200],
        ]) {
            const adapter = connected('1.x');
            adapter.config.debounceTime = 500;
            adapter.subscribeForeignStates = () => {};
            adapter.writeInitialValue = async () => {};
            adapter.onObjectChange(ID, {
                common: { type: 'number', custom: { 'influxdb.0': { enabled: true, debounceTime } } },
            });
            assert.strictEqual(adapter._influxDPs[ID].debounceTime, expected, String(debounceTime));
        }
    });
});
