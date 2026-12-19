const assert = require('node:assert');
const Module = require('node:module');
const os = require('node:os');

// InfluxDB 2.x with "usetags": q, ack and from are tags, so every combination of them is a series (table) of its
// own. The aggregated getHistory query windowed and aggregated every series separately and returned several
// values for one interval, e.g. two medians 4.7 and 6.65 instead of 5. The query must merge the series first.
// adapter-core is replaced, so no js-controller and no database is needed (same approach as testWriteErrors.js).

class FakeAdapter {
    constructor(options) {
        this.options = options;
        this.config = {};
        this.namespace = 'influxdb.0';
        this.log = { silly() {}, debug() {}, info() {}, warn() {}, error() {} };
    }
    on() {}
    setState() {}
    sendTo() {}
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

const END = 1797671032229;
const START = END - 27687;

describe('getHistory of InfluxDB 2.x aggregates over all series of a datapoint', function () {
    let createAdapter;

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    /** Runs getHistoryV2 and returns the main Flux query it sent to the database */
    async function historyQuery(usetags, aggregate) {
        const adapter = createAdapter({});
        adapter.config = { usetags, dbname: 'iobroker', dbversion: '2.x', retention: 0 };
        adapter.storeBufferedSeries = async () => 0;
        let sent;
        adapter._client = {
            // the check for boolean values: a number measurement answers with a type conflict
            query: async () => {
                throw new Error('runtime error @4:4-4:157: filter: type conflict: bool != float');
            },
            queries: async queries => {
                sent = queries;
                return queries.map(() => []);
            },
            getHostsAvailable: () => true,
        };
        const answered = new Promise(resolve => {
            adapter.sendTo = (from, command, message) => resolve(message);
        });
        await adapter.getHistoryV2({
            from: 'system.adapter.test.0',
            command: 'getHistory',
            callback: {},
            message: {
                id: 'influxdb.0.testValue',
                options: { start: START, end: END, count: 1, aggregate, percentile: 50, removeBorderValues: true },
            },
        });
        const answer = await answered;
        assert.ok(!answer.error, `unexpected error: ${answer.error}`);
        assert.ok(sent?.length, 'no query was sent');
        return sent[sent.length - 1];
    }

    for (const aggregate of ['percentile', 'average', 'max', 'count', 'integral']) {
        it(`with tags the series are merged before the windows (${aggregate})`, async function () {
            const query = await historyQuery(true, aggregate);
            const group = query.indexOf('|> group(columns: ["_measurement", "_field"])');
            const window = query.indexOf('|> window(every:');
            assert.ok(group > 0, `no group() in ${query}`);
            assert.ok(window > group, `group() must come before window(): ${query}`);
        });
    }

    it('with fields the query is unchanged: pivot gives one table already', async function () {
        const query = await historyQuery(false, 'percentile');
        assert.ok(query.includes('|> pivot('), query);
        assert.ok(!query.includes('|> group('), query);
    });
});
