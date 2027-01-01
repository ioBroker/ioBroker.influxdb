const assert = require('node:assert');
const Module = require('node:module');
const os = require('node:os');

// The relog of the last value, at the start and by the timer. adapter-core is replaced, so no js-controller and no
// database is needed (same approach as testWriteErrors.js).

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
    sendTo() {}
    async getForeignStateAsync() {
        return structuredClone(this.current);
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

describe('Relog of the last value', function () {
    let createAdapter;
    let adapter;

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    afterEach(function () {
        clearTimeout(adapter._influxDPs[ID].relogTimeout);
    });

    /**
     * An adapter with one datapoint that stores changes only
     *
     * @param val its current value
     * @param settings its other settings
     */
    function create(val, settings) {
        adapter = createAdapter({});
        adapter.config = { relogLastValueOnStart: true };
        adapter.current = { val, ts: Date.now() - 1000, lc: Date.now() - 1000, ack: true, q: 0, from: 'x' };
        adapter._influxDPs[ID] = { realId: ID, changesOnly: true, changesRelogInterval: 3600, ...settings };
        adapter.written = [];
        adapter.pushHelper = async (_id, state) => {
            adapter.written.push((state || adapter._influxDPs[ID].state).val);
        };
    }

    async function relogOnStart() {
        await adapter.writeInitialValue(ID, ID);
        await adapter.processStartValues();
    }

    for (const [name, val, settings] of [
        ['0', 0, { ignoreZero: true }],
        ['null', null, { ignoreZero: true }],
        ['a value below the limit', -5, { ignoreBelowNumber: 0 }],
        ['a value above the limit', 1000, { ignoreAboveNumber: 100 }],
    ]) {
        it(`does not write ${name} if it is to be ignored (#423)`, async function () {
            create(val, settings);
            await relogOnStart();
            assert.deepStrictEqual(adapter.written, [], 'on start');
            await adapter.reLogHelper(ID);
            assert.deepStrictEqual(adapter.written, [], 'by the timer');
            // and it goes on with the next value that counts
            await adapter.pushHistory(ID, { ...adapter.current, val: 50, ts: Date.now(), lc: Date.now() });
            assert.deepStrictEqual(adapter.written, [50]);
            await adapter.reLogHelper(ID);
            assert.deepStrictEqual(adapter.written, [50, 50]);
        });
    }

    it('writes every other value', async function () {
        create(0, { ignoreBelowNumber: 0 });
        await relogOnStart();
        assert.deepStrictEqual(adapter.written, [0]);
    });

    it('does not repeat the value all the time if the interval is longer than a timer can be (#324)', async function () {
        create(5, { changesRelogInterval: 54_000_000 });
        adapter.startRelogTimer(ID);
        await new Promise(resolve => setTimeout(resolve, 50));
        assert.deepStrictEqual(adapter.written, []);
    });
});
