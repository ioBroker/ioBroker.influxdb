const assert = require('node:assert');
const Module = require('node:module');
const os = require('node:os');

// #609: with subscription to '*' the alias target state (without own configuration) was logged too,
// because its id is the key of the datapoint created for the alias. adapter-core is replaced, so no
// js-controller and no database is needed (same approach as testWriteErrors.js).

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

const SOURCE = 'ihome.0.Devices.PowerMeter.powerLog';
const TARGET = 'ihome.0.Devices.PowerMeter.powerAll';

describe('Alias with subscription to all states (#609)', function () {
    let createAdapter;

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    function prepared() {
        const adapter = createAdapter({});
        adapter.config = {};
        adapter.pushed = [];
        adapter.subscribed = [];
        adapter.unsubscribed = [];
        adapter.pushHistory = async (id, state) => adapter.pushed.push({ id, val: state.val });
        adapter.writeInitialValue = async () => {};
        adapter.subscribeForeignStates = id => adapter.subscribed.push(id);
        adapter.unsubscribeForeignStates = id => adapter.unsubscribed.push(id);
        adapter.options.objectChange(SOURCE, {
            type: 'state',
            common: { type: 'number', custom: { 'influxdb.0': { enabled: true, aliasId: TARGET } } },
        });
        return adapter;
    }

    it('only the source state is written into the series of the alias', function () {
        const adapter = prepared();
        // as with more than 20 datapoints
        adapter._subscribeAll = true;

        adapter.options.stateChange(TARGET, { val: 1711, ack: true, ts: Date.now() });
        assert.deepStrictEqual(adapter.pushed, [], 'the alias target must not log itself');

        adapter.options.stateChange(SOURCE, { val: 1824, ack: false, ts: Date.now() });
        assert.deepStrictEqual(adapter.pushed, [{ id: TARGET, val: 1824 }]);
    });

    it('disabling unsubscribes the source state, not the alias id', function () {
        const adapter = prepared();
        assert.deepStrictEqual(adapter.subscribed, [SOURCE]);

        adapter.options.objectChange(SOURCE, { type: 'state', common: { type: 'number', custom: null } });
        assert.strictEqual(adapter._influxDPs[TARGET], undefined);
        assert.deepStrictEqual(adapter.unsubscribed, [SOURCE]);
    });
});
