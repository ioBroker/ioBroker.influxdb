const assert = require('node:assert');
const Module = require('node:module');
const os = require('node:os');
const path = require('node:path');

// A datapoint that was enabled while the instance started (e.g. by enableHistory between reading the custom
// settings and subscribing to the objects) was not logged until the next restart: it was missing in the view, and
// its object change was not delivered, because the instance subscribed to the objects only afterwards.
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

const nextTick = () => new Promise(resolve => setImmediate(resolve));

function stateObject(custom) {
    return { type: 'state', common: { type: 'number', role: 'state', custom: custom ? { 'influxdb.0': custom } : {} } };
}

describe('Object changes while the instance starts', function () {
    let createAdapter;

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    /**
     * An instance with a fake objects database. Like the real one, it delivers a changed object only when the
     * instance subscribed to the objects before, and it delivers it asynchronously.
     *
     * @param objects the objects in the database
     * @param duringViewRead called after the view was read, before main() gets the result
     */
    function prepared(objects, duringViewRead) {
        const adapter = createAdapter({});
        adapter.config = { changesMinDelta: 0, dbversion: '1.x' };
        adapter._cacheFile = path.join(os.tmpdir(), `influxdb-test-${process.pid}-does-not-exist.json`);
        adapter.subscribedStates = [];
        let objectsSubscribed = false;

        adapter.writeObject = (id, obj) => {
            objects[id] = obj;
            if (objectsSubscribed) {
                setImmediate(() => adapter.options.objectChange(id, obj));
            }
        };

        adapter.updateGrafanaSettings = async () => false;
        adapter.registerUsedPorts = async () => {};
        adapter.connect = async () => {};
        adapter.writeInitialValue = async () => {};
        adapter.getForeignObjectAsync = async id =>
            id === 'system.config' ? { common: { defaultHistory: 'influxdb.0' } } : objects[id];
        adapter.subscribeForeignStates = id => adapter.subscribedStates.push(id);
        adapter.unsubscribeForeignStates = id =>
            (adapter.subscribedStates = adapter.subscribedStates.filter(s => s !== id));
        adapter.subscribeForeignObjects = () => {
            objectsSubscribed = true;
        };
        adapter.subscribeForeignObjectsAsync = async () => {
            objectsSubscribed = true;
        };
        adapter.getObjectViewAsync = async (design, search) => {
            assert.strictEqual(`${design}/${search}`, 'system/custom');
            const rows = Object.entries(objects)
                .filter(([, obj]) => obj.common?.custom && Object.keys(obj.common.custom).length)
                .map(([id, obj]) => ({ id, value: JSON.parse(JSON.stringify(obj.common.custom)) }));
            duringViewRead?.(adapter);
            await nextTick();
            return { rows };
        };
        return adapter;
    }

    it('a datapoint enabled while the custom settings are read is logged', async function () {
        const objects = { 'test.0.a': stateObject({ enabled: true }), 'test.0.b': stateObject(null) };
        const adapter = prepared(objects, a => a.writeObject('test.0.b', stateObject({ enabled: true })));

        await adapter.main();
        await nextTick();

        assert.deepStrictEqual(Object.keys(adapter._influxDPs).sort(), ['test.0.a', 'test.0.b']);
        assert.deepStrictEqual(adapter.subscribedStates.sort(), ['test.0.a', 'test.0.b']);
    });

    it('a change during the start is not overwritten by the older settings of the view', async function () {
        const objects = { 'test.0.a': stateObject({ enabled: true }) };
        const adapter = prepared(objects, a => a.writeObject('test.0.a', stateObject({ enabled: false })));

        await adapter.main();
        await nextTick();

        assert.deepStrictEqual(Object.keys(adapter._influxDPs), [], 'logging must be disabled');
        assert.deepStrictEqual(adapter.subscribedStates, []);
    });

    it('changes after the start are applied at once', async function () {
        const objects = { 'test.0.a': stateObject({ enabled: true }) };
        const adapter = prepared(objects);

        await adapter.main();
        adapter.options.objectChange('test.0.c', stateObject({ enabled: true }));

        assert.deepStrictEqual(Object.keys(adapter._influxDPs).sort(), ['test.0.a', 'test.0.c']);
    });
});
