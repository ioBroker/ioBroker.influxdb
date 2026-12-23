const assert = require('node:assert');
const Module = require('node:module');
const os = require('node:os');
const path = require('node:path');

// The admin dialog hides the checkbox of Grafana when InfluxDB in docker is switched off, but the stored value stays.
// The adapter then tried to start Grafana on every start, and the user could not switch it off.
// adapter-core is replaced, so no js-controller and no database is needed (same approach as testObjectChangeOnStart.js).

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

const ID = 'system.adapter.influxdb.0';
const clone = obj => JSON.parse(JSON.stringify(obj));

describe('Grafana in docker', function () {
    let createAdapter;

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    /**
     * An instance with a fake objects database.
     *
     * @param influx if InfluxDB in docker is switched on
     * @param grafana if Grafana in docker is switched on
     * @param options what differs from the normal case
     * @param options.localLinks the links of the instance object
     * @param options.writeError if writing the instance object fails
     */
    function prepared(influx, grafana, options = {}) {
        const native = {
            dbversion: '2.x',
            dockerInflux: { enabled: influx, port: 8086 },
            dockerGrafana: { enabled: grafana, port: 3000, bind: '0.0.0.0', adminSecurityPassword: 'secret' },
        };
        const db = {
            obj: { _id: ID, type: 'instance', common: { name: 'influxdb', localLinks: options.localLinks }, native },
            writes: 0,
        };
        const adapter = createAdapter({});
        adapter.config = { changesMinDelta: 0, ...clone(native) };
        adapter._cacheFile = path.join(os.tmpdir(), `influxdb-test-${process.pid}-does-not-exist.json`);
        adapter.dockerStarts = 0;
        adapter.provisioned = 0;
        adapter.connects = 0;

        adapter.getPluginInstance = name => {
            assert.strictEqual(name, 'docker');
            return { instanceIsReady: async () => void adapter.dockerStarts++ };
        };
        adapter.prepareDockerConfigGrafana = () => void adapter.provisioned++;
        adapter.connect = async () => void adapter.connects++;
        adapter.registerUsedPorts = async () => {};
        adapter.subscribeForeignStates = () => {};
        adapter.subscribeForeignObjects = () => {};
        adapter.subscribeForeignObjectsAsync = async () => {};
        adapter.getObjectViewAsync = async () => ({ rows: [] });
        adapter.getForeignObjectAsync = async id =>
            id === ID ? clone(db.obj) : { common: { defaultHistory: 'influxdb.0' } };
        adapter.setForeignObjectAsync = async (id, obj) => {
            assert.strictEqual(id, ID);
            if (options.writeError) {
                throw new Error('no permission');
            }
            db.writes++;
            db.obj = clone(obj);
        };
        /** What js-controller does after the instance object was written: the next start gets the stored settings */
        adapter.nextStart = () => {
            const { adapter: next } = prepared(influx, grafana);
            next.config = { changesMinDelta: 0, ...clone(db.obj.native) };
            next.getForeignObjectAsync = adapter.getForeignObjectAsync;
            next.setForeignObjectAsync = adapter.setForeignObjectAsync;
            return next;
        };
        return { adapter, db };
    }

    const link = { link: 'http://%ip%:3000/', name: 'Grafana' };

    it('is switched off in the instance object when InfluxDB does not run in docker', async function () {
        const { adapter, db } = prepared(false, true, { localLinks: { grafana: link, other: { link: 'x' } } });

        await adapter.main();

        assert.strictEqual(db.writes, 1);
        // only `enabled` is changed, all other settings stay for the case that it is switched on again
        assert.deepStrictEqual(db.obj.native.dockerGrafana, {
            enabled: false,
            port: 3000,
            bind: '0.0.0.0',
            adminSecurityPassword: 'secret',
        });
        assert.deepStrictEqual(db.obj.common.localLinks, { other: { link: 'x' } });
        assert.strictEqual(adapter.dockerStarts, 0);
        assert.strictEqual(adapter.connects, 0, 'js-controller restarts the instance, nothing may be started before');
    });

    it('is switched off too when there was no link to it', async function () {
        const { adapter, db } = prepared(false, true);

        await adapter.main();

        assert.strictEqual(db.writes, 1);
        assert.strictEqual(db.obj.native.dockerGrafana.enabled, false);
    });

    it('does not restart the instance again and again', async function () {
        const { adapter, db } = prepared(false, true, { localLinks: { grafana: link } });
        await adapter.main();
        const next = adapter.nextStart();

        await next.main();

        assert.strictEqual(db.writes, 1);
        assert.strictEqual(next.dockerStarts, 0);
        assert.strictEqual(next.provisioned, 0);
        assert.strictEqual(next.connects, 1);
    });

    it('is not started when the instance object cannot be written', async function () {
        const { adapter } = prepared(false, true, { writeError: true });

        await adapter.main();

        assert.strictEqual(adapter.dockerStarts, 0);
        assert.strictEqual(adapter.provisioned, 0);
        assert.strictEqual(adapter.connects, 1);
    });

    it('is started together with InfluxDB', async function () {
        const { adapter, db } = prepared(true, true);
        await adapter.main();
        assert.strictEqual(db.writes, 1, 'the link is added');
        assert.strictEqual(db.obj.common.localLinks.grafana.link, 'http://%ip%:3000/');
        assert.strictEqual(db.obj.native.dockerGrafana.enabled, true);
        const next = adapter.nextStart();

        await next.main();

        assert.strictEqual(db.writes, 1);
        assert.strictEqual(next.dockerStarts, 1);
        assert.strictEqual(next.provisioned, 1);
    });

    it('InfluxDB in docker is started without Grafana', async function () {
        const { adapter, db } = prepared(true, false);

        await adapter.main();

        assert.strictEqual(db.writes, 0);
        assert.strictEqual(adapter.dockerStarts, 1);
        assert.strictEqual(adapter.provisioned, 0);
    });
});
