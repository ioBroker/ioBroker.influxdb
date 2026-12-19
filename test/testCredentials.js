const assert = require('node:assert');
const Module = require('node:module');
const os = require('node:os');

// #631: the login (1.x) or the token (2.x/3.x) can be taken from the central credential storage of admin.
// adapter-core is replaced (same approach as testWriteErrors.js), but its real credentials module is used,
// so the test reads the credential in the format that getCredentials() really returns: { id, name, type, values }.
const RealCredentials = require('@iobroker/adapter-core/credentials');

class FakeAdapter {
    constructor(options) {
        this.options = options;
        this.config = {};
        this.namespace = 'influxdb.0';
        this.objects = {};
        this.logged = { warn: [], info: [], error: [] };
        this.log = {
            silly() {},
            debug() {},
            info: text => this.logged.info.push(text),
            warn: text => this.logged.warn.push(text),
            error: text => this.logged.error.push(text),
        };
    }
    on() {}
    setState() {}
    sendTo() {}
    decrypt(value) {
        return `decrypted(${value})`;
    }
    async getForeignObjectAsync(id) {
        return this.objects[id] || null;
    }
}

function loadAdapterFactory(withCredentials) {
    const core = { Adapter: FakeAdapter, getAbsoluteDefaultDataDir: () => os.tmpdir() };
    if (withCredentials) {
        core.Credentials = RealCredentials;
    }
    const stubs = {
        '@iobroker/adapter-core': core,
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

const LOGIN_ID = 'system.credentials.influx_login';
const KEY_ID = 'system.credentials.influx_key';

/** Credential objects as admin stores them (Settings → Credentials) */
const OBJECTS = {
    [LOGIN_ID]: {
        _id: LOGIN_ID,
        type: 'config',
        common: { name: 'Influx login' },
        native: {
            type: 'custom',
            version: 1,
            encryptedFields: ['password'],
            login: 'influxuser',
            password: 'secret',
        },
    },
    [KEY_ID]: {
        _id: KEY_ID,
        type: 'config',
        common: { name: 'Influx token' },
        native: { type: 'custom', version: 1, encryptedFields: ['key'], key: 'token' },
    },
};

describe('Central credential storage (#631)', function () {
    let createAdapter;

    before(function () {
        createAdapter = loadAdapterFactory(true);
    });

    function prepared(config) {
        const adapter = createAdapter({});
        adapter.objects = OBJECTS;
        return { adapter, config: { user: 'old', password: 'old', token: 'old', ...config } };
    }

    it('1.x takes login and password of a login credential', async function () {
        const { adapter, config } = prepared({ dbversion: '1.x', credentialId: LOGIN_ID });
        assert.strictEqual(await adapter.applyCredential(config), null);
        assert.strictEqual(config.user, 'influxuser');
        assert.strictEqual(config.password, 'decrypted(secret)');
        assert.ok(adapter.logged.info.some(text => text.includes('"Influx login"')));
    });

    it('2.x takes the key of a key credential as token', async function () {
        const { adapter, config } = prepared({ dbversion: '2.x', credentialId: KEY_ID });
        assert.strictEqual(await adapter.applyCredential(config), null);
        assert.strictEqual(config.token, 'decrypted(token)');
    });

    it('3.x takes the password of a login credential as token', async function () {
        const { adapter, config } = prepared({ dbversion: '3.x', credentialId: LOGIN_ID });
        assert.strictEqual(await adapter.applyCredential(config), null);
        assert.strictEqual(config.token, 'decrypted(secret)');
    });

    it('1.x reports a key credential without login', async function () {
        const { adapter, config } = prepared({ dbversion: '1.x', credentialId: KEY_ID });
        assert.match(await adapter.applyCredential(config), /has no login/);
        assert.strictEqual(config.user, 'old');
    });

    it('reports a deleted credential', async function () {
        const { adapter, config } = prepared({ dbversion: '2.x', credentialId: 'system.credentials.deleted' });
        assert.match(
            await adapter.applyCredential(config),
            /Cannot read the credential "system\.credentials\.deleted"/,
        );
        assert.strictEqual(config.token, 'old');
    });

    it('reports an adapter-core without credential storage', async function () {
        const adapter = loadAdapterFactory(false)({});
        const config = { dbversion: '2.x', credentialId: KEY_ID, token: 'old' };
        assert.match(await adapter.applyCredential(config), /has no central credential storage/);
        assert.strictEqual(config.token, 'old');
    });
});
