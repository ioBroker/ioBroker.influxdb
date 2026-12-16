const assert = require('node:assert');
const Module = require('node:module');
const os = require('node:os');

// Needs build/: like testErrors.js, it reads the modules of its own and not build/main.js
const { healthFindings, typeConflictText, BUFFER_GRACE } = require('../build/lib/health');
const { isAuthError } = require('../build/lib/errors');

// The write path of the adapter with a fake client, as in testWriteErrors.js: no js-controller, no database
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

const httpError = (statusCode, message) => Object.assign(new Error(message), { name: 'HttpError', statusCode });

const MINUTE = 60_000;
const NOW = Date.UTC(2026, 11, 16, 12, 0, 0);
const ok = { dbversion: '2.x', dbname: 'iobroker', login: null, retentionError: null, buffer: null, typeConflicts: [] };

/** Every text in every language, without a placeholder left */
function assertTexts(findings) {
    for (const finding of findings) {
        for (const texts of [finding.title, finding.message]) {
            assert.strictEqual(Object.keys(texts).length, 11);
            assert.ok(
                Object.values(texts).every(text => text && !/\{\w+\}/.test(text)),
                JSON.stringify(texts),
            );
        }
    }
}

describe('Findings for the system health of admin', () => {
    it('reports nothing while all is well', () => {
        assert.deepStrictEqual(healthFindings(ok, NOW), []);
    });

    it('reports a token or a password that cannot be read or is rejected, as an error of the settings', () => {
        const [unreadable] = healthFindings({ ...ok, login: { problem: 'unreadable' } }, NOW);
        assert.strictEqual(unreadable.check, 'tokenInvalid');
        assert.strictEqual(unreadable.severity, 'error');
        assert.strictEqual(unreadable.lens, 'config');
        assert.strictEqual(unreadable.link, undefined);
        assert.ok(unreadable.message.en.startsWith('The stored token cannot be read'), unreadable.message.en);

        const [password] = healthFindings({ ...ok, dbversion: '1.x', login: { problem: 'unreadable' } }, NOW);
        assert.ok(password.message.en.startsWith('The stored password cannot be read'), password.message.en);

        const login = { problem: 'rejected', error: 'HttpError: unauthorized access (statusCode: 401)' };
        const [token] = healthFindings({ ...ok, dbversion: '3.x', login }, NOW);
        assert.strictEqual(
            token.message.en,
            'InfluxDB rejects the token: HttpError: unauthorized access (statusCode: 401). Check the token and its permissions in the instance settings.',
        );
        const [user] = healthFindings({ ...ok, dbversion: '1.x', login }, NOW);
        assert.ok(user.message.en.startsWith('InfluxDB rejects the user or the password'), user.message.en);
        assertTexts([unreadable, password, token, user]);
    });

    it('reports the buffer only after writing failed for a while', () => {
        const buffer = { count: 2500, since: NOW - 2 * MINUTE, error: 'connect ECONNREFUSED 127.0.0.1:8086' };
        // a short outage or a slow moment of InfluxDB is normal
        assert.deepStrictEqual(healthFindings({ ...ok, buffer }, NOW), []);
        const [finding] = healthFindings({ ...ok, buffer }, buffer.since + BUFFER_GRACE);
        assert.strictEqual(finding.check, 'bufferedValues');
        assert.strictEqual(finding.severity, 'warning');
        assert.strictEqual(finding.lens, 'running');
        const since = new Date(buffer.since).toLocaleString('en', { dateStyle: 'short', timeStyle: 'short' });
        assert.strictEqual(
            finding.message.en,
            `Since ${since}, the values cannot be written to InfluxDB, 2,500 values wait in the buffer: connect ECONNREFUSED 127.0.0.1:8086`,
        );
        assertTexts([finding]);
        // an empty buffer waits for nothing
        assert.deepStrictEqual(healthFindings({ ...ok, buffer: { ...buffer, count: 0 } }, NOW + BUFFER_GRACE), []);
    });

    it('reports a retention that could not be set', () => {
        const [finding] = healthFindings({ ...ok, retentionError: 'HttpError: forbidden (statusCode: 403)' }, NOW);
        assert.strictEqual(finding.check, 'retentionNotApplied');
        assert.strictEqual(finding.lens, 'config');
        assert.ok(finding.message.en.includes('for iobroker: HttpError: forbidden'), finding.message.en);
        assertTexts([finding]);
    });

    it('reports every datapoint with a type conflict, the newest first, at most 20 findings', () => {
        const typeConflicts = [];
        for (let i = 0; i < 25; i++) {
            typeConflicts.push({
                id: `mqtt.0.dp${i}`,
                error: 'is type string, already exists as type float',
                ts: NOW - (25 - i) * MINUTE,
            });
        }
        const findings = healthFindings({ ...ok, login: { problem: 'unreadable' }, typeConflicts }, NOW);
        assert.strictEqual(findings.length, 20);
        assert.strictEqual(findings[0].check, 'tokenInvalid');
        assert.strictEqual(findings[1].check, 'typeConflicts');
        assert.strictEqual(findings[1].subject, 'mqtt.0.dp24');
        assert.strictEqual(findings[1].link, '#tab-objects/select/mqtt.0.dp24');
        assert.ok(findings[1].message.en.includes('already exists as type float'));
        assertTexts(findings);
    });

    it('takes the types out of the error of InfluxDB', () => {
        assert.strictEqual(
            typeConflictText(
                'HttpError: partial write: field type conflict: input field "value" on measurement "mqtt.0.dp" is type string, already exists as type float dropped=1 (statusCode: 422)',
            ),
            'is type string, already exists as type float',
        );
        assert.strictEqual(typeConflictText('something else'), 'something else');
    });

    it('knows a rejected login of each driver', () => {
        // 2.x client and 3.x
        assert.ok(isAuthError(Object.assign(new Error('unauthorized access'), { statusCode: 401 })));
        // 1.x driver
        assert.ok(
            isAuthError(Object.assign(new Error('A 401 Unauthorized error occurred'), { res: { statusCode: 401 } })),
        );
        assert.ok(!isAuthError(Object.assign(new Error('forbidden'), { statusCode: 403 })));
        assert.ok(!isAuthError(Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' })));
        assert.ok(!isAuthError(null));
    });
});

describe('What the adapter tells the system health of admin', function () {
    const ID = 'javascript.0.power';
    const T = Date.UTC(2026, 9, 28, 19, 39, 0);
    let createAdapter;
    const adapters = [];

    before(function () {
        createAdapter = loadAdapterFactory();
    });

    afterEach(function () {
        // the backoff timer must not keep mocha alive
        for (const adapter of adapters.splice(0)) {
            clearTimeout(adapter._writeBackoffTimer);
            adapter._writeBackoffTimer = null;
        }
    });

    /** An adapter without buffer, connected to a client whose writes fail as long as `client.failWith` is set */
    function connected() {
        const adapter = createAdapter({});
        adapters.push(adapter);
        adapter.config = {
            dbversion: '2.x',
            dbname: 'iobroker',
            seriesBufferMax: 0,
            seriesBufferFlushInterval: 600,
            reconnectInterval: 10000,
        };
        adapter._connected = true;
        // logged with a fixed storage type: the adapter cannot convert the value itself
        adapter._influxDPs[ID] = { storageType: 'Number', realId: ID };
        const client = { failWith: null, getHostsAvailable: () => 1 };
        client.writePoint = async () => {
            if (client.failWith) {
                throw client.failWith();
            }
        };
        adapter._client = client;
        adapter.reconnect = () => {};
        return { adapter, client };
    }

    const push = (adapter, i) =>
        adapter.pushValueIntoDB(ID, { val: 230 + i, ts: T + i * 1000, ack: true, q: 0 }, false);

    it('reports a type conflict until a value of the datapoint is written', async function () {
        const { adapter, client } = connected();
        client.failWith = () =>
            httpError(
                422,
                `partial write: field type conflict: input field "value" on measurement "${ID}" is type float, already exists as type string dropped=1`,
            );
        await push(adapter, 0);
        assert.deepStrictEqual(
            adapter.healthInput().typeConflicts.map(c => [c.id, c.error]),
            [[ID, 'is type float, already exists as type string']],
        );

        client.failWith = null;
        await push(adapter, 1);
        assert.deepStrictEqual(adapter.healthInput().typeConflicts, []);
    });

    it('reports the buffer while InfluxDB does not take the values, and forgets it after a write', async function () {
        const { adapter, client } = connected();
        client.failWith = () => httpError(500, 'unexpected error writing points to database: timeout');
        await push(adapter, 0);
        const { buffer } = adapter.healthInput();
        assert.strictEqual(buffer.count, 1);
        assert.ok(buffer.since > 0 && buffer.since <= Date.now());
        assert.ok(buffer.error.includes('timeout'), buffer.error);

        client.failWith = null;
        adapter._writeBackoffUntil = 0;
        await adapter.storeBufferedSeries();
        assert.strictEqual(adapter.healthInput().buffer, null);
    });

    it('reports a token that InfluxDB rejects while running, until a write works', async function () {
        const { adapter, client } = connected();
        client.failWith = () => httpError(401, 'unauthorized access');
        await push(adapter, 0);
        assert.strictEqual(adapter.healthInput().login.problem, 'rejected');
        const [finding] = healthFindings(adapter.healthInput());
        assert.strictEqual(finding.check, 'tokenInvalid');

        client.failWith = null;
        await push(adapter, 1);
        assert.strictEqual(adapter.healthInput().login, null);
    });

    it('answers getHealth with the findings', function () {
        const { adapter } = connected();
        adapter._retentionError = 'HttpError: forbidden';
        const answers = [];
        adapter.sendTo = (from, command, message, callback) => answers.push({ from, command, message, callback });
        return adapter
            .processMessage({
                command: 'getHealth',
                from: 'system.adapter.admin.0',
                message: { lang: 'de' },
                callback: 1,
            })
            .then(() => {
                assert.strictEqual(answers.length, 1);
                assert.strictEqual(answers[0].command, 'getHealth');
                assert.deepStrictEqual(
                    answers[0].message.map(f => f.check),
                    ['retentionNotApplied'],
                );
            });
    });
});
