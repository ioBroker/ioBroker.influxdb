const assert = require('node:assert');
const DatabaseInfluxDB2x = require('../build/lib/DatabaseInfluxDB2x').default;

const log = { debug() {}, info() {}, warn() {}, error() {}, silly() {} };

/**
 * A 2.x driver whose bucket API is a stub, so no server is needed
 *
 * @param refuse answers the error for a request, or nothing if the server takes it
 */
function createDriver(refuse) {
    const driver = new DatabaseInfluxDB2x(
        { log, host: '127.0.0.1', port: 8086, protocol: 'http', database: 'iobroker', requestTimeout: 1000 },
        { path: '', token: 'token', organization: 'org', validateSSL: false },
    );
    const rules = [];
    driver.bucketIds = { iobroker: 'id0' };
    driver.getRetentionPolicyForDB = async () => ({ name: 'iobroker', time: 0 });
    driver.bucketsApi = {
        patchBucketsID: async ({ bucketID, body }) => {
            assert.strictEqual(bucketID, 'id0');
            const [rule] = body.retentionRules;
            rules.push(rule);
            const error = refuse(rule);
            if (error) {
                throw error;
            }
        },
    };
    return { driver, rules };
}

describe('Test retention of InfluxDB 2.x (#313)', function () {
    const YEAR = 365 * 24 * 3600;

    it('sets the retention and the duration of the shard groups', async function () {
        const { driver, rules } = createDriver(() => null);
        await driver.applyRetentionPolicyToDB('iobroker', YEAR);
        assert.strictEqual(rules.length, 1);
        assert.strictEqual(rules[0].everySeconds, YEAR);
        assert.ok(rules[0].shardGroupDurationSeconds > 0);
    });

    it('sets only the retention if the server does not support the other one (InfluxDB Cloud)', async function () {
        const { driver, rules } = createDriver(({ shardGroupDurationSeconds }) =>
            shardGroupDurationSeconds === undefined
                ? null
                : Object.assign(new Error('specifying shard-group duration is not supported'), { statusCode: 422 }),
        );
        await driver.applyRetentionPolicyToDB('iobroker', YEAR);
        assert.deepStrictEqual(rules.at(-1), { type: 'expire', everySeconds: YEAR });
        assert.strictEqual(rules.length, 2);
    });

    it('reports every other error and does not try it again', async function () {
        const { driver, rules } = createDriver(() => new Error('insufficient permissions'));
        await assert.rejects(driver.applyRetentionPolicyToDB('iobroker', YEAR), /insufficient permissions/);
        assert.strictEqual(rules.length, 1);
    });
});
