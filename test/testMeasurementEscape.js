const assert = require('node:assert');
const http = require('node:http');
const { InfluxDB } = require('influx');
const DatabaseInfluxDB1x = require('../build/lib/DatabaseInfluxDB1x').default;

/**
 * Write points with the real `influx` package to a local HTTP server and return the line protocol it received
 *
 * @param points the points to write
 */
async function lineProtocolOf(points) {
    let body = '';
    const server = http.createServer((req, res) => {
        req.on('data', chunk => (body += chunk));
        req.on('end', () => {
            res.statusCode = 204;
            res.end();
        });
    });
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    try {
        const db = new InfluxDB({ host: '127.0.0.1', port: server.address().port, database: 'test' });
        await db.writePoints(points);
    } finally {
        server.close();
    }
    return body;
}

describe('InfluxDB 1.x line protocol', () => {
    it('escapes spaces and commas in the measurement name exactly once', async () => {
        const point = DatabaseInfluxDB1x.toPoint('PV Erzeugungsleistung, SMA', {
            value: 1,
            time: 1,
            from: 'x',
            q: 0,
            ack: true,
        });
        const body = await lineProtocolOf([point]);
        assert.ok(body.startsWith('PV\\ Erzeugungsleistung\\,\\ SMA '), `unexpected line: ${body}`);
        assert.ok(!body.includes('\\\\'), `measurement is escaped twice: ${body}`);
    });
});
