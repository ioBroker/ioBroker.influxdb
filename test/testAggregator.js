const assert = require('node:assert');
// runs with mocha (repository) and with `node --test` (no dev dependencies needed)
const { describe, it } = typeof globalThis.describe === 'function' ? globalThis : require('node:test');
const { Aggregator } = require(process.env.AGGREGATOR_MODULE || '../build/lib/aggregator');

function make(options) {
    return new Aggregator({
        interval: 10000,
        method: 'avg',
        writeInterval: 0,
        maxHold: 0,
        integralDivisor: 3600,
        grace: 2000,
        ...options,
    });
}

const T0 = Date.UTC(2026, 11, 15, 10, 0, 0); // a grid-aligned start

function close(a, b, eps = 1e-9) {
    assert.ok(Math.abs(a - b) <= eps * Math.max(1, Math.abs(b)), `${a} != ${b}`);
}

describe('Write-side aggregation (Aggregator)', function () {
    it('writes one point per interval at its start (even grid)', function () {
        const agg = make({});
        const out = [];
        for (let t = T0 + 123; t < T0 + 35000; t += 777) {
            out.push(...agg.add(t, 5));
        }
        assert.deepStrictEqual(
            out.map(p => p.ts),
            [T0, T0 + 10000, T0 + 20000],
        );
        for (const p of out) {
            assert.strictEqual(p.ts % 10000, 0);
            assert.strictEqual(p.final, true);
        }
    });

    it('averages time weighted, not per update', function () {
        const agg = make({});
        agg.add(T0, 100);
        agg.add(T0 + 8000, 0);
        // many updates in the last 2 s must not change the weight
        for (let t = T0 + 8001; t < T0 + 10000; t += 10) {
            agg.add(t, 0);
        }
        const [p] = agg.add(T0 + 10000, 0);
        close(p.val, 80);
        assert.strictEqual(p.coverage, 10000);
    });

    it('a value on the border belongs to the next interval', function () {
        const agg = make({});
        agg.add(T0, 10);
        const out = agg.add(T0 + 10000, 20);
        assert.strictEqual(out.length, 1);
        close(out[0].val, 10);
        const [p] = agg.add(T0 + 20000, 0);
        close(p.val, 20);
    });

    it('holds the last value over intervals without update, up to maxHold', function () {
        const agg = make({ maxHold: 15000 });
        agg.add(T0 + 8000, 50);
        // lastTs + maxHold = T0 + 23000
        const out = agg.collect(T0 + 60000);
        assert.deepStrictEqual(
            out.map(p => [p.ts - T0, p.val, p.coverage]),
            [
                [0, 50, 2000],
                [10000, 50, 10000],
                [20000, 50, 3000],
            ],
        );
        assert.strictEqual(agg.collect(T0 + 120000).length, 0, 'nothing after the hold time');
    });

    it('closes an interval by the clock only after the grace time', function () {
        const agg = make({});
        agg.add(T0 + 1000, 1);
        assert.strictEqual(agg.collect(T0 + 11999).length, 0);
        const out = agg.collect(T0 + 12000);
        assert.strictEqual(out.length, 1);
        assert.strictEqual(out[0].ts, T0);
    });

    it('counts a late update within the grace time, drops it afterwards', function () {
        const agg = make({});
        agg.add(T0 + 1000, 10);
        agg.collect(T0 + 11000); // grace not over
        agg.add(T0 + 9000, 30); // arrives late, but in time
        const [p] = agg.collect(T0 + 12000);
        close(p.val, (10 * 8000 + 30 * 1000) / 9000);
        agg.add(T0 + 9500, 1000); // interval already written
        assert.strictEqual(agg.lateSamples, 1);
    });

    it('a longer wait keeps updates that arrive 4 s late (source delivers in bursts)', function () {
        const short = make({ grace: 2000 });
        const long = make({ grace: 5000 });
        for (const agg of [short, long]) {
            agg.add(T0 + 1000, 10);
            agg.collect(T0 + 12100); // the clock passes end + 2 s
            agg.add(T0 + 9975, 40); // timestamp in the interval, arrives at end + 4.1 s
        }
        assert.strictEqual(short.lateSamples, 1);
        assert.strictEqual(long.lateSamples, 0);
        const [p] = long.collect(T0 + 15000);
        close(p.val, (10 * 8975 + 40 * 25) / 9000);
    });

    it('an out-of-order update within the interval does not replace the newer value', function () {
        const agg = make({});
        agg.add(T0, 10);
        agg.add(T0 + 5000, 20);
        agg.add(T0 + 4000, 30); // older than the last one
        const [p] = agg.add(T0 + 10000, 0);
        // [T0+4s, T0+5s) was already integrated with 10 (exact: 17); 20 stays the held value
        close(p.val, (10 * 5000 + 20 * 5000) / 10000);
        // and it is still held in the next interval
        const [next] = agg.add(T0 + 20000, 0);
        close(next.val, 0);
    });

    it('an out-of-order update counts for last, first, min, max, sum and count as it should', function () {
        const values = [
            [1000, 1],
            [5000, 100],
            [3000, 5], // older than 100
            [500, -7], // older than the first one
        ];
        const expected = { last: 100, first: -7, min: -7, max: 100, sum: 99, count: 4 };
        for (const [method, exp] of Object.entries(expected)) {
            const agg = make({ method });
            values.forEach(([t, v]) => agg.add(T0 + t, v));
            const [p] = agg.collect(T0 + 12000);
            assert.strictEqual(p.val, exp, method);
        }
        const avg = make({});
        avg.add(T0, 0);
        avg.add(T0 + 5000, 100);
        avg.add(T0 + 1000, 0); // older than 100: must not end the 100
        close(avg.collect(T0 + 12000)[0].val, 50);
    });

    it('a timestamp in the future counts from its arrival and does not block the aggregation', function () {
        const agg = make({ interval: 1000, maxHold: 0 });
        agg.add(T0, 10, T0);
        // clock of the source one day ahead: without the time of arrival, 86400 intervals would be closed at once
        const out = agg.add(T0 + 86400000, 20, T0 + 500);
        assert.strictEqual(out.length, 0);
        assert.strictEqual(agg.futureSamples, 1);
        // the correct updates after it are not dropped as late
        const got = [];
        for (let t = T0 + 1000; t <= T0 + 5000; t += 1000) {
            got.push(...agg.add(t, 30, t));
        }
        assert.strictEqual(agg.lateSamples, 0);
        assert.deepStrictEqual(
            got.map(p => p.ts),
            [T0, T0 + 1000, T0 + 2000, T0 + 3000, T0 + 4000],
        );
        close(got[0].val, (10 * 500 + 20 * 500) / 1000);
        // a timestamp in µs (bug of a script) does not hang the loop either
        const t0 = Date.now();
        agg.add((T0 + 6000) * 1000, 40, T0 + 6000);
        assert.ok(Date.now() - t0 < 100);
        assert.strictEqual(agg.futureSamples, 2);
        assert.strictEqual(agg.lateSamples, 0);
    });

    it('seed() with a timestamp in the future does not open an interval in the future', function () {
        const agg = make({ maxHold: 0 });
        agg.seed(T0 + 3600000, 10, T0 + 2000);
        agg.collect(T0 + 2500);
        agg.add(T0 + 4000, 20, T0 + 4000);
        assert.strictEqual(agg.lateSamples, 0);
        const [p] = agg.collect(T0 + 12000);
        assert.strictEqual(p.ts, T0);
        close(p.val, (10 * 2000 + 20 * 6000) / 8000);
    });

    it('integrates W to Wh and kWh', function () {
        const wh = make({ method: 'integral', interval: 60000, integralDivisor: 3600 });
        wh.add(T0, 600);
        close(wh.add(T0 + 60000, 0)[0].val, 10); // 600 W * 1 min = 10 Wh
        const kwh = make({ method: 'integral', interval: 3600000, integralDivisor: 3600000 });
        kwh.add(T0, 2000);
        kwh.add(T0 + 1800000, 0);
        close(kwh.add(T0 + 3600000, 0)[0].val, 1); // 2 kW for 30 min = 1 kWh
    });

    it('calculates min, max, first, last, sum and count', function () {
        const values = [
            [1000, 5],
            [2000, -3],
            [3000, 8],
            [4000, 2],
        ];
        const expected = { min: -3, max: 8, first: 5, last: 2, sum: 12, count: 4 };
        for (const [method, exp] of Object.entries(expected)) {
            const agg = make({ method });
            values.forEach(([t, v]) => agg.add(T0 + t, v));
            const [p] = agg.add(T0 + 10000, 100);
            assert.strictEqual(p.val, exp, method);
        }
    });

    it('min/max include the value held from the interval before', function () {
        const agg = make({ method: 'max' });
        agg.add(T0 + 5000, 50);
        agg.add(T0 + 12000, 10); // closes [T0, T0+10s)
        const [p] = agg.add(T0 + 20000, 0);
        assert.strictEqual(p.val, 50, '50 was valid from T0+10s until T0+12s');
    });

    it('sum and count write 0 for an interval without updates while the source is alive', function () {
        const agg = make({ method: 'count', maxHold: 60000 });
        agg.add(T0 + 1000, 1);
        const out = agg.collect(T0 + 32000);
        assert.deepStrictEqual(
            out.map(p => p.val),
            [1, 0, 0],
        );
    });

    it('writes intermediate values of the running interval, only when changed', function () {
        const agg = make({ writeInterval: 2000 });
        agg.add(T0, 10);
        let out = agg.collect(T0 + 2000);
        assert.strictEqual(out.length, 1);
        assert.strictEqual(out[0].final, false);
        assert.strictEqual(out[0].ts, T0);
        close(out[0].val, 10);
        out = agg.collect(T0 + 4000);
        assert.strictEqual(out.length, 0, 'unchanged value is not written again');
        agg.add(T0 + 4000, 20);
        out = agg.collect(T0 + 6000);
        close(out[0].val, (10 * 4000 + 20 * 2000) / 6000);
        out = agg.collect(T0 + 12000);
        const final = out.find(p => p.final);
        assert.ok(final);
        close(final.val, (10 * 4000 + 20 * 6000) / 10000);
    });

    it('does not hold a value over the time the adapter was stopped', function () {
        const a = make({});
        a.add(T0 + 1000, 100);
        const snapshot = JSON.parse(JSON.stringify(a.snapshot(T0 + 5000)));

        const b = make({});
        assert.strictEqual(b.restore(snapshot), true);
        // restart 20 s later: the first interval is completed with what was known until the stop
        const out = b.collect(T0 + 25000);
        assert.deepStrictEqual(
            out.map(p => [p.ts - T0, p.val, p.coverage]),
            [[0, 100, 4000]],
        );
        b.add(T0 + 26000, 7);
        const [p] = b.add(T0 + 30000, 7);
        assert.strictEqual(p.ts, T0 + 20000);
        close(p.val, 7);
        assert.strictEqual(p.coverage, 4000);
    });

    it('continues the running interval after a quick restart', function () {
        const a = make({ method: 'count' });
        a.add(T0 + 1000, 1);
        a.add(T0 + 2000, 1);
        const b = make({ method: 'count' });
        assert.ok(b.restore(JSON.parse(JSON.stringify(a.snapshot(T0 + 3000)))));
        b.add(T0 + 6000, 1);
        const [p] = b.add(T0 + 10000, 1);
        assert.strictEqual(p.val, 3);
    });

    it('rejects a snapshot of other settings', function () {
        const a = make({ interval: 60000 });
        a.add(T0, 1);
        assert.strictEqual(make({}).restore(a.snapshot(T0)), false);
        assert.strictEqual(make({ method: 'max', interval: 60000 }).restore(a.snapshot(T0)), false);
        assert.strictEqual(make({}).restore(null), false);
    });

    it('seed() holds the current value without counting it', function () {
        const agg = make({ method: 'count', maxHold: 0 });
        agg.seed(T0 - 3600000, 42); // set an hour ago, unchanged since
        assert.strictEqual(agg.collect(T0 + 500).length, 0); // the adapter starts
        const out = agg.collect(T0 + 12000);
        assert.deepStrictEqual(
            out.map(p => [p.ts, p.val]),
            [[T0, 0]],
        );
        const avg = make({ maxHold: 0 });
        avg.seed(T0 - 3600000, 42);
        avg.collect(T0 + 500);
        const [p] = avg.collect(T0 + 12000);
        assert.strictEqual(p.ts, T0, 'no intervals are created for the time before the start');
        close(p.val, 42);
    });

    it('matches a brute-force reference on random data', function () {
        let seed = 12345;
        const rnd = () => (seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648;
        const samples = [];
        let t = T0 + 37;
        while (t < T0 + 120000) {
            samples.push([t, Math.round(rnd() * 5000) / 10]);
            t += Math.floor(rnd() * 900) + 1;
        }
        const agg = make({ interval: 5000 });
        const got = [];
        for (const [ts, v] of samples) {
            got.push(...agg.add(ts, v));
        }
        // reference: value of each millisecond
        for (const p of got) {
            let sum = 0;
            let n = 0;
            for (let ms = p.ts; ms < p.ts + 5000; ms++) {
                let v = null;
                for (const [ts, val] of samples) {
                    if (ts <= ms) {
                        v = val;
                    } else {
                        break;
                    }
                }
                if (v !== null) {
                    sum += v;
                    n++;
                }
            }
            close(p.val, sum / n, 1e-9);
            assert.strictEqual(p.coverage, n);
        }
        assert.ok(got.length >= 23);
    });

    it('keeps memory constant: no per-update storage', function () {
        const agg = make({ interval: 3600000 });
        for (let i = 0; i < 200000; i++) {
            agg.add(T0 + i * 10, i % 100);
        }
        const size = JSON.stringify(agg.snapshot(T0)).length;
        assert.ok(size < 500, `snapshot size ${size}`);
    });
});
