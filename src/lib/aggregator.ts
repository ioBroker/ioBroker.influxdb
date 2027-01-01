/**
 * Write-side aggregation of one datapoint into an even time grid ("timeseries granularity").
 *
 * Every update of the state is fed in with `add()`. Instead of writing each update, one point per grid interval
 * is written, with the timestamp of the start of the interval (00:00:00.000, 00:01:00.000, ...). The aggregate is
 * calculated while streaming, so only a handful of numbers are kept per datapoint, whatever the update rate is.
 *
 * The signal is treated as a step function: a value is valid from its timestamp until the next value. This is
 * what makes `avg` (time weighted) and `integral` (e.g. W -> Wh) independent of how often the source sends,
 * and it lets an interval without updates still get the correct value (the value held from before).
 *
 * The class is pure (no timers, no I/O, no clock): the adapter drives it with `add()`, `collect(now)` and
 * `partial(now)`, which keeps it unit testable.
 */

export const AGGREGATE_METHODS = ['avg', 'min', 'max', 'first', 'last', 'sum', 'count', 'integral'] as const;
export type WriteAggregateMethod = (typeof AGGREGATE_METHODS)[number];

/** Allowed intervals in seconds: divisors of one hour, so that the grid is the same in UTC and local time */
export const AGGREGATE_INTERVALS = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1200, 1800, 3600] as const;

export interface AggregatorOptions {
    /** Grid interval in ms */
    interval: number;
    method: WriteAggregateMethod;
    /** Write the current (not yet final) value of the running interval every x ms. 0 = only at its end */
    writeInterval: number;
    /** How long a value is held without a new update, in ms. 0 = unlimited */
    maxHold: number;
    /** `integral`: the result is value * seconds / divisor (3600 = W -> Wh, 3600000 = W -> kWh) */
    integralDivisor: number;
    /** An interval is closed by the clock only this long after its end, so that late updates still count */
    grace: number;
}

export interface AggregatedPoint {
    /** Start of the interval (grid timestamp) */
    ts: number;
    val: number;
    /** false: intermediate value of the still running interval, will be overwritten */
    final: boolean;
    /** Number of updates received in the interval */
    samples: number;
    /** Milliseconds of the interval covered by a known value */
    coverage: number;
}

interface Bucket {
    start: number;
    /** Integrated up to this time */
    cursor: number;
    samples: number;
    sum: number;
    min: number;
    max: number;
    first: number | null;
    /** Timestamp of first (missing in a snapshot of an older version) */
    firstTs?: number | null;
    /** Value held at the start of the interval (carried over from the interval before) */
    startVal: number | null;
    /** Sum of value * ms */
    integral: number;
    /** ms with a known value */
    covered: number;
}

export interface AggregatorSnapshot {
    v: 1;
    interval: number;
    method: WriteAggregateMethod;
    savedAt: number;
    bucket: Bucket | null;
    lastVal: number | null;
    lastTs: number | null;
    holdLimit: number | null;
}

export interface AggregatorStatus {
    options: AggregatorOptions;
    bucketStart: number | null;
    samplesInBucket: number;
    preview: number | null;
    lastVal: number | null;
    lastTs: number | null;
    totalSamples: number;
    lateSamples: number;
    futureSamples: number;
    finalPoints: number;
    intermediatePoints: number;
    lastFinal: { ts: number; val: number; samples: number; coverage: number } | null;
}

export class Aggregator {
    private options: AggregatorOptions;
    private bucket: Bucket | null = null;
    private lastVal: number | null = null;
    private lastTs: number | null = null;
    /** The held value is not valid after this time (e.g. the adapter was stopped then) */
    private holdLimit: number | null = null;
    private lastIntermediateAt = 0;
    private lastIntermediate: { ts: number; val: number } | null = null;

    // statistics for debugging
    public totalSamples = 0;
    public lateSamples = 0;
    /** Updates with a timestamp after the time of arrival */
    public futureSamples = 0;
    public finalPoints = 0;
    public intermediatePoints = 0;
    public lastFinal: AggregatorStatus['lastFinal'] = null;

    constructor(options: AggregatorOptions) {
        this.options = { ...options };
    }

    getOptions(): AggregatorOptions {
        return { ...this.options };
    }

    /** true if a running interval can be continued with the new options (same grid and method) */
    isCompatible(options: AggregatorOptions): boolean {
        return options.interval === this.options.interval && options.method === this.options.method;
    }

    /** Change options that do not affect the running interval (write interval, hold, divisor, grace) */
    updateOptions(options: AggregatorOptions): void {
        if (!this.isCompatible(options)) {
            throw new Error('Interval or method changed: create a new aggregator');
        }
        this.options = { ...options };
    }

    /** Start of the grid interval containing ts */
    gridStart(ts: number): number {
        return Math.floor(ts / this.options.interval) * this.options.interval;
    }

    /**
     * An update of the state.
     *
     * @param ts timestamp of the value (state.ts), not the time of arrival
     * @param val the value
     * @param now the time of arrival: a timestamp after it is replaced by it (see notAfter())
     * @returns the intervals that were completed by this update (ts in a later interval)
     */
    add(ts: number, val: number, now?: number): AggregatedPoint[] {
        return this.feed(this.notAfter(ts, now), val, true);
    }

    /**
     * A known value that is no update in the interval, e.g. the current state read on start. It is held, but
     * not counted (count/sum/min/max/first only look at real updates).
     *
     * @param ts timestamp of the value
     * @param val the value
     * @param now the current time: a timestamp after it is replaced by it (see notAfter())
     */
    seed(ts: number, val: number, now?: number): AggregatedPoint[] {
        ts = this.notAfter(ts, now);
        if (this.lastTs !== null && ts <= this.lastTs) {
            return [];
        }
        if (!this.bucket) {
            // no interval is opened in the past: collect() opens the current one
            this.lastVal = val;
            this.lastTs = ts;
            this.holdLimit = null;
            return [];
        }
        return this.feed(ts, val, false);
    }

    /**
     * Start with an interval in the past, e.g. to calculate the last intervals once more from the updates that
     * another host has remembered.
     *
     * @param start time in the first interval. Without a held value it starts with the first update
     * @param held the value that was valid then, null if it is not known
     * @param held.ts since when
     * @param held.val the value
     */
    startAt(start: number, held: { ts: number; val: number } | null): void {
        this.bucket = null;
        this.lastVal = held?.val ?? null;
        this.lastTs = held?.ts ?? null;
        this.holdLimit = null;
        if (this.holdEnd() > this.gridStart(start)) {
            this.openBucket(this.gridStart(start));
        }
    }

    /**
     * A timestamp in the future (the clock of the source is ahead, or a script sets it in µs) would close every
     * interval up to it at once with the held value, and every correct update after it would be dropped as late
     * until that time is reached. Such a value is known from its arrival on, so it counts from then.
     */
    private notAfter(ts: number, now: number | undefined): number {
        if (now !== undefined && ts > now) {
            this.futureSamples++;
            return now;
        }
        return ts;
    }

    private feed(ts: number, val: number, isSample: boolean): AggregatedPoint[] {
        const out: AggregatedPoint[] = [];
        if (!isFinite(ts) || !isFinite(val)) {
            return out;
        }
        if (this.bucket && ts < this.bucket.start) {
            // the interval of this value is already closed (and written)
            if (isSample) {
                this.lateSamples++;
            }
            return out;
        }
        if (!this.bucket && this.lastTs !== null && ts < this.lastTs) {
            if (isSample) {
                this.lateSamples++;
            }
            return out;
        }

        this.advanceTo(ts, out);

        if (!this.bucket) {
            this.openBucket(this.gridStart(ts));
        }
        const b = this.bucket!;
        // Older than the last value (out of order within the running interval): it counts for count, sum, min,
        // max and first, but the newer value stays the one that is held. The time between the two was already
        // integrated with the value held then, so the error stays within that time.
        const outOfOrder = this.lastTs !== null && ts < this.lastTs;
        const t = Math.max(ts, b.cursor);
        if (!outOfOrder) {
            this.integrate(b, t);
        }

        if (isSample) {
            b.samples++;
            b.sum += val;
            if (b.first === null || (typeof b.firstTs === 'number' && ts < b.firstTs)) {
                b.first = val;
                b.firstTs = ts;
            }
            this.totalSamples++;
        }
        if (val < b.min) {
            b.min = val;
        }
        if (val > b.max) {
            b.max = val;
        }
        if (!outOfOrder) {
            this.lastVal = val;
            this.lastTs = t;
            this.holdLimit = null;
        }
        return out;
    }

    /**
     * Called periodically: closes intervals that are over (end + grace <= now) and creates the intermediate
     * point if it is due.
     *
     * @param now current time (ms)
     */
    collect(now: number): AggregatedPoint[] {
        const out: AggregatedPoint[] = [];
        const closeUntil = now - this.options.grace;

        if (!this.bucket && this.lastVal !== null && this.lastTs !== null) {
            // a held value without a running interval (after seed()): open the current interval
            // the current interval: an earlier one may already have been written before a restart
            const start = this.gridStart(Math.max(this.lastTs, now));
            if (this.holdEnd() > start) {
                this.openBucket(start);
            }
        }

        this.advanceTo(closeUntil, out);

        if (
            this.options.writeInterval > 0 &&
            this.bucket &&
            now - this.lastIntermediateAt >= this.options.writeInterval
        ) {
            this.lastIntermediateAt = now;
            const p = this.partial(now);
            if (
                p &&
                (!this.lastIntermediate || this.lastIntermediate.ts !== p.ts || this.lastIntermediate.val !== p.val)
            ) {
                this.lastIntermediate = { ts: p.ts, val: p.val };
                this.intermediatePoints++;
                out.push(p);
            }
        }
        return out;
    }

    /** The current value of the running interval, calculated up to now (does not change the state) */
    partial(now: number): AggregatedPoint | null {
        if (!this.bucket) {
            return null;
        }
        const b: Bucket = { ...this.bucket };
        this.integrate(b, Math.max(b.cursor, Math.min(now, b.start + this.options.interval)));
        const val = this.value(b);
        if (val === null) {
            return null;
        }
        return { ts: b.start, val, final: false, samples: b.samples, coverage: b.covered };
    }

    /** State to save on stop */
    snapshot(savedAt: number): AggregatorSnapshot {
        return {
            v: 1,
            interval: this.options.interval,
            method: this.options.method,
            savedAt,
            bucket: this.bucket ? { ...this.bucket } : null,
            lastVal: this.lastVal,
            lastTs: this.lastTs,
            holdLimit: this.holdLimit,
        };
    }

    /**
     * Continue with the state saved on stop. The value held at that time is not extended over the time the
     * adapter was stopped (nothing is known about that time).
     *
     * @returns false if the snapshot does not fit (other interval/method, invalid)
     */
    restore(snapshot: AggregatorSnapshot | null | undefined): boolean {
        if (
            !snapshot ||
            snapshot.v !== 1 ||
            snapshot.interval !== this.options.interval ||
            snapshot.method !== this.options.method ||
            typeof snapshot.savedAt !== 'number'
        ) {
            return false;
        }
        const b = snapshot.bucket;
        if (b && (typeof b.start !== 'number' || b.start % this.options.interval !== 0)) {
            return false;
        }
        this.bucket = b
            ? {
                  ...b,
                  // JSON turns +-Infinity into null
                  min: typeof b.min === 'number' ? b.min : Infinity,
                  max: typeof b.max === 'number' ? b.max : -Infinity,
              }
            : null;
        this.lastVal = typeof snapshot.lastVal === 'number' ? snapshot.lastVal : null;
        this.lastTs = typeof snapshot.lastTs === 'number' ? snapshot.lastTs : null;
        this.holdLimit =
            snapshot.holdLimit !== null && typeof snapshot.holdLimit === 'number'
                ? Math.min(snapshot.holdLimit, snapshot.savedAt)
                : snapshot.savedAt;
        return true;
    }

    status(now: number): AggregatorStatus {
        return {
            options: this.getOptions(),
            bucketStart: this.bucket ? this.bucket.start : null,
            samplesInBucket: this.bucket ? this.bucket.samples : 0,
            preview: this.partial(now)?.val ?? null,
            lastVal: this.lastVal,
            lastTs: this.lastTs,
            totalSamples: this.totalSamples,
            lateSamples: this.lateSamples,
            futureSamples: this.futureSamples,
            finalPoints: this.finalPoints,
            intermediatePoints: this.intermediatePoints,
            lastFinal: this.lastFinal,
        };
    }

    // ---- internal ----

    /** Until when the last value may be held */
    private holdEnd(): number {
        if (this.lastVal === null || this.lastTs === null) {
            return -Infinity;
        }
        let end = this.options.maxHold > 0 ? this.lastTs + this.options.maxHold : Infinity;
        if (this.holdLimit !== null) {
            end = Math.min(end, this.holdLimit);
        }
        return end;
    }

    private openBucket(start: number): void {
        const end = start + this.options.interval;
        // the last value is known from lastTs on: before that, nothing is known about this interval
        const knownFrom = this.lastTs !== null && this.lastTs > start ? Math.min(this.lastTs, end) : start;
        const heldAtStart = knownFrom === start && this.holdEnd() > start ? this.lastVal : null;
        this.bucket = {
            start,
            cursor: knownFrom,
            samples: 0,
            sum: 0,
            min: heldAtStart ?? Infinity,
            max: heldAtStart ?? -Infinity,
            first: null,
            firstTs: null,
            startVal: heldAtStart,
            integral: 0,
            covered: 0,
        };
    }

    /** Integrate the held value from the cursor of the interval up to t */
    private integrate(b: Bucket, t: number): void {
        const to = Math.min(t, b.start + this.options.interval);
        if (to <= b.cursor) {
            return;
        }
        if (this.lastVal !== null) {
            const heldTo = Math.min(to, this.holdEnd());
            if (heldTo > b.cursor) {
                const dt = heldTo - b.cursor;
                b.integral += this.lastVal * dt;
                b.covered += dt;
                if (this.lastVal < b.min) {
                    b.min = this.lastVal;
                }
                if (this.lastVal > b.max) {
                    b.max = this.lastVal;
                }
            }
        }
        b.cursor = to;
    }

    /** Close every interval that ends at or before t */
    private advanceTo(t: number, out: AggregatedPoint[]): void {
        while (this.bucket && t >= this.bucket.start + this.options.interval) {
            const b = this.bucket;
            const end = b.start + this.options.interval;
            this.integrate(b, end);
            const val = this.value(b);
            if (val !== null) {
                const p: AggregatedPoint = { ts: b.start, val, final: true, samples: b.samples, coverage: b.covered };
                this.finalPoints++;
                this.lastFinal = { ts: p.ts, val: p.val, samples: p.samples, coverage: p.coverage };
                out.push(p);
            }
            if (this.holdEnd() > end) {
                this.openBucket(end);
            } else {
                this.bucket = null;
            }
        }
    }

    /** The aggregate of an interval, null if nothing is known about it */
    private value(b: Bucket): number | null {
        const hasData = b.samples > 0 || b.covered > 0;
        if (!hasData) {
            return null;
        }
        switch (this.options.method) {
            case 'avg':
                if (b.covered > 0) {
                    return b.integral / b.covered;
                }
                return this.lastVal;
            case 'integral':
                return b.integral / 1000 / (this.options.integralDivisor || 1);
            case 'min':
                return isFinite(b.min) ? b.min : null;
            case 'max':
                return isFinite(b.max) ? b.max : null;
            case 'first':
                return b.first ?? b.startVal ?? null;
            case 'last':
                return this.lastVal;
            case 'sum':
                return b.sum;
            case 'count':
                return b.samples;
        }
        return null;
    }
}
