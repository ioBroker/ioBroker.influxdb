/**
 * In a redundant pair of js-controller with a database on each host, both instances record by themselves. js-controller
 * remembers when a host was off, and gets the values of this time from the instance on the other host. This is the access
 * to the values of this host for it.
 */
import type { RecordStore, RecordedSeries, RecordedValue } from './redundancy';

/** Messages that change values. The instance on the slave does not get them */
const CHANGING_COMMANDS = ['update', 'delete', 'deleteAll', 'deleteRange', 'storeState', 'destroy'];
/** InfluxDB reads and sorts a whole range before it returns the first values, so a long time is read in parts, ms */
const FIRST_PART = 3_600_000;
/** Parts are not shorter, ms */
const MIN_PART = 1_000;
/** Parts are not longer, ms */
const MAX_PART = 365 * 86_400_000;

/** A point */
export interface StoredPoint extends RecordedValue {
    /** The value */
    val: string | number | boolean | null;
    /** Whether it was confirmed */
    ack?: boolean;
    /** Quality */
    q?: number;
    /** Source */
    from?: string;
}

/** The part of the adapter that is needed here */
export interface RecordStoreHost {
    /** Get the names of all measurements */
    getMeasurements: () => Promise<string[]>;
    /** Write everything a measurement still has in the buffer */
    flush: (id: string) => Promise<void>;
    /** Read points in the order of their time, the times belong to the range */
    read: (id: string, start: number, end: number, limit: number) => Promise<StoredPoint[]>;
    /** Get the time of the first point in a range, null if there is none */
    getFirst: (id: string, start: number, end: number) => Promise<number | null>;
    /** Write points. Existing ones with the same time are replaced */
    write: (id: string, points: StoredPoint[]) => Promise<void>;
    /** Time of the oldest point that is not in the database yet, null if there is none */
    getOldestPending: () => number | null;
    /** Whether the database was empty at the start of the instance */
    isNew: () => boolean;
    /** End of the intervals of the aggregation in which this instance was started, null if there are none */
    getEndOfFirstIntervals: () => number | null;
    /** Do what a message says that the other instance has got */
    process: (change: { command: string; message: any }) => Promise<void>;
}

/**
 * Get what the other host has to do if this one gets a message that changes values
 *
 * @param command the command
 * @param message its data. A value to store that has no time gets the current one, so it is the same on both hosts
 * @param now the current time
 * @returns the change, or null if the other host does not need it
 */
export function getChange(command: string, message: any, now = Date.now()): { command: string; message: any } | null {
    if (!CHANGING_COMMANDS.includes(command)) {
        return null;
    }
    if (command === 'storeState' && message && typeof message === 'object') {
        const items = Array.isArray(message) ? message : [message];
        for (const state of items.flatMap(item => item?.state ?? [])) {
            if (state && typeof state === 'object') {
                state.ts ??= now;
            }
        }
    }
    return { command, message: structuredClone(message) };
}

/** The values of a database */
export class InfluxRecordStore implements RecordStore {
    readonly #host: RecordStoreHost;
    /** Length of the parts that fits to the number of values, per measurement */
    readonly #parts = new Map<string, number>();

    /**
     * @param host the adapter
     */
    constructor(host: RecordStoreHost) {
        this.#host = host;
    }

    /** Get all measurements of the database */
    async getSeries(): Promise<RecordedSeries[]> {
        this.#parts.clear();
        return (await this.#host.getMeasurements()).map(id => ({ id }));
    }

    /**
     * Get values for the other host
     *
     * @param id name of the measurement
     * @param start time of the first one
     * @param end time of the last one
     * @param limit number of values at most
     */
    async read(id: string, start: number, end: number, limit: number): Promise<RecordedValue[]> {
        await this.#host.flush(id);
        const values: StoredPoint[] = [];
        let part = this.#parts.get(id) ?? FIRST_PART;
        let isEmpty = true;
        for (let from = start; from <= end && values.length < limit;) {
            if (isEmpty) {
                const first = await this.#host.getFirst(id, from, end);
                if (first === null) {
                    break;
                }
                from = Math.max(first, from);
            }
            const to = Math.min(from + part, end);
            const missing = limit - values.length;
            const points = await this.#host.read(id, from, to, missing);
            isEmpty = !points.length;
            // other programs can write something else into the same measurement
            values.push(...points.filter(({ val }) => val !== null));
            if (points.length >= missing) {
                part = Math.max(part / 2, MIN_PART);
                break;
            }
            from = to + 1;
            if (points.length < limit / 4) {
                part = Math.min(part * 4, MAX_PART);
            }
        }
        this.#parts.set(id, part);
        return values;
    }

    /**
     * Store values of the other host
     *
     * @param series the measurement
     * @param values its values
     */
    write(series: RecordedSeries, values: RecordedValue[]): Promise<void> {
        return this.#host.write(series.id, values as StoredPoint[]);
    }

    /** Until when everything is in the database */
    getStoredUntil(): number {
        const oldest = this.#host.getOldestPending();
        return oldest === null ? Date.now() : oldest - 1;
    }

    /** The aggregation writes the intervals in which this instance was started, but only knows a part of them */
    getCompleteFrom(): number {
        return this.#host.getEndOfFirstIntervals() ?? Date.now();
    }

    /** A new database gets everything from the other host, also on the master */
    isNew(): boolean {
        return this.#host.isNew();
    }

    /**
     * Do what the other host was told with a message
     *
     * @param change the message
     */
    applyChange(change: { command: string; message: any }): Promise<void> {
        return this.#host.process(change);
    }
}
