import { statSync, readFileSync, writeFileSync, unlinkSync, existsSync, mkdirSync, renameSync } from 'node:fs';
import { join } from 'node:path';
import { Adapter, type AdapterOptions, getAbsoluteDefaultDataDir } from '@iobroker/adapter-core'; // Get common adapter utils
import { sendResponse, sortByTs, parseIntervalBorders } from '@iobroker/aggregate';

import DatabaseInfluxDB1x from './lib/DatabaseInfluxDB1x';
import DatabaseInfluxDB2x from './lib/DatabaseInfluxDB2x';
import DatabaseInfluxDB3x from './lib/DatabaseInfluxDB3x';
import {
    escapeFluxString,
    escapeInfluxQLIdentifier,
    MAX_INFLUX_TIME,
    MIN_INFLUX_TIME,
    type Database,
    type ValuesForInflux,
} from './lib/Database';
import {
    formatError,
    HostUnavailableError,
    isAuthError,
    isConnectionError,
    isTemporaryServerError,
    UnstorableValueError,
} from './lib/errors';
import { normalizeCustomTags } from './lib/customTags';
import { normalizeSeriesBuffer } from './lib/bufferFile';
import {
    AGGREGATE_INTERVALS,
    AGGREGATE_METHODS,
    Aggregator,
    type AggregatedPoint,
    type AggregatorOptions,
    type AggregatorSnapshot,
    type WriteAggregateMethod,
} from './lib/aggregator';
import { deleteRangeProblem, parseDeleteRequests, toTimestamp, type DeleteRange } from './lib/deleteRequests';
import { COMMANDS, HELP } from './lib/help';
import { InfluxRecordStore, getChange, type StoredPoint } from './lib/recordStore';
import { getPair, hasOwnDatabase, planReplay, removeUnstable, type RememberedChanges } from './lib/redundancy';
import { healthFindings, type HealthInput, type LoginProblem, typeConflictText } from './lib/health';
import {
    aggregate,
    lastChange,
    readThroughGetHistory,
    type StandardAnswer,
    type ValueSource,
} from './lib/standardHistory';
import {
    classifyDatapoint,
    selectForCleanup,
    summarize,
    sumOrNull,
    type CleanupScope,
    type DatapointStat,
    type MeasurementStatistics,
} from './lib/statistics';
import type {
    GetHistoryOptions,
    InfluxDBAdapterConfig,
    InfluxDbCustomConfig,
    InfluxDbCustomConfigTyped,
    IobDataEntry,
    RawEntriesOptions,
    StorageType,
} from './types';
import { DockerManagerOfOwnContainers, type ContainerConfig } from '@iobroker/plugin-docker';
const dataDir = getAbsoluteDefaultDataDir();

const dockerDefaultToken = Buffer.from('iobroker86645638546565652656').toString('base64');

/**
 * Maximal number of entries one `getRawEntries` call may return. An export of the data browser reads with
 * this page size, and 5000 entries are still well below 1 MB as a message
 */
const MAX_RAW_ENTRIES = 5000;

// While the database stays unreachable, remind about it at most once an hour instead of on every retry
const REPEATED_ERROR_INTERVAL = 3_600_000;

/**
 * How long values are only buffered after InfluxDB could not store points in time (see isTemporaryServerError).
 * Every write meanwhile would fail the same way and keep the server busy; afterwards the buffer is written once.
 */
const TEMPORARY_SERVER_ERROR_BACKOFF = 30_000;

/** How long `aggregate` and `lastChange` wait for the answer of the own `getHistory` */
const STANDARD_TIMEOUT = 120_000;

// Exclusive-resource registry of js-controller 8 (the part used here). The installed types and
// older controllers do not have it, so it is probed at runtime.
type TcpPortResource = { port: number; bind?: string };
interface ResourceRegistry {
    registerUsedResource(type: 'tcpPort', data: TcpPortResource): Promise<void>;
    checkUsedResource?(type: 'tcpPort', data?: Partial<TcpPortResource>): Promise<{ instance: string }[]>;
}

/** One entry of the central credential storage of admin (Settings → Credentials), only the used fields */
interface CredentialInfo {
    /** Object ID, e.g. `system.credentials.influx` */
    id: string;
    /** Display name */
    name?: string;
    /** The credential fields, decrypted: `login`/`password` or `key` */
    values?: {
        login?: string;
        password?: string;
        key?: string;
    };
}

// Central credential storage of adapter-core (>= 3.4.1). It is probed at runtime like the resource registry,
// so an older adapter-core only disables this feature.
interface CredentialsApi {
    getCredentials?(adapter: InstanceType<typeof Adapter>, id: string): Promise<CredentialInfo | null | undefined>;
    subscribeCredentials?(
        adapter: InstanceType<typeof Adapter>,
        id: string,
        handler: (id: string, credentials: CredentialInfo | null) => void,
    ): Promise<() => Promise<void>>;
}
const { Credentials } = require('@iobroker/adapter-core') as { Credentials?: CredentialsApi };

/**
 * One point as the two clients deliver it.
 *
 * InfluxDB 1.x returns the fields of the point directly, InfluxDB 2.x returns the pivoted fields
 * (`usetags` = false) or the value in `_value` and the metadata as tags, which are always strings.
 */
interface RawEntryRow {
    time?: Date | string | number;
    _time?: Date | string | number;
    value?: number | string | boolean | null;
    _value?: number | string | boolean | null;
    ack?: boolean | number | string;
    q?: number | string;
    from?: string;
    /** only in the answer of the counting query of InfluxDB 1.x */
    total?: number;
}

/** With metadata stored as tags, `ack` is the text "true" or "false": taken as it is, both would count as true */
function ackFromDB<T>(ack: T): T | boolean {
    return typeof ack === 'string' ? ack === 'true' || ack === '1' : ack;
}

/** With metadata stored as tags, `q` is a text, too */
function qualityFromDB<T>(q: T): T | number {
    return typeof q === 'string' ? parseInt(q, 10) || 0 : q;
}

/**
 * The value to write if a stored value is changed. It must have the type of the old one, as InfluxDB refuses every other
 * one, and then the old value would be deleted already.
 *
 * @param id the datapoint
 * @param stored the value in the database
 * @param val the new value, undefined to keep the old one
 * @returns the new value with the type of the old one
 */
function getUpdatedValue(id: string, stored: ioBroker.StateValue | undefined, val: unknown): ioBroker.StateValue {
    if (val === undefined) {
        val = stored;
    }
    const text = typeof val === 'string' ? val.trim() : val;
    switch (typeof stored) {
        case 'number':
            if (typeof text === 'boolean' || (text !== '' && text !== null && isFinite(Number(text)))) {
                return Number(text);
            }
            break;
        case 'boolean':
            if (text === true || text === 1 || text === 'true' || text === '1') {
                return true;
            }
            if (text === false || text === 0 || text === 'false' || text === '0') {
                return false;
            }
            break;
        case 'string':
            if (val !== null) {
                return typeof val === 'string' ? val : JSON.stringify(val);
            }
            break;
        default:
            if (val !== null && val !== undefined && (typeof val !== 'number' || isFinite(val))) {
                return val as ioBroker.StateValue;
            }
    }
    throw new Error(
        `Nothing updated for ${id}: ${JSON.stringify(val)} cannot replace the value ${JSON.stringify(stored)}`,
    );
}

/** Convert one stored point into the entry format of the ioBroker history API */
function rawRowToEntry(row: RawEntryRow): IobDataEntry {
    const value = row.value !== undefined ? row.value : row._value;
    const entry: IobDataEntry = {
        ts: new Date((row.time ?? row._time) as string).getTime(),
        // the entry of the history API is typed as a number, but a measurement may hold strings or booleans
        val: (value === undefined ? null : value) as number | null,
    };
    if (row.ack !== undefined) {
        entry.ack = row.ack === true || row.ack === 1 || row.ack === 'true' || row.ack === '1';
    }
    if (row.q !== undefined) {
        entry.q = typeof row.q === 'number' ? row.q : parseInt(row.q, 10) || 0;
    }
    if (row.from) {
        entry.from = row.from;
    }
    return entry;
}

function isObject(it: any): boolean {
    // This is necessary because:
    // typeof null === 'object'
    // typeof [] === 'object'
    // [] instanceof Object === true
    return Object.prototype.toString.call(it) === '[object Object]';
}

function parseBool(value: any, defaultValue?: boolean): boolean {
    if (value !== undefined && value !== null && value !== '') {
        return value === true || value === 'true' || value === 1 || value === '1';
    }
    return defaultValue || false;
}

function parseNumber(value: any, defaultValue?: number): number {
    if (typeof value === 'number') {
        return value;
    }
    if (typeof value === 'string') {
        const v = parseFloat(value);
        return isNaN(v) ? defaultValue || 0 : v;
    }
    return defaultValue || 0;
}

/**
 * Take over the borders of the intervals that the client sent with `getHistory`, e.g. the local days of a chart.
 *
 * InfluxDB groups by equally long windows, but a day around the switch of the daylight saving time has 23 or 25
 * hours and a month 28 to 31 days. With borders, the values are therefore read raw and `@iobroker/aggregate` builds
 * the intervals.
 *
 * @param options the options of the request, start, end and step are adjusted
 * @param borders the raw `intervalBorders` of the message
 * @returns true if the borders are used, so the database must not aggregate and the values must not be limited
 */
function applyIntervalBorders(options: GetHistoryOptions, borders: unknown): boolean {
    const intervalBorders = parseIntervalBorders(borders, options.limit);
    if (!intervalBorders) {
        return false;
    }
    options.intervalBorders = intervalBorders;
    options.start = intervalBorders[0];
    options.end = intervalBorders[intervalBorders.length - 1];
    // A step sent along would make the queries build windows again
    options.step = undefined;
    return true;
}

/**
 * Why `getHistory` cannot read the history of this ID, or `null` if it can.
 *
 * InfluxDB keeps one measurement per state and cannot answer for all states at once like the sql adapter does with
 * `'*'`. Such a request (and one without ID) read the measurement "undefined" and answered an empty result.
 *
 * @param id the `id` of the message
 */
function getHistoryIdProblem(id: unknown): string | null {
    if (id === '*') {
        return 'Invalid call: "*" (all states) is not supported, getHistory reads the history of one state';
    }
    if (typeof id !== 'string' || !id) {
        return 'Invalid call: ID missing, getHistory reads the history of one state';
    }
    return null;
}

/**
 * Whether `count` limits the raw values of a `getHistory` request that InfluxDB does not aggregate itself.
 *
 * `count` is the number of values only for `none` and for a request without start, which asks for the newest values.
 * Otherwise the whole range must be read, like the sql and history adapters do: `onchange` is drawn as it is and the
 * other methods are aggregated by `@iobroker/aggregate` afterwards. With the limit, only the oldest values arrived
 * and the line ended early (https://github.com/ioBroker/ioBroker.echarts/issues/1275).
 *
 * @param options the options of the request
 */
function countLimitsRawValues(options: GetHistoryOptions): boolean {
    return options.aggregate === 'none' || !options.start;
}

function parseNumberWithNull(value: any): number | null {
    if (typeof value === 'number') {
        return value;
    }
    if (typeof value === 'string') {
        const v = parseFloat(value);
        return isNaN(v) ? null : v;
    }
    return null;
}

/** Default wait after the end of an aggregation interval, for updates that arrive late */
const AGGREGATE_GRACE_MS = 2000;
/** The longest time a timer of Node.js can have */
const MAX_TIMER_SECONDS = 2147483;
/** How often the aggregations are checked for completed intervals / due intermediate values */
const AGGREGATE_TICK_MS = 250;
/** A timestamp further in the future than this is logged as a warning (once per datapoint) */
const AGGREGATE_FUTURE_WARN_MS = 60000;
/** Sender of the messages the other host of a redundant pair has got. Nobody waits for an answer */
const OTHER_HOST = 'otherHost';
/** Settings that say which database is used. If one of them is different on both hosts, each one has its own database */
const DATABASE_SETTINGS = ['host', 'port', 'path', 'dbname', 'organization'];
/** Milliseconds until a value of the aggregation is in the database after the end of its interval */
const AGGREGATE_WRITE_TIME_MS = 5_000;
/** How long the former master of a redundant pair may have needed to write a value it does not buffer */
const WRITE_TIME_MS = 60_000;

/**
 * Normalize the settings of the write-side aggregation. With aggregation, the filters that drop updates
 * (debounce, block time, changes only) make no sense: every update has to reach the aggregation.
 */
function normalizeAggregation(customConfig: InfluxDbCustomConfig, log?: ioBroker.Logger, id?: string): void {
    const typed = customConfig as unknown as InfluxDbCustomConfigTyped;
    let interval = parseNumber(customConfig.aggregateInterval, 0);
    if (interval && !(AGGREGATE_INTERVALS as readonly number[]).includes(interval)) {
        log?.warn(
            `Aggregation interval ${interval}s of ${id} is not supported (allowed: ${AGGREGATE_INTERVALS.join(', ')}s). Aggregation disabled.`,
        );
        interval = 0;
    }
    typed.aggregateInterval = interval;
    const method = String(customConfig.aggregateMethod || 'avg') as WriteAggregateMethod;
    typed.aggregateMethod = (AGGREGATE_METHODS as readonly string[]).includes(method) ? method : 'avg';
    let writeInterval = parseNumber(customConfig.aggregateWriteInterval, 0);
    if (writeInterval < 0 || (interval && writeInterval >= interval)) {
        writeInterval = 0;
    }
    typed.aggregateWriteInterval = writeInterval;
    const maxHold = parseNumber(customConfig.aggregateMaxHold, 300);
    typed.aggregateMaxHold = maxHold > 0 ? maxHold : 0;
    const divisor = parseNumber(customConfig.aggregateIntegralDivisor, 3600);
    typed.aggregateIntegralDivisor = divisor > 0 ? divisor : 3600;
    const grace = parseNumber(customConfig.aggregateGrace, AGGREGATE_GRACE_MS / 1000);
    typed.aggregateGrace = Math.min(Math.max(grace, 0), 60);

    if (interval) {
        typed.debounceTime = 0;
        typed.blockTime = 0;
        typed.changesOnly = false;
        typed.changesRelogInterval = 0;
        typed.changesMinDelta = 0;
        // aggregates are numbers: a measurement written as string or boolean can not hold them
        if (typed.storageType === 'String' || typed.storageType === 'Boolean') {
            log?.warn(`storageType ${typed.storageType} of ${id} ignored, because aggregation writes numbers`);
            typed.storageType = 'Number';
        }
    }
}

function normalizeStateConfig(
    customConfig: InfluxDbCustomConfig,
    defaultConfig: InfluxDBAdapterConfig,
    log?: ioBroker.Logger,
    id?: string,
): InfluxDbCustomConfigTyped {
    // debounceTime and debounce compatibility handling
    if (!customConfig.blockTime && customConfig.blockTime !== '0' && customConfig.blockTime !== 0) {
        if (!customConfig.debounce && customConfig.debounce !== '0' && customConfig.debounce !== 0) {
            customConfig.blockTime = defaultConfig.blockTime || 0;
        } else {
            customConfig.blockTime = parseInt(customConfig.debounce as string, 10) || 0;
        }
    } else {
        customConfig.blockTime = parseInt(customConfig.blockTime as string, 10) || 0;
    }

    customConfig.debounceTime = parseNumber(customConfig.debounceTime, 0);
    customConfig.changesOnly = parseBool(customConfig.changesOnly);
    customConfig.ignoreZero = parseBool(customConfig.ignoreZero);

    // round
    if (customConfig.round !== null && customConfig.round !== undefined && customConfig.round !== '') {
        customConfig.round = parseInt(customConfig.round as string, 10);
        if (!isFinite(customConfig.round) || customConfig.round < 0) {
            customConfig.round = defaultConfig.round;
        } else {
            customConfig.round = Math.pow(10, parseInt(customConfig.round as unknown as string, 10));
        }
    } else {
        customConfig.round = defaultConfig.round;
    }

    customConfig.ignoreAboveNumber = parseNumberWithNull(customConfig.ignoreAboveNumber);
    customConfig.ignoreBelowNumber = parseNumberWithNull(customConfig.ignoreBelowNumber);
    if (customConfig.ignoreBelowNumber === null && parseBool(customConfig.ignoreBelowZero)) {
        customConfig.ignoreBelowNumber = 0;
    }

    customConfig.disableSkippedValueLogging = parseBool(
        customConfig.disableSkippedValueLogging,
        defaultConfig.disableSkippedValueLogging,
    );
    customConfig.enableDebugLogs = parseBool(customConfig.enableDebugLogs, defaultConfig.enableDebugLogs);
    customConfig.changesRelogInterval = parseNumber(
        customConfig.changesRelogInterval,
        defaultConfig.changesRelogInterval as number,
    );
    customConfig.changesMinDelta = parseNumber(customConfig.changesMinDelta, defaultConfig.changesMinDelta);

    customConfig.storageType ||= false;

    normalizeAggregation(customConfig, log, id);

    const { tags, invalid } = normalizeCustomTags(customConfig.customTags);
    if (invalid.length) {
        log?.warn(`Ignoring invalid custom tags of ${id}: ${invalid.join(', ')}`);
    }
    (customConfig as unknown as InfluxDbCustomConfigTyped).customTags = tags;

    return customConfig as unknown as InfluxDbCustomConfigTyped;
}

interface SavedInfluxDbCustomConfig extends InfluxDbCustomConfigTyped {
    config: string;
    realId: string;
    storageTypeAdjustedInternally: boolean;
    relogTimeout: NodeJS.Timeout | null;
    state: ioBroker.State | null | undefined;
    skipped: ioBroker.State | null | undefined;
    timeout: NodeJS.Timeout | null;
    lastLogTime?: number;
    /** Newest value received during blockTime, logged when blockTime is over */
    blocked?: ioBroker.State | null;
    blockTimeout?: NodeJS.Timeout | null;
}

export class InfluxDBAdapter extends Adapter {
    declare config: InfluxDBAdapterConfig;
    private _subscribeAll = false;
    // Object changes that arrive while main() reads the custom settings. They are replayed afterwards, so a
    // datapoint enabled during the start is not lost (null: no queueing)
    private _pendingObjectChanges: { id: string; obj: ioBroker.Object | null | undefined }[] | null = null;
    // Mapping from AliasID to ioBroker ID
    private readonly _influxDPs: {
        [ioBrokerId: string]: SavedInfluxDbCustomConfig;
    } = {};
    private _client: Database | null = null;
    private _seriesBufferChecker: NodeJS.Timeout | null = null;
    private _seriesBufferCounter: number = 0;
    private _seriesBufferFlushPlanned = false;
    /** The write of a flush of the whole buffer, while it runs */
    private _flushInFlight: Promise<void> | null = null;
    /** Until when values are only buffered, because InfluxDB could not store points in time */
    private _writeBackoffUntil = 0;
    /** Writes the buffer once the backoff after a temporary server error is over */
    private _writeBackoffTimer: NodeJS.Timeout | null = null;
    private _seriesBuffer: { [id: string]: ValuesForInflux[] } = {};
    /** Write-side aggregation per datapoint (key like _influxDPs: the alias ID if set) */
    private readonly _aggregators: Map<string, Aggregator> = new Map();
    private _aggregateTicker: NodeJS.Timeout | null = null;
    /** Aggregation states read from the cache file of the last stop, taken over when the datapoint is set up */
    private _restoredAggregates: { [id: string]: AggregatorSnapshot } = {};
    /** Aggregation states to save on stop */
    private _aggregateSnapshots: { [id: string]: AggregatorSnapshot } = {};
    /** Aggregation points produced before the DB client exists (start-up): written as soon as it does */
    private _aggregatePending: { id: string; state: ioBroker.State }[] = [];
    /** Datapoints already warned about a timestamp in the future */
    private readonly _aggregateFutureWarned: Set<string> = new Set();
    private _conflictingPoints: { [id: string]: number } = {};
    private readonly _errorPoints: { [id: string]: number } = {};
    /** The login does not work, for the system health of admin */
    private _loginProblem: LoginProblem | null = null;
    /** Why the retention of the settings could not be set, for the system health of admin */
    private _retentionError: string | null = null;
    /** Since when writing to InfluxDB fails (0: it works), for the system health of admin */
    private _writeFailingSince = 0;
    /** The last error of writing or connecting, for the system health of admin */
    private _writeFailingError = '';
    /** The datapoints whose values InfluxDB refused because of the type of the field, for the system health of admin */
    private readonly _typeConflicts = new Map<string, { error: string; ts: number }>();

    private readonly _tasksStart: string[] = [];
    private _connected: boolean | null = null;
    private _reconnectTimeout: NodeJS.Timeout | null = null;
    private _pingInterval: NodeJS.Timeout | null = null;
    private _finished = false;
    // mapping from ioBroker ID to Alias ID
    private readonly _aliasMap: { [ioBrokerId: string]: string } = {};
    // IDs (plus the reason) that were already reported as "value can not be stored", see logSkipOnce()
    private readonly _warnedValueIDs: Set<string> = new Set();
    // Connection errors already reported, so a database that is switched off does not repeat the same
    // line forever. Keyed by the message: writes, reconnects and pings fail with different texts, and
    // one shared slot would let them cancel each other's throttling out.
    private readonly _connectionErrors: Map<string, { lastLogged: number; lastSeen: number; count: number }> =
        new Map();
    /**
     * What this host has remembered as the slave of a redundant pair, per datapoint, until it is stored. New changes
     * come to its end
     */
    readonly #remembered = new Map<string, RememberedChanges>();
    /** Remembered changes are in the buffer */
    #isReplayed = false;
    /** Every host of the redundant pair has a database of its own, and also the slave writes into it */
    #isOwnDatabase = false;
    /** The database was empty at the start, null as long as it is not known */
    #isNewDatabase: boolean | null = null;
    // Per-instance cache file (must NOT be a module global, otherwise instances collide in compact mode)
    private _cacheFile = join(dataDir, 'influxdata.json');

    public constructor(options: Partial<AdapterOptions> = {}) {
        super({
            ...options,
            name: 'influxdb',
            ready: async (): Promise<void> => {
                await this.#prepareForPair();
                // stopped while it was waiting on the slave: a start now would take the buffer file and connect
                if (!this._finished) {
                    await this.main();
                }
            },
            message: (obj: ioBroker.Message) => this.processMessage(obj),
            stateChange: (id: string, state: ioBroker.State | null | undefined): void => {
                this.config.dbname ||= 'iobroker';
                const realId = id;
                id = this._aliasMap[id] ? this._aliasMap[id] : id;
                // Only the configured source state may write into a series: with subscription to '*' the alias
                // target itself would be found under the same key and logged too (#609)
                if (!this._influxDPs[id] || this._influxDPs[id].realId !== realId) {
                    return;
                }
                const remembered = this.#remembered.get(id);
                if (remembered) {
                    // the ones before have to be stored first
                    if (state) {
                        remembered.states.push(state);
                    }
                    return;
                }
                void this.pushHistory(id, state);
            },
            objectChange: (id: string, obj: ioBroker.Object | null | undefined): void => {
                // While main() reads the custom settings, the changes are queued and replayed afterwards
                if (this._pendingObjectChanges) {
                    this._pendingObjectChanges.push({ id, obj });
                    return;
                }
                this.onObjectChange(id, obj);
            },
            unload: (callback: () => void): void => {
                void this.finish(callback);
            },
        });
        const answer = this.sendTo?.bind(this) as (...args: unknown[]) => unknown;
        this.sendTo = ((to: string, ...args: unknown[]) =>
            to === OTHER_HOST ? undefined : answer(to, ...args)) as typeof this.sendTo;
    }

    /**
     * If every host of a redundant pair has a database of its own, the instance on the slave writes into it all the time.
     * Otherwise only the master uses the database. The slave remembers the last changes, as the master may have them only
     * in its memory. Without a pair there is nothing to do
     */
    async #prepareForPair(): Promise<void> {
        const pair = getPair(this);
        const isInDocker = !!this.config.dockerInflux?.enabled;
        this.#isOwnDatabase =
            !!pair?.syncRecords &&
            !!pair.role &&
            pair.role !== 'single' &&
            (isInDocker ||
                hasOwnDatabase(this.config.host) ||
                DATABASE_SETTINGS.some(setting => pair.isHostSpecific?.(setting)));
        if (pair?.role !== 'slave') {
            return;
        }
        if (this.#isOwnDatabase) {
            pair.receiveCommands?.();
            this.log.info('This host is the slave of the redundant pair and writes into its own database too');
            if (isInDocker) {
                await pair.startContainers?.();
            }
            return;
        }
        await pair.rememberChanges?.();
        await pair.whenActive?.();
    }

    /** Get the access to the values of this host for the other host of the redundant pair */
    #createRecordStore(): InfluxRecordStore {
        const checkConnection = (): void => {
            if (!this._connected || !this._client?.getHostsAvailable() || this.isWriteBackoff()) {
                throw new Error('The database is not available');
            }
        };
        return new InfluxRecordStore({
            getMeasurements: async () => {
                checkConnection();
                const stored = await this.readMeasurements();
                // a new one can still be only in the buffer
                const buffered = Object.keys(this._seriesBuffer).filter(id => this._seriesBuffer[id].length);
                return [...new Set([...stored, ...buffered])];
            },
            flush: async id => {
                checkConnection();
                await this.storeBufferedSeries(id);
            },
            read: async (id, start, end, limit) => {
                const options = { start, end, limit, offset: 0, sort: 'asc', noTotal: true } as const;
                const { entries } = await this.readRawEntries(id, options);
                return entries as StoredPoint[];
            },
            getFirst: (id, start, end) => this.#readFirstTime(id, start, end),
            write: async (id, points) => {
                checkConnection();
                const series = points.map(({ ts, val, ack, q, from }) => ({
                    value: val as string | number | boolean,
                    time: ts,
                    from: from || '',
                    q: q || 0,
                    ack: !!ack,
                    ...(this._influxDPs[id]?.customTags && { tags: this._influxDPs[id].customTags }),
                }));
                await this.writeSeriesPerID(id, series);
            },
            getOldestPending: () => {
                const now = Date.now();
                const times = [
                    ...Object.values(this._seriesBuffer).flatMap(points => points.map(({ time }) => time)),
                    ...[...this._aggregators.values()].flatMap(aggregator => aggregator.status(now).bucketStart ?? []),
                ];
                return times.length ? times.reduce((a, b) => Math.min(a, b)) : null;
            },
            isNew: () => !!this.#isNewDatabase,
            getEndOfFirstIntervals: () => {
                const now = Date.now();
                const ends = [...this._aggregators.values()].map(aggregator => {
                    const { interval, grace } = aggregator.getOptions();
                    return aggregator.gridStart(now) + interval + grace + AGGREGATE_WRITE_TIME_MS;
                });
                return ends.length ? Math.max(...ends) : null;
            },
            process: async ({ command, message }) => {
                if (command === 'dropMeasurements') {
                    for (const id of message as string[]) {
                        await this.#dropMeasurement(id);
                    }
                } else {
                    await this.processMessage({ command, message, from: OTHER_HOST } as ioBroker.Message);
                }
            },
        });
    }

    /**
     * Get the time of the first point of a measurement
     *
     * @param id name of the measurement
     * @param start start of the range
     * @param end end of the range, it belongs to it
     * @returns the time, or null if there is none
     */
    async #readFirstTime(id: string, start: number, end: number): Promise<number | null> {
        const [from, to] = [new Date(start).toISOString(), new Date(end + 1).toISOString()];
        const query = this.isInfluxQL()
            ? `SELECT value FROM "${escapeInfluxQLIdentifier(id)}" WHERE time >= '${from}' AND time < '${to}' ORDER BY time ASC LIMIT 1`
            : // the first one of each series, e.g. per combination of tags
              `from(bucket: "${escapeFluxString(this.config.dbname)}")\n|> range(start: ${from}, stop: ${to})\n` +
              `|> filter(fn: (r) => r["_measurement"] == "${escapeFluxString(id)}" and r["_field"] == "value")\n` +
              `|> first()\n|> keep(columns: ["_time"])\n|> group()\n|> sort(columns: ["_time"])\n|> limit(n: 1)`;
        const [row] = await this._client!.query<RawEntryRow>(query);
        const time = row && new Date(row.time ?? row._time).getTime();
        // a finer precision than milliseconds
        return time ? Math.max(Math.floor(time), start) : null;
    }

    /**
     * Remove a measurement
     *
     * @param id its name
     */
    async #dropMeasurement(id: string): Promise<void> {
        await this._client!.dropMeasurement(id);
        // a measurement that is gone must not keep a buffer that would recreate it
        delete this._seriesBuffer[id];
        delete this._conflictingPoints[id];
    }

    /**
     * Store the changes this host has remembered as the slave of a redundant pair, and the former master may have had
     * only in its memory. A point that is in the database already is replaced by the same one. Called as soon as values
     * can be buffered
     */
    #storeRemembered(): void {
        const now = Date.now();
        const count = this.#remembered.size;
        const { seriesBufferMax, seriesBufferFlushInterval, host } = this.config;
        // at the shared address there is always the database of the master, so this one has nothing of the time before
        const isOther = host === getPair(this)?.sharedAddress;
        const maxMissingTime = (seriesBufferMax ? (seriesBufferFlushInterval as number) * 1000 : 0) + WRITE_TIME_MS;
        for (const [id, changes] of this.#remembered) {
            this.#remembered.delete(id);
            const settings = this._influxDPs[id];
            if (!settings) {
                continue;
            }
            const aggregator = this._aggregators.get(id);
            let start = isOther ? changes.since : Math.max(changes.since, now - maxMissingTime);
            if (aggregator) {
                // Intervals are written as a whole, so none may start in the middle. Only if not even the running one is
                // known from its beginning, it has to be like this
                const { interval, grace } = aggregator.getOptions();
                const first = aggregator.gridStart(start - (isOther ? 0 : grace));
                const next = first < changes.since ? first + interval : first;
                start = next <= now ? next : changes.since;
            }
            // the ones of the start itself belong to it
            const { before, missing } = planReplay(changes, start - 1, 0, now);
            settings.state = before ? { ...before } : null;
            settings.lastLogTime = before?.ts;

            if (aggregator) {
                const val = typeof before?.val === 'boolean' ? Number(before.val) : parseFloat(before?.val as string);
                const isKnown = before && isFinite(val) && !this.isIgnored(id, before);
                aggregator.startAt(start, isKnown ? { ts: before.ts, val } : null);
                missing.forEach(state => void this.pushHistory(id, state));
                continue;
            }

            // The time between the changes is known, so nothing has to wait for it. Only the last one may still be unstable
            const { debounceTime } = settings;
            const states = debounceTime ? removeUnstable(missing, debounceTime) : missing;
            states.forEach((state, i) => {
                if (settings.blocked && settings.state && settings.state.ts + settings.blockTime <= state.ts) {
                    void this.flushBlocked(id);
                }
                settings.debounceTime = i < states.length - 1 ? 0 : debounceTime;
                void this.pushHistory(id, state);
            });
            settings.debounceTime = debounceTime;
            if (settings.changesOnly && settings.changesRelogInterval > 0 && !settings.relogTimeout) {
                this.startRelogTimer(id);
            }
        }
        if (count) {
            this.#isReplayed = true;
            this.log.info(`Continued ${count} datapoints of the former master of the redundant pair`);
        }
    }

    /**
     * Start, update or stop logging of a datapoint after its object was changed
     *
     * @param id the ID of the object
     * @param obj the changed object, null or undefined if it was deleted
     */
    onObjectChange(id: string, obj: ioBroker.Object | null | undefined): void {
        this.config.dbname ||= 'iobroker';
        const formerAliasId = this._aliasMap[id] ? this._aliasMap[id] : id;
        if (
            obj?.common?.custom?.[this.namespace] &&
            typeof obj.common.custom[this.namespace] === 'object' &&
            obj.common.custom[this.namespace].enabled
        ) {
            const realId = id;
            let checkForRemove = true;
            if (obj.common.custom?.[this.namespace]?.aliasId) {
                if (obj.common.custom[this.namespace].aliasId !== id) {
                    this._aliasMap[id] = obj.common.custom[this.namespace].aliasId;
                    this.log.debug(`Registered Alias: ${id} --> ${this._aliasMap[id]}`);
                    id = this._aliasMap[id];
                    checkForRemove = false;
                } else {
                    this.log.warn(`Ignoring Alias-ID because identical to ID for ${id}`);
                    obj.common.custom[this.namespace].aliasId = '';
                }
            }
            if (checkForRemove && this._aliasMap[id]) {
                this.log.debug(`Removed Alias: ${id} !-> ${this._aliasMap[id]}`);
                delete this._aliasMap[id];
            }

            // if not yet subscribed
            if (!this._influxDPs[formerAliasId] && !this._subscribeAll) {
                if (Object.keys(this._influxDPs).length >= 19) {
                    // unsubscribe all subscriptions and subscribe to all
                    for (const _id in this._influxDPs) {
                        this.unsubscribeForeignStates(this._influxDPs[_id].realId);
                    }
                    this._subscribeAll = true;
                    this.subscribeForeignStates('*');
                } else {
                    this.subscribeForeignStates(realId);
                }
            }

            const customSettings: InfluxDbCustomConfigTyped = normalizeStateConfig(
                obj.common.custom[this.namespace],
                this.config,
                this.log,
                realId,
            );

            if (
                this._influxDPs[formerAliasId] &&
                !this._influxDPs[formerAliasId].storageTypeAdjustedInternally &&
                JSON.stringify(customSettings) === this._influxDPs[formerAliasId].config
            ) {
                if (customSettings.enableDebugLogs) {
                    this.log.debug(`Object ${id} unchanged. Ignore`);
                }
                return;
            }

            // relogTimeout
            if (this._influxDPs[formerAliasId] && this._influxDPs[formerAliasId].relogTimeout) {
                clearTimeout(this._influxDPs[formerAliasId].relogTimeout);
                this._influxDPs[formerAliasId].relogTimeout = null;
            }
            // writeInitialValue below only reads the current state, it does not log it: a value waiting for
            // the end of blockTime would be lost, and later repeats of it would count as "not changed".
            // The timer is cleared synchronously, before the settings are replaced.
            void this.flushBlocked(formerAliasId).catch(e => this.logPushError(formerAliasId, e));

            const state = this._influxDPs[formerAliasId] ? this._influxDPs[formerAliasId].state : null;
            const skipped = this._influxDPs[formerAliasId] ? this._influxDPs[formerAliasId].skipped : null;
            const timeout = this._influxDPs[formerAliasId] ? this._influxDPs[formerAliasId].timeout : null;

            this._influxDPs[id] = customSettings as SavedInfluxDbCustomConfig;
            this._influxDPs[id].config = JSON.stringify(customSettings);
            this._influxDPs[id].realId = realId;
            this._influxDPs[id].state = state;
            this._influxDPs[id].skipped = skipped;
            this._influxDPs[id].timeout = timeout;

            this.setupAggregator(id, formerAliasId);
            void this.writeInitialValue(realId, id);

            this.log.info(`enabled logging of ${id}, Alias=${id !== realId}`);
        } else {
            if (this._aliasMap[id]) {
                this.log.debug(`Removed Alias: ${id} !-> ${this._aliasMap[id]}`);
                delete this._aliasMap[id];
            }

            id = formerAliasId;

            if (this._influxDPs[id]) {
                const relogTimeout = this._influxDPs[id].relogTimeout;
                if (relogTimeout) {
                    clearTimeout(relogTimeout);
                }
                const timeout = this._influxDPs[id].timeout;
                if (timeout) {
                    clearTimeout(timeout);
                }
                this.clearBlocked(id);
                this.removeAggregator(id);

                const realId = this._influxDPs[id].realId || id;
                delete this._influxDPs[id];
                this.log.info(`disabled logging of ${id}`);
                if (!this._subscribeAll) {
                    this.unsubscribeForeignStates(realId);
                }
            }
        }
    }

    setConnected(isConnected: boolean): void {
        if (this._connected !== isConnected) {
            this._connected = isConnected;
            if (isConnected) {
                // writes are expected to work again; a failing flush reports itself
                this._writeFailingSince = 0;
                this._writeFailingError = '';
            } else {
                // without a connection the buffer is not written
                this._writeFailingSince ||= Date.now();
            }
            void this.setState('info.connection', this._connected, true, error =>
                // analyse if the state could be set (because of permissions)
                error
                    ? this.log.error(`Can not update this._connected state: ${error}`)
                    : this.log.debug(`connected set to ${this._connected}`),
            );
        }
    }

    /**
     * Log a connection error without flooding the log.
     *
     * A database that is simply switched off makes every write and every reconnect fail, so the very same
     * line would otherwise be written hundreds of times per minute (and into syslog as well). The first
     * occurrence is logged as error, repetitions of the identical message go to debug, and once an hour a
     * reminder is logged that the database is still unreachable.
     *
     * @param error error to report
     * @param prefix optional text in front of the error message
     * @param level log level of the first occurrence and of the hourly reminder
     */
    logConnectionError(error: unknown, prefix?: string, level: 'error' | 'warn' = 'error'): void {
        const text = `${prefix ? `${prefix}: ` : ''}${formatError(error)}`;
        const now = Date.now();
        const known = this._connectionErrors.get(text);

        if (known) {
            known.count++;
            known.lastSeen = now;
            if (now - known.lastLogged >= REPEATED_ERROR_INTERVAL) {
                known.lastLogged = now;
                this.log[level](`${text} (still failing, ${known.count} attempts)`);
            } else {
                this.log.debug(`${text} (attempt ${known.count})`);
            }
            return;
        }

        // an error that stopped occurring is reported in full again when it comes back
        for (const [key, value] of this._connectionErrors) {
            if (now - value.lastSeen >= REPEATED_ERROR_INTERVAL) {
                this._connectionErrors.delete(key);
            }
        }
        this._connectionErrors.set(text, { lastLogged: now, lastSeen: now, count: 1 });
        this.log[level](text);
    }

    /**
     * Handle that InfluxDB could not store points in time (see isTemporaryServerError): log it without flooding
     * the log - while the storage of the server is slow every write fails the same way - and only buffer for a
     * while, then write the buffer once.
     *
     * @param error the caught error
     */
    handleTemporaryServerError(error: unknown): void {
        this.noteWriteFailing(error);
        this.logConnectionError(error, 'InfluxDB could not store the values in time, they stay in the buffer', 'warn');
        this._writeBackoffUntil = Date.now() + TEMPORARY_SERVER_ERROR_BACKOFF;
        if (!this._writeBackoffTimer && !this._finished) {
            this._writeBackoffTimer = setTimeout(() => {
                this._writeBackoffTimer = null;
                void this.storeBufferedSeries().catch(e => this.logBufferError(e));
            }, TEMPORARY_SERVER_ERROR_BACKOFF);
        }
    }

    /**
     * Remember that writing fails and the values stay in the buffer, for the system health of admin
     *
     * @param error why
     */
    noteWriteFailing(error: unknown): void {
        this._writeFailingSince ||= Date.now();
        this._writeFailingError = formatError(error);
    }

    /**
     * Writing worked: the values of these datapoints are in InfluxDB, for the system health of admin
     *
     * @param ids the datapoints that were written
     */
    noteWriteSucceeded(ids: string[]): void {
        this._writeFailingSince = 0;
        this._writeFailingError = '';
        if (this._loginProblem?.problem === 'rejected') {
            this._loginProblem = null;
        }
        if (this._typeConflicts.size) {
            for (const id of ids) {
                this._typeConflicts.delete(id);
            }
        }
    }

    /**
     * Remember that InfluxDB refused a value of a datapoint because of the type of its field, for the system health
     * of admin, until a value of it is written
     *
     * @param id the datapoint
     * @param errorText the error of the write
     */
    noteTypeConflict(id: string, errorText: string): void {
        // bounded: admin takes at most 20 findings anyway
        if (!this._typeConflicts.has(id) && this._typeConflicts.size >= 100) {
            const oldest = this._typeConflicts.keys().next().value;
            if (oldest !== undefined) {
                this._typeConflicts.delete(oldest);
            }
        }
        this._typeConflicts.delete(id);
        this._typeConflicts.set(id, { error: typeConflictText(errorText), ts: Date.now() });
    }

    /** What the system health of admin gets: from memory, without asking InfluxDB */
    healthInput(): HealthInput {
        const typeConflicts: HealthInput['typeConflicts'] = [];
        for (const [id, conflict] of this._typeConflicts) {
            // a datapoint that is no longer logged writes nothing any more
            if (this._influxDPs[id]) {
                typeConflicts.push({ id, ...conflict });
            }
        }
        return {
            dbversion: this.config.dbversion,
            dbname: this.config.dbname,
            login: this._loginProblem,
            retentionError: this._retentionError,
            buffer:
                this._writeFailingSince && this._seriesBufferCounter > 0
                    ? {
                          count: this._seriesBufferCounter,
                          since: this._writeFailingSince,
                          error: this._writeFailingError || 'Not connected to InfluxDB',
                      }
                    : null,
            typeConflicts,
        };
    }

    /** While InfluxDB could not store points in time a moment ago, values are only buffered */
    isWriteBackoff(): boolean {
        return Date.now() < this._writeBackoffUntil;
    }

    /**
     * Put points back into the buffer after a failed write, to be written again with the next flush.
     *
     * Deliberately not addPointToSeriesBuffer(): with "seriesBufferMax" = 0 that writes the point directly
     * again, so a failed point was retried immediately, recursively, until it was discarded after 10
     * attempts within a few milliseconds (#574). And a flush that is triggered from within the write path
     * of a flush only hits the same problem again.
     *
     * @param id the datapoint the points belong to
     * @param points the points to write later
     */
    requeuePoints(id: string, points: ValuesForInflux[]): void {
        if (!points.length) {
            return;
        }
        this._seriesBuffer[id] ||= [];
        for (const point of points) {
            this._seriesBuffer[id].push(point);
        }
        this._seriesBufferCounter += points.length;
    }

    /**
     * Report a value that InfluxDB can not store - once per datapoint and reason.
     *
     * Adapters that deliver `null`, `NaN` or a string for a number datapoint do so on every update (some
     * every two seconds), and the value is skipped every time. Logging that on every state change makes
     * the ioBroker log unusable, so the first occurrence is logged and the repetitions go to debug.
     *
     * @param id datapoint the value belongs to
     * @param error the error thrown by pushHelper()
     */
    logSkipOnce(id: string, error: UnstorableValueError): void {
        const key = `${error.kind}:${id}`;
        if (this._warnedValueIDs.has(key)) {
            this.log.debug(error.message);
            return;
        }
        this._warnedValueIDs.add(key);
        this.log.info(`${error.message} (this message is logged only once per datapoint)`);
    }

    /**
     * Log whatever came out of a write: connection errors and unstorable values are throttled, everything
     * else is a real problem and is logged as before.
     *
     * @param id datapoint the value belongs to
     * @param error the caught error
     */
    logPushError(id: string, error: unknown): void {
        if (error instanceof UnstorableValueError) {
            this.logSkipOnce(id, error);
        } else if (isConnectionError(error)) {
            this.logConnectionError(error, `Cannot write value of ${id}`);
        } else {
            this.log.warn(`Cannot write value of ${id}: ${formatError(error)}`);
        }
    }

    /**
     * Log why the buffered points could not be written: an unreachable database is throttled, anything
     * else is a real error.
     *
     * @param error the caught error
     */
    logBufferError(error: unknown): void {
        if (isConnectionError(error)) {
            this.logConnectionError(error, 'Cannot store buffered series');
        } else {
            this.log.error(`Cannot store buffered series: ${formatError(error)}`);
        }
    }

    reconnect(): void {
        this.setConnected(false);
        this.stopPing();
        if (!this._reconnectTimeout) {
            this._reconnectTimeout = setTimeout(() => {
                this._reconnectTimeout = null;
                void this.connect();
            }, this.config.reconnectInterval as number);
        }
    }

    startPing(): void {
        this._pingInterval ||= setInterval(() => this.ping(), this.config.pingInterval as number);
    }

    stopPing(): void {
        if (this._pingInterval) {
            clearInterval(this._pingInterval);
            this._pingInterval = null;
        }
    }

    async ping(): Promise<void> {
        if (this._client?.ping && this.config.pingserver !== false) {
            try {
                const hosts = await this._client.ping();
                if (!hosts.some(host => host.online)) {
                    this.reconnect();
                } else {
                    this.log.debug('PING OK');
                }
            } catch (error) {
                this.logConnectionError(error, 'Error during ping, attempting reconnect');
                this.reconnect();
            }
        }
    }

    /** InfluxDB 1.x and 3.x are queried with InfluxQL, 2.x with Flux */
    isInfluxQL(): boolean {
        return this.config.dbversion === '1.x' || this.config.dbversion === '3.x';
    }

    async connect(): Promise<void> {
        if (!this.config.path) {
            this.config.path = '';
        } else if (this.config.path.startsWith('/')) {
            this.config.path = this.config.path.substring(1);
        }

        this.log.info(
            `Connecting ${this.config.protocol}://${this.config.host}:${this.config.port}/${this.config.dbversion === '1.x' ? '' : this.config.path || ''} ...`,
        );

        this.config.validateSSL = this.config.validateSSL !== undefined ? !!this.config.validateSSL : true;

        this.config.seriesBufferMax = parseInt(this.config.seriesBufferMax as string, 10) || 0;

        this.log.info(`Influx DB Version used: ${this.config.dbversion}`);

        switch (this.config.dbversion) {
            case '2.x':
                // eslint-disable-next-line no-control-regex
                if (/[\x00-\x08\x0E-\x1F\x80-\xFF]/.test(this.config.token)) {
                    this.log.error('Token error: Please re-enter the token in Admin. Stopping');
                    this._loginProblem = { problem: 'unreadable' };
                    return;
                }
                this._client = new DatabaseInfluxDB2x(
                    {
                        log: this.log,
                        host: this.config.host,
                        port: this.config.port,
                        protocol: this.config.protocol, // optional, default 'http'
                        database: this.config.dbname,
                        requestTimeout: this.config.requestTimeout as number,
                    },
                    {
                        path: this.config.path, // optional, default '/'
                        token: this.config.token,
                        organization: this.config.organization,
                        validateSSL: this.config.validateSSL,
                        useTags: this.config.usetags,
                    },
                );
                break;
            case '3.x':
                // eslint-disable-next-line no-control-regex
                if (/[\x00-\x08\x0E-\x1F\x80-\xFF]/.test(this.config.token)) {
                    this.log.error('Token error: Please re-enter the token in Admin. Stopping');
                    this._loginProblem = { problem: 'unreadable' };
                    return;
                }
                this._client = new DatabaseInfluxDB3x(
                    {
                        log: this.log,
                        host: this.config.host,
                        port: this.config.port,
                        protocol: this.config.protocol, // optional, default 'http'
                        database: this.config.dbname,
                        requestTimeout: this.config.requestTimeout as number,
                    },
                    {
                        path: this.config.path, // optional, for a reverse proxy
                        token: this.config.token,
                        validateSSL: this.config.validateSSL,
                        useTags: this.config.usetags,
                        syncWrites: this.config.syncWrites,
                    },
                );
                break;
            case '1.x':
            default: {
                // A password that was decrypted with a wrong secret contains control characters. Characters from
                // \x80-\xFF must be allowed: they are umlauts like "ä", "ö", "ü" or "ß" of a valid password
                // eslint-disable-next-line no-control-regex
                if (/[\x00-\x08\x0E-\x1F]/.test(this.config.password || '')) {
                    this._loginProblem = { problem: 'unreadable' };
                    return this.log.error('Password error: Please re-enter the password in Admin. Stopping');
                }

                this._client = new DatabaseInfluxDB1x(
                    {
                        log: this.log,
                        host: this.config.host,
                        port: this.config.port,
                        protocol: this.config.protocol, // optional, default 'http'
                        database: this.config.dbname,
                        requestTimeout: this.config.requestTimeout as number,
                    },
                    {
                        username: this.config.user,
                        // stored in plain text, so it must be passed unchanged (a "%" is a valid character)
                        password: this.config.password || '',
                        validateSSL: this.config.validateSSL,
                    },
                );
                break;
            }
        }

        if (this.config.pingserver === false) {
            this.log.info('Deactivated DB health checks (ping) via configuration');
        }
        if (!this._client) {
            this.log.error('No DB client created');
            return;
        }
        // aggregation points of the start (restored intervals) wait for the client: now they can be buffered
        this.writePendingAggregatedPoints();
        this.#storeRemembered();

        try {
            const dbNames: string[] = await this._client.getDatabaseNames();
            // InfluxDB took the login
            this._loginProblem = null;
            if (this.#isOwnDatabase) {
                // Before the first value can be written: with one single value the database would not count as new any
                // more, and the other host would never fill it
                this.#isNewDatabase ??=
                    !dbNames.includes(this.config.dbname) || !(await this.readMeasurements()).length;
            }
            this.setConnected(true); // ??? to early, move down?
            if (!dbNames.includes(this.config.dbname)) {
                await this._client.createDatabase(this.config.dbname);
            }

            // Check and potentially update retention policy
            try {
                await this._client.applyRetentionPolicyToDB(this.config.dbname, this.config.retention as number);
                this._retentionError = null;
            } catch (error) {
                // Ignore issues with creating/altering retention policy, as it might be due to insufficient permissions
                this.log.warn(formatError(error));
                this.noteRetentionError(error);
            }

            if (this.config.dbversion === '2.x' || this.config.dbversion === '3.x') {
                // For 2.x/3.x the connection is finalized inside checkMetaDataStorageType (after the
                // tags/fields compatibility check), so it can abort the start on a conflict.
                await this.checkMetaDataStorageType();
            } else {
                // For 1.x there is no metadata storage type check, so finalize the connection here.
                // (Previously startPing/processStartValues/"Connected!" only ran for 2.x.)
                this.setConnected(true);
                await this.processStartValues();
                this.log.info('Connected!');
                this.startPing();
            }
        } catch (error) {
            if (isAuthError(error)) {
                this._loginProblem = { problem: 'rejected', error: formatError(error) };
            }
            this.noteWriteFailing(error);
            // The reconnect loop retries forever, so an unreachable database must not repeat the same
            // line every reconnectInterval - that is what fills the log (and syslog) of a stopped DB.
            this.logConnectionError(error, 'Cannot connect to InfluxDB');
            this.reconnect();
        }
    }

    /**
     * Remember why the retention of the settings could not be set, for the system health of admin. Not for a lost
     * connection: the retention is set again with the next connect.
     *
     * @param error why
     */
    noteRetentionError(error: unknown): void {
        if (!isConnectionError(error)) {
            this._retentionError = formatError(error);
        }
    }

    async checkMetaDataStorageType(): Promise<void> {
        try {
            const storageType = await this._client?.getMetaDataStorageType();
            this.log.debug(`Storage type for metadata found in DB: ${storageType}`);
            if ((storageType === 'tags' && !this.config.usetags) || (storageType === 'fields' && this.config.usetags)) {
                this.log.error(
                    `Cannot use ${this.config.usetags ? 'tags' : 'fields'} for metadata (q, ack, from) since ` +
                        `the selected DB already uses ${storageType} instead. Please change your adapter configuration, or choose a DB ` +
                        `that already uses ${this.config.usetags ? 'tags' : 'fields'}, or is empty.`,
                );
                this.setConnected(false);
                await this.finish();
            } else {
                this.setConnected(true);
                await this.processStartValues();
                this.log.info('Connected!');
                this.startPing();
            }
        } catch (error) {
            if (isConnectionError(error)) {
                // Without this the adapter would stay disconnected: the outer connect() already
                // returned, so nobody else schedules a new attempt.
                this.logConnectionError(error, 'Error checking for metadata storage type');
                this.reconnect();
            } else {
                this.log.error(`Error checking for metadata storage type: ${formatError(error)}`);
            }
        }
    }

    async processStartValues(): Promise<void> {
        if (this.#isOwnDatabase) {
            // only the first call does something
            getPair(this)?.syncRecords?.(this.#createRecordStore());
        }
        if (this.#isReplayed) {
            // what this host has remembered should not stay in the memory of a single host any longer
            this.#isReplayed = false;
            void this.storeBufferedSeries().catch(e => this.logBufferError(e));
        }
        // start values are written only once: a reconnect must not log them again
        const tasks = this._tasksStart.splice(0);
        for (const taskId of tasks) {
            if (taskId && this._influxDPs[taskId]?.changesOnly) {
                await this.pushHistory(taskId, this._influxDPs[taskId].state, true);
            }
        }
    }

    async getRetention(msg: ioBroker.Message): Promise<void> {
        this.log.debug('getRetention invoked, checking DB');
        try {
            const result = await this._client?.getRetentionPolicyForDB(this.config.dbname);
            this.sendTo(msg.from, msg.command, { result }, msg.callback);
        } catch (error) {
            this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
        }
    }

    getDockerConfigInflux(config: InfluxDBAdapterConfig): ContainerConfig {
        config.dockerInflux ||= {
            enabled: true,
        };
        // docker run -d -p 8086:8086 \
        //   -v $PWD/data:/var/lib/influxdb2 \
        //   -v $PWD/config:/etc/influxdb2 \
        //   -e DOCKER_INFLUXDB_INIT_MODE=setup \
        //   -e DOCKER_INFLUXDB_INIT_USERNAME=my-user \
        //   -e DOCKER_INFLUXDB_INIT_PASSWORD=my-password \
        //   -e DOCKER_INFLUXDB_INIT_ORG=my-org \
        //   -e DOCKER_INFLUXDB_INIT_BUCKET=my-bucket \
        //   influxdb:2
        config.dbversion = '2.x';
        config.dockerInflux.port = parseInt((config.dockerInflux.port as string) || '8086', 10) || 8086;
        config.protocol = 'http';
        const influxDockerConfig: ContainerConfig = {
            iobEnabled: true,
            iobStopOnUnload: true,
            removeOnExit: true,

            // influxdb image: https://hub.docker.com/_/influxdb. Only version 2 is supported
            image: 'influxdb:2',
            ports: [
                {
                    hostPort: config.dockerInflux.port,
                    containerPort: 8086,
                    hostIP: config.dockerInflux.bind || '127.0.0.1', // only localhost to disable authentication and https safely
                },
            ],
            mounts: [
                {
                    source: 'flux_data',
                    target: '/var/lib/influxdb2',
                    type: 'volume',
                    iobBackup: true,
                },
                {
                    source: 'flux_config',
                    target: '/etc/influxdb2',
                    type: 'volume',
                },
            ],
            networkMode: true, // take default name iob_influxdb_<instance>
            // influxdb v2 requires some environment variables to be set on first start
            environment: {
                DOCKER_INFLUXDB_INIT_MODE: 'setup',
                DOCKER_INFLUXDB_INIT_USERNAME: 'iobroker',
                DOCKER_INFLUXDB_INIT_PASSWORD: 'iobroker',
                DOCKER_INFLUXDB_INIT_BUCKET: 'iobroker',
                DOCKER_INFLUXDB_INIT_ORG: 'iobroker',
                DOCKER_INFLUXDB_INIT_ADMIN_TOKEN: dockerDefaultToken,
            },
        };
        config.token = influxDockerConfig.environment!.DOCKER_INFLUXDB_INIT_ADMIN_TOKEN;
        config.organization = influxDockerConfig.environment!.DOCKER_INFLUXDB_INIT_ORG;

        return influxDockerConfig;
    }

    /**
     * Take the login (1.x) or the token (2.x/3.x) from the central credential `config.credentialId`
     *
     * @param config the configuration to fill, `user`/`password` or `token` are overwritten
     * @returns the error text, or null if the credential was taken over
     */
    async applyCredential(config: InfluxDBAdapterConfig): Promise<string | null> {
        const id = config.credentialId!;
        if (!Credentials?.getCredentials) {
            return `The credential "${id}" cannot be read: the installed @iobroker/adapter-core has no central credential storage. Please update the adapter or enter the login in the instance settings`;
        }
        let info: CredentialInfo | null | undefined;
        try {
            info = await Credentials.getCredentials(this, id);
        } catch (e) {
            return `Cannot read the credential "${id}": ${formatError(e)}`;
        }
        // getCredentials() returns { id, name, type, values }, the fields are in `values`
        const values = info?.values;
        if (!values) {
            return `The credential "${id}" was not found`;
        }
        if (config.dbversion === '1.x') {
            if (!values.login) {
                return `The credential "${id}" has no login`;
            }
            config.user = values.login;
            config.password = values.password || '';
        } else {
            const token = values.key || values.password;
            if (!token) {
                return `The credential "${id}" has no key or password to use as token`;
            }
            config.token = token;
        }
        this.log.info(`Using the credential "${info?.name || id}"`);
        return null;
    }

    async testConnection(msg: ioBroker.Message): Promise<void> {
        if (!msg?.message || !isObject(msg.message.config)) {
            return this.sendTo(msg.from, msg.command, { error: 'Invalid test configuration.' }, msg.callback);
        }
        const config: InfluxDBAdapterConfig = msg.message.config;
        // Do NOT log the full message: msg.message.config contains the DB password/token in clear text.
        this.log.debug(
            `testConnection: dbversion=${config.dbversion} ${config.protocol}://${config.host}:${config.port} db=${config.dbname} (credentials redacted)`,
        );
        config.port = parseInt(config.port as string, 10) || 0;
        config.requestTimeout = parseInt(config.requestTimeout as string) || 30000;
        // Only the "Test connection" button of Admin sends the password URI-encoded, the stored one is plain text
        try {
            config.password = decodeURIComponent(config.password || '');
        } catch {
            // keep raw
        }
        if (config.credentialId && !config.dockerInflux?.enabled) {
            const error = await this.applyCredential(config);
            if (error) {
                return this.sendTo(msg.from, msg.command, { error }, msg.callback);
            }
        }

        let timeout: NodeJS.Timeout | null = null;
        try {
            timeout = setTimeout(() => {
                timeout = null;
                this.sendTo(msg.from, msg.command, { error: 'connect timeout' }, msg.callback);
            }, 5000);

            let lClient;
            this.log.debug(`TEST DB Version: ${config.dbversion}`);
            let dockerCreated = false;
            let dockerManager: DockerManagerOfOwnContainers | undefined;
            if (config.dockerInflux?.enabled) {
                // Start docker container if not running and then stop it
                const influxDockerConfig: ContainerConfig = this.getDockerConfigInflux(config);
                dockerManager = this.getPluginInstance('docker')?.getDockerManager();
                if (!dockerManager) {
                    dockerCreated = true;
                    influxDockerConfig.removeOnExit = true;
                    dockerManager = new DockerManagerOfOwnContainers(
                        {
                            logger: {
                                level: 'silly',
                                silly: this.log.silly.bind(this.log),
                                debug: this.log.debug.bind(this.log),
                                info: this.log.info.bind(this.log),
                                warn: this.log.warn.bind(this.log),
                                error: this.log.error.bind(this.log),
                            },
                            adapterDir: `${__dirname}/../`,
                            namespace: this.namespace,
                        },
                        [influxDockerConfig],
                    );
                }
            }
            config.dbname ||= 'iobroker';

            switch (config.dbversion) {
                case '3.x':
                    this.log.info('Connecting to InfluxDB 3');
                    lClient = new DatabaseInfluxDB3x(
                        {
                            log: this.log,
                            host: config.host,
                            port: config.port,
                            protocol: config.protocol, // optional, default 'http'
                            database: config.dbname,
                            requestTimeout: config.requestTimeout,
                        },
                        {
                            path: config.path,
                            token: config.token,
                            validateSSL: config.validateSSL,
                            useTags: config.usetags,
                            syncWrites: config.syncWrites,
                        },
                    );
                    break;
                case '2.x':
                    this.log.info('Connecting to InfluxDB 2');
                    lClient = new DatabaseInfluxDB2x(
                        {
                            log: this.log,
                            host: config.host,
                            port: config.port,
                            protocol: config.protocol, // optional, default 'http'
                            database: config.dbname,
                            requestTimeout: config.requestTimeout,
                        },
                        {
                            path: config.path, // optional, default '/'
                            token: config.token,
                            organization: config.organization,
                            validateSSL: config.validateSSL,
                            useTags: config.usetags,
                        },
                    );
                    break;
                default:
                case '1.x':
                    lClient = new DatabaseInfluxDB1x(
                        {
                            log: this.log,
                            host: config.host,
                            port: config.port, // optional, default 8086
                            protocol: config.protocol, // optional, default 'http'
                            database: config.dbname,
                            requestTimeout: config.requestTimeout,
                        },
                        {
                            username: config.user,
                            password: config.password,
                            validateSSL: config.validateSSL,
                        },
                    );
                    break;
            }

            try {
                await lClient.getDatabaseNames();
                if (timeout) {
                    clearTimeout(timeout);
                    timeout = null;
                    return this.sendTo(msg.from, msg.command, { error: null }, msg.callback);
                }
            } catch (error) {
                if (timeout) {
                    clearTimeout(timeout);
                    timeout = null;
                    return this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
                }
            }
            if (dockerCreated && dockerManager) {
                try {
                    await dockerManager.destroy();
                } catch (e) {
                    this.log.error(`Cannot stop docker container: ${formatError(e)}`);
                }
            }
        } catch (error) {
            if (timeout) {
                clearTimeout(timeout);
                timeout = null;
            }
            // The driver package is loaded lazily, and a missing one shows up as a TypeError here.
            // (Comparing the formatted text would break as soon as the wording changes.)
            if (error instanceof TypeError && error.message.includes('undefined is not a function')) {
                this.sendTo(
                    msg.from,
                    msg.command,
                    { error: 'Node.js DB driver could not be installed.' },
                    msg.callback,
                );
                return;
            }
            this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
        }
    }

    async destroyDB(msg: ioBroker.Message): Promise<void> {
        if (!this._client) {
            this.sendTo(msg.from, msg.command, { error: 'Not connected' }, msg.callback);
            return;
        }
        try {
            await this._client.dropDatabase(this.config.dbname);

            // tests need a clear database at start
            if (!msg.message?.noRestart) {
                this.sendTo(msg.from, msg.command, { error: null }, msg.callback);
                // restart adapter
                setTimeout(() => {
                    void this.getForeignObject(`system.adapter.${this.namespace}`, (error, obj) => {
                        if (!error) {
                            if (obj) {
                                void this.setForeignObject(obj._id, obj);
                            }
                        } else {
                            this.log.error(`Cannot read object "system.adapter.${this.namespace}": ${error}`);
                            void this.stop?.();
                        }
                    });
                }, 2000);
            } else {
                // create db
                await this._client.createDatabase(this.config.dbname);
                try {
                    await this._client.applyRetentionPolicyToDB(this.config.dbname, this.config.retention as number);
                    this._retentionError = null;
                } catch (error) {
                    // Ignore issues with creating/altering retention policy, as it might be due to insufficient permissions
                    this.log.warn(formatError(error));
                    this.noteRetentionError(error);
                }

                if (this.config.dbversion === '2.x' || this.config.dbversion === '3.x') {
                    await this.checkMetaDataStorageType();
                }
                this.sendTo(msg.from, msg.command, { error: null }, msg.callback);
            }
        } catch (error) {
            this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
        }
    }

    /**
     * Answer `aggregate` or `lastChange` of the shared catalog of sendTo commands (family history): computed from the
     * stored values, read with the own `getHistory` (as a message to this instance, so getHistory stays as it is)
     */
    async answerStandard(
        msg: ioBroker.Message,
        command: (message: unknown, source: ValueSource) => Promise<StandardAnswer>,
    ): Promise<void> {
        const answer = await command(msg.message, {
            read: readThroughGetHistory(message =>
                this.sendToAsync(this.namespace, 'getHistory', message, { timeout: STANDARD_TIMEOUT }),
            ),
            unit: async id =>
                ((await this.getForeignObjectAsync(id))?.common as ioBroker.StateCommon | undefined)?.unit,
        });
        if (msg.callback) {
            this.sendTo(msg.from, msg.command, answer, msg.callback);
        }
    }

    async processMessage(msg: ioBroker.Message): Promise<void> {
        this.log.debug(`Incoming message ${msg.command} from ${msg.from}`);
        this.config.dbname ||= 'iobroker';
        const change = this.#isOwnDatabase && msg.from !== OTHER_HOST ? getChange(msg.command, msg.message) : null;
        if (change) {
            getPair(this)?.changeRecords?.(change);
        }
        try {
            if (msg.command === 'help') {
                // what the instance answers, for AI agents and script authors; needs no connection
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, { help: HELP, commands: COMMANDS }, msg.callback);
                }
            } else if (msg.command === 'features') {
                const supportedFeatures = [
                    'update',
                    'delete',
                    'deleteRange',
                    'deleteAll',
                    'storeState',
                    'getDatapoints',
                    'getRawEntries',
                    'getDpStatistics',
                    'cleanupOrphaned',
                ];
                if (this.config.dbversion === '3.x') {
                    // InfluxDB 3 deletes whole tables only. `update` rewrites a point in place, which works
                    // as long as q/ack/from are fields: as tags they would be part of the series key
                    return this.sendTo(
                        msg.from,
                        msg.command,
                        {
                            supportedFeatures: supportedFeatures.filter(
                                feature =>
                                    feature !== 'delete' &&
                                    feature !== 'deleteRange' &&
                                    (feature !== 'update' || !this.config.usetags),
                            ),
                        },
                        msg.callback,
                    );
                }
                // The supported features are identical for InfluxDB 1.x and 2.x
                this.sendTo(msg.from, msg.command, { supportedFeatures }, msg.callback);
            } else if (msg.command === 'getHealth') {
                // the system health of admin: from what the adapter knows, without asking InfluxDB
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, healthFindings(this.healthInput()), msg.callback);
                }
            } else if (msg.command === 'update') {
                await this.updateState(msg);
            } else if (msg.command === 'delete') {
                await this.deleteStateFromDB(msg);
            } else if (msg.command === 'deleteAll') {
                await this.deleteStateAll(msg);
            } else if (msg.command === 'deleteRange') {
                await this.deleteStateFromDB(msg);
            } else if (msg.command === 'storeState') {
                await this.storeState(msg);
            } else if (msg.command === 'getHistory') {
                if (this.isInfluxQL()) {
                    await this.getHistoryV1(msg);
                } else {
                    await this.getHistoryV2(msg);
                }
            } else if (msg.command === 'aggregate') {
                await this.answerStandard(msg, aggregate);
            } else if (msg.command === 'lastChange') {
                await this.answerStandard(msg, lastChange);
            } else if (msg.command === 'test') {
                await this.testConnection(msg);
            } else if (msg.command === 'destroy') {
                await this.destroyDB(msg);
            } else if (msg.command === 'query') {
                switch (this.config.dbversion) {
                    case '2.x':
                        // Influx 2.x uses Flux instead of InfluxQL,
                        // so for multiple statements there is no delimiter by default, so we introduce ;
                        await this.multiQuery(msg);
                        break;
                    case '1.x':
                    case '3.x': // InfluxDB 3 is queried with InfluxQL, too
                    default:
                        await this.query(msg);
                        break;
                }
            } else if (msg.command === 'getConflictingPoints') {
                this.getConflictingPoints(msg);
            } else if (msg.command === 'resetConflictingPoints') {
                this.resetConflictingPoints(msg);
            } else if (msg.command === 'flushBuffer') {
                const id = msg.message ? msg.message.id : undefined;
                this.log.debug(`Flushing buffer for ${id || 'all'}`);
                try {
                    // a periodic flush may be writing right now: the caller expects its points stored, too
                    await this._flushInFlight;
                    await this.storeBufferedSeries(id);
                    if (msg.callback) {
                        this.sendTo(msg.from, msg.command, { error: null }, msg.callback);
                    }
                } catch (error) {
                    if (msg.callback) {
                        this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
                    }
                }
            } else if (msg.command === 'enableHistory') {
                this.enableHistory(msg);
            } else if (msg.command === 'disableHistory') {
                this.disableHistory(msg);
            } else if (msg.command === 'getEnabledDPs') {
                this.getEnabledDPs(msg);
            } else if (msg.command === 'getAggregationStatus') {
                const now = Date.now();
                const aggregations: { [id: string]: ReturnType<Aggregator['status']> } = {};
                for (const [id, aggregator] of this._aggregators) {
                    aggregations[id] = aggregator.status(now);
                }
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, { now, aggregations }, msg.callback);
                }
            } else if (msg.command === 'stopInstance') {
                void this.finish(() => {
                    if (msg.callback) {
                        this.sendTo(msg.from, msg.command, 'stopped', msg.callback);
                        setTimeout(() => this.terminate(), 200);
                    }
                });
            } else if (msg.command === 'getRetention') {
                await this.getRetention(msg);
            } else if (msg.command === 'getDatapoints') {
                await this.getDatapoints(msg);
            } else if (msg.command === 'getRawEntries') {
                await this.getRawEntries(msg);
            } else if (msg.command === 'getDpStatistics') {
                await this.getDpStatistics(msg);
            } else if (msg.command === 'cleanupOrphaned') {
                await this.cleanupOrphaned(msg);
            }
        } catch (error) {
            this.log.error(`Cannot process message ${msg.command}: ${formatError(error)}`);
            if (msg.callback) {
                this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
            }
        }
    }

    getConflictingPoints(msg: ioBroker.Message): void {
        return this.sendTo(msg.from, msg.command, { conflictingPoints: this._conflictingPoints }, msg.callback);
    }

    resetConflictingPoints(msg: ioBroker.Message): void {
        const resultMsg = { reset: true, conflictingPoints: this._conflictingPoints };
        this._conflictingPoints = {};
        return this.sendTo(msg.from, msg.command, resultMsg, msg.callback);
    }

    async main(): Promise<void> {
        // Writing the own instance object makes js-controller restart the instance, so nothing
        // else may be started before. It only writes when something differs, i.e. once after
        // grafana was switched on or off or its address was changed.
        if (await this.updateGrafanaSettings()) {
            this.log.info('The settings of Grafana were updated, the instance restarts');
            return;
        }

        if (this.config.credentialId && !this.config.dockerInflux?.enabled) {
            const id = this.config.credentialId;
            if (Credentials?.getCredentials && Credentials.subscribeCredentials) {
                try {
                    await Credentials.subscribeCredentials(this, id, () => {
                        this.log.info(`Credentials "${id}" were changed. Restarting...`);
                        this.restart();
                    });
                } catch (e) {
                    this.log.error(`Cannot subscribe to the credential "${id}": ${formatError(e)}`);
                }
            }
            const error = await this.applyCredential(this.config);
            if (error) {
                this.log.error(`${error}. Not connecting to the database`);
                return;
            }
        }

        this.config.dbname ||= 'iobroker';
        this.config.port = parseInt(this.config.port as string, 10) || 0;
        if (this.config.relogLastValueOnStart === undefined) {
            this.config.relogLastValueOnStart = true;
        } else if (this.config.relogLastValueOnStart === 'false') {
            this.config.relogLastValueOnStart = false;
        }
        // set default history if not yet set
        const obj = await this.getForeignObjectAsync('system.config');
        if (obj?.common && !obj.common.defaultHistory && getPair(this)?.role !== 'slave') {
            obj.common.defaultHistory = this.namespace;
            this.setForeignObject('system.config', obj, error => {
                if (error) {
                    this.log.error(`Cannot set default history instance: ${error}`);
                } else {
                    this.log.info(`Set default history instance to "${this.namespace}"`);
                }
            });
        }

        this.setConnected(false);

        this.config.reconnectInterval = parseInt(this.config.reconnectInterval as string, 10) || 10000;
        this.config.pingInterval = parseInt(this.config.pingInterval as string, 10) || 15000;

        if (this.config.round !== null && this.config.round !== undefined && this.config.round !== '') {
            this.config.round = parseInt(this.config.round as string, 10);
            if (!isFinite(this.config.round) || this.config.round < 0) {
                this.config.round = null;
                this.log.info(`Invalid round value: ${this.config.round} - ignore, do not round values`);
            } else {
                this.config.round = Math.pow(10, this.config.round);
            }
        } else {
            this.config.round = null;
        }
        this.config.changesRelogInterval = parseNumber(this.config.changesRelogInterval, 0);
        if (this.config.changesRelogInterval !== null && this.config.changesRelogInterval !== undefined) {
            if (this.config.changesRelogInterval > 2147483) {
                this.log.warn(
                    'changesRelogInterval was configured too high. Please correct this in the settings. Set to 2147483 seconds (max. value).',
                );
                this.config.changesRelogInterval = 2147483;
            }
        }
        this.config.seriesBufferFlushInterval = Math.min(
            parseInt(this.config.seriesBufferFlushInterval as string, 10) || 600,
            MAX_TIMER_SECONDS,
        );
        this.config.requestTimeout = parseInt(this.config.requestTimeout as string, 10) || 30000;
        this.config.changesMinDelta = parseNumber(this.config.changesMinDelta.toString().replace(/,/g, '.'), 0);

        if (this.config.blockTime !== null && this.config.blockTime !== undefined) {
            this.config.blockTime = parseInt(this.config.blockTime as string, 10) || 0;
        } else {
            if (this.config.debounce !== null && this.config.debounce !== undefined) {
                this.config.debounce = parseInt(this.config.debounce as string, 10) || 0;
            } else {
                this.config.debounce = 0;
            }
        }
        this.config.debounceTime = parseNumber(this.config.debounceTime, 0);

        this.config.retention = parseInt(this.config.retention as string, 10) || 0;
        if (this.config.retention === -1) {
            // Custom timeframe
            this.config.retention = (parseInt(this.config.customRetentionDuration as string, 10) || 0) * 24 * 60 * 60;
        }

        if (this.instance !== 0) {
            this._cacheFile = this._cacheFile.replace(/\.json$/, `_${this.instance}.json`);
        }
        this.#selectCacheFile();
        // analyse if by the last stop the values were cached into file
        try {
            if (statSync(this._cacheFile).isFile()) {
                const fileContent = readFileSync(this._cacheFile, 'utf-8');
                const tempData = JSON.parse(fileContent);

                if (tempData.seriesBuffer) {
                    // the file may come from an older version (4.x wrapped every point in an array)
                    const { series, count, dropped } = normalizeSeriesBuffer(tempData.seriesBuffer);
                    this._seriesBuffer = series;
                    this._seriesBufferCounter = count;
                    if (dropped) {
                        this.log.warn(`Dropped ${dropped} unusable buffered points from last exit`);
                    }
                }
                if (tempData.conflictingPoints) {
                    this._conflictingPoints = tempData.conflictingPoints;
                }
                if (tempData.aggregates && typeof tempData.aggregates === 'object') {
                    this._restoredAggregates = tempData.aggregates;
                }
                this.log.info(
                    `Buffer initialized with data for ${this._seriesBufferCounter} points and ${Object.keys(this._conflictingPoints).length} conflicts from last exit`,
                );
                unlinkSync(this._cacheFile);
            }
        } catch {
            this.log.info('No stored data from last exit found');
        }

        // Subscribe to the objects before the custom settings are read: a datapoint that is enabled in between,
        // e.g. by enableHistory while the instance starts, would be missing in the view, and its change would not
        // be delivered. The changes are queued until the settings are applied, so an older value of the view
        // cannot overwrite a newer change.
        this._pendingObjectChanges = [];
        await this.subscribeForeignObjectsAsync('*');

        // read all custom settings
        const doc = await this.getObjectViewAsync('system', 'custom', {});
        const remembered = getPair(this)?.takeChanges?.() ?? {};

        if (doc?.rows) {
            const l = doc.rows.length;
            for (let i = 0; i < l; i++) {
                if (doc.rows[i].value) {
                    const item: {
                        id: string;
                        value: {
                            [key: `${string}.${number}`]: InfluxDbCustomConfigTyped;
                        };
                    } = doc.rows[i];
                    let id = item.id;
                    const realId = id;
                    if (!item.value[this.namespace]?.enabled) {
                        continue;
                    }
                    if (item.value[this.namespace]?.aliasId) {
                        this._aliasMap[id] = item.value[this.namespace].aliasId;
                        this.log.debug(`Found Alias: ${id} --> ${this._aliasMap[id]}`);
                        id = this._aliasMap[id];
                    }
                    this._influxDPs[id] = normalizeStateConfig(
                        item.value[this.namespace] as unknown as InfluxDbCustomConfig,
                        this.config,
                        this.log,
                        realId,
                    ) as SavedInfluxDbCustomConfig;
                    this._influxDPs[id].config = JSON.stringify(item.value[this.namespace]);
                    this.log.debug(`enabled logging of ${id}, Alias=${id !== realId} points now activated`);

                    this._influxDPs[id].realId = realId;
                    this.setupAggregator(id);
                    const changes = remembered[realId];
                    if (changes) {
                        // it goes on without a start value
                        this.#remembered.set(id, changes);
                        if (!changes.before && !changes.states.length) {
                            const state = await this.getForeignStateAsync(realId);
                            // the changes can arrive meanwhile
                            if (state && !changes.states.length) {
                                changes.before = state;
                            }
                        }
                    } else {
                        await this.writeInitialValue(realId, id);
                    }
                }
            }
        }

        // If we have less than 20 datapoints, subscribe individually, else subscribe to all
        if (Object.keys(this._influxDPs).length < 20) {
            this.log.info(`subscribing to ${Object.keys(this._influxDPs).length} datapoints`);
            for (const _id in this._influxDPs) {
                if (Object.prototype.hasOwnProperty.call(this._influxDPs, _id)) {
                    this.subscribeForeignStates(this._influxDPs[_id].realId);
                }
            }
        } else {
            this.log.debug(
                `subscribing to all datapoints as we have ${Object.keys(this._influxDPs).length} datapoints to log`,
            );
            this._subscribeAll = true;
            this.subscribeForeignStates('*');
        }

        const pendingObjectChanges = this._pendingObjectChanges || [];
        this._pendingObjectChanges = null;
        for (const change of pendingObjectChanges) {
            this.onObjectChange(change.id, change.obj);
        }

        if (this.config.dockerInflux?.enabled) {
            this.config.dbversion = '2.x';
            this.config.dockerInflux.port = parseInt((this.config.dockerInflux.port as string) || '8086', 10) || 8086;
            this.config.protocol = 'http';
            this.config.token = dockerDefaultToken;
            this.config.organization = 'iobroker';
        }

        if (this.config.dockerGrafana?.enabled) {
            this.prepareDockerConfigGrafana();
        }

        // The grafana service is labeled with `iobWaitForReady`, so the plugin starts *no*
        // container of this instance before this call - not even influx. It therefore has to
        // happen whenever influx is switched on, with or without grafana. Grafana alone is never
        // started, see updateGrafanaSettings().
        if (this.config.dockerInflux?.enabled) {
            // Inform docker plugin about grafana provisioning folder is ready
            void this.getPluginInstance('docker')
                ?.instanceIsReady()
                .catch((e: unknown) => this.log.error(`Cannot start the docker containers: ${formatError(e)}`));
        }
        void this.registerUsedPorts();

        void this.connect();

        if (!this._client) {
            // there is nothing to store it in, see the error in the log
            this.#remembered.clear();
        }

        if (this._client) {
            // store all buffered data every x seconds to not lost the data
            this._seriesBufferChecker = setInterval(() => {
                this._seriesBufferFlushPlanned = true;
                void this.storeBufferedSeries().catch(e => this.logBufferError(e));
            }, this.config.seriesBufferFlushInterval * 1000);
        }
    }

    /**
     * The host ports this instance occupies: only those of the containers it starts itself.
     *
     * `native.port` is the port of the database the adapter connects to, it does not listen on it. That is why
     * `common.declareUsedResources` is set: js-controller would otherwise register it as used by this instance.
     * The addresses are the defaults of `docker-compose.yaml`, where an empty bind means localhost.
     */
    private usedPorts(): TcpPortResource[] {
        const ports: TcpPortResource[] = [];
        // an unset or wildcard bind is the registry's default anyway
        const bindOf = (bind: string | undefined): string | undefined =>
            bind === '0.0.0.0' ? undefined : bind || '127.0.0.1';
        if (this.config.dockerInflux?.enabled) {
            ports.push({
                port: parseInt(this.config.dockerInflux.port as string, 10) || 8086,
                bind: bindOf(this.config.dockerInflux.bind),
            });
        }
        if (this.config.dockerGrafana?.enabled) {
            ports.push({
                port: parseInt(this.config.dockerGrafana.port as string, 10) || 3000,
                bind: bindOf(this.config.dockerGrafana.bind),
            });
        }
        return ports;
    }

    /** The exclusive-resource API of js-controller 8, or null if the controller does not have it */
    private resourceRegistry(): ResourceRegistry | null {
        const registry = this as unknown as ResourceRegistry;
        return typeof registry.registerUsedResource === 'function' ? registry : null;
    }

    /**
     * Reports the ports of the docker containers to js-controller (>= 8), so they show up as occupied.
     * Before, it warns if another instance holds one of them: the container would not start then.
     */
    async registerUsedPorts(): Promise<void> {
        const registry = this.resourceRegistry();
        if (!registry) {
            return;
        }
        for (const data of this.usedPorts()) {
            if (registry.checkUsedResource) {
                try {
                    const holders = await registry.checkUsedResource('tcpPort', data);
                    if (holders.length) {
                        this.log.warn(
                            `Port ${data.port} is already used by ${holders.map(h => h.instance).join(', ')}. The docker container will probably not start.`,
                        );
                    }
                } catch (e) {
                    this.log.debug(`Cannot check if port ${data.port} is free: ${formatError(e)}`);
                }
            }
            try {
                await registry.registerUsedResource('tcpPort', data);
            } catch (e) {
                this.log.warn(`Cannot register port ${data.port} as used: ${formatError(e)}`);
            }
        }
    }

    /**
     * Switches Grafana off if InfluxDB does not run in docker, and shows the Grafana running in docker as
     * link on the intro page and in the instance list of admin.
     *
     * Grafana is only useful next to the InfluxDB container: its data source points to that container. The
     * admin dialog hides the checkbox of Grafana once InfluxDB in docker is switched off, but the stored value
     * stays. It has to be corrected in the instance object and not only in `this.config`: the docker plugin reads
     * the object, and it only stops a container that still runs if the stored value is `false`.
     *
     * Admin can neither hide a link depending on the configuration nor resolve a nested native attribute
     * like `dockerGrafana.port` itself, so the link is written into `common.localLinks` of the instance.
     *
     * @returns true if the instance object was changed - js-controller restarts the instance then
     */
    async updateGrafanaSettings(): Promise<boolean> {
        const switchOff = !!this.config.dockerGrafana?.enabled && !this.config.dockerInflux?.enabled;
        if (switchOff) {
            // Also if the object cannot be written: grafana must not be started in this run
            this.config.dockerGrafana!.enabled = false;
        }
        const instanceObj = await this.getForeignObjectAsync(`system.adapter.${this.namespace}`);
        if (!instanceObj?.common || getPair(this)?.role === 'slave') {
            return false; // only the master of a redundant pair can write objects
        }
        const localLinks: Record<string, any> = { ...((instanceObj.common.localLinks as Record<string, any>) || {}) };
        let link: Record<string, any> | undefined;
        if (this.config.dockerGrafana?.enabled) {
            const port = parseInt(this.config.dockerGrafana.port as string, 10) || 3000;
            const bind = this.config.dockerGrafana.bind;
            // `%ip%` lets admin find the address of the host that is reachable from the browser
            const host = !bind || bind === '0.0.0.0' || bind === '::' ? '%ip%' : bind;
            link = {
                link: `http://${host}:${port}/`,
                name: 'Grafana',
                description: {
                    en: 'Dashboards for the data in InfluxDB. Login: admin / iobroker',
                    de: 'Dashboards für die Daten in InfluxDB. Login: admin / iobroker',
                    ru: 'Дашборды для данных в InfluxDB. Логин: admin / iobroker',
                },
                color: '#F46800',
                intro: true,
            };
        }
        if (!switchOff && JSON.stringify(localLinks.grafana) === JSON.stringify(link)) {
            return false;
        }
        if (switchOff && instanceObj.native?.dockerGrafana) {
            this.log.info('Grafana in Docker is switched off, because InfluxDB does not run in Docker');
            instanceObj.native.dockerGrafana.enabled = false;
        }
        if (link) {
            localLinks.grafana = link;
        } else {
            delete localLinks.grafana;
        }
        if (Object.keys(localLinks).length) {
            instanceObj.common.localLinks = localLinks;
        } else {
            delete instanceObj.common.localLinks;
        }
        try {
            await this.setForeignObjectAsync(instanceObj._id, instanceObj);
        } catch (e) {
            this.log.warn(`Cannot update the settings of Grafana: ${formatError(e)}`);
            return false;
        }
        return true;
    }

    prepareDockerConfigGrafana(): void {
        // ensure that the folders exist
        const provisioningFolder = join(__dirname, 'grafana-provisioning', 'datasources');
        if (!existsSync(provisioningFolder)) {
            mkdirSync(provisioningFolder, { recursive: true });
        }
        // Grafana reaches InfluxDB over the shared docker network, not over the host:
        // - the host is the name of the influx container, which is the default name of the
        //   instance because the compose file declares `container_name: true` for that service
        // - the port is the one *inside* the container and therefore always 8086. The configured
        //   `dockerInflux.port` is only published on the host and would be the wrong one here as
        //   soon as the user changes it
        writeFileSync(
            join(__dirname, 'grafana-provisioning', 'datasources', 'datasource.yml'),
            `apiVersion: 1

datasources:
  - name: InfluxDB
    type: influxdb
    access: proxy
    url: http://iob_${this.namespace.replace(/[-.]/g, '_')}:8086
    jsonData:
      version: Flux
      organization: iobroker
      defaultBucket: iobroker
    secureJsonData:
      token: ${dockerDefaultToken}  
    isDefault: true
`,
        );
    }

    /** The options of the aggregation of a datapoint, null if it has none */
    aggregatorOptions(settings: InfluxDbCustomConfigTyped | undefined): AggregatorOptions | null {
        if (!settings?.aggregateInterval) {
            return null;
        }
        return {
            interval: settings.aggregateInterval * 1000,
            method: settings.aggregateMethod,
            writeInterval: settings.aggregateWriteInterval * 1000,
            maxHold: settings.aggregateMaxHold * 1000,
            integralDivisor: settings.aggregateIntegralDivisor,
            grace: settings.aggregateGrace * 1000,
        };
    }

    /**
     * Create, adapt or remove the aggregation of a datapoint after its settings were (re)read.
     *
     * @param id the ID the datapoint is logged as (alias ID if set)
     * @param formerId the ID it was logged as before (an alias may have changed)
     */
    setupAggregator(id: string, formerId: string = id): void {
        const options = this.aggregatorOptions(this._influxDPs[id]);
        const existing = this._aggregators.get(formerId);
        if (formerId !== id && existing) {
            // other measurement: finish the old one
            this.removeAggregator(formerId);
        }
        const current = this._aggregators.get(id);

        if (!options) {
            if (current) {
                this.removeAggregator(id);
            }
            return;
        }

        if (current?.isCompatible(options)) {
            current.updateOptions(options);
        } else {
            const aggregator = new Aggregator(options);
            if (current) {
                // interval or method changed: write what the old one has, continue the held value
                const snapshot = current.snapshot(Date.now());
                this.removeAggregator(id);
                if (snapshot.lastVal !== null && snapshot.lastTs !== null) {
                    aggregator.seed(snapshot.lastTs, snapshot.lastVal);
                }
            } else if (this._restoredAggregates[id]) {
                const snapshot = this._restoredAggregates[id];
                delete this._restoredAggregates[id];
                if (aggregator.restore(snapshot)) {
                    this.log.info(
                        `aggregation[${id}] restored bucket=${snapshot.bucket ? snapshot.bucket.start : 'none'} lastTs=${snapshot.lastTs} savedAt=${snapshot.savedAt}`,
                    );
                } else {
                    this.log.info(`aggregation[${id}] state of last stop discarded (settings changed)`);
                }
            }
            this._aggregators.set(id, aggregator);
        }
        this.log.info(
            `aggregation[${id}] enabled interval=${options.interval / 1000}s method=${options.method} write=${options.writeInterval / 1000}s maxHold=${options.maxHold / 1000}s divisor=${options.integralDivisor} grace=${options.grace / 1000}s`,
        );
        this.startAggregateTicker();
    }

    /** Stop the aggregation of a datapoint and write the value of the running interval */
    removeAggregator(id: string): void {
        const aggregator = this._aggregators.get(id);
        if (!aggregator) {
            return;
        }
        this._aggregators.delete(id);
        const now = Date.now();
        const points = aggregator.collect(now);
        const partial = aggregator.partial(now);
        if (partial) {
            points.push(partial);
        }
        this.writeAggregatedPoints(id, points);
        this.log.info(`aggregation[${id}] disabled`);
    }

    startAggregateTicker(): void {
        if (!this._aggregateTicker && !this._finished) {
            this._aggregateTicker = setInterval(() => this.aggregateTick(), AGGREGATE_TICK_MS);
        }
    }

    stopAggregateTicker(): void {
        if (this._aggregateTicker) {
            clearInterval(this._aggregateTicker);
            this._aggregateTicker = null;
        }
    }

    aggregateTick(): void {
        const now = Date.now();
        for (const [id, aggregator] of this._aggregators) {
            const points = aggregator.collect(now);
            if (points.length) {
                this.writeAggregatedPoints(id, points);
            }
        }
    }

    /** Feed an update into the aggregation. Synchronous, because it is called from pushHistory (#595) */
    addToAggregator(id: string, aggregator: Aggregator, state: ioBroker.State): void {
        const settings = this._influxDPs[id];
        let val: unknown = state.val;
        if (typeof val === 'boolean') {
            val = val ? 1 : 0;
        }
        if (typeof val !== 'number' || !isFinite(val)) {
            this.logSkipOnce(
                id,
                new UnstorableValueError(
                    'type',
                    `Skipping value "${String(state.val)}" for ${id}: aggregation needs numbers`,
                ),
            );
            return;
        }
        const ts = parseInt(state.ts as unknown as string, 10);
        settings.state = state;
        const lateBefore = aggregator.lateSamples;
        settings.enableDebugLogs && this.log.debug(`aggregation[${id}] sample ts=${ts} val=${val}`);
        const now = Date.now();
        if (ts - now > AGGREGATE_FUTURE_WARN_MS && !this._aggregateFutureWarned.has(id)) {
            this._aggregateFutureWarned.add(id);
            this.log.warn(
                `aggregation[${id}] the timestamp ${ts} of an update is ${Math.round((ts - now) / 1000)}s in the future (clock of the source?): the time of arrival is used instead`,
            );
        }
        const points = aggregator.add(ts, val, now);
        if (aggregator.lateSamples !== lateBefore) {
            const msg = `aggregation[${id}] late sample ts=${ts} val=${val} ignored, its interval is already written (${aggregator.lateSamples} so far)`;
            if (aggregator.lateSamples === 1) {
                this.log.warn(
                    `${msg}. It arrived more than ${aggregator.getOptions().grace / 1000}s after the end of its interval: increase "Wait for late updates"?`,
                );
            } else {
                settings.enableDebugLogs && this.log.debug(msg);
            }
        }
        if (points.length) {
            this.writeAggregatedPoints(id, points);
        }
    }

    /** Write points of the aggregation; a later point of the same interval overwrites the earlier one */
    writeAggregatedPoints(id: string, points: AggregatedPoint[]): void {
        const settings = this._influxDPs[id];
        for (const point of points) {
            settings?.enableDebugLogs &&
                this.log.debug(
                    `aggregation[${id}] ${point.final ? 'final' : 'intermediate'} ts=${point.ts} val=${point.val} samples=${point.samples} coverage=${point.coverage}`,
                );
            // from/q/ack must be the same for every write of an interval: with usetags they are tags, and other
            // tag values would create a second point instead of overwriting the first one
            const state: ioBroker.State = {
                val: point.val,
                ts: point.ts,
                lc: point.ts,
                ack: true,
                q: 0,
                from: `system.adapter.${this.namespace}`,
            };
            if (!this._client) {
                // during the start, before connect() created the client: pushValueIntoDB would drop the point
                const pending = this._aggregatePending;
                const last = pending.length ? pending[pending.length - 1] : null;
                if (last && last.id === id && last.state.ts === state.ts) {
                    last.state = state; // a newer value of the same interval
                } else {
                    pending.push({ id, state });
                }
                continue;
            }
            void this.pushHelper(id, state).catch(e => this.logPushError(id, e));
        }
    }

    /** Put an aggregation point into the buffer without a DB client (it is saved to the buffer file on stop) */
    async bufferAggregatedPoint(id: string, state: ioBroker.State): Promise<void> {
        await this.addPointToSeriesBuffer(id, {
            value: state.val as number,
            time: state.ts,
            from: state.from || '',
            q: 0,
            ack: true,
        });
    }

    /** Write the aggregation points that were produced before the DB client existed */
    writePendingAggregatedPoints(): void {
        const pending = this._aggregatePending;
        this._aggregatePending = [];
        if (pending.length) {
            this.log.debug(`aggregation: writing ${pending.length} points of the start`);
        }
        for (const { id, state } of pending) {
            void this.pushHelper(id, state).catch(e => this.logPushError(id, e));
        }
    }

    async writeInitialValue(realId: string, id: string): Promise<void> {
        const state = await this.getForeignStateAsync(realId);
        const aggregator = this._aggregators.get(id);
        if (state && aggregator) {
            // the current value is held from its timestamp on, but it is no update in this interval
            const val = typeof state.val === 'boolean' ? (state.val ? 1 : 0) : parseFloat(state.val as string);
            if (isFinite(val) && this._influxDPs[id] && !this.isIgnored(id, state)) {
                this._influxDPs[id]?.enableDebugLogs &&
                    this.log.debug(`aggregation[${id}] seed ts=${state.ts} val=${val}`);
                this.writeAggregatedPoints(id, aggregator.seed(state.ts, val, Date.now()));
            }
        }
        if (state && this._influxDPs[id]) {
            state.from = `system.adapter.${this.namespace}`;
            this._influxDPs[id].state = state;
            // Without this, the timed relog starts only with the first update of the state after the start, and
            // a rarely updated state gets no values at all until then. A start value written below restarts it.
            const settings = this._influxDPs[id];
            if (settings.changesOnly && settings.changesRelogInterval > 0 && !settings.relogTimeout) {
                this.startRelogTimer(id);
            }
            if (this.config.relogLastValueOnStart) {
                this._tasksStart.push(id);
                // already connected (e.g. object changed after the start): write it now, not on the next reconnect
                if (this._connected) {
                    await this.processStartValues();
                }
            }
        }
    }

    // Must stay free of awaits: onStateChange does not wait for it, and an await would let two updates
    // of the same state interleave (#595). It is async only to keep the signature of its callers.
    // eslint-disable-next-line @typescript-eslint/require-await
    async pushHistory(
        id: string,
        state: ioBroker.State | null | undefined,
        timerRelog?: boolean,
        blockReleased?: boolean,
    ): Promise<void> {
        timerRelog ||= false;
        // Push into InfluxDB
        if (this._influxDPs[id]) {
            const settings = this._influxDPs[id];

            if (!settings || !state) {
                return;
            }

            if (state && state.val === undefined) {
                this.logSkipOnce(
                    id,
                    new UnstorableValueError(
                        'null',
                        `state value undefined received for ${id} which is not allowed. Ignoring.`,
                    ),
                );
                return;
            }

            if (typeof state.val === 'string' && settings.storageType !== 'String') {
                if (isFinite(state.val as unknown as number)) {
                    state.val = parseFloat(state.val);
                }
            }

            const aggregator = this._aggregators.get(id);
            if (aggregator && (timerRelog || blockReleased)) {
                // the aggregation writes every interval by itself
                return;
            }

            settings.enableDebugLogs &&
                this.log.debug(
                    `new value received for ${id} (storageType ${settings.storageType}), new-value=${state.val}, ts=${state.ts}, relog=${timerRelog}`,
                );

            let ignoreDebounce = false;

            if (settings.changesRelogInterval !== null && settings.changesRelogInterval !== undefined) {
                if (settings.changesRelogInterval > 2147483) {
                    this.log.warn(
                        `changesRelogInterval was configured too high. Please correct this in the settings of '${id}'. Set to 2147483 seconds (max. value).`,
                    );
                    settings.changesRelogInterval = 2147483;
                }
            }

            // Everything else is filtered before it becomes the last value, but the value of the start is not (#423)
            if (timerRelog && this.isIgnored(id, state)) {
                return;
            }

            if (!timerRelog) {
                const valueUnstable = !!this._influxDPs[id].timeout;
                // When a debounce timer runs and the value is the same as the last one, ignore it
                if (this._influxDPs[id].timeout && state.ts !== state.lc) {
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `value not changed debounce ${id}, value=${state.val}, ts=${state.ts}, debounce timer keeps running`,
                        );
                    return;
                } else if (this._influxDPs[id].timeout) {
                    // if value changed, clear timer
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `value changed during debounce time ${id}, value=${state.val}, ts=${state.ts}, debounce timer restarted`,
                        );
                    clearTimeout(this._influxDPs[id].timeout);
                    this._influxDPs[id].timeout = null;
                }

                if (this.isIgnored(id, state)) {
                    return;
                }

                if (aggregator) {
                    // every update counts: debounce, blockTime and changesOnly are switched off for aggregation
                    this.addToAggregator(id, aggregator, state);
                    return;
                }

                // Checked after the ignore filters: an ignored value must not replace a valid one that waits
                // for the end of blockTime
                if (
                    !valueUnstable &&
                    !blockReleased &&
                    settings.blockTime &&
                    this._influxDPs[id].state &&
                    this._influxDPs[id].state.ts + settings.blockTime > state.ts
                ) {
                    settings.enableDebugLogs &&
                        this.log.debug(
                            `value ignored blockTime ${id}, value=${state.val}, ts=${state.ts}, lastState.ts=${this._influxDPs[id].state.ts}, blockTime=${settings.blockTime}`,
                        );
                    // Without this, a change received during blockTime is lost until the value changes again,
                    // and a timed relog keeps repeating the outdated value.
                    this.rememberBlocked(id, state, this._influxDPs[id].state.ts + settings.blockTime);
                    return;
                }

                if (this._influxDPs[id].state && settings.changesOnly) {
                    if (settings.changesRelogInterval === 0) {
                        if ((this._influxDPs[id].state.val !== null || state.val === null) && state.ts !== state.lc) {
                            // remember new timestamp
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this._influxDPs[id].skipped = state;
                            }
                            settings.enableDebugLogs &&
                                this.log.debug(
                                    `value not changed ${id}, last-value=${this._influxDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                                );
                            return;
                        }
                    } else if (this._influxDPs[id].lastLogTime) {
                        if (
                            (this._influxDPs[id].state.val !== null || state.val === null) &&
                            state.ts !== state.lc &&
                            Math.abs(this._influxDPs[id].lastLogTime - state.ts) < settings.changesRelogInterval * 1000
                        ) {
                            // remember new timestamp
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this._influxDPs[id].skipped = state;
                            }
                            settings.enableDebugLogs &&
                                this.log.debug(
                                    `value not changed ${id}, last-value=${this._influxDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                                );
                            return;
                        }
                        if (state.ts !== state.lc) {
                            settings.enableDebugLogs &&
                                this.log.debug(
                                    `value-not-changed-relog ${id}, value=${state.val}, lastLogTime=${this._influxDPs[id].lastLogTime}, ts=${state.ts}`,
                                );
                            ignoreDebounce = true;
                        }
                    }
                    if (typeof state.val === 'number') {
                        if (
                            this._influxDPs[id].state.val !== null &&
                            settings.changesMinDelta !== 0 &&
                            Math.abs((this._influxDPs[id].state.val as number) - state.val) < settings.changesMinDelta
                        ) {
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this._influxDPs[id].skipped = state;
                            }
                            settings.enableDebugLogs &&
                                this.log.debug(
                                    `Min-Delta not reached ${id}, last-value=${this._influxDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                                );
                            return;
                        } else if (settings.changesMinDelta !== 0) {
                            settings.enableDebugLogs &&
                                this.log.debug(
                                    `Min-Delta reached ${id}, last-value=${this._influxDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                                );
                        }
                    } else {
                        settings.enableDebugLogs &&
                            this.log.debug(
                                `Min-Delta ignored because no number ${id}, last-value=${this._influxDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`,
                            );
                    }
                }
            }

            if (this._influxDPs[id].relogTimeout) {
                clearTimeout(this._influxDPs[id].relogTimeout);
                this._influxDPs[id].relogTimeout = null;
            }
            if (!timerRelog) {
                // this value supersedes a value still waiting for the end of blockTime
                this.clearBlocked(id);
            }
            if (timerRelog) {
                state = Object.assign({}, state);
                state.ts = Date.now();
                state.from = `system.adapter.${this.namespace}`;
                settings.enableDebugLogs &&
                    this.log.debug(
                        `timed-relog ${id}, value=${state.val}, lastLogTime=${this._influxDPs[id].lastLogTime}, ts=${state.ts}`,
                    );
                ignoreDebounce = true;
            } else {
                const skipped = this._influxDPs[id].skipped;
                if (settings.changesOnly && skipped) {
                    this._influxDPs[id].skipped = null;
                    settings.enableDebugLogs &&
                        this.log.debug(`Skipped value logged ${id}, value=${skipped.val}, ts=${skipped.ts}`);
                    // Not awaited on purpose (#595): an await here lets a second update of the same state run
                    // in between. It then overtakes this one, so the older value ends up as the last state, and
                    // each call starts its own relog timer. pushHelper buffers or starts writing the point
                    // synchronously, so the skipped value still goes out before the new one.
                    void this.pushHelper(id, skipped).catch(e => this.logPushError(id, e));
                }
                if (
                    this._influxDPs[id].state &&
                    ((this._influxDPs[id].state.val === null && state.val !== null) ||
                        (this._influxDPs[id].state.val !== null && state.val === null))
                ) {
                    ignoreDebounce = true;
                } else if (!this._influxDPs[id].state && state.val === null) {
                    ignoreDebounce = true;
                }
            }

            if (settings.debounceTime && !ignoreDebounce && !timerRelog) {
                // Discard changes in de-bounce time to store last stable value
                this._influxDPs[id].timeout && clearTimeout(this._influxDPs[id].timeout);
                this._influxDPs[id].timeout = setTimeout(
                    (id, state) => {
                        this._influxDPs[id].timeout = null;
                        this._influxDPs[id].state = state;
                        this._influxDPs[id].lastLogTime = state.ts;
                        settings.enableDebugLogs &&
                            this.log.debug(
                                `Value logged ${id}, value=${this._influxDPs[id].state.val}, ts=${this._influxDPs[id].state.ts}`,
                            );
                        void this.pushHelper(id).catch(e => this.logPushError(id, e));
                        if (settings.changesOnly && settings.changesRelogInterval > 0) {
                            this.startRelogTimer(id);
                        }
                    },
                    settings.debounceTime,
                    id,
                    state,
                );
            } else {
                if (!timerRelog) {
                    this._influxDPs[id].state = state;
                }
                this._influxDPs[id].lastLogTime = state.ts;

                if (settings.enableDebugLogs) {
                    this.log.debug(
                        `Value logged ${id}, value=${this._influxDPs[id].state!.val}, ts=${this._influxDPs[id].state!.ts}`,
                    );
                }
                void this.pushHelper(id, state).catch(e => this.logPushError(id, e));
                if (settings.changesOnly && settings.changesRelogInterval > 0) {
                    this.startRelogTimer(id);
                }
            }
        }
    }

    /**
     * Whether a value must not be logged because of "Ignore 0 and null values" or "Ignore values below/above"
     *
     * @param id the ID the datapoint is logged as (alias ID if set)
     * @param state the value
     */
    isIgnored(id: string, state: ioBroker.State): boolean {
        const { val, ts } = state;
        const { ignoreZero, ignoreBelowNumber, ignoreAboveNumber, enableDebugLogs } = this._influxDPs[id];
        let reason = '';
        if (ignoreZero && (val === undefined || val === null || val === 0)) {
            reason = 'zero or null';
        } else if (typeof val === 'number' && typeof ignoreBelowNumber === 'number' && val < ignoreBelowNumber) {
            reason = `below ${ignoreBelowNumber}`;
        } else if (typeof val === 'number' && typeof ignoreAboveNumber === 'number' && val > ignoreAboveNumber) {
            reason = `above ${ignoreAboveNumber}`;
        }
        if (reason && enableDebugLogs) {
            this.log.debug(`value ignored because ${reason} for ${id}, new-value=${val}, ts=${ts}`);
        }
        return !!reason;
    }

    /** (Re)start the timed relog. A running timer is cleared first, otherwise it would be orphaned and relog forever */
    startRelogTimer(id: string): void {
        const dp = this._influxDPs[id];
        if (dp.relogTimeout) {
            clearTimeout(dp.relogTimeout);
        }
        // a longer time than a timer can have would fire at once, again and again (#324)
        const delay = Math.min(dp.changesRelogInterval, MAX_TIMER_SECONDS) * 1000;
        dp.relogTimeout = setTimeout(_id => this.reLogHelper(_id), delay, id);
    }

    /** Remember the newest value received during blockTime and log it once blockTime is over */
    rememberBlocked(id: string, state: ioBroker.State, blockEnd: number): void {
        const dp = this._influxDPs[id];
        // keep the state of the actual change: a repeated update of the same value (ts !== lc) would be
        // treated as "not changed" when it is logged
        if (!dp.blocked || dp.blocked.val !== state.val) {
            dp.blocked = state;
        }
        if (!dp.blockTimeout) {
            // the remaining time on the clock of the state timestamps, not the wall clock: a state whose ts
            // lags behind would otherwise be released at once and blockTime would no longer limit anything
            const delay = Math.min(Math.max(blockEnd - state.ts, 0), dp.blockTime);
            dp.blockTimeout = setTimeout(_id => void this.logBlocked(_id), delay, id);
        }
    }

    clearBlocked(id: string): void {
        const dp = this._influxDPs[id];
        if (!dp) {
            return;
        }
        if (dp.blockTimeout) {
            clearTimeout(dp.blockTimeout);
            dp.blockTimeout = null;
        }
        dp.blocked = null;
    }

    /** Write a value still waiting for the end of blockTime right away, e.g. on unload or before reconfiguration */
    async flushBlocked(id: string): Promise<void> {
        const dp = this._influxDPs[id];
        const blocked = dp?.blocked;
        this.clearBlocked(id);
        if (blocked && dp.state?.val !== blocked.val) {
            // like after the timer: the value still has to pass changesOnly/minDelta and becomes the last state
            await this.pushHistory(id, blocked, false, true);
        }
    }

    async logBlocked(id: string): Promise<void> {
        const dp = this._influxDPs[id];
        if (!dp) {
            return;
        }
        dp.blockTimeout = null;
        const blocked = dp.blocked;
        dp.blocked = null;
        // nothing new compared to the last logged value, or a newer value is already being debounced
        if (!blocked || dp.timeout || (dp.state && dp.state.val === blocked.val)) {
            return;
        }
        dp.enableDebugLogs &&
            this.log.debug(`blockTime over ${id}, logging value received meanwhile: ${blocked.val}, ts=${blocked.ts}`);
        try {
            await this.pushHistory(id, blocked, false, true);
        } catch (e) {
            this.logPushError(id, e);
        }
    }

    async reLogHelper(_id: string): Promise<void> {
        if (!this._influxDPs[_id]) {
            this.log.info(`non-existing id ${_id}`);
            return;
        }
        if (this._influxDPs[_id].relogTimeout) {
            clearTimeout(this._influxDPs[_id].relogTimeout);
        }
        this._influxDPs[_id].relogTimeout = null;
        if (this._influxDPs[_id].skipped) {
            await this.pushHistory(_id, this._influxDPs[_id].skipped, true);
        } else if (this._influxDPs[_id].state) {
            await this.pushHistory(_id, this._influxDPs[_id].state, true);
        } else {
            try {
                const state = await this.getForeignStateAsync(this._influxDPs[_id].realId);
                if (!state) {
                    this.log.info(
                        `init timed Relog: disable relog because state not set so far for ${_id}: ${JSON.stringify(state)}`,
                    );
                } else if (this._influxDPs[_id]) {
                    this.log.debug(
                        `init timed Relog: getState ${_id}:  Value=${state.val}, ack=${state.ack}, ts=${state.ts}, lc=${state.lc}`,
                    );
                    this._influxDPs[_id].state = state;
                    await this.pushHistory(_id, this._influxDPs[_id].state, true);
                }
            } catch (error) {
                this.log.info(`init timed Relog: can not get State for ${_id}: ${formatError(error)}`);
            }
        }
    }

    async pushHelper(_id: string, state?: ioBroker.State | null): Promise<void> {
        if (!state && !this._influxDPs[_id]?.state) {
            throw new Error(`No state to log for ID ${_id}`);
        }
        state ||= this._influxDPs[_id]?.state;

        if (!state) {
            throw new Error(`No state to log for ID ${_id}`);
        }

        // Important: We allow also to store "unknown" states, so use fallback here
        const _settings = this._influxDPs[_id] || ({} as SavedInfluxDbCustomConfig);

        // InfluxDB can not handle null or non-finite values. The error is thrown (and not just logged),
        // because storeState() has to answer with it instead of a silent "success"; the state-change path
        // catches it and logs it once per datapoint, see logSkipOnce().
        if (state.val === null) {
            throw new UnstorableValueError('null', `Skipping null value for ${_id}: InfluxDB can not store null`);
        }
        if (typeof state.val === 'number' && !isFinite(state.val)) {
            throw new UnstorableValueError(
                'nonFinite',
                `Skipping non-finite value (${state.val}) for ${_id}: InfluxDB can not store NaN/Infinity`,
            );
        }

        if (state.val !== null && (typeof state.val === 'object' || typeof state.val === 'undefined')) {
            state.val = JSON.stringify(state.val);
        }

        _settings.enableDebugLogs &&
            this.log.debug(`Datatype ${_id}: Currently: ${typeof state.val}, StorageType: ${_settings.storageType}`);
        if (typeof state.val === 'string' && _settings.storageType !== 'String') {
            _settings.enableDebugLogs && this.log.debug(`Do Automatic Datatype conversion for ${_id}`);
            if (isFinite(state.val as unknown as number)) {
                state.val = parseFloat(state.val);
            } else if (state.val === 'true') {
                state.val = true;
            } else if (state.val === 'false') {
                state.val = false;
            }
        }
        if (_settings.storageType === 'String' && typeof state.val !== 'string') {
            state.val = state.val === null ? 'null' : state.val.toString();
        } else if (_settings.storageType === 'Number' && typeof state.val !== 'number') {
            if (typeof state.val === 'boolean') {
                state.val = state.val ? 1 : 0;
            } else {
                throw new UnstorableValueError(
                    'type',
                    `Skipping value "${state.val}" for ${_id}: not a number, but storageType is "Number"`,
                );
            }
        } else if (_settings.storageType === 'Boolean' && typeof state.val !== 'boolean') {
            state.val = !!state.val;
        }
        await this.pushValueIntoDB(_id, state, false);
    }

    async pushValueIntoDB(
        id: string,
        state: ioBroker.State,
        directWrite: boolean,
        tags?: { [name: string]: string },
    ): Promise<void> {
        if (!this._client) {
            this.log.warn('No connection to DB');
            throw new Error('No connection to DB');
        }

        if (state.val === null || state.val === undefined) {
            throw new Error('InfluxDB can not handle null/non-existing values');
        } // InfluxDB can not handle null/non-existing values
        if (typeof state.val === 'number' && !isFinite(state.val)) {
            throw new Error(`InfluxDB can not handle non finite values like ${state.val}`);
        }

        // Ensure the timestamp is an integer (ms). Never invent one: writing a point with "now"
        // instead of its real time would silently corrupt the time series, so an invalid
        // timestamp is rejected like null/non finite values above.
        const ts = parseInt(state.ts as unknown as string, 10);
        if (!isFinite(ts)) {
            throw new Error(`InfluxDB can not handle the invalid timestamp "${state.ts}"`);
        }
        state.ts = ts;

        if (typeof state.val === 'object') {
            state.val = JSON.stringify(state.val);
        }

        //this.log.debug('write value ' + state.val + ' for ' + id);
        const influxFields: ValuesForInflux = {
            value: state.val,
            time: state.ts,
            from: state.from || '',
            q: state.q || 0,
            ack: !!state.ack,
        };
        const customTags = tags || this._influxDPs[id]?.customTags;
        if (customTags && Object.keys(customTags).length) {
            influxFields.tags = customTags;
        }

        if (
            (this._conflictingPoints[id] || this.config.seriesBufferMax === 0 || directWrite) &&
            this._connected &&
            this._client.getHostsAvailable() > 0 &&
            !this.isWriteBackoff()
        ) {
            if (this.config.seriesBufferMax !== 0) {
                this.log.debug(
                    `Direct writePoint("${id} - ${influxFields.value} / ${influxFields.time.toLocaleString()}")`,
                );
            }
            await this.writeOnePointForID(id, influxFields, true);
        } else {
            await this.addPointToSeriesBuffer(id, influxFields);
        }
    }

    async addPointToSeriesBuffer(id: string, stateObj: ValuesForInflux): Promise<void> {
        if (
            (this._conflictingPoints[id] || this.config.seriesBufferMax === 0) &&
            this._connected &&
            this._client?.getHostsAvailable() &&
            !this.isWriteBackoff()
        ) {
            if (this.config.seriesBufferMax !== 0) {
                this.log.debug(`Direct writePoint("${id} - ${stateObj.value} / ${stateObj.time.toLocaleString()}")`);
            }
            await this.writeOnePointForID(id, stateObj, true);
            // The point was written directly, so it must NOT also be added to the buffer,
            // otherwise it would be written a second time on the next flush.
            // (On write failure writeOnePointForID re-adds the point to the buffer itself.)
            return;
        }

        this._seriesBuffer[id] ||= [];
        const buffered = this._seriesBuffer[id];
        if (this._aggregators.has(id) && buffered.length && buffered[buffered.length - 1].time === stateObj.time) {
            // a newer value of the same aggregation interval: InfluxDB would overwrite the point anyway
            buffered[buffered.length - 1] = stateObj;
            return;
        }
        buffered.push(stateObj);
        this._seriesBufferCounter++;
        if (
            this._seriesBufferCounter > (this.config.seriesBufferMax as number) &&
            this._connected &&
            this._client?.getHostsAvailable() &&
            !this._seriesBufferFlushPlanned &&
            !this.isWriteBackoff()
        ) {
            // flush out
            this._seriesBufferFlushPlanned = true;
            await this.storeBufferedSeries();
        }
    }

    async storeBufferedSeries(id?: string | null): Promise<number> {
        if (id && this._flushInFlight) {
            // The points of this ID may just be written by a flush of the whole buffer: they are no longer in
            // the buffer, but not yet in the database either - getHistory would miss them (on InfluxDB 3 a
            // batch waits for the write-ahead log, about a second).
            // Only for an ID: a flush of the whole buffer is also started from within the write path
            // (addPointToSeriesBuffer), and waiting there for the running flush would wait for itself
            await this._flushInFlight;
        }
        if (id && !this._seriesBuffer[id]?.length) {
            return 0;
        }
        if (!Object.keys(this._seriesBuffer).length) {
            return 0;
        }

        if (!this._client?.getHostsAvailable()) {
            this.setConnected(false);
            this._seriesBufferFlushPlanned = false;
            // Points stay in the buffer and the next flush tries again - that is normal operation while
            // the database is down and must not be logged on every buffered value.
            throw new HostUnavailableError('Currently no host available, try later');
        }
        if (!this._connected) {
            this._seriesBufferFlushPlanned = false;
            throw new HostUnavailableError('Not connected to InfluxDB, try later');
        }

        if (id) {
            const idSeries = this._seriesBuffer[id];
            this._seriesBuffer[id] = [];
            this.log.debug(`Store ${idSeries.length} buffered influxDB history points for ${id}`);
            this._seriesBufferCounter -= idSeries.length;
            await this.writeSeriesPerID(id, idSeries);
            return idSeries.length;
        }

        if (this._seriesBufferChecker) {
            clearInterval(this._seriesBufferChecker);
            this._seriesBufferChecker = null;
        }

        const result = this._seriesBufferCounter;
        this.log.info(`Store ${result} buffered influxDB history points`);

        // Snapshot the buffer and reset it BEFORE awaiting the write. Otherwise points that are
        // pushed via addPointToSeriesBuffer() while the (async) write is in flight would be
        // discarded by the reset afterwards (data loss). On write failure the write helpers
        // re-add the failed points into the (now fresh) this._seriesBuffer, where they correctly
        // merge with the newly arrived points.
        const currentBuffer = this._seriesBuffer;
        this._seriesBuffer = {};
        this._seriesBufferCounter = 0;

        let write: Promise<void>;
        if (result > 15000) {
            // if we have too many data points in buffer, we better writer them per id
            this.log.info(`Too many data points (${result}) to write at once; write per ID`);
            write = this.writeAllSeriesPerID(currentBuffer);
        } else {
            write = this.writeAllSeriesAtOnce(currentBuffer);
        }
        // whoever waits for it only needs to know that it is over, the error is handled below
        const inFlight = write.then(
            () => undefined,
            () => undefined,
        );
        this._flushInFlight = inFlight;
        try {
            await write;
        } finally {
            if (this._flushInFlight === inFlight) {
                this._flushInFlight = null;
            }
        }
        this._seriesBufferFlushPlanned = false;
        this._seriesBufferChecker = setInterval(
            // the rejection must be caught here: an unhandled one terminates the process
            () => void this.storeBufferedSeries().catch(e => this.logBufferError(e)),
            (this.config.seriesBufferFlushInterval as number) * 1000,
        );
        return result;
    }

    async writeAllSeriesAtOnce(series: { [id: string]: ValuesForInflux[] }): Promise<void> {
        try {
            await this._client?.writeSeries(series);
            this.setConnected(true);
            this.noteWriteSucceeded(Object.keys(series));
        } catch (error) {
            if (!this._client?.getHostsAvailable() || isConnectionError(error)) {
                this.noteWriteFailing(error);
                this.logConnectionError(error, 'Error on writeSeries');
                this.setConnected(false);
                this.log.info('Host not available, move all points back in the Buffer');
                // error caused InfluxDB this._client to remove the host from available for now
                Object.keys(series).forEach(id => {
                    if (series[id].length) {
                        this._seriesBuffer[id] = this._seriesBuffer[id] || [];
                        this._seriesBufferCounter += series[id].length;
                        series[id].forEach(s => this._seriesBuffer[id].push(s));
                    }
                });
                this.reconnect();
            } else if (isTemporaryServerError(error)) {
                // the server is reachable, but too slow right now: the batch is fine, write it again later
                this.handleTemporaryServerError(error);
                Object.keys(series).forEach(id => this.requeuePoints(id, series[id]));
            } else {
                const errorText = formatError(error);
                this.log.warn(`Error on writeSeries: ${errorText}`);
                if (errorText && errorText.includes('partial write') && !errorText.includes('field type conflict')) {
                    this.log.warn('All possible data points were written, others can not really be corrected');
                } else {
                    this.log.info(
                        `Try to write ${Object.keys(series).length} Points separate to find the conflicting id`,
                    );
                    // fallback and send data per id to find out problematic id!
                    await this.writeAllSeriesPerID(series);
                }
            }
        }
    }

    async writeAllSeriesPerID(series: { [id: string]: ValuesForInflux[] }): Promise<void> {
        const idList = Object.keys(series);
        if (!idList.length) {
            return;
        }
        for (const id of idList) {
            await this.writeSeriesPerID(id, series[id]);
        }
    }

    async writeSeriesPerID(seriesId: string, points: ValuesForInflux[]): Promise<void> {
        if (!points.length) {
            return;
        }
        this.log.debug(`writePoints ${points.length} for ${seriesId} at once`);

        do {
            const pointsToSend = points.splice(0, 15000);
            if (points.length) {
                // We still have some left
                this.log.info(
                    `Too many dataPoints (${pointsToSend.length + points.length}) for "${seriesId}" to write at once; split in 15.000 batches`,
                );
            }
            try {
                await this._client?.writePoints(seriesId, pointsToSend);
                this.setConnected(true);
                this.noteWriteSucceeded([seriesId]);
            } catch (error) {
                // A connection error hits every point alike - splitting the batch down to single points
                // would only repeat the same error for each of them and flood the log.
                if (!this._client?.getHostsAvailable() || isConnectionError(error)) {
                    this.noteWriteFailing(error);
                    this.logConnectionError(error, `Error on writePoints for ${seriesId}`);
                    this.log.debug('Host not available, move all points back in the Buffer');
                    // error caused InfluxDB this._client to remove the host from available for now
                    this._seriesBuffer[seriesId] ||= [];

                    for (let i = 0; i < pointsToSend.length; i++) {
                        this._seriesBuffer[seriesId].push(pointsToSend[i]);
                        this._seriesBufferCounter++;
                    }
                    for (let i = 0; i < points.length; i++) {
                        this._seriesBuffer[seriesId].push(points[i]);
                        this._seriesBufferCounter++;
                    }
                    this.reconnect();
                    return;
                }
                if (isTemporaryServerError(error)) {
                    // splitting the batch would only send more requests to a server that is already too slow
                    this.handleTemporaryServerError(error);
                    this.requeuePoints(seriesId, pointsToSend);
                    this.requeuePoints(seriesId, points.splice(0));
                    return;
                }
                this.log.warn(`Error on writePoints for ${seriesId}: ${formatError(error)}`);
                this.log.warn(`Try to write ${pointsToSend.length} Points separate to find the conflicting one`);
                // we found the conflicting id
                await this.writePointsForID(seriesId, pointsToSend);
            }
        } while (points.length);
    }

    async writePointsForID(seriesId: string, points: ValuesForInflux[]): Promise<void> {
        if (!points.length) {
            return;
        }
        this.log.debug(`writePoint ${points.length} for ${seriesId} separate`);

        for (const point of points) {
            await this.writeOnePointForID(seriesId, point, false);
        }
    }

    async writeOnePointForID(pointId: string, point: ValuesForInflux, directWrite?: boolean): Promise<void> {
        directWrite ||= false;

        if (!this._connected) {
            await this.addPointToSeriesBuffer(pointId, point);
            return;
        }

        try {
            await this._client?.writePoint(pointId, point);
            this.setConnected(true);
            this.noteWriteSucceeded([pointId]);
            // Successful write: reset the error counter so a previously flaky point can recover
            // instead of accumulating errors across unrelated transient failures.
            if (this._errorPoints[pointId]) {
                this._errorPoints[pointId] = 0;
            }
        } catch (error) {
            const errorText = formatError(error);
            if (!this._client?.getHostsAvailable() || isConnectionError(error)) {
                this.noteWriteFailing(error);
                this.logConnectionError(error, `Error on writePoint for ${pointId}`);
                this.reconnect();
                this.requeuePoints(pointId, [point]);
            } else if (isTemporaryServerError(error)) {
                // not the fault of this point: it does not count towards the 10 attempts after which a point is discarded
                this.handleTemporaryServerError(error);
                this.requeuePoints(pointId, [point]);
            } else if (errorText.includes('field type conflict')) {
                this.log.warn(`Error on writePoint("${JSON.stringify(point)}): ${errorText}"`);
                // retry write after type correction for some easy cases
                let retry = false;
                let adjustType = false;
                if (this._influxDPs[pointId] && !this._influxDPs[pointId].storageType) {
                    let convertDirection = '';
                    if (
                        errorText.includes('is type bool, already exists as type float') ||
                        errorText.includes('is type boolean, already exists as type float')
                    ) {
                        convertDirection = 'bool -> float';
                        if (point.value === true) {
                            point.value = 1;
                            retry = true;
                        } else if (point.value === false) {
                            point.value = 0;
                            retry = true;
                        }
                        adjustType = true;
                        this._influxDPs[pointId].storageType = 'Number';
                        this._influxDPs[pointId].storageTypeAdjustedInternally = true;
                    } else if (
                        errorText.includes('is type float, already exists as type bool') ||
                        errorText.includes('is type float64, already exists as type bool')
                    ) {
                        convertDirection = 'float -> bool';
                        if (point.value === 1) {
                            point.value = true;
                            retry = true;
                        } else if (point.value === 0) {
                            point.value = false;
                            retry = true;
                        }
                        adjustType = true;
                        this._influxDPs[pointId].storageType = 'Boolean';
                        this._influxDPs[pointId].storageTypeAdjustedInternally = true;
                    } else if (errorText.includes(', already exists as type string')) {
                        point.value = point.value.toString();
                        retry = true;
                        adjustType = true;
                        this._influxDPs[pointId].storageType = 'String';
                        this._influxDPs[pointId].storageTypeAdjustedInternally = true;
                    } else if (errorText.includes('is type string, already exists as type float')) {
                        if (isFinite(point.value as unknown as number)) {
                            point.value = parseFloat(point.value as string);
                            retry = true;
                        }
                        adjustType = true;
                        this._influxDPs[pointId].storageType = 'Number';
                        this._influxDPs[pointId].storageTypeAdjustedInternally = true;
                    }
                    if (retry) {
                        this.log.info(
                            `Try to convert ${convertDirection} and re-write for ${pointId} and set storageType to ${this._influxDPs[pointId].storageType}`,
                        );
                        await this.writeOnePointForID(pointId, point, true);
                    }
                    // on the slave of a redundant pair the master does it
                    if (adjustType && getPair(this)?.role !== 'slave') {
                        const obj: ioBroker.StateObject = {} as ioBroker.StateObject;
                        obj.common = {} as ioBroker.StateCommon;
                        obj.common.custom = {};
                        obj.common.custom[this.namespace] = {};
                        obj.common.custom[this.namespace].storageType = this._influxDPs[pointId].storageType;

                        // the settings are in the object of the state, which has another ID if an alias ID is used
                        const { realId } = this._influxDPs[pointId];
                        this.extendForeignObject(realId, obj, error => {
                            if (error) {
                                this.log.error(`error updating history config for ${realId} to pin datatype: ${error}`);
                            } else {
                                this.log.info(`changed history configuration to pin detected datatype for ${realId}`);
                            }
                        });
                    }
                }
                if (!retry) {
                    // the value is not stored: reported to the system health of admin until a value is written
                    this.noteTypeConflict(pointId, errorText);
                }
                if (!directWrite || !retry) {
                    // remember this as a pot. conflicting points and write synchronous
                    this._conflictingPoints[pointId] = 1;
                    this.log.warn(
                        `Add ${pointId} to conflicting Points (${Object.keys(this._conflictingPoints).length} now)`,
                    );
                }
            } else {
                this.log.warn(`Error on writePoint("${JSON.stringify(point)}): ${errorText}"`);
                if (isAuthError(error)) {
                    // the token or the password was changed or revoked while running
                    this._loginProblem = { problem: 'rejected', error: errorText };
                }
                if (!this._errorPoints[pointId]) {
                    this._errorPoints[pointId] = 1;
                } else {
                    this._errorPoints[pointId]++;
                }
                if (this._errorPoints[pointId] < 10) {
                    // re-add that point to buffer to try to write again
                    this.log.info(
                        `Add point that had error for ${pointId} to buffer again, error-count=${this._errorPoints[pointId]}`,
                    );
                    this.requeuePoints(pointId, [point]);
                } else {
                    this.log.info(
                        `Discard point that had error for ${pointId}, error-count=${this._errorPoints[pointId]}`,
                    );
                    this._errorPoints[pointId] = 0;
                }
            }
        }
    }

    /**
     * js-controller copies the file with the buffer to the slave of a redundant pair, for the next master. If every host
     * has a database of its own, it also has a file of its own, which stays there
     */
    #selectCacheFile(): void {
        const own = this._cacheFile.replace(/\.json$/, '_own.json');
        const file = this.#isOwnDatabase ? own : this._cacheFile;
        const other = this.#isOwnDatabase ? this._cacheFile : own;
        this._cacheFile = file;
        if (!existsSync(file) && existsSync(other) && getPair(this)?.role !== 'slave') {
            // from the time before the settings were changed, or before there was a pair
            try {
                renameSync(other, file);
            } catch (e) {
                this.log.warn(`Cannot use the buffer of the last stop: ${formatError(e)}`);
            }
        }
    }

    writeFileBufferToDisk(): void {
        // write buffered values into cache file to process it by next start
        const aggregates = Object.keys(this._aggregateSnapshots).length;
        if (this._seriesBufferCounter || aggregates) {
            const fileData: {
                seriesBufferCounter: number;
                seriesBuffer: { [id: string]: ValuesForInflux[] };
                conflictingPoints: { [id: string]: number };
                aggregates?: { [id: string]: AggregatorSnapshot };
            } = {
                seriesBufferCounter: this._seriesBufferCounter,
                seriesBuffer: this._seriesBuffer,
                conflictingPoints: this._conflictingPoints,
            };
            if (aggregates) {
                // ignored by older versions, which only read seriesBuffer and conflictingPoints
                fileData.aggregates = this._aggregateSnapshots;
            }

            try {
                writeFileSync(this._cacheFile, JSON.stringify(fileData), 'utf-8');
                this.log[this._seriesBufferCounter ? 'warn' : 'info'](
                    `Store data for ${fileData.seriesBufferCounter} points, ${Object.keys(fileData.conflictingPoints).length} conflicts and ${aggregates} aggregations`,
                );
            } catch (error) {
                this.log.warn(`Could not save non-stored data to file: ${formatError(error)}`);
            }
        }
        this._seriesBufferCounter = 0;
    }

    async _delete(id: string, state: DeleteRange): Promise<void> {
        // A missing or invalid time stamp fell through to "delete all" before: refuse it, whoever calls
        const problem = deleteRangeProblem(state);
        if (problem) {
            throw new Error(`Nothing deleted for ${id}: ${problem}`);
        }

        if (!this._connected) {
            throw new Error('not connected');
        }

        if (this.config.dbversion === '1.x') {
            const safeId = escapeInfluxQLIdentifier(id);
            let query;
            if (state.mode === 'one') {
                query = `DELETE FROM "${safeId}" WHERE time = '${new Date(state.ts).toISOString()}'`;
            } else if (state.mode === 'range') {
                query = `DELETE FROM "${safeId}" WHERE time >= '${new Date(state.start).toISOString()}' AND time <= '${new Date(state.end).toISOString()}'`;
            } else {
                query = `DELETE FROM "${safeId}" WHERE time >= '2000-01-01T00:00:00.000Z'`; // delete all
            }

            try {
                await this._client?.query(query);
                this.setConnected(true);
            } catch (error) {
                this.log.warn(`Error on delete("${query}): ${formatError(error)}"`);
                throw error;
            }
        } else if (this.config.dbversion === '2.x') {
            let start;
            let stop;
            if (state.mode === 'one') {
                start = state.ts;
                stop = state.ts;
            } else if (state.mode === 'range') {
                // deletes from "state.start" until "state.end"
                start = state.start;
                stop = state.end;
            } else {
                // deletes from 01.01.1970 until now
                start = new Date(0);
                stop = new Date();
            }

            try {
                await this._client?.deleteData(
                    start,
                    stop,
                    this.config.organization,
                    this.config.dbname,
                    `_measurement="${escapeFluxString(id)}"`,
                );
                if (this._client) {
                    this.setConnected(true);
                }
            } catch (error) {
                this.log.warn(`Error on delete("${formatError(error)}"`);
                throw error;
            }
        } else if (this.config.dbversion === '3.x') {
            if (state.mode !== 'all') {
                throw new Error('InfluxDB 3.x cannot delete single values or a time range, only a whole datapoint');
            }
            try {
                await this._client?.dropMeasurement(id);
                if (this._client) {
                    this.setConnected(true);
                }
            } catch (error) {
                this.log.warn(`Error on delete of ${id}: ${formatError(error)}`);
                throw error;
            }
        } else {
            throw new Error('not implemented');
        }
    }

    async deleteStateFromDB(msg: ioBroker.Message): Promise<void> {
        if (!msg.message) {
            this.log.error('deleteStateFromDB called with invalid data');
            this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call: ${JSON.stringify(msg)}`,
                },
                msg.callback,
            );
            return;
        }
        // Every entry is checked before anything is deleted. A missing or invalid `ts`, `start` or `end`
        // fell through to "delete every value of the datapoint" before.
        const { requests, errors } = parseDeleteRequests(msg.message, Date.now(), id => this._aliasMap[id] || id);
        if (errors.length) {
            const error = `${errors.join('; ')}. Nothing was deleted`;
            this.log.error(`${msg.command}: ${error}`);
            this.sendTo(
                msg.from,
                msg.command,
                {
                    success: false,
                    error,
                    connected: !!this._connected,
                },
                msg.callback,
            );
            return;
        }

        this.log.debug(`deleteStateFromDB ${requests.length} items`);
        try {
            for (const request of requests) {
                await this._delete(request.id, request.range);
            }
        } catch (error) {
            this.sendTo(
                msg.from,
                msg.command,
                {
                    success: false,
                    error: formatError(error),
                    connected: !!this._connected,
                },
                msg.callback,
            );
            return;
        }

        this.sendTo(
            msg.from,
            msg.command,
            {
                success: true,
                connected: !!this._connected,
            },
            msg.callback,
        );
    }

    async deleteStateAll(msg: ioBroker.Message): Promise<void> {
        if (!msg.message) {
            this.log.error('deleteStateAll called with invalid data');
            this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call: ${JSON.stringify(msg)}`,
                },
                msg.callback,
            );
            return;
        }
        let id: string;
        if (Array.isArray(msg.message)) {
            this.log.debug(`deleteStateAll ${msg.message.length} items`);
            try {
                for (let i = 0; i < msg.message.length; i++) {
                    id = this._aliasMap[msg.message[i].id] ? this._aliasMap[msg.message[i].id] : msg.message[i].id;
                    await this._delete(id, { mode: 'all' });
                }
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: true,
                        connected: !!this._connected,
                    },
                    msg.callback,
                );
            } catch (error) {
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: false,
                        error: formatError(error),
                        connected: !!this._connected,
                    },
                    msg.callback,
                );
            }
        } else if (msg.message.id) {
            this.log.debug('deleteStateAll 1 item');
            id = this._aliasMap[msg.message.id] ? this._aliasMap[msg.message.id] : msg.message.id;
            try {
                await this._delete(id, { mode: 'all' });
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: true,
                        connected: !!this._connected,
                    },
                    msg.callback,
                );
            } catch (error) {
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: false,
                        error: formatError(error),
                        connected: !!this._connected,
                    },
                    msg.callback,
                );
            }
        } else {
            this.log.error('deleteStateAll called with invalid data');
            this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }
    }

    async update(id: string, state: ioBroker.State): Promise<void> {
        // `ts` selects the value to change; without it the old value cannot be found and deleted
        const ts = toTimestamp(state.ts);
        if (ts === undefined) {
            throw new Error(`Nothing updated for ${id}: invalid or missing "ts" ${JSON.stringify(state.ts)}`);
        }
        state = { ...state, ts };

        if (!this._connected) {
            throw new Error('not connected');
        }

        if (this.config.dbversion === '3.x' && this.config.usetags) {
            // the point cannot be deleted and a changed tag would write a second point next to it
            throw new Error('InfluxDB 3.x cannot update a value if q, ack and from are stored as tags');
        }

        if (this.isInfluxQL()) {
            const query = `SELECT * FROM "${escapeInfluxQLIdentifier(id)}" WHERE time = '${new Date(state.ts).toISOString()}'`;

            try {
                const result = await this._client?.query<
                    {
                        value?: ioBroker.StateValue;
                        val: ioBroker.StateValue;
                        ack: boolean;
                        q: number;
                        ts: number;
                        from: string;
                        time?: number;
                    }[]
                >(query);
                if (this._client) {
                    this.setConnected(true);
                }

                // a single statement answers with the rows, several with one array of rows per statement
                const first: unknown = result?.[0];
                const found = (Array.isArray(first) ? first[0] : first) as
                    NonNullable<typeof result>[number][number] | undefined;
                if (found) {
                    const stored = found;
                    const storedState: ioBroker.State = {
                        // checked before the old value is deleted
                        val: getUpdatedValue(id, stored.val === undefined ? stored.value : stored.val, state.val),
                        ack: ackFromDB(stored.ack),
                        q: qualityFromDB(stored.q),
                        ts: stored.ts,
                        from: stored.from,
                    } as ioBroker.State;

                    if (state.ack !== undefined) {
                        storedState.ack = state.ack;
                    }
                    if (state.q !== undefined) {
                        storedState.q = state.q;
                    }
                    if (state.from) {
                        storedState.from = state.from;
                    }
                    storedState.ts = state.ts;

                    // InfluxDB 3 cannot delete a point, but a point with the same time and tags replaces it.
                    // So the point has to be written with the tags it was stored with, not the current ones.
                    let storedTags: { [name: string]: string } | undefined;
                    if (this.config.dbversion === '3.x') {
                        const known = ['time', 'value', 'val', 'ack', 'q', 'ts', 'from'];
                        storedTags = {};
                        for (const [name, value] of Object.entries(found)) {
                            if (!known.includes(name) && typeof value === 'string' && value !== '') {
                                storedTags[name] = value;
                            }
                        }
                    } else {
                        await this._delete(id, { mode: 'one', ts: new Date(stored.time || stored.ts).getTime() });
                    }
                    await this.pushValueIntoDB(id, storedState, true, storedTags);
                } else {
                    this.log.error(`Cannot find value to delete for ${id}: ${JSON.stringify(state)}`);
                    throw new Error('not found');
                }
            } catch (error) {
                this.log.warn(`Error on update("${query}): ${error} / ${JSON.stringify(error.message)}"`);
                throw error;
            }
        } else if (this.config.dbversion === '2.x') {
            let fluxQuery = `from(bucket: "${escapeFluxString(this.config.dbname)}") `;
            //using identical start/stops values leads to an 'empty range' error, therefore we add a microsecond
            fluxQuery += ` |> range(start:time(v:${state.ts * 1000000}), stop:time(v:${state.ts * 1000000 + 1000}))`;
            fluxQuery += ` |> filter(fn: (r) => r["_measurement"] == "${escapeFluxString(id)}")`;
            fluxQuery += ` ${!this.config.usetags ? '|> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")' : ''}`;

            try {
                const result = await this._client?.query<{
                    value?: ioBroker.StateValue;
                    /** with metadata stored as tags there is no pivot, and the value is in this column */
                    _value?: ioBroker.StateValue;
                    val: ioBroker.StateValue;
                    ack: boolean;
                    q: number;
                    ts: number;
                    from: string;
                    time?: number;
                }>(fluxQuery);
                if (this._client) {
                    this.setConnected(true);
                }
                if (result?.length) {
                    const stored = result[0];
                    const storedState: ioBroker.State = {
                        // checked before the old value is deleted
                        val: getUpdatedValue(id, stored.val ?? stored.value ?? stored._value, state.val),
                        ack: ackFromDB(stored.ack),
                        q: qualityFromDB(stored.q),
                        ts: stored.ts || stored.time,
                        from: stored.from,
                    } as ioBroker.State;
                    if (state.ack !== undefined) {
                        storedState.ack = state.ack;
                    }
                    if (state.q !== undefined) {
                        storedState.q = state.q;
                    }
                    if (state.from) {
                        storedState.from = state.from;
                    }
                    storedState.ts = state.ts;

                    await this._delete(id, { mode: 'one', ts: new Date(stored.time || stored.ts).getTime() });
                    await this.pushValueIntoDB(id, storedState, true);
                } else {
                    this.log.error(`Cannot find value to delete for ${id}: ${JSON.stringify(state)}`);
                    throw new Error('not found');
                }
            } catch (error) {
                this.log.warn(`Error on update("${fluxQuery}): ${error} / ${JSON.stringify(error.message)}"`);
                throw error;
            }
        } else {
            throw new Error('not implemented');
        }
    }

    async updateState(msg: ioBroker.Message): Promise<void> {
        if (!msg.message) {
            this.log.error('updateState called with invalid data');
            this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call: ${JSON.stringify(msg)}`,
                },
                msg.callback,
            );
            return;
        }
        let id: string;
        if (Array.isArray(msg.message)) {
            this.log.debug(`updateState ${msg.message.length} items`);
            try {
                for (let i = 0; i < msg.message.length; i++) {
                    id = this._aliasMap[msg.message[i].id] ? this._aliasMap[msg.message[i].id] : msg.message[i].id;

                    if (msg.message[i].state && typeof msg.message[i].state === 'object') {
                        await this.update(id, msg.message[i].state);
                    } else {
                        this.log.warn(`Invalid state for ${JSON.stringify(msg.message[i])}`);
                    }
                }
                this.sendTo(msg.from, msg.command, { success: true, connected: !!this._connected }, msg.callback);
            } catch (error) {
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: false,
                        error: formatError(error),
                        connected: !!this._connected,
                    },
                    msg.callback,
                );
            }
        } else if (msg.message.state && Array.isArray(msg.message.state)) {
            this.log.debug(`updateState ${msg.message.state.length} items`);
            id = this._aliasMap[msg.message.id] ? this._aliasMap[msg.message.id] : msg.message.id;
            try {
                for (let j = 0; j < msg.message.state.length; j++) {
                    if (msg.message.state[j] && typeof msg.message.state[j] === 'object') {
                        await this.update(id, msg.message.state[j]);
                    } else {
                        this.log.warn(`Invalid state for ${JSON.stringify(msg.message.state[j])}`);
                    }
                }
                this.sendTo(msg.from, msg.command, { success: true, connected: !!this._connected }, msg.callback);
            } catch (error) {
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: false,
                        error: formatError(error),
                        connected: !!this._connected,
                    },
                    msg.callback,
                );
            }
        } else if (msg.message.id && msg.message.state && typeof msg.message.state === 'object') {
            this.log.debug('updateState 1 item');
            id = this._aliasMap[msg.message.id] ? this._aliasMap[msg.message.id] : msg.message.id;
            try {
                await this.update(id, msg.message.state);
                this.sendTo(msg.from, msg.command, { success: true, connected: !!this._connected }, msg.callback);
            } catch (error) {
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        success: !error,
                        error: formatError(error),
                        connected: !!this._connected,
                    },
                    msg.callback,
                );
            }
        } else {
            this.log.error('updateState called with invalid data');
            this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call: ${JSON.stringify(msg)}`,
                },
                msg.callback,
            );
        }
    }

    async storeStatePushData(
        id: string,
        state: ioBroker.State | null | undefined,
        applyRules?: boolean,
    ): Promise<void> {
        if (!state || typeof state !== 'object') {
            throw new Error(`State ${JSON.stringify(state)} for ${id} is not valid`);
        }

        if (!this._influxDPs[id]) {
            if (applyRules) {
                throw new Error(`influxdb not enabled for ${id}, so can not apply the rules as requested`);
            }
            this._influxDPs[id] = { realId: id, config: '{}' } as SavedInfluxDbCustomConfig;
        }
        try {
            if (applyRules) {
                await this.pushHistory(id, state);
            } else {
                await this.pushHelper(id, state);
            }
        } catch (error) {
            throw new Error(`Error writing state for ${id}: ${formatError(error)}, Data: ${JSON.stringify(state)}`);
        }
    }

    async storeState(msg: ioBroker.Message): Promise<void> {
        if (!msg.message) {
            this.log.error('storeState called with invalid data');
            this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call: ${JSON.stringify(msg)}`,
                },
                msg.callback,
            );
            return;
        }

        const errors = [];
        let successCount = 0;
        if (Array.isArray(msg.message)) {
            this.log.debug(`storeState ${msg.message.length} items`);
            for (let i = 0; i < msg.message.length; i++) {
                const id = this._aliasMap[msg.message[i].id] ? this._aliasMap[msg.message[i].id] : msg.message[i].id;
                try {
                    await this.storeStatePushData(id, msg.message[i].state, msg.message[i].rules);
                    successCount++;
                } catch (error) {
                    errors.push(formatError(error));
                }
            }
        } else if (msg.message.id && Array.isArray(msg.message.state)) {
            this.log.debug(`storeState ${msg.message.state.length} items`);
            const id = this._aliasMap[msg.message.id] ? this._aliasMap[msg.message.id] : msg.message.id;
            for (let j = 0; j < msg.message.state.length; j++) {
                try {
                    await this.storeStatePushData(id, msg.message.state[j], msg.message.rules);
                    successCount++;
                } catch (error) {
                    errors.push(formatError(error));
                }
            }
        } else if (msg.message.id && msg.message.state) {
            this.log.debug('storeState 1 item');
            const id = this._aliasMap[msg.message.id] ? this._aliasMap[msg.message.id] : msg.message.id;
            try {
                await this.storeStatePushData(id, msg.message.state, msg.message.rules);
                successCount++;
            } catch (error) {
                errors.push(formatError(error));
            }
        } else {
            this.log.error('storeState called with invalid data');
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call: ${JSON.stringify(msg)}`,
                },
                msg.callback,
            );
        }
        if (errors.length) {
            this.log.warn(`storeState executed with ${errors.length} errors: ${errors.join(', ')}`);
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `${errors.length} errors happened while storing data`,
                    errors,
                    successCount,
                },
                msg.callback,
            );
        }

        this.log.debug(`storeState executed with ${successCount} states successfully`);
        this.sendTo(
            msg.from,
            msg.command,
            {
                success: true,
                successCount,
                connected: !!this._connected,
                seriesBufferCounter: this._seriesBufferCounter,
                seriesBufferFlushPlanned: this._seriesBufferFlushPlanned,
            },
            msg.callback,
        );
    }

    async finish(callback?: () => void): Promise<void> {
        void this.setState?.('info.connection', false, true);

        if (!this._subscribeAll) {
            // unsubscribe
            for (const _id in this._influxDPs) {
                this.unsubscribeForeignStates(this._influxDPs[_id].realId);
            }
        } else {
            this._subscribeAll = false;
            this.unsubscribeForeignStates('*');
        }

        if (this._reconnectTimeout) {
            clearTimeout(this._reconnectTimeout);
            this._reconnectTimeout = null;
        }
        if (this._pingInterval) {
            clearInterval(this._pingInterval);
            this._pingInterval = null;
        }
        if (this._finished) {
            callback?.();
            return;
        }
        this._finished = true;
        if (this._seriesBufferChecker) {
            clearInterval(this._seriesBufferChecker);
            this._seriesBufferChecker = null;
        }
        if (this._writeBackoffTimer) {
            clearTimeout(this._writeBackoffTimer);
            this._writeBackoffTimer = null;
        }
        this.stopAggregateTicker();
        if (this._client) {
            this.writePendingAggregatedPoints();
        } else {
            // stopped before the client existed: keep the points in the buffer file
            for (const { id, state } of this._aggregatePending.splice(0)) {
                await this.bufferAggregatedPoint(id, state);
            }
        }
        const now = Date.now();
        for (const [id, aggregator] of this._aggregators) {
            // write what is known about the running interval and continue it after the restart
            const points = aggregator.collect(now);
            const partial = aggregator.partial(now);
            if (partial) {
                points.push(partial);
            }
            for (const point of points) {
                const state: ioBroker.State = {
                    val: point.val,
                    ts: point.ts,
                    lc: point.ts,
                    ack: true,
                    q: 0,
                    from: `system.adapter.${this.namespace}`,
                };
                try {
                    if (this._client) {
                        await this.pushHelper(id, state);
                    } else {
                        await this.bufferAggregatedPoint(id, state);
                    }
                } catch (error) {
                    this.logPushError(id, error);
                }
            }
            this._aggregateSnapshots[id] = aggregator.snapshot(now);
            this.log.info(`aggregation[${id}] stopped savedAt=${now}`);
        }

        for (const id in this._influxDPs) {
            if (!Object.prototype.hasOwnProperty.call(this._influxDPs, id)) {
                continue;
            }

            if (this._influxDPs[id].relogTimeout) {
                clearTimeout(this._influxDPs[id].relogTimeout);
                this._influxDPs[id].relogTimeout = null;
            }
            if (this._influxDPs[id].timeout) {
                clearTimeout(this._influxDPs[id].timeout);
                this._influxDPs[id].timeout = null;
            }
            if (this._influxDPs[id].blockTimeout) {
                clearTimeout(this._influxDPs[id].blockTimeout);
                this._influxDPs[id].blockTimeout = null;
            }

            try {
                if (this._influxDPs[id].skipped && !this._influxDPs[id].disableSkippedValueLogging) {
                    await this.pushHelper(id, this._influxDPs[id].skipped);
                    this._influxDPs[id].skipped = null;
                }
            } catch (error) {
                this.logPushError(id, error);
            }
            try {
                await this.flushBlocked(id);
            } catch (error) {
                this.logPushError(id, error);
            }
        }

        this.writeFileBufferToDisk();

        if (callback) {
            callback();
        } else {
            this.terminate();
        }
    }

    async getHistoryV1(msg: ioBroker.Message): Promise<void> {
        const startTime = Date.now();

        if (!msg.message?.options) {
            this.sendTo(
                msg.from,
                msg.command,
                {
                    error: 'Invalid call. No options for getHistory provided',
                },
                msg.callback,
            );
            return;
        }
        const idError = getHistoryIdProblem(msg.message.id);
        if (idError) {
            this.sendTo(
                msg.from,
                msg.command,
                { result: [], step: 0, error: idError, sessionId: msg.message.options.sessionId },
                msg.callback,
            );
            return;
        }
        const logId = (msg.message.id ? msg.message.id : 'all') + Date.now() + Math.random();
        let id: string = msg.message.id;

        const options: GetHistoryOptions = {
            start: msg.message.options.start,
            end: msg.message.options.end || new Date().getTime() + 5000000,
            step: parseInt(msg.message.options.step, 10) || undefined,
            count: parseInt(msg.message.options.count, 10),
            aggregate: msg.message.options.aggregate || 'average', // One of: max, min, average, total
            limit:
                parseInt(msg.message.options.limit, 10) ||
                parseInt(msg.message.options.count, 10) ||
                parseInt(this.config.limit as string, 10) ||
                2000,
            addId: msg.message.options.addId || false,
            ignoreNull: true,
            sessionId: msg.message.options.sessionId,
            returnNewestEntries: msg.message.options.returnNewestEntries || false,
            percentile:
                msg.message.options.aggregate === 'percentile'
                    ? parseInt(msg.message.options.percentile, 10) || 50
                    : undefined,
            quantile:
                msg.message.options.aggregate === 'quantile'
                    ? parseFloat(msg.message.options.quantile) || 0.5
                    : undefined,
            integralUnit:
                msg.message.options.aggregate === 'integral'
                    ? parseInt(msg.message.options.integralUnit, 10) || 60
                    : undefined,
            integralInterpolation:
                msg.message.options.aggregate === 'integral'
                    ? msg.message.options.integralInterpolation || 'none'
                    : undefined,
            removeBorderValues: msg.message.options.removeBorderValues || false,
            round: 0,
        };
        const withBorders = applyIntervalBorders(options, msg.message.options.intervalBorders);

        this.log.debug(`${logId} getHistory message: ${JSON.stringify(msg.message)}`);

        if (!options.count || isNaN(options.count)) {
            if (options.aggregate === 'none' || options.aggregate === 'onchange') {
                options.count = options.limit;
            } else {
                options.count = 500;
            }
        }

        // `new Date()` never throws: an unparsable date gave NaN and with it a NaN step. A numeric string
        // ("1700000000000") is a timestamp, too - as a date it is NaN as well.
        if (options.start) {
            options.start = toTimestamp(options.start);
            if (options.start === undefined) {
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        error: `Invalid call. Start date ${JSON.stringify(msg.message.options.start)} is not a valid date`,
                    },
                    msg.callback,
                );
                return;
            }
        }

        options.end = toTimestamp(options.end);
        if (options.end === undefined) {
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call. End date ${JSON.stringify(msg.message.options.end)} is not a valid date`,
                },
                msg.callback,
            );
        }

        if (!options.start && options.count) {
            options.returnNewestEntries = true;
        }

        if (
            msg.message.options.round !== null &&
            msg.message.options.round !== undefined &&
            msg.message.options.round !== ''
        ) {
            msg.message.options.round = parseInt(msg.message.options.round, 10);
            if (!isFinite(msg.message.options.round) || msg.message.options.round < 0) {
                options.round = this.config.round as number;
            } else {
                options.round = Math.pow(10, parseInt(msg.message.options.round, 10));
            }
        } else {
            options.round = this.config.round as number;
        }

        // Do not create an entry in _influxDPs here: its presence means "logging enabled" for this ID
        const debugLog =
            !!msg.message.options.enableDebugLogs ||
            (id && !!this._influxDPs[id]?.enableDebugLogs) ||
            this.config.enableDebugLogs;

        if (id && this._aliasMap[id]) {
            id = this._aliasMap[id];
        }

        if (options.aggregate === 'percentile' && (options.percentile! < 0 || options.percentile! > 100)) {
            this.log.error(`Invalid percentile value: ${options.percentile}, use 50 as default`);
            options.percentile = 50;
        }

        if (options.aggregate === 'quantile' && (options.quantile! < 0 || options.quantile! > 1)) {
            this.log.error(`Invalid quantile value: ${options.quantile}, use 0.5 as default`);
            options.quantile = 0.5;
        }

        if (
            options.aggregate === 'integral' &&
            (typeof options.integralUnit !== 'number' || options.integralUnit <= 0)
        ) {
            this.log.error(`Invalid integralUnit value: ${options.integralUnit}, use 60s as default`);
            options.integralUnit = 60;
        }

        if (!options.start && !options.count) {
            options.start = options.end - 86400000; // - 1 day
        }

        if (options.start! > options.end) {
            const _end = options.end;
            options.end = options.start;
            options.start = _end;
        }

        if (debugLog) {
            this.log.debug(`${logId} getHistory (InfluxDB1) call: ${JSON.stringify(options)}`);
        }

        let resultsFromInfluxDB =
            !msg.message.useAdapter &&
            !withBorders &&
            options.aggregate !== 'onchange' &&
            options.aggregate !== 'none' &&
            options.aggregate !== 'minmax';

        if (options.aggregate === 'integral' && options.integralInterpolation === 'linear') {
            resultsFromInfluxDB = false;
        }

        // Without start (and step) there is no range to divide into intervals: the step was NaN and the query
        // failed. Like sql and history: read the newest `count` values, @iobroker/aggregate builds the intervals.
        if (!options.start && !options.step) {
            resultsFromInfluxDB = false;
        }

        // query one timegroup-value more than requested originally at start and end
        // to make sure to have no 0 values because of the way InfluxDB does group by time

        if (resultsFromInfluxDB) {
            if (!options.step) {
                // calculate "step" based on difference between start and end using count
                options.step = Math.round((options.end! - options.start!) / options.count!);
            }
            if (options.start) {
                options.start -= options.step;
            }
            options.end! += options.step;
            options.limit! += 2;
        }

        options.preAggregated = true;
        let query = 'SELECT';
        if (options.step) {
            switch (options.aggregate) {
                case 'average':
                    query += ' mean(value) as val';
                    break;

                case 'max':
                    query += ' max(value) as val';
                    break;

                case 'min':
                    query += ' min(value) as val';
                    break;

                case 'percentile':
                    query += ` percentile(value, ${options.percentile}) as val`;
                    break;

                case 'quantile':
                    query += ` percentile(value, ${options.quantile! * 100}) as val`;
                    break;

                case 'integral':
                    if (options.integralInterpolation === 'linear') {
                        query += ' value';
                        options.preAggregated = false;
                    } else {
                        query += ` integral(value, ${options.integralUnit}s) as val`;
                    }
                    break;

                case 'total':
                    query += ' sum(value) as val';
                    break;

                case 'count':
                    if (this.config.dbversion === '3.x') {
                        // InfluxQL count() reports nothing for a boolean measurement on InfluxDB 3: count in Node
                        query += ' value';
                        options.preAggregated = false;
                    } else {
                        query += ' count(value) as val';
                    }
                    break;

                case 'none':
                case 'onchange':
                case 'minmax':
                    query += ' value';
                    options.preAggregated = false;
                    break;

                default:
                    query += ' mean(value) as val';
                    break;
            }
        } else {
            query += ' *';
            options.preAggregated = false;
        }

        const safeId = escapeInfluxQLIdentifier(id);
        query += ` from "${safeId}"`;

        query += ` WHERE `;
        if (options.start) {
            query += ` time > '${new Date(options.start).toISOString()}' AND `;
        }
        query += ` time < '${new Date(options.end!).toISOString()}'`;

        if (resultsFromInfluxDB) {
            query += ` GROUP BY time(${options.step}ms) fill(previous)`;
        }

        if (
            (!options.start && options.count) ||
            (options.aggregate === 'none' && options.count && options.returnNewestEntries)
        ) {
            query += ` ORDER BY time DESC`;
        } else {
            query += ' ORDER BY time ASC';
        }

        if (resultsFromInfluxDB) {
            query += ` LIMIT ${options.limit}`;
        } else if (
            !withBorders &&
            countLimitsRawValues(options) &&
            options.aggregate !== 'minmax' &&
            options.aggregate !== 'integral'
        ) {
            // With borders, `count` is the number of intervals and not of the raw values
            query += ` LIMIT ${options.count}`;
        }

        // select one datapoint more than wanted
        if (!options.removeBorderValues) {
            let addQuery = '';
            if (options.start) {
                addQuery = `SELECT value from "${safeId}" WHERE time <= '${new Date(options.start).toISOString()}' ORDER BY time DESC LIMIT 1;`;
                query = addQuery + query;
            }
            addQuery = `;SELECT value from "${safeId}" WHERE time >= '${new Date(options.end!).toISOString()}' LIMIT 1`;
            query += addQuery;
        }

        if (debugLog) {
            this.log.debug(`${logId} History-Queries to execute: ${query}`);
        }

        try {
            const storedCount = await this.storeBufferedSeries(id);
            setTimeout(
                async () => {
                    if (!this._client) {
                        sendResponse(this, msg, id, options, 'Database no longer connected', startTime);
                        return;
                    }
                    try {
                        const rows = await this._client.query<
                            {
                                val: number;
                                value?: number;
                                time: number;
                                ts?: number;
                                q: number;
                                from: string;
                                ack: boolean;
                            }[]
                        >(query);
                        this.setConnected(true);
                        if (debugLog) {
                            this.log.debug(`${logId} Response rows: ${JSON.stringify(rows)}`);
                        }

                        const result: IobDataEntry[] = [];

                        if (rows?.length) {
                            for (let qr = 0; qr < rows.length; qr++) {
                                if (Array.isArray(rows[qr])) {
                                    for (let rr = 0; rr < rows[qr].length; rr++) {
                                        const storedItem = rows[qr][rr];
                                        const item: IobDataEntry = {
                                            ts: 0,
                                            val: null,
                                        };
                                        if (storedItem.val !== undefined) {
                                            item.val = storedItem.val;
                                        } else if (storedItem.value !== undefined) {
                                            item.val = storedItem.value!;
                                        }
                                        if (storedItem.time) {
                                            item.ts = new Date(storedItem.time).getTime();
                                        } else if (storedItem.ts) {
                                            item.ts = new Date(storedItem.ts).getTime();
                                        }
                                        if (storedItem.from) {
                                            item.from = storedItem.from;
                                        }
                                        if (storedItem.ack !== undefined) {
                                            item.ack = ackFromDB(storedItem.ack);
                                        }
                                        if (storedItem.q !== undefined) {
                                            item.q = qualityFromDB(storedItem.q);
                                        }
                                        result.push(item);
                                    }
                                } else {
                                    // rows[qr] is already a value
                                    const storedItem = rows[qr] as unknown as {
                                        val: number;
                                        value?: number;
                                        time: number;
                                        ts?: number;
                                        q: number;
                                        from: string;
                                        ack: boolean;
                                    };
                                    const item: IobDataEntry = {
                                        ts: 0,
                                        val: null,
                                    };
                                    if (storedItem.val !== undefined) {
                                        item.val = storedItem.val;
                                    } else if (storedItem.value !== undefined) {
                                        item.val = storedItem.value!;
                                    }
                                    if (storedItem.time) {
                                        item.ts = new Date(storedItem.time).getTime();
                                    } else if (storedItem.ts) {
                                        item.ts = new Date(storedItem.ts).getTime();
                                    }
                                    if (storedItem.from) {
                                        item.from = storedItem.from;
                                    }
                                    if (storedItem.ack !== undefined) {
                                        item.ack = ackFromDB(storedItem.ack);
                                    }
                                    if (storedItem.q !== undefined) {
                                        item.q = qualityFromDB(storedItem.q);
                                    }
                                    result.push(item);
                                }
                            }
                            result.sort(sortByTs);
                        }

                        try {
                            sendResponse(this, msg, id, options, result, startTime);
                        } catch (e) {
                            sendResponse(this, msg, id, options, e.toString(), startTime);
                        }
                    } catch (error) {
                        if (this._client.getHostsAvailable() === 0) {
                            this.setConnected(false);
                        }
                        this.log.error(`getHistory: ${formatError(error)}`);
                        sendResponse(this, msg, id, options, formatError(error), startTime);
                    }
                },
                storedCount ? 50 : 0,
            );
        } catch (error) {
            this.log.info(`Error storing buffered series for ${id} before GetHistory: ${formatError(error)}`);
        }
    }

    async getHistoryV2(msg: ioBroker.Message): Promise<void> {
        const startTime = Date.now();

        if (!msg.message?.options) {
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: 'Invalid call. No options for getHistory provided',
                },
                msg.callback,
            );
        }
        const idError = getHistoryIdProblem(msg.message.id);
        if (idError) {
            return this.sendTo(
                msg.from,
                msg.command,
                { result: [], step: 0, error: idError, sessionId: msg.message.options.sessionId },
                msg.callback,
            );
        }

        const options: GetHistoryOptions = {
            start: msg.message.options.start,
            end: msg.message.options.end || new Date().getTime() + 5000000,
            step: parseInt(msg.message.options.step, 10) || undefined,
            count: parseInt(msg.message.options.count, 10),
            aggregate: msg.message.options.aggregate || 'average', // One of: max, min, average, total
            limit:
                parseInt(msg.message.options.limit, 10) ||
                parseInt(msg.message.options.count, 10) ||
                parseInt(this.config.limit as string, 10) ||
                2000,
            addId: msg.message.options.addId || false,
            ignoreNull: true,
            sessionId: msg.message.options.sessionId,
            returnNewestEntries: msg.message.options.returnNewestEntries || false,
            percentile:
                msg.message.options.aggregate === 'percentile'
                    ? parseInt(msg.message.options.percentile, 10) || 50
                    : undefined,
            quantile:
                msg.message.options.aggregate === 'quantile'
                    ? parseFloat(msg.message.options.quantile) || 0.5
                    : undefined,
            integralUnit:
                msg.message.options.aggregate === 'integral'
                    ? parseInt(msg.message.options.integralUnit, 10) || 60
                    : undefined,
            integralInterpolation:
                msg.message.options.aggregate === 'integral'
                    ? msg.message.options.integralInterpolation || 'none'
                    : undefined,
            removeBorderValues: msg.message.options.removeBorderValues || false,
        };
        const withBorders = applyIntervalBorders(options, msg.message.options.intervalBorders);
        const logId = (msg.message.id ? msg.message.id : 'all') + Date.now() + Math.random();
        let id: string = msg.message.id;

        this.log.debug(`${logId} getHistory message: ${JSON.stringify(msg.message)}`);

        if (!options.count || isNaN(options.count)) {
            if (options.aggregate === 'none' || options.aggregate === 'onchange') {
                options.count = options.limit;
            } else {
                options.count = 500;
            }
        }

        // `new Date()` never throws: an unparsable date gave NaN and with it a NaN step. A numeric string
        // ("1700000000000") is a timestamp, too - as a date it is NaN as well.
        if (options.start) {
            options.start = toTimestamp(options.start);
            if (options.start === undefined) {
                return this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        error: `Invalid call. Start date ${JSON.stringify(msg.message.options.start)} is not a valid date`,
                    },
                    msg.callback,
                );
            }
        }

        options.end = toTimestamp(options.end);
        if (options.end === undefined) {
            return this.sendTo(
                msg.from,
                msg.command,
                {
                    error: `Invalid call. End date ${JSON.stringify(msg.message.options.end)} is not a valid date`,
                },
                msg.callback,
            );
        }

        if (!options.start && options.count) {
            options.returnNewestEntries = true;
        }

        if (
            msg.message.options.round !== null &&
            msg.message.options.round !== undefined &&
            msg.message.options.round !== ''
        ) {
            msg.message.options.round = parseInt(msg.message.options.round, 10);
            if (!isFinite(msg.message.options.round) || msg.message.options.round < 0) {
                options.round = this.config.round as number;
            } else {
                options.round = Math.pow(10, parseInt(msg.message.options.round, 10));
            }
        } else {
            options.round = this.config.round as number;
        }

        // Do not create an entry in _influxDPs here: its presence means "logging enabled" for this ID
        const debugLog =
            !!msg.message.options.enableDebugLogs ||
            (id && !!this._influxDPs[id]?.enableDebugLogs) ||
            this.config.enableDebugLogs;

        if (id && this._aliasMap[id]) {
            id = this._aliasMap[id];
        }

        if (options.aggregate === 'percentile' && (options.percentile! < 0 || options.percentile! > 100)) {
            this.log.error(`Invalid percentile value: ${options.percentile}, use 50 as default`);
            options.percentile = 50;
        }

        if (options.aggregate === 'quantile' && (options.quantile! < 0 || options.quantile! > 1)) {
            this.log.error(`Invalid quantile value: ${options.quantile}, use 0.5 as default`);
            options.quantile = 0.5;
        }

        if (
            options.aggregate === 'integral' &&
            (typeof options.integralUnit !== 'number' || options.integralUnit <= 0)
        ) {
            this.log.error(`Invalid integralUnit value: ${options.integralUnit}, use 60s as default`);
            options.integralUnit = 60;
        }
        if (!options.start && !options.count) {
            options.start = options.end - 86400000; // - 1 day
        }

        if (options.start! > options.end) {
            const _end = options.end;
            options.end = options.start;
            options.start = _end;
        }

        if (debugLog) {
            this.log.debug(`${logId} getHistory (InfluxDB2) options final: ${JSON.stringify(options)}`);
        }

        const resultsFromInfluxDB =
            !withBorders &&
            // Without start (and step) there is no range to divide into intervals: the step was NaN and the query
            // failed. Like sql and history: read the newest `count` values, @iobroker/aggregate builds the intervals.
            !!(options.start || options.step) &&
            options.aggregate !== 'onchange' &&
            options.aggregate !== 'none' &&
            options.aggregate !== 'minmax';

        // query one timegroup-value more than requested originally at start and end
        // to make sure to have no 0 values because of the way InfluxDB does group by time
        if (resultsFromInfluxDB) {
            if (!options.step) {
                // calculate "step" based on difference between start and end using count
                options.step = Math.round((options.end! - options.start!) / options.count!);
            }
            if (options.start) {
                options.start -= options.step;
            }
            options.end! += options.step;
            options.limit! += 2;
        }

        const valueColumn = this.config.usetags ? '_value' : 'value';

        // Escape id and bucket name to prevent Flux injection (incl. Flux string interpolation)
        const safeId = escapeFluxString(id);
        const safeBucket = escapeFluxString(this.config.dbname);

        // Workaround to detect if measurement is of type bool (to skip non-sensual aggregation options)
        // There seems to be no officially supported way to detect this, so we check it by forcing a type-conflict;
        const booleanTypeCheckQuery = `
        from(bucket: "${safeBucket}")
|> range(${options.start ? `start: ${new Date(options.start).toISOString()}, ` : `start: ${new Date(options.end! - ((this.config.retention as number) || 31536000) * 1000).toISOString()}, `}stop: ${new Date(options.end!).toISOString()})
|> filter(fn: (r) => r["_field"] == "value" and r["_measurement"] == "${safeId}" and contains(value: r._value, set: [true, false]))
${this.config.usetags ? ' |> duplicate(column: "_value", as: "value")' : ' |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")'}
|> group()`;

        try {
            const storedCount = await this.storeBufferedSeries(id);
            setTimeout(
                async () => {
                    let supportsAggregates;
                    // Detect of measurement does support aggregates (is number)
                    try {
                        const result = await this._client?.query<{ error?: string }>(booleanTypeCheckQuery);
                        // If shutdown in between
                        if (this._finished) {
                            return;
                        }
                        if (id && this._influxDPs[id]?.storageType && this._influxDPs[id].storageType !== 'Number') {
                            supportsAggregates = false;
                        } else {
                            if (debugLog) {
                                this.log.debug(`${logId} Bool check result: ${JSON.stringify(result)}`);
                            }
                            supportsAggregates = !!result?.find(r => r.error?.includes('type conflict: bool'));
                        }
                    } catch (error) {
                        if (formatError(error).includes('type conflict: bool')) {
                            if (debugLog) {
                                this.log.debug(`${logId} Bool check error: ${formatError(error)}`);
                            }
                            supportsAggregates = true;
                        } else {
                            // real error
                            this.sendTo(
                                msg.from,
                                msg.command,
                                {
                                    result: [],
                                    error: formatError(error),
                                    sessionId: options.sessionId,
                                },
                                msg.callback,
                            );
                            return;
                        }
                    }

                    if (supportsAggregates && id) {
                        const config = this._influxDPs[id];
                        if (config?.state && typeof config.state.val !== 'number') {
                            supportsAggregates = false;
                        } else if (config?.skipped && typeof config.skipped.val !== 'number') {
                            supportsAggregates = false;
                        }
                    }
                    if (!supportsAggregates && debugLog) {
                        this.log.debug(
                            `${logId} Measurement ${id} seems to be no number - skipping aggregation options`,
                        );
                    }

                    const fluxQueries: string[] = [];
                    let fluxQuery = `from(bucket: "${safeBucket}") `;

                    fluxQuery += ` |> range(${options.start ? `start: ${new Date(options.start).toISOString()}, ` : `start: ${new Date(options.end! - ((this.config.retention as number) || 31536000) * 1000).toISOString()}, `}stop: ${new Date(options.end!).toISOString()})`;
                    fluxQuery += ` |> filter(fn: (r) => r["_measurement"] == "${safeId}"${resultsFromInfluxDB && supportsAggregates ? ` and r["_field"] == "value"` : ''})`; // we cannot aggregate ack or from

                    if (!this.config.usetags) {
                        fluxQuery += ' |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")';
                    }

                    if (resultsFromInfluxDB && supportsAggregates) {
                        if (this.config.usetags) {
                            // q, ack and from are tags here: every combination of them is a series (table) of its
                            // own, and the aggregate was calculated per combination, i.e. several values for one
                            // interval. Merge them first, as pivot does for the fields.
                            fluxQuery += ' |> group(columns: ["_measurement", "_field"])';
                        }
                        if (options.step !== undefined && options.step !== null && options.step > 0) {
                            fluxQuery += ` |> window(every: ${options.step}ms)`;
                        }
                        fluxQuery += `|> fill(column: "${valueColumn}", usePrevious: true)`;
                    } else if (options.aggregate !== 'minmax') {
                        fluxQuery += ` |> group()`;
                    }

                    if (
                        (!options.start && options.count) ||
                        (options.aggregate === 'none' && options.count && options.returnNewestEntries)
                    ) {
                        fluxQuery += ` |> sort(columns:["_time"], desc: true)`;
                    } else {
                        fluxQuery += ` |> sort(columns:["_time"], desc: false)`;
                    }

                    // With borders, `count` is the number of intervals and not of the raw values
                    if (
                        !withBorders &&
                        !(resultsFromInfluxDB && supportsAggregates) &&
                        options.aggregate !== 'minmax' &&
                        countLimitsRawValues(options)
                    ) {
                        fluxQuery += ` |> limit(n: ${options.count})`;
                    }

                    if (resultsFromInfluxDB && options.step && supportsAggregates) {
                        options.preAggregated = true;
                        switch (options.aggregate) {
                            case 'average':
                                fluxQuery += ` |> mean(column: "${valueColumn}")`;
                                break;

                            case 'max':
                                fluxQuery += ` |> max(column: "${valueColumn}")`;
                                break;

                            case 'min':
                                fluxQuery += ` |> min(column: "${valueColumn}")`;
                                break;

                            case 'percentile':
                                fluxQuery += ` |> quantile(column: "${valueColumn}", q: ${options.percentile! / 100})`;
                                break;

                            case 'quantile':
                                fluxQuery += ` |> quantile(column: "${valueColumn}", q: ${options.quantile})`;
                                break;

                            case 'integral':
                                fluxQuery += ` |> integral(column: "${valueColumn}", unit: ${options.integralUnit}s, interpolate: ${options.integralInterpolation === 'linear' ? '"linear"' : '""'})`;
                                break;

                            case 'total':
                                fluxQuery += ` |> sum(column: "${valueColumn}")`;
                                break;

                            case 'count':
                                fluxQuery += ` |> count(column: "${valueColumn}")`;
                                break;

                            default:
                                fluxQuery += ` |> mean(column: "${valueColumn}")`;
                                options.preAggregated = false;
                                break;
                        }
                    }

                    if (this.config.usetags) {
                        fluxQuery += ' |> duplicate(column: "_value", as: "value")';
                    }

                    fluxQueries.push(fluxQuery);

                    // select one datapoint more than wanted
                    if (!options.removeBorderValues) {
                        let addFluxQuery = '';
                        if (options.start) {
                            // get one entry "before" the defined timeframe for displaying purposes
                            addFluxQuery = `from(bucket: "${safeBucket}")
|> range(start: ${new Date(options.start - ((this.config.retention as number) || 31536000) * 1000).toISOString()}, stop: ${new Date(options.start - 1).toISOString()})
|> filter(fn: (r) => r["_measurement"] == "${safeId}"${resultsFromInfluxDB && supportsAggregates ? ` and r["_field"] == "value"` : ''})
|> last()
${!this.config.usetags ? '|> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")' : ''}`;

                            fluxQueries.unshift(addFluxQuery);
                        }
                        // get one entry "after" the defined timeframe for displaying purposes
                        addFluxQuery = `from(bucket: "${safeBucket}")
|> range(start: ${new Date(options.end! + 1).toISOString()})
|> filter(fn: (r) => r["_measurement"] == "${safeId}"${resultsFromInfluxDB && supportsAggregates ? ` and r["_field"] == "value"` : ''})
|> first()
${!this.config.usetags ? '|> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")' : ''}`;
                        fluxQueries.push(addFluxQuery);
                    }

                    if (debugLog) {
                        this.log.debug(`${logId} History-queries to execute: ${fluxQueries.join('\n---\n')}`);
                    }

                    try {
                        // if specific id requested
                        const rows = await this._client?.queries<{
                            val?: number;
                            value?: number;
                            _start?: number;
                            _stop?: number;
                            _measurement?: string;
                            time?: number;
                            ts?: number;
                            from?: string;
                            ack?: boolean;
                            q?: number;
                        }>(fluxQueries);
                        if (!rows) {
                            if (!this._client?.getHostsAvailable()) {
                                this.setConnected(false);
                            }
                        } else {
                            this.setConnected(true);
                        }
                        if (debugLog) {
                            this.log.debug(`${logId} Parsing retrieved rows:${JSON.stringify(rows)}`);
                        }

                        const result: IobDataEntry[] = [];

                        if (rows?.length) {
                            for (let qr = 0; qr < rows.length; qr++) {
                                for (let rr = 0; rr < rows[qr].length; rr++) {
                                    const item: IobDataEntry = {
                                        ts: 0,
                                        val: null,
                                    };
                                    const storedItem = rows[qr][rr];
                                    if (storedItem.val !== undefined) {
                                        item.val = storedItem.val;
                                    } else if (storedItem.value !== undefined) {
                                        item.val = storedItem.value!;
                                    }
                                    if (storedItem.time) {
                                        item.ts = new Date(storedItem.time).getTime();
                                    } else if (storedItem.ts) {
                                        item.ts = new Date(storedItem.ts).getTime();
                                    } else if (storedItem._start && storedItem._stop) {
                                        const startTime = new Date(storedItem._start).getTime();
                                        const stopTime = new Date(storedItem._stop).getTime();
                                        item.ts = Math.round(startTime + (stopTime - startTime) / 2);
                                    }
                                    if (storedItem.from) {
                                        item.from = storedItem.from;
                                    }
                                    if (storedItem.ack !== undefined) {
                                        item.ack = ackFromDB(storedItem.ack);
                                    }
                                    if (storedItem.q !== undefined) {
                                        item.q = qualityFromDB(storedItem.q);
                                    }

                                    if (typeof item.val === 'number' && options.round) {
                                        item.val = Math.round(item.val * options.round) / options.round;
                                    }
                                    result.push(item);
                                }
                            }
                            result.sort(sortByTs);
                        }

                        try {
                            sendResponse(this, msg, id, options, result, startTime);
                        } catch (e) {
                            sendResponse(this, msg, id, options, e.toString(), startTime);
                        }
                    } catch (error) {
                        if (!this._client?.getHostsAvailable()) {
                            this.setConnected(false);
                        }
                        this.log.error(`getHistory: ${formatError(error)}`);
                    }
                },
                storedCount ? 50 : 0,
            );
        } catch (error) {
            this.log.info(`Error storing buffered series for ${id} before GetHistory: ${formatError(error)}`);
        }
    }

    async query(msg: ioBroker.Message): Promise<void> {
        if (this._client) {
            const query = msg.message.query || msg.message;

            if (!query || typeof query !== 'string') {
                this.log.error(`query missing: ${query}`);
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        result: [],
                        error: 'Query missing',
                    },
                    msg.callback,
                );
                return;
            }

            this.log.debug(`query: ${query}`);

            try {
                let rows = await this._client?.query<
                    {
                        time?: number;
                        ts?: number;
                        _start: number;
                        _stop: number;
                        value: number;
                        val: number;
                    }[]
                >(query);
                this.setConnected(true);
                if (Array.isArray(rows) && rows.length && !Array.isArray(rows[0])) {
                    // The new influx lib returns only one array, sp reformat it because of backwards compatibility
                    rows = [rows as any];
                }

                this.log.debug(`result: ${JSON.stringify(rows)}`);

                // as the answer from DB could have any type as we request not only time series, just try to format time and value
                for (let r = 0, l = rows.length; r < l; r++) {
                    for (let rr = 0, ll = rows[r].length; rr < ll; rr++) {
                        const item = rows[r][rr];
                        if (item.time) {
                            item.ts = new Date(item.time).getTime();
                            delete item.time;
                        } else if (item._start && item._stop) {
                            const startTime = new Date(item._start).getTime();
                            const stopTime = new Date(item._stop).getTime();
                            item.ts = startTime + (stopTime - startTime) / 2;
                        } else if (item.value !== undefined) {
                            item.val = item.value;
                        }
                    }
                }

                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        result: rows,
                        ts: Date.now(),
                    },
                    msg.callback,
                );
            } catch (error) {
                if (!this._client.getHostsAvailable()) {
                    this.setConnected(false);
                }
                this.log.error(`query: ${formatError(error)}`);
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        result: [],
                        error: formatError(error),
                    },
                    msg.callback,
                );
            }
        } else {
            this.sendTo(
                msg.from,
                msg.command,
                {
                    result: [],
                    error: 'No connection',
                },
                msg.callback,
            );
        }
    }

    async multiQuery(msg: ioBroker.Message): Promise<void> {
        if (this._client) {
            const queriesString = msg.message.query || msg.message;

            let queries: string[];
            try {
                //parse queries to array
                queries = String(queriesString).split(';');

                for (let q = 0, len = queries.length; q < len; q++) {
                    if (!queries[q] || typeof queries[q] !== 'string') {
                        throw new Error(`Array element #${q + 1}: Query messing`);
                    }
                }
            } catch (error) {
                this.log.warn(`Error in received multiQuery: ${formatError(error)}`);
                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        result: [],
                        error: formatError(error),
                    },
                    msg.callback,
                );
                return;
            }
            this.log.debug(`queries: ${JSON.stringify(queries)}`);

            try {
                // Flux has no statement delimiter, so every query is sent on its own (one result entry per query)
                const rows: {
                    time?: number | string | Date;
                    ts?: number;
                    value?: number;
                    val?: number;
                }[][] = (await this._client.queries(queries)) || [];
                this.setConnected(true);

                this.log.debug(`result: ${JSON.stringify(rows)}`);

                // as the answer from DB could have any type as we request not only time series, just try to format time and value
                for (let r = 0, l = rows.length; r < l; r++) {
                    for (let rr = 0, ll = rows[r].length; rr < ll; rr++) {
                        const item = rows[r][rr];
                        if (item.time) {
                            item.ts = new Date(item.time).getTime();
                            delete item.time;
                        } else if (item.value !== undefined) {
                            item.val = item.value;
                        }
                    }
                }

                this.sendTo(
                    msg.from,
                    msg.command,
                    {
                        result: rows,
                        ts: Date.now(),
                    },
                    msg.callback,
                );
            } catch (error) {
                if (error) {
                    if (!this._client?.getHostsAvailable()) {
                        this.setConnected(false);
                    }
                    this.log.error(`queries: ${formatError(error)}`);
                    return this.sendTo(
                        msg.from,
                        msg.command,
                        {
                            result: [],
                            error: formatError(error),
                        },
                        msg.callback,
                    );
                }
            }
        } else {
            this.sendTo(
                msg.from,
                msg.command,
                {
                    result: [],
                    error: 'No connection',
                },
                msg.callback,
            );
        }
    }

    enableHistory(msg: ioBroker.Message): void {
        if (!msg.message?.id) {
            this.log.error('enableHistory called with invalid data');
            this.sendTo(msg.from, msg.command, { error: 'Invalid call' }, msg.callback);
            return;
        }
        const options: Record<string, any> = { ...msg.message.options, enabled: true };

        this.writeCustomConfig(msg.message.id, options).then(
            () => {
                this.log.info(`enableHistory: ${msg.message.id} ${JSON.stringify(options)}`);
                this.sendTo(msg.from, msg.command, { success: true }, msg.callback);
            },
            error => {
                this.log.error(`enableHistory: ${formatError(error)}`);
                this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
            },
        );
    }

    /**
     * Write `options` into the custom config of this instance.
     *
     * The object is read and written as a whole instead of using `extendForeignObject`, because
     * `extendObject` merges arrays element by element: a shorter or empty `customTags` list would keep
     * the rows that were removed. Everything of the custom config of this instance that `options` does
     * not mention stays untouched, and so do the custom configs of other instances.
     *
     * @param id the ID of the datapoint
     * @param options the attributes of the custom config to write
     */
    async writeCustomConfig(id: string, options: Record<string, any>): Promise<void> {
        const obj = await this.getForeignObjectAsync(id);
        if (!obj) {
            // The object does not exist (yet). extendForeignObject creates it, as enableHistory always did
            await this.extendForeignObjectAsync(id, {
                common: { custom: { [this.namespace]: options } },
            });
            return;
        }
        obj.common.custom ||= {};
        obj.common.custom[this.namespace] = { ...obj.common.custom[this.namespace], ...options };
        await this.setForeignObjectAsync(id, obj);
    }

    disableHistory(msg: ioBroker.Message): void {
        if (!msg.message || !msg.message.id) {
            this.log.error('disableHistory called with invalid data');
            this.sendTo(msg.from, msg.command, { error: 'Invalid call' }, msg.callback);
            return;
        }
        const obj = {
            common: {
                custom: { [this.namespace]: { enabled: false } },
            },
        } as ioBroker.StateObject;
        this.extendForeignObject(msg.message.id, obj, error => {
            if (error) {
                this.log.error(`disableHistory: ${error}`);
                this.sendTo(msg.from, msg.command, { error }, msg.callback);
            } else {
                this.log.info(JSON.stringify(obj));
                this.sendTo(msg.from, msg.command, { success: true }, msg.callback);
            }
        });
    }

    getEnabledDPs(msg: ioBroker.Message): void {
        const data: { [id: string]: InfluxDbCustomConfigTyped } = {};
        for (const id in this._influxDPs) {
            if (Object.prototype.hasOwnProperty.call(this._influxDPs, id) && this._influxDPs[id]?.enabled) {
                data[this._influxDPs[id].realId] = JSON.parse(this._influxDPs[id].config);
            }
        }

        this.sendTo(msg.from, msg.command, data, msg.callback);
    }

    /**
     * Every measurement the configured database (bucket) contains.
     *
     * A measurement is named after the ioBroker ID (or its alias) that was logged into it, so this is the
     * list of datapoints that really have data - independent of whether their logging is still enabled.
     */
    async readMeasurements(): Promise<string[]> {
        if (!this._client) {
            throw new Error('not connected');
        }

        if (this._client.listMeasurements) {
            return this._client.listMeasurements();
        }

        if (this.isInfluxQL()) {
            const rows = await this._client.query<{ name: string }>('SHOW MEASUREMENTS');
            return (rows || []).map(row => row.name).filter(name => !!name);
        }

        // `schema.measurements` only looks at the last 30 days by default, so a datapoint whose logging
        // was stopped earlier would be missing - the whole range InfluxDB can store must be scanned
        const bucket = escapeFluxString(this.config.dbname);
        let rows: { _value: string }[] | undefined;
        try {
            rows = await this._client.query<{ _value: string }>(
                `import "influxdata/influxdb/schema"\nschema.measurements(bucket: "${bucket}", start: ${new Date(MIN_INFLUX_TIME).toISOString()}, stop: ${new Date(MAX_INFLUX_TIME).toISOString()})`,
            );
        } catch (error) {
            // InfluxDB 2.0 knows no range for `schema.measurements` yet. `schema.tagValues` has a start,
            // but only as duration: back to 1970 covers every timestamp ioBroker can write
            if (!String(error).includes('unexpected argument start')) {
                throw error;
            }
            rows = await this._client.query<{ _value: string }>(
                `import "influxdata/influxdb/schema"\nschema.tagValues(bucket: "${bucket}", tag: "_measurement", start: -${Math.ceil(Date.now() / 1000)}s)`,
            );
        }
        return (rows || []).map(row => row._value).filter(name => !!name);
    }

    /**
     * The type a measurement stores its values as.
     *
     * InfluxDB pins the type of a measurement with its first point but does not report it, so it is taken
     * from the places that know it: the configured `storageType`, the last logged value and finally the
     * object behind the datapoint. It is only needed to interpret a value that is edited in the admin, so
     * an unknown type (`null`) is no problem - and the data of a deleted state stays readable.
     */
    async getStorageType(id: string): Promise<StorageType | null> {
        const settings: SavedInfluxDbCustomConfig | undefined = this._influxDPs[id];
        if (settings?.storageType) {
            return settings.storageType;
        }

        const cached = settings?.state?.val;
        if (typeof cached === 'number') {
            return 'Number';
        }
        if (typeof cached === 'boolean') {
            return 'Boolean';
        }
        if (typeof cached === 'string') {
            // without a storageType a numeric or boolean string is converted before it is written
            if (cached.trim() !== '' && isFinite(cached as unknown as number)) {
                return 'Number';
            }
            return cached === 'true' || cached === 'false' ? 'Boolean' : 'String';
        }

        try {
            const obj = await this.getForeignObjectAsync(settings?.realId || id);
            switch ((obj?.common as ioBroker.StateCommon | undefined)?.type) {
                case 'number':
                    return 'Number';
                case 'boolean':
                    return 'Boolean';
                case 'string':
                    return 'String';
            }
        } catch {
            // the object does not exist (anymore) - the data of a deleted state stays readable
        }

        return null;
    }

    /**
     * Answer the `getDatapoints` message: every datapoint that has data in the database, no matter whether
     * its logging is still enabled.
     */
    /**
     * Collect the statistics of every measurement of the database.
     *
     * The measurement list comes from the index, so a datapoint whose logging was switched off
     * years ago is still listed - with a count of 0 if nothing of it falls into the range. The
     * status is what makes the table actionable, and it is deliberately derived from ioBroker,
     * not from the database: only ioBroker knows whether a state still exists and whether this
     * instance logs it.
     *
     * A measurement named after an `Alias-ID` can only be checked against that alias while its
     * logging is enabled - once the custom config is gone, nothing links it back to the real
     * state, so an orphaned alias measurement is reported as `objectMissing`.
     *
     * Counting the values reads all of them. If the database fails on that (InfluxDB 2.x crashed with a
     * "nil pointer dereference" while reading old data, #594), the datapoints are still listed - their names
     * come from the index and their status from ioBroker - but without count, first and last value, and
     * `statisticsError` says why. Otherwise neither the statistics nor the cleanup would work at all.
     *
     * @param start beginning of the examined range (ms), the epoch by default
     * @param stop end of the examined range (ms), the end of the storable range by default
     */
    async collectStatistics(
        start?: number,
        stop?: number,
    ): Promise<{ stats: DatapointStat[]; statisticsError: string | null }> {
        if (!this._client) {
            throw new Error('not connected');
        }

        const measurements = await this.readMeasurements();
        let statistics: MeasurementStatistics = {};
        let statisticsError: string | null = null;
        try {
            statistics = await this._client.getStatistics(start ?? MIN_INFLUX_TIME, stop ?? MAX_INFLUX_TIME);
        } catch (error) {
            if (isConnectionError(error) || !this._client.getHostsAvailable()) {
                throw error;
            }
            statisticsError = formatError(error);
            this.log.warn(
                `Cannot count the values, the datapoints are listed without their counts: ${statisticsError}`,
            );
        }

        const stats: DatapointStat[] = [];
        for (const id of measurements) {
            const measured = statistics[id];
            const settings = this._influxDPs[id];

            let objectExists = false;
            try {
                objectExists = !!(await this.getForeignObjectAsync(settings?.realId || id));
            } catch {
                // an unreadable object counts as missing; the cleanup preview shows it either way
            }

            stats.push({
                id,
                type: await this.getStorageType(id),
                count: statisticsError ? null : measured?.count || 0,
                firstTs: measured?.firstTs ?? null,
                lastTs: measured?.lastTs ?? null,
                cardinality: measured?.cardinality ?? null,
                status: classifyDatapoint(objectExists, !!settings),
            });
        }

        stats.sort((a, b) => a.id.localeCompare(b.id));
        return { stats, statisticsError };
    }

    /**
     * Answer `getDpStatistics` with one row per datapoint plus totals.
     *
     * @param msg the message to answer
     */
    async getDpStatistics(msg: ioBroker.Message): Promise<void> {
        try {
            const { stats, statisticsError } = await this.collectStatistics(msg.message?.start, msg.message?.end);
            this.sendTo(
                msg.from,
                msg.command,
                {
                    success: true,
                    result: stats,
                    summary: summarize(stats),
                    ...(statisticsError ? { statisticsError } : {}),
                },
                msg.callback,
            );
        } catch (error) {
            this.log.error(`Cannot collect statistics: ${formatError(error)}`);
            this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
        }
    }

    /**
     * Answer `cleanupOrphaned`: remove the stored values of datapoints nobody logs any more.
     *
     * Without `confirm: true` nothing is deleted and the answer only reports what a confirmed run
     * would remove, so the GUI can show the list and the counts before anything is lost. The same
     * collection feeds both, so the preview and the deletion cannot disagree about what is
     * orphaned.
     *
     * @param msg the message to answer
     */
    async cleanupOrphaned(msg: ioBroker.Message): Promise<void> {
        const scope: CleanupScope = msg.message?.scope || {};
        const confirmed = msg.message?.confirm === true;

        if (
            scope.ids !== undefined &&
            (!Array.isArray(scope.ids) || scope.ids.some((id: unknown) => typeof id !== 'string'))
        ) {
            this.sendTo(msg.from, msg.command, { error: 'scope.ids must be an array of strings' }, msg.callback);
            return;
        }

        try {
            const { stats, statisticsError } = await this.collectStatistics();
            const victims = selectForCleanup(stats, scope);
            const preview = {
                datapoints: victims.length,
                values: victims.reduce<number | null>((sum, victim) => sumOrNull(sum, victim.count), 0),
                items: victims,
                ...(statisticsError ? { statisticsError } : {}),
            };

            if (!confirmed) {
                this.sendTo(msg.from, msg.command, { success: true, dryRun: true, ...preview }, msg.callback);
                return;
            }

            const failed: string[] = [];
            let removed = 0;
            for (const victim of victims) {
                try {
                    await this.#dropMeasurement(victim.id);
                    removed++;
                } catch (error) {
                    this.log.warn(`Cannot remove ${victim.id}: ${formatError(error)}`);
                    failed.push(victim.id);
                }
            }

            if (this.#isOwnDatabase && removed) {
                const ids = victims.map(({ id }) => id).filter(id => !failed.includes(id));
                getPair(this)?.changeRecords?.({ command: 'dropMeasurements', message: ids });
            }
            const deleted = {
                datapoints: removed,
                values: victims
                    .filter(victim => !failed.includes(victim.id))
                    .reduce<number | null>((sum, victim) => sumOrNull(sum, victim.count), 0),
            };
            this.log.info(
                `Cleanup removed ${deleted.values ?? 'all'} values of ${deleted.datapoints} datapoint(s) that are not logged any more`,
            );
            this.sendTo(
                msg.from,
                msg.command,
                { success: true, dryRun: false, ...preview, deleted, failed },
                msg.callback,
            );
        } catch (error) {
            this.log.error(`Cleanup failed: ${formatError(error)}`);
            this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
        }
    }

    async getDatapoints(msg: ioBroker.Message): Promise<void> {
        let measurements: string[];
        try {
            measurements = await this.readMeasurements();
        } catch (error) {
            this.log.error(`getDatapoints: ${formatError(error)}`);
            return this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
        }

        const result: { id: string; type: StorageType | null }[] = [];
        for (const id of measurements.sort((a, b) => a.localeCompare(b))) {
            result.push({ id, type: await this.getStorageType(id) });
        }

        this.sendTo(msg.from, msg.command, { success: true, result }, msg.callback);
    }

    /**
     * One page of the stored points of a measurement together with the number of points in the range.
     *
     * In contrast to `getHistory`, the points are returned exactly as they are in the database: no
     * aggregation, no interpolation, no border values and no rounding.
     */
    async readRawEntries(
        id: string,
        options: RawEntriesOptions,
    ): Promise<{ entries: IobDataEntry[]; total: number | undefined }> {
        if (!this._client) {
            throw new Error('not connected');
        }

        let countQuery: string;
        let dataQuery: string;

        if (this.isInfluxQL()) {
            const safeId = escapeInfluxQLIdentifier(id);
            const conditions: string[] = [];
            if (options.start !== undefined) {
                conditions.push(`time >= '${new Date(options.start).toISOString()}'`);
            }
            if (options.end !== undefined) {
                // exclusive end one millisecond later, like the Flux range below: a point stored with a finer
                // precision than milliseconds belongs to the millisecond it starts in. Otherwise it would get
                // lost between two consecutive ranges [a, b] and [b + 1, c], as an export reads them.
                conditions.push(`time < '${new Date(options.end + 1).toISOString()}'`);
            }
            const where = conditions.length ? ` WHERE ${conditions.join(' AND ')}` : '';

            countQuery = `SELECT count(value) AS total FROM "${safeId}"${where}`;
            dataQuery =
                `SELECT * FROM "${safeId}"${where} ORDER BY time ${options.sort === 'asc' ? 'ASC' : 'DESC'}` +
                ` LIMIT ${options.limit} OFFSET ${options.offset}`;
        } else {
            const safeId = escapeFluxString(id);
            const safeBucket = escapeFluxString(this.config.dbname);
            // "stop" of a Flux range is exclusive, so the requested end must be shifted by one millisecond
            const start = new Date(options.start ?? MIN_INFLUX_TIME).toISOString();
            const stop = new Date(options.end === undefined ? MAX_INFLUX_TIME : options.end + 1).toISOString();
            const range = `|> range(start: ${start}, stop: ${stop})`;

            countQuery =
                `from(bucket: "${safeBucket}")\n${range}\n` +
                `|> filter(fn: (r) => r["_measurement"] == "${safeId}" and r["_field"] == "value")\n` +
                `|> group()\n|> count(column: "_value")`;

            // `group()` is essential: without it, sort and limit would be applied to every series
            // (one per field or per tag combination) separately instead of to the page as a whole
            dataQuery =
                `from(bucket: "${safeBucket}")\n${range}\n` +
                `|> filter(fn: (r) => r["_measurement"] == "${safeId}")\n` +
                `${this.config.usetags ? '' : '|> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")\n'}` +
                `|> group()\n` +
                `|> sort(columns:["_time"], desc: ${options.sort === 'asc' ? 'false' : 'true'})\n` +
                `|> limit(n: ${options.limit}, offset: ${options.offset})` +
                `${this.config.usetags ? '\n|> duplicate(column: "_value", as: "value")' : ''}`;
        }

        if (options.noTotal) {
            this.log.debug(`getRawEntries query to execute: ${dataQuery}`);
            const rows = await this._client.query<RawEntryRow>(dataQuery);
            this.setConnected(true);
            return { entries: rows.map(row => rawRowToEntry(row)), total: undefined };
        }

        this.log.debug(`getRawEntries queries to execute: ${countQuery}\n---\n${dataQuery}`);

        const rows = await this._client.queries<RawEntryRow>([countQuery, dataQuery]);
        this.setConnected(true);

        if (this._client instanceof DatabaseInfluxDB3x && !rows?.[0]?.[0]) {
            // InfluxQL count() reports nothing for a boolean measurement on InfluxDB 3
            const total = await this._client.countRows(id, options.start, options.end);
            return { entries: (rows?.[1] || []).map(row => rawRowToEntry(row)), total };
        }

        // InfluxDB 1.x counts into the aliased column "total", 2.x into the Flux column "_value"
        const counted = rows?.[0]?.[0];
        const total = parseInt((counted?.total ?? counted?._value) as unknown as string, 10) || 0;

        return { entries: (rows?.[1] || []).map(row => rawRowToEntry(row)), total };
    }

    /**
     * Answer the `getRawEntries` message: one page of the stored points of a datapoint together with the
     * total number of points in the range, so that a table can page through them.
     */
    async getRawEntries(msg: ioBroker.Message): Promise<void> {
        if (!msg.message?.id) {
            this.log.error('getRawEntries called with invalid data');
            return this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }

        const toTs = (value: unknown): number | undefined => {
            if (value === undefined || value === null || value === '') {
                return undefined;
            }
            const ts = typeof value === 'number' ? value : new Date(value as string).getTime();
            return isFinite(ts) ? ts : undefined;
        };

        const id: string = this._aliasMap[msg.message.id] || msg.message.id;
        const options: RawEntriesOptions = {
            start: toTs(msg.message.start),
            end: toTs(msg.message.end),
            limit: Math.min(Math.max(parseInt(msg.message.limit, 10) || 100, 1), MAX_RAW_ENTRIES),
            offset: Math.max(parseInt(msg.message.offset, 10) || 0, 0),
            sort: msg.message.sort === 'asc' ? 'asc' : 'desc',
            noTotal: msg.message.noTotal === true,
        };

        try {
            // the points that are still in the buffer are not in the database yet, so a value that was
            // just logged would be missing in the table
            if (await this.storeBufferedSeries(id)) {
                await new Promise<void>(resolve => setTimeout(resolve, 50));
            }

            const { entries, total } = await this.readRawEntries(id, options);

            this.sendTo(
                msg.from,
                msg.command,
                {
                    id: msg.message.id,
                    total,
                    limit: options.limit,
                    offset: options.offset,
                    sort: options.sort,
                    result: entries,
                },
                msg.callback,
            );
        } catch (error) {
            if (!this._client?.getHostsAvailable()) {
                this.setConnected(false);
            }
            this.log.error(`getRawEntries: ${formatError(error)}`);
            this.sendTo(msg.from, msg.command, { error: formatError(error) }, msg.callback);
        }
    }
}

// If started as allInOne mode => return function to create instance
if (require.main !== module) {
    // Export the constructor in compact mode
    module.exports = (options: Partial<AdapterOptions> | undefined) => new InfluxDBAdapter(options);
} else {
    // otherwise start the instance directly
    (() => new InfluxDBAdapter())();
}
