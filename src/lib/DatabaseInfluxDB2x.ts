import { Database, escapeFluxString, MAX_INFLUX_TIME, MIN_INFLUX_TIME, type ValuesForInflux } from './Database';
import type { MeasurementStatistics } from './statistics';
import { InfluxDB, type QueryApi, type WriteApi, Point } from '@influxdata/influxdb-client';
import { BucketsAPI, OrgsAPI, HealthAPI, DeleteAPI } from '@influxdata/influxdb-client-apis';

/**
 * Shortest time a delete request may take before the client gives up.
 *
 * A delete with a predicate walks every shard of the range and every series of the bucket in it, so on
 * a bucket that has been filled for years it takes minutes - far beyond the request timeout of
 * ordinary queries and writes (30 s by default), which made the cleanup fail with "Request timed out".
 */
const DELETE_REQUEST_TIMEOUT = 10 * 60_000;

/** Buckets per request: the API answers with 20 by default and allows at most 100 */
const BUCKET_PAGE_SIZE = 100;

/** Upper limit of pages read for the bucket list (10 000 buckets), so a misbehaving server cannot keep the loop going */
const BUCKET_PAGES_MAX = 100;

// Influx 2.x auth requires token, not user/pw
export default class DatabaseInfluxDB2x extends Database {
    private connection!: InfluxDB;
    private readonly path: string;
    private readonly token: string;
    private readonly organization: string;
    private readonly useTags: boolean;
    private readonly validateSSL: boolean;
    private queryApi!: QueryApi;
    private writeApi!: WriteApi;
    private bucketsApi!: BucketsAPI;
    private orgsApi!: OrgsAPI;
    private healthApi!: HealthAPI;
    private deleteApi!: DeleteAPI;
    private organizationId: string = '';
    private bucketIds: { [buckedId: string]: string } = {};

    constructor(
        options: {
            log: ioBroker.Logger;
            host: string;
            port: number | string;
            protocol: 'http' | 'https';
            database: string;
            requestTimeout: number;
        },
        db2xOptions: {
            path: string;
            token: string;
            organization: string;
            validateSSL: boolean;
            useTags?: boolean;
        },
    ) {
        super(options);
        this.path = db2xOptions.path;
        this.token = db2xOptions.token;
        this.organization = db2xOptions.organization;
        this.useTags = db2xOptions.useTags || false;
        this.validateSSL = db2xOptions.validateSSL;

        this.connect();
    }

    connect(): void {
        const url = `${this.protocol}://${this.host}:${this.port}/${this.path || ''}`;

        this.log.debug(`Connect InfluxDB2: ${url} [${this.database}]`);

        this.connection = new InfluxDB({
            url,
            token: this.token,
            timeout: this.requestTimeout,
            transportOptions: { rejectUnauthorized: this.validateSSL },
        });

        this.queryApi = this.connection.getQueryApi(this.organization);
        this.writeApi = this.connection.getWriteApi(this.organization, this.database, 'ms');
        this.bucketsApi = new BucketsAPI(this.connection);
        this.orgsApi = new OrgsAPI(this.connection);
        this.healthApi = new HealthAPI(this.connection);
        // the client knows only one timeout per connection, so deletes get a connection of their own
        this.deleteApi = new DeleteAPI(
            new InfluxDB({
                url,
                token: this.token,
                timeout: Math.max(this.requestTimeout, DELETE_REQUEST_TIMEOUT),
                transportOptions: { rejectUnauthorized: this.validateSSL },
            }),
        );
    }

    async deleteData(
        start: Date | number,
        stop: Date | number,
        org: string,
        dbName: string,
        query: string,
    ): Promise<void> {
        await this.deleteApi.postDelete({
            org,
            bucket: dbName,
            body: {
                start: new Date(start).toISOString(),
                stop: new Date(stop).toISOString(),
                predicate: query,
            },
        });
    }

    async getDatabaseNames(): Promise<string[]> {
        this.log.debug(`Organization being checked: ${this.organization}`);

        const organizations = await this.trackConnection(() => this.orgsApi.getOrgs({ org: this.organization }));
        this.log.debug(`Organizations: ${JSON.stringify(organizations)}`);
        if (!organizations?.orgs?.length) {
            throw new Error(
                'No organizations exists or the token do not have proper permissions. Please check the token (see Readme for Tipps)!',
            );
        }
        this.organizationId = organizations.orgs[0].id || '';
        if (!this.organizationId) {
            throw new Error(`Could not find organization ID for organization "${this.organization}"`);
        }

        const foundDatabases: string[] = [];
        const addBuckets = (buckets: { name?: string; id?: string }[] | undefined): number => {
            let added = 0;
            buckets?.forEach(bucket => {
                if (bucket.name && bucket.id && !foundDatabases.includes(bucket.name)) {
                    foundDatabases.push(bucket.name);
                    this.bucketIds[bucket.name] = bucket.id;
                    added++;
                }
            });
            return added;
        };

        // The API answers with one page of 20 buckets by default. With more buckets in the organization the
        // configured one may not be on the first page, and the adapter would try to create it again and again
        // (#605). So all pages are read; a page that adds nothing new ends the loop, too, in case a server
        // ignores the offset.
        for (let page = 0; page < BUCKET_PAGES_MAX; page++) {
            const offset = page * BUCKET_PAGE_SIZE;
            const buckets = await this.trackConnection(() =>
                this.bucketsApi.getBuckets({ orgID: this.organizationId, limit: BUCKET_PAGE_SIZE, offset }),
            );
            this.log.debug(`Buckets (offset ${offset}): ${JSON.stringify(buckets)}`);
            const added = addBuckets(buckets.buckets);
            if ((buckets.buckets?.length || 0) < BUCKET_PAGE_SIZE || !added) {
                break;
            }
        }

        // Ask for the configured bucket by its name before anybody concludes that it is missing and creates it
        if (this.database && !foundDatabases.includes(this.database)) {
            try {
                const buckets = await this.trackConnection(() =>
                    this.bucketsApi.getBuckets({ orgID: this.organizationId, name: this.database }),
                );
                addBuckets(buckets.buckets);
            } catch (error) {
                // a name that does not exist is answered with 404 'bucket "..." not found', not with an empty list
                if ((error as { statusCode?: number })?.statusCode !== 404) {
                    throw error;
                }
            }
        }

        return foundDatabases;
    }

    async getRetentionPolicyForDB(dbName: string): Promise<{ name: string | null; time: number | undefined } | null> {
        this.log.debug(`Getting retention policy for ${dbName}`);
        try {
            const bucketData = await this.bucketsApi.getBucketsID({ bucketID: this.bucketIds[dbName] });
            // A bucket without any retention rule keeps the data forever, which is "0" for us
            const everySeconds = bucketData.retentionRules?.[0]?.everySeconds ?? 0;
            this.log.debug(`Found retention policy: ${everySeconds} seconds`);
            return { time: everySeconds, name: dbName };
        } catch (error) {
            this.log.error(`Cannot read the retention policy for ${dbName}: ${error}`);
            return null;
        }
    }

    async applyRetentionPolicyToDB(dbName: string, retention: number): Promise<void> {
        // Skip the PATCH request if the retention is already as desired (avoids an API call on every connect)
        const currentRetention = await this.getRetentionPolicyForDB(dbName);
        if (currentRetention && currentRetention.time === retention) {
            this.log.debug(`Retention policy for ${dbName} remains unchanged.`);
            return;
        }

        const shardGroupDuration = this.calculateShardGroupDuration(retention);
        this.log.info(
            `Applying retention policy for ${dbName} to ${!retention ? 'infinity' : `${retention} seconds`}. Shard Group Duration (calculated): ${shardGroupDuration} seconds`,
        );
        const setRetention = (shardGroupDurationSeconds?: number): Promise<unknown> =>
            this.bucketsApi.patchBucketsID({
                bucketID: this.bucketIds[dbName],
                body: {
                    retentionRules: [
                        {
                            type: 'expire',
                            everySeconds: retention,
                            ...(shardGroupDurationSeconds !== undefined && { shardGroupDurationSeconds }),
                        },
                    ],
                },
            });
        try {
            await setRetention(shardGroupDuration);
        } catch (error) {
            // "specifying shard-group duration is not supported": InfluxDB Cloud chooses it by itself (#313)
            if (!/shard.?group.*not supported/i.test(String(error))) {
                throw error;
            }
            this.log.debug(`${error}. Setting only the retention`);
            await setRetention();
        }
    }

    async createDatabase(dbname: string): Promise<void> {
        this.log.info(`Creating database ${dbname} for orgId ${this.organizationId}`);
        const newBucket = await this.bucketsApi.postBuckets({
            body: {
                orgID: this.organizationId,
                name: dbname,
            },
        });

        this.bucketIds[dbname] = newBucket.id || '';
    }

    async dropDatabase(dbname: string): Promise<void> {
        this.log.info(`Dropping database ${dbname} for orgId "${this.organizationId}"`);
        await this.bucketsApi.deleteBucketsID({ bucketID: this.bucketIds[dbname] });
    }

    async writeSeries(series: { [id: string]: ValuesForInflux[] }): Promise<void> {
        this.log.debug(`Write series: ${JSON.stringify(series)}`);

        const points: Point[] = [];
        for (const [pointId, valueSets] of Object.entries(series)) {
            valueSets.forEach(value => {
                points.push(this.stateValueToPoint(pointId, value));
            });
        }

        this.writeApi.writePoints(points);
        await this.trackConnection(() => this.writeApi.flush());
        this.log.debug(`Points written to ${this.database}`);
    }

    async writePoints(seriesId: string, pointsToSend: ValuesForInflux[]): Promise<void> {
        this.log.debug(`Write Points: ${seriesId} pointsToSend:${JSON.stringify(pointsToSend)}`);

        const points: Point[] = [];
        pointsToSend.forEach(value => {
            points.push(this.stateValueToPoint(seriesId, value));
        });

        this.writeApi.writePoints(points);
        await this.trackConnection(() => this.writeApi.flush());
        this.log.debug(`Points written to ${this.database}`);
    }

    async writePoint(seriesId: string, value: ValuesForInflux): Promise<void> {
        this.log.debug(`Write Point: ${seriesId} values:${JSON.stringify(value)}`);
        this.writeApi.writePoint(this.stateValueToPoint(seriesId, value));
        await this.trackConnection(() => this.writeApi.flush());
        this.log.debug(`Point written to ${this.database}`);
    }

    stateValueToPoint(pointName: string, stateValue: ValuesForInflux): Point {
        let point = null;

        if (this.useTags) {
            point = new Point(pointName)
                .timestamp(stateValue.time)
                .tag('q', String(stateValue.q))
                .tag('ack', String(stateValue.ack))
                .tag('from', stateValue.from);
        } else {
            point = new Point(pointName)
                .timestamp(stateValue.time)
                .floatField('q', stateValue.q)
                .booleanField('ack', stateValue.ack)
                .stringField('from', stateValue.from);
        }

        // custom tags are independent of `useTags`: they never collide with q/ack/from (reserved names)
        if (stateValue.tags) {
            for (const [name, value] of Object.entries(stateValue.tags)) {
                point.tag(name, value);
            }
        }

        switch (typeof stateValue.value) {
            case 'boolean':
                point.booleanField('value', stateValue.value);
                break;
            case 'number':
                point.floatField('value', parseFloat(stateValue.value as unknown as string));
                break;
            case 'string':
            default:
                point.stringField('value', stateValue.value);
                break;
        }
        return point;
    }

    query<T>(query: string): Promise<Array<T & { time: Date }>> {
        this.log.debug(`Query to execute: ${query}`);

        return this.trackConnection(
            () =>
                new Promise<Array<T & { time: Date }>>((resolve, reject) => {
                    const rows: Array<T & { time: Date }> = [];
                    this.queryApi.queryRows(query, {
                        next(row, tableMeta) {
                            const fields = tableMeta.toObject(row);

                            // Columns "_time" and "_value" are mapped to "time" and "value" for backwards compatibility
                            if ((fields as any)._time !== null) {
                                fields.time = (fields as any)._time;
                            }

                            rows.push(fields as T & { time: Date });
                        },
                        error(error) {
                            // Ignore errors that are related to an empty range. The handling of this currently seems inconsistent for flux.
                            // See also https://github.com/influxdata/flux/issues/3543
                            if (error.message.match('.*cannot query an empty range.*')) {
                                resolve(rows);
                            } else {
                                reject(error);
                            }
                        },
                        complete() {
                            resolve(rows);
                        },
                    });
                }),
        );
    }

    async getStatistics(start: number, stop: number): Promise<MeasurementStatistics> {
        // One script with three yields, so the whole table needs a single request. `first()` and
        // `last()` keep the natural grouping of `from()`, which means one row per series: their
        // row count per measurement is its series cardinality, and the smallest/largest `_time`
        // among them is the oldest/newest value. That saves a fourth pass for the cardinality and
        // avoids sorting, which would have to hold a whole measurement in memory.
        const fluxQuery = `base = from(bucket: "${escapeFluxString(this.database)}")
    |> range(start: ${new Date(start).toISOString()}, stop: ${new Date(stop).toISOString()})
    |> filter(fn: (r) => r["_field"] == "value")

base |> group(columns: ["_measurement"]) |> count(column: "_value") |> yield(name: "count")
base |> first() |> yield(name: "first")
base |> last() |> yield(name: "last")`;

        const rows = await this.query<{ result?: string; _measurement?: string; _value?: unknown; _time?: string }>(
            fluxQuery,
        );

        const statistics: MeasurementStatistics = {};
        const entryOf = (name: string): MeasurementStatistics[string] =>
            (statistics[name] ||= { count: 0, firstTs: null, lastTs: null, cardinality: null });

        for (const row of rows || []) {
            const name = row._measurement;
            if (!name) {
                continue;
            }
            const entry = entryOf(name);

            if (row.result === 'count') {
                entry.count = Number(row._value) || 0;
                continue;
            }

            const ts = row._time ? new Date(row._time).getTime() : NaN;
            if (!isFinite(ts)) {
                continue;
            }
            if (row.result === 'first') {
                // one row per series: count them for the cardinality, keep the oldest timestamp
                entry.cardinality = (entry.cardinality || 0) + 1;
                entry.firstTs = entry.firstTs === null ? ts : Math.min(entry.firstTs, ts);
            } else if (row.result === 'last') {
                entry.lastTs = entry.lastTs === null ? ts : Math.max(entry.lastTs, ts);
            }
        }

        return statistics;
    }

    async dropMeasurement(measurement: string): Promise<void> {
        // 2.x has no "drop measurement": deleting every point of it over the whole storable range
        // is the equivalent, the series disappear from the index with their last point
        await this.deleteData(
            MIN_INFLUX_TIME,
            MAX_INFLUX_TIME,
            this.organization,
            this.database,
            `_measurement="${escapeFluxString(measurement)}"`,
        );
    }

    async getMetaDataStorageType(): Promise<'tags' | 'fields' | 'none'> {
        const bucket = escapeFluxString(this.database);
        const queries = [
            `import "influxdata/influxdb/schema" schema.tagKeys(bucket: "${bucket}")`,
            `import "influxdata/influxdb/schema" schema.fieldKeys(bucket: "${bucket}")`,
        ];

        const result = await this.queries<{ _value: string }>(queries);
        if (!result) {
            throw new Error('Could not determine metadata storage type');
        }
        let storageType: 'tags' | 'fields' | 'none' = 'none';
        this.log.debug(`Result of metadata storage type check: ${JSON.stringify(result)}`);
        for (let i = 0; i <= 1; i++) {
            result[i].forEach(row => {
                switch (row._value) {
                    case 'q':
                    case 'ack':
                    case 'from':
                        storageType = !i ? 'tags' : 'fields';
                        return;
                }
            });
        }

        return storageType;
    }

    async ping(): Promise<{ online: boolean }[]> {
        // can't do much with interval, so ignoring it for compatibility reasons
        const result = await this.trackConnection(() => this.healthApi.getHealth());
        if (result.status === 'pass') {
            this.markHostAvailable();
            return [{ online: true }];
        }
        // reachable, but not healthy - treat it like a dead host, the adapter reconnects
        this.markHostUnavailable();
        return [{ online: false }];
    }
}
