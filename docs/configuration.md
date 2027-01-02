# Configuration

Full reference for `DatabaseConfig`, the object passed to `Database.create(config)`. Every field
below is optional except `sqlDialect`. See the [README](../README.md) for a quick start.

```ts
import { Database } from 'autosql';

const db = Database.create({
  sqlDialect: 'mysql',
  host: 'localhost',
  user: 'root',
  password: 'root',
  database: 'mysql',
  port: 3306,
});
```

## Connection

- `sqlDialect: 'mysql' | 'pgsql' | 'sqlserver'` — **required.**
- `host?`, `user?`, `password?`, `database?`, `port?: number`
- `connectionLimit?: number` — max pooled connections, governing insert/introspection concurrency. Defaults to `5`.
- `schema?: string` — target schema/database namespace. Everything autosql creates (target table, staging tables, history tables, audit tables) is qualified under this. Without it: `database` on MySQL, the connection's current schema on Postgres (usually `public`), and `dbo` on SQL Server.
- `table?: string` — default target table, if you don't pass one per call.

## Metadata control

- `metaData?: { [tableName: string]: MetadataHeader }` / `existingMetaData?: { [tableName: string]: MetadataHeader }` — pre-supplied schema for one or more tables. See [Metadata Format](#metadata-format) below.
- `updatePrimaryKey?: boolean` — allow autosql to widen a table's primary key via `ALTER TABLE` when a later batch's inferred/declared key differs from the live one. Defaults to `false`. Without a declared key it only touches a weak key that autosql guessed (`customer_id` in `orders`), adding the table's own id; a table without a key gets one only from `primaryKey`. Widen-only by design: it only ever adds columns to the key, never narrows or drops one, so it can't collide with existing rows. Works whether the table already has a key or none at all.
- `primaryKey?: string[]` — primary key columns. Leave it out to let autosql guess; pass `[]` for a new table that should have no key, so that every row is added. A table that already has a key keeps it, and `warnings` say so. Honored in full even if not every column looks unique in the current batch: a column that's fully unique on its own becomes (part of) the key immediately; a column that ISN'T (e.g. constant in this batch but necessary across others — a `property_id` that's the same for every row today but must disambiguate once a second property's data lands) is forced into the key alongside whatever else is needed for uniqueness. A partial hint like this is never diluted by picking some unrelated column that merely looks unique in the current batch.

## Table creation & charset

- `engine?: string`, `charset?: string`, `collate?: string`, `encoding?: string`

  These also pin the **connection** encoding: MySQL connects with `charset` (default the dialect's `utf8mb4`) and Postgres with `client_encoding` from `encoding` (default `UTF8`), so 4-byte characters (emoji, some CJK) transfer intact instead of failing with a MySQL `Incorrect string value` error against an otherwise-`utf8mb4` table.

- `upgradeCharset?: boolean` — MySQL only, off by default. Converts a **pre-existing** table's text columns to `charset`, so externally-created 3-byte `utf8`/`utf8mb3` columns accept 4-byte characters. Connection pinning and new-table defaults don't fix an existing column; this does. Best-effort (a failed `CONVERT` is logged, not fatal). No-op on Postgres.

## Type inference

- `pseudoUnique?: number` — % of values that must be unique to be considered pseudo-unique. Defaults to `0.9` (90%).
- `categorical?: number` — % of values that must repeat to be considered categorical. Defaults to `0.2` (20%).
- `autoIndexing?: boolean` — automatically add indexes on create/alter. Defaults to `true`.
- `inferUnique?: boolean` — add a `UNIQUE` constraint at `CREATE TABLE` to every column whose values are all different. Defaults to `false` (`true` before 4.0), because values that differ in one load can repeat in the next. Primary-key and index prediction don't depend on it.
- `inferAdditionalUniques?: boolean` — only matters with `inferUnique: true`: also infer uniques beside an explicit `primaryKey`, and on an existing table. Defaults to `true`. Set `false` for composite keys such as `(tenant, id)`, where a stray `UNIQUE(id)` would let MySQL's upsert overwrite another tenant's row (uniques already on a table are kept either way).
- `decimalMaxLength?: number` — cap on inferred decimal scale. No hard default: a decimal keeps the full scale the data needs, up to the dialect's limit (MySQL 30, SQL Server 38, Postgres 16383), so precision is never silently lost. Values beyond a configured cap are rounded **with a warning** (or see `decimalToVarchar`).
- `decimalToVarchar?: boolean` — when a decimal exceeds the scale cap, store the column as `varchar` (exact text) instead of rounding. Defaults to `false`.
- `maxKeyLength?: number` — excludes columns longer than this from indexes/primary keys. Defaults to `255`.
- `maxCompositeKeyColumns?: number` — caps the auto-detected composite primary key search, which is otherwise O(2^N) over candidate columns — a hang risk on a wide table with no natural key. Defaults to `4`; raise only for a genuine 5+ column natural key.
  **How a key is guessed for a new table** when you don't give one: only a column that surely identifies a row is used, which is `id`, an id named after the table (`order_id` or `orderId` in `orders`), or `uuid`/`guid`/`sid`/`uid`. It must be filled in and unique. These join it, because ids can restart for each of them:
  - **an owner's id:** `account_id`, `tenant_id`, `company_id`, `workspace_id`, `store_id`, `organisation_id` or `connection_id`. If it is sometimes empty, there is no key;
  - **the parent's id in a child table:** `order_id` in `order_lines` or `line_items`. It is left out if it is sometimes empty;
  - **a line number or line id:** `line_no`, `line_number`, `line_item_id`. `orders` with several lines per order gets `order_id` + `line_no`;
  - **the id of a shop or place, if the whole load has one value:** `shop_id`, `merchant_id`, `site_id`, `region_code`, `branch_id`, `brand_id`, `franchise_id`, `property_id`, `location_id` or `warehouse_id`.

  **Pass `primaryKey` (or `[]` for no key) where names mislead:** ids that restart in every file, or for each `client_id`; `uid` or `sid` that means a user or a session; and a child row that can move to another parent, which would be stored twice. An order with two lines and only `sku` and `qty` to tell them apart gets no key, because a corrected line looks the same as a second one.

  **A table with no such column gets no primary key.** Its rows are added and never updated, so a corrected row is stored beside the old one. `autoSQL` leaves out a row that is already stored with exactly the same values, but only if the row has its own id or a date with a time, in an indexed column; `repeatedRows` counts them. If a load has three copies of a row and the table has one, two are added. Without an id or time, a repeat can't be told from a new row, so both are kept. `autoSQLChunked`, streams, `useStagingInsert: false` and `insertType: 'INSERT'` always add every row. The load's `warnings` say so and, where they can, suggest a key: for a report, the date and every dimension, never a measure. If two rows with the same values can't both be right, pass it as `primaryKey`. If the table already exists, remove its repeated rows first and set `updatePrimaryKey: true`; the load fails while they are there. History isn't kept for such a table, and `autoSplit` refuses it. An existing table keeps its key; if autosql made it on a weak guess (`customer_id` in `orders`), `warnings` say so.

- `preferCompositeKeys?: boolean` — accept a guessed key that is only a good bet: a combination of columns that is unique in the first load (`date` + `campaign`), or else the best single column. Defaults to `false`, where such a table gets no key. With `true`, corrections update rows, but a new row that repeats the combination overwrites the old one. It also applies to a `primaryKey` hint whose columns are not unique, which always searches for the columns to add.
- `extendHintWithUniqueId?: boolean` — a `primaryKey` hint whose columns are not unique on their own (a constant tenant or connection column) keys the table on the hint alone, which merges every row of that tenant into one. Set `true` to add a lone column that **is** unique and named `id` or `*_id` (`{hint} + id`). Defaults to `false` (the hint alone, today's result). Only an id-named column qualifies, so a unique metric is never dragged into the key; with no such column the result is the same as when it is off.
- `excludeKeyCandidates?: string[]` — column names inference must never pick as a key, alone or as part of a composite. Use it for a column that is perfectly unique but meaningless as a key, such as random-IV ciphertext. The column is still indexed. An explicit `primaryKey` hint that names one still wins: the list limits inference, not the caller.
- `minRowsForKeyInference?: number` — infer no key when the load has fewer rows than this. Defaults to `0` (always infer). Under about ten rows nearly every column looks unique, so inference tends to pick a quantity as the key. Below the minimum a new table is left keyless (or gets the `surrogateKey` column), an explicit `primaryKey` hint is still honoured, and an existing table keeps its live key.
- `maxVarcharLength?: number` — `varchar` columns past this length auto-convert to `text`. Defaults to `1024`.

### Overriding inferred types

- `forceStringColumns?: string[]` — always store these columns as `varchar`, regardless of content. Use for string-encoded identifiers that would otherwise infer as numeric (phone numbers, zip codes, padded codes like `"007"`, account numbers):

  ```ts
  forceStringColumns: ['phone', 'zip_code', 'account_number', 'product_code']
  ```

  Without this, `"14155550100"` would infer as `bigint`. A value with a **leading zero** (`"01234"`, `"007"`) is already kept as text automatically — a leading zero marks an identifier, not a number — so this is only needed for numeric-looking IDs with no leading zero.

- `booleanColumns?: string[]` — type these columns as `boolean`. By default a bare `0`/`1` infers as an **integer** (boolean is only inferred from real `true`/`false`), so keys/counts/coded categories aren't mis-typed. Use this for flags genuinely stored as `0`/`1`. An out-of-domain value (`2`, `"yes"`) in a hinted column **throws** rather than being silently coerced.

### Number formats

- `thousandsSeparator?: string`, `decimalSeparator?: string` — explicit separators, set together.
- `numberFormat?: 'US' | 'EU' | 'IN'` — regional preset. `'US'`/`'IN'`: `,` thousands / `.` decimal (Indian lakh/crore grouping accepted). `'EU'`: `.` / `,`.
- `numberFormatMinEvidence?: number` — how many structural values a layout needs before auto-detection trusts it. Defaults to `1`.

autosql reads locale-formatted numbers (`"1,234.56"`, `"1.234,56"`, Indian `"12,34,567"`, Swiss `"1'234.50"`). The format is resolved with this precedence:

1. **Explicit separators** — set both together to force it, e.g. `thousandsSeparator: '.'`, `decimalSeparator: ','` parses `"1.000"` as `1000`.
2. **`numberFormat` preset** — the shortcut above.
3. **Automatic detection (zero-config)** — with none of the above set, autosql infers **one** format for the whole dataset from structural evidence pooled across all columns: a value that can only be one layout (e.g. `"1,234,567"`, comma must be thousands) resolves ambiguous siblings. When a lone-separator value like `"1,234"` is genuinely ambiguous and nothing resolves it, autosql assumes decimal and emits a one-per-column warning via `logger.warn`.

```ts
// European-formatted input — explicit, or via the preset
thousandsSeparator: '.', decimalSeparator: ','
// numberFormat: 'EU'
```

Applies to `autoSQL`, `autoSQLChunked`, and `openStream`.

### Time zones

- `dateOrder?: 'DMY' | 'MDY'` — how to read dates such as `03/04/2026`, `3-4-2026` or `03.04.2026 10:15`. Usually not needed, because autosql works it out. In this order:
  1. Another date in the same column that can only be read one way (`26/03/2026`).
  2. Such a date in another column, also in a nested table, if the whole load agrees. That column must hold nothing but believable dates (a real day, in the years 1900 to 2100, or 31 December of 2999 or 9999). ISO dates may be among them. So a code such as `13-05-4410` can't settle another column, but a code or date that shows the other order, in any column, does stop columns from borrowing one.
  3. Rows with the same key that are stored already: two different dates must match one reading, and none the other.

  If nothing settles it, or a column contradicts itself, a new column stays text, and a load into an existing date column fails with `AUTOSQL_DATE_ORDER` and lists the columns in `dateColumns`. A date that doesn't fit the order fails the load; day and month are never swapped to make it fit. Two digit years (`03/04/26`) are never read. A day that doesn't exist, such as `31/4/2026`, makes a new column text, so the value is kept as sent; in an existing date column it refuses the load with `AUTOSQL_DATE_ORDER`. Only where `rejectedRowsTable` takes single rows (streams, and loads with `useStagingInsert: false`) is just that row set aside. In `autoSQLChunked`, an order settled in one chunk holds for the later ones.
- `columnDateOrders?: Record<string, 'DMY' | 'MDY'>` — the same for single columns, such as `{ invoice_date: 'MDY' }`. Goes before `dateOrder`. autosql remembers nothing between loads, so to use what one table of a source showed for its other tables, take `dateOrders` from the result and pass it here, or as `dateOrder`.
- `sourceTimeZone?: string` — IANA zone (e.g. `"America/New_York"`) that **zoneless** datetime inputs are interpreted as. A value with no offset (e.g. `"2024-01-15 12:00:00"`) is treated as local time in that zone and stored as the corresponding UTC instant (DST-aware). Inputs that already carry a zone (`"…Z"` / `"+05:00"`) are unaffected, and `date`/`time` columns are never shifted. Omit it (default) to store zoneless values exactly as given. Never inferred from the host process; an invalid zone name is rejected up front. This normalises the stored *instant* — it does not by itself make a `timestamptz` column round-trip a source offset.

  ```ts
  sourceTimeZone: 'America/New_York' // treat incoming naive timestamps as US Eastern; store UTC
  ```

## Keys

- `surrogateKey?: boolean` — add an auto-increment surrogate key (`BIGINT AUTO_INCREMENT` / `BIGSERIAL`) when the dataset has no natural one, so the table can be created and Postgres upserts have a conflict target. Defaults to `false`.
  - **A natural key always wins** — the surrogate is only a fallback.
  - **Sticky / idempotent** — anchored to the existing table: re-ingestion never thrashes the key, and an existing table without a surrogate never gains one.
  - **Database-generated** — omitted from generated `INSERT` column lists.
  - **Append semantics** — unique per physical insert, so every ingest appends; `insertType: "UPDATE"` never matches an existing row. Provide a natural `primaryKey` if you need upserts.
  - Not compatible with `addHistory`, `addNested`, or `autoSplit` (config validation throws).
- `surrogateKeyColumn?: string` — column name for the surrogate. Defaults to `"autosql_id"`.

## Insert behavior

- `insertType?: 'UPDATE' | 'INSERT'` — `'UPDATE'` upserts: a row whose primary key is already stored replaces that row's other values. `'INSERT'` appends, and fails on a primary key that is already stored. Defaults to `'UPDATE'`. A table without a primary key always appends. Either way, a row that clashes with another `UNIQUE` index fails the load, or goes to `rejectedRowsTable` if you set one.
- `insertStack?: number` — max rows per insert query. Defaults to `100`. Staging on Postgres and SQL Server takes at least 1,000 rows per query, because it sends them as arrays, unless you set less than `100`.
- `safeMode?: boolean` — prevent any table alteration at runtime. Defaults to `false`.
- `deleteColumns?: boolean` — allow dropping existing columns when altering. Defaults to `false`.
- `dropUniqueConstraints?: boolean` — allow autosql to drop a `UNIQUE` constraint that incoming data would violate. Default `false` keeps the constraint and fails the load loud, rather than permanently removing a uniqueness guarantee on the strength of one batch. Mirrors `deleteColumns`.
- `bulkLoad?: boolean` — populate staging with the dialect's native bulk-copy (Postgres `COPY FROM STDIN` via the optional `pg-copy-streams`, MySQL `LOAD DATA LOCAL INFILE`, SQL Server's `mssql` bulk API) instead of parameterised `INSERT`. Much faster for large loads; merge/upsert semantics are unchanged. A batch whose values the database would change or reject goes through `INSERT` instead, so results match the default path. Falls back to `INSERT` with a warning on failure. Defaults to `false`.
- `autoSplit?: boolean` — automatically split a dataset across multiple tables when row size or column count exceeds dialect limits. Defaults to `false`.
- `addNested?: boolean` / `nestedTables?: string[]` — extract nested JSON objects/arrays into separate tables with composite primary keys. Defaults to `false`.

  `nestedTables` entries follow `"<tableName>_<columnName>"`: when the dataset includes `<tableName>` with a `<columnName>` holding a JSON object or array of objects, autosql extracts it into a new table named `<tableName>_<columnName>`, carrying the parent row's primary key to preserve the relationship. A parent's `id` is stored under the parent's name (`order_id` in `orders_items`), so an item keeps its own `id`. If the item already uses that name for something else, the link is `parent_order_id`. An array flattens: each item becomes a row, keyed on the parent's key plus the item's own id or line number. In a new table whose items have neither, autosql adds `autosql_position`, the item's place in the list, and that completes the key. When such a list is sent again and has become shorter, the rows past its end are deleted, and an empty or null list deletes them all. That needs the `DELETE` right. With `addHistory`, they are copied to history first. Items with an id or line number of their own are never deleted, and nor is anything in a nested table made before 4.2. A nested object is keyed on its parent alone.

- `absentFields?: 'keep' | 'null'` — what an update does with a field that a row doesn't have. `'keep'` (default) leaves the stored value alone; `'null'` clears it if other rows in the load have the field. A column that no row has is never touched. A field sent as `null` always clears the stored value, and `undefined` counts as missing. New rows get `NULL` either way.
- `excludeBlankColumns?: boolean` — leave out a column whose values are all null in this load, so its nulls don't clear stored values. Defaults to `false`.

  A `NOT NULL` column that a load leaves out, or sends as null, is changed to allow nulls; its type, default and indexes stay as they are. Primary keys never change this way. With `safeMode: true` the column isn't altered, and the load fails.
- `nullValues?: string[]` — text that is stored as `NULL`. Defaults to `['', 'null', '\\N']`. Pass `[]` to store text exactly as sent. Columns of other types can't hold `''` or `'null'`, so there they are always `NULL`.
- `redactErrors?: boolean` — replace the database's messages in results and logs with their code. They can quote row values, such as `Duplicate entry 'ann@x.com'`. Defaults to `false`.
- `onKeyCollision?: 'database' | 'error'` — MySQL and SQL Server usually treat keys such as `ABC` and `abc`, or `a` and `a` with a trailing space, as the same key, so one row replaces the other. `'error'` fails such a load before the merge, with `errorCode` `AUTOSQL_KEY_COLLISION`. It costs one query per load and needs `useStagingInsert`. Defaults to `'database'`. Postgres tells such keys apart.
- `sanitizeInvalidChars?: boolean` — strip characters a SQL text column can't store before insert: NUL bytes (`U+0000`) removed, unpaired UTF-16 surrogates replaced with `U+FFFD`. These otherwise hard-fail Postgres (`invalid byte sequence for encoding UTF8`) and can corrupt MySQL; well-formed text (including emoji, 日本語, café, Привет) is untouched. A separate concern from connection charset: emoji/CJK failing with a MySQL `Incorrect string value` error is fixed by `charset`/`encoding`, not by this. Off by default because it mutates data.
- `rejectedRowsTable?: string` / `rejectedRowsSchema?: string` — opt-in graceful degradation: a row the database rejects no longer sinks the whole batch. See [Streaming & large datasets](streaming.md#rejected-rows) for the full behavior.

### Schema fast paths

5th argument to `autoSQL` / `autoSQLChunked` (`options`), for repeated loads that want to skip inference and/or introspection:

- `assumeSchema: MetadataHeader` — skip per-value type inference for the covered columns (uncovered columns are still inferred).
- `existingSchema: MetadataHeader` — skip the introspection round-trip. `autoSQL` returns its resolved `metaData` on the result — cache that and pass it back as `existingSchema` next time.

```ts
const first = await db.autoSQL('events', batch1);
await db.autoSQL('events', batch2, undefined, undefined, { existingSchema: first.metaData });
```

## Timestamp columns

- `addTimestamps?: boolean` — adds and manages `dwh_created_at`, `dwh_modified_at`, `dwh_loaded_at`. Also checks for existing equivalents (e.g. `modified_at`, `modify_at`, `modified_date`, `update_date`) and skips adding a duplicate. Defaults to `true`.

## Staging & history

- `useStagingInsert?: boolean | 'auto'` — load via a staging temp table: empty clone, populate, merge, drop. Each table's rows are stored all or none, with or without it. Defaults to `'auto'`.
  - `'auto'` uses staging, except for a small load that a plain insert stores just as safely: an `autoSQL` call of at most 100 rows (fewer for wide rows on SQL Server) into one table with a primary key. That takes about half the time or less. Loads with `addHistory`, `bulkLoad`, `dropUniqueConstraints` or `onKeyCollision: 'error'` always use staging. If the database refuses the plain insert, nothing is stored and the load runs again through staging, so errors and `rejectedRowsTable` work the same. `stats.staged` tells which way a load went.
  - `true` always uses staging. `false` never does, and can't be combined with `addHistory` or `onKeyCollision: 'error'`. Without a primary key, `false` also stores rows again that were sent before.
- `addHistory?: boolean` / `historyTables?: string[]` — before overwriting a row (`'UPDATE'` mode), write its previous version to a history table. Requires `useStagingInsert`. Works on all three dialects. Defaults to `false`. Loads that change the same row wait for each other, so every version is kept, in order of `dwh_as_at`. Only if two loads both add the same new row at once can a version be missed.

## DDL safety

AutoSQL automatically attempts to compensate for a failed `ALTER TABLE`:

- **PostgreSQL** — DDL is fully transactional; a failed `ALTER TABLE` rolls back automatically. No action needed.
- **MySQL** — DDL is non-transactional. On failure, autosql runs a best-effort compensating pass: newly added columns are dropped (`DROP COLUMN IF EXISTS`), modified columns are restored to their previous type, renamed columns are renamed back. Dropped columns **cannot be recovered** — a warning is logged and no compensation is attempted.

Warnings about irrecoverable changes (dropped columns, nullable changes) are always emitted via `logger`.

## Scaling & workers

- `useWorkers?: boolean` — parallel worker threads for inserting batches. Defaults to `true`. Requires a compiled `worker.js`; running via `ts-node`/from source, autosql detects the missing file and falls back to direct execution with a warning.
- `maxWorkers?: number` — max concurrent workers. Defaults to `8`.
- `workerTaskTimeout?: number` — seconds before a wedged worker task fails instead of hanging the load (`0` disables). A **dead** worker is always caught by the pool regardless; this only guards an alive-but-wedged one. Defaults to `0`.

## Table naming

Change these only if your schema already has real tables using the default prefix/suffix — autosql identifies its own throwaway staging tables by `stagingPrefix` (they skip primary-key reconciliation, and are dropped after each run or, if the load was killed, once they are 24 hours old), so don't name a real target table with it.

- `stagingPrefix?: string` — prefix for auto-created staging tables. Defaults to `"temp_staging__"`. A run id follows it, so overlapping loads never share a table.
- `historyTableSuffix?: string` — suffix for auto-created history tables. Defaults to `"__history"`.

## Logging

- `logger?: { log?, warn?, error?, stats? }` — omit to suppress all output, pass `console` to restore default behaviour, or supply a structured logger. `stats` receives per-run metrics (`QueryStats`: `rows`, `affectedRows`, `durationMs`, `rowsPerSecond`, per-phase timings) — the same object returned on `QueryResult.stats`.

## Multi-writer safety, schema history & run audit

Config fields are listed here; full behavior is in [Schema history & multi-writer safety](schema-history.md).

- `useSchemaLock?: boolean` / `schemaLockTimeout?: number` — per-table advisory lock during schema inference + DDL. Defaults `false` / `30` seconds.
- `schemaHistory?: boolean`, `schemaHistoryTable?: string`, `schemaHistorySchema?: string`, `detectDrift?: boolean`, `strictDriftDetection?: boolean` — audit trail of DDL + drift detection.
- `runAudit?: boolean`, `runAuditTable?: string`, `runAuditSchema?: string` — persist one row per load with counts/duration/success to a managed table.

## Streaming

Config fields are listed here; full behavior is in [Streaming & large datasets](streaming.md).

- `streamingStagingPrefix?: string` — prefix for per-run stream staging tables. Defaults to `"autosql_stream__"`.
- `streamMaxRetries?: number` — max per-row widening retry rounds after a bulk merge failure. Defaults to `3`.
- `resumableStagingMaxAgeDays?: number` — drop the staging table of a `sessionKey` stream once its last row is this many days old. Whole days, 1 or more. Unset by default, so only `abort()` drops them. `openStream` checks other sessions of the same table; never the one it opens, and never a table without rows. **It deletes staged rows**, so allow more time than any run may need before it resumes.
- `keepOrphanedStagingTables?: boolean` — never drop staging tables left behind by killed loads and streams. Defaults to `false`: those over 24 hours old are dropped by the next load or stream into the same table. Turn it on if a load can run longer than 24 hours.

## TLS & SSH

Config fields are listed here; full behavior (including the least-privilege/BYOD guarantees) is in [Security & safe operation](security.md).

- `dialAddress?: string` — an IP address to connect to instead of looking up `host`. `host` stays the server's name: TLS checks the certificate against it and sends it as SNI. Use it when you have resolved and checked the address yourself, so that a second lookup can't lead somewhere else (DNS rebinding). Can't be combined with an SSH tunnel.
- `connectTimeoutMs?: number` — the longest one attempt to connect may take, in milliseconds (1 to 600000). Unset keeps the driver's own limit: none for `pg`, 10 seconds for `mysql2` and 15 seconds for `mssql`. A failure has the code `AUTOSQL_CONNECT_TIMEOUT`. On Postgres, `ssl` asked of a server that offers none fails with `AUTOSQL_SSL_UNSUPPORTED` (MySQL: `HANDSHAKE_NO_SSL_SUPPORT`).
  - **Most calls try three times, one second apart,** so a host that never answers costs three times this setting plus two seconds. With `7000` that is 23 seconds. A load or stream can take longer, because it also tries to clean up.
  - It covers the network connection, TLS and the login. It doesn't cover queries, or waiting for a free connection in a busy pool. An SSH tunnel has its own limit, `sshConfig.timeout`.
- `ssl?: boolean | { ca?, cert?, key?, rejectUnauthorized?, servername?, verifyIdentity? }` — TLS for the driver connection. `verifyIdentity` is MySQL only and defaults to `true`; see [Security](security.md#tls--encrypted-connections).
- `allowPublicKeyRetrieval?: boolean` — MySQL only, for `caching_sha2_password` logins without TLS on `mysql2` 3.26+. See [Security](security.md#mysql-logins-without-tls).
- `sshConfig?: SSHKeys`, `sshStream?: ClientChannel | null`, `sshClient?: SSHClient` — SSH tunnel.

## Metadata Format

AutoSQL can infer metadata from your data, or you can specify it manually as a `MetadataHeader`:

```ts
const metaData: MetadataHeader = {
  created_at: {
    type: 'datetime',
    length: 0,
    allowNull: true,
    default: 'CURRENT_TIMESTAMP',
    index: true,
  },
  name: {
    type: 'varchar',
    length: 50,
    allowNull: false,
    unique: true,
    primary: true,
  },
};
```
