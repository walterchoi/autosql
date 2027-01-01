# API Reference

The `Database` class is the primary entry point into AutoSQL's workflow. It handles connection
management and exposes high-level `autoSQL` methods for automated insertions, table creation, and
metadata handling. See the [README](../README.md) for a quick start.

```ts
import { Database } from 'autosql';

const db = Database.create(config);
await db.establishConnection();

await db.autoConfigureTable(
  'target_table', // table name
  sampleData,     // raw input data
  null,           // optional existing metadata
  initialMeta     // optional manually defined metadata
);
```

## `Database` class

### Static method

- **`Database.create(config)`** – returns a `MySQLDatabase`, `PostgresDatabase`, or `SqlServerDatabase` instance based on `config.sqlDialect`.

### Core methods

- **`getConfig()`** – the full `DatabaseConfig` used to initialise this instance.
- **`updateSchema(schema: string)`** – sets the instance's default schema (mutates config). For a **per-operation** schema that won't interfere with concurrent operations, prefer passing `schema` to `autoSQL`/`autoSQLChunked`/`openStream`, or use `runWithSchema` below.
- **`runWithSchema(schema: string, fn: () => T)`** – runs `fn` with `schema` as the effective schema for the duration, **without mutating instance config** — concurrent operations with different schemas stay isolated. (What the per-call `schema` argument uses internally.)
- **`getDialect()`** – the SQL dialect (`mysql` | `pgsql` | `sqlserver`).
- **`establishConnection()`** – creates and stores a live database connection.
- **`testConnection()`** – attempts to connect, returns success as a boolean.
- **`runQuery(queryOrParams: QueryInput | QueryInput[])`** – executes a query or list of queries.
- **`queryStream(query: string, options?)`** – reads a large result in batches, without holding all of it in memory. See [Reading large results](#reading-large-results).
- **`runTransaction(queries: QueryInput[])`** – runs the queries **atomically on a single pinned connection** (`BEGIN` → … → `COMMIT`, automatic `ROLLBACK` on failure, transient-error retry). Use this for transactional work.
- **`startTransaction(client)` / `commit(client)` / `rollback(client)`** – low-level transaction control; each **requires a pinned connection** (managed internally by `runTransaction`). Prefer `runTransaction()`.
- **`runTransactionsWithConcurrency(queryGroups: QueryInput[][])`** – runs multiple query batches in parallel.
- **`closeConnection()`** – safely closes the active connection.

### Table and schema methods

- **`checkSchemaExists(schemaName: string)`** – whether the given schema exists.
- **`createSchema(schemaName: string)`** – creates the schema if it doesn't exist. Resolves `{ [schemaName]: true }` (plus a deprecated `success: true`). Rejects if the `CREATE` fails, with the driver code on `error.code` (e.g. Postgres `42501`, MySQL `ER_DBACCESS_DENIED_ERROR`).
- **`createTableQuery(table: string, headers: MetadataHeader)`** – returns `QueryInput[]` to create a table.
- **`alterTableQuery(table: string, oldHeaders: MetadataHeader, newHeaders: MetadataHeader)`** – returns `QueryInput[]` to alter an existing table.
- **`dropTableQuery(table: string)`** – returns a `QueryInput` to drop a table.
- **`getTableMetaData(schema: string, table: string)`** – fetches current metadata from the DB for a table.

### AutoSQL methods (exposed on `db`)

- **`autoSQL(table, data, schema?, primaryKey?, options?)`** – the simplest way to handle everything: inference, schema changes, batching, inserting, history, workers, nested structures, in one call. Pass `options.assumeSchema` when you already know the schema to skip type inference (declared columns are authoritative, which also avoids inference footguns like small integers reading as boolean); undeclared columns still infer. Returns a `QueryResult` with `affectedRows`, the resolved `metaData` (cache it, pass back as `options.existingSchema` next time to skip introspection), and per-run `stats` (`QueryStats`). `options.onDuplicateKey` and `options.onNullKey` opt into key validation; see [Key validation](#key-validation).
- **`preview(table, data, schema?, primaryKey?, options?)`** – dry run; see [Preview / dry run](#preview--dry-run) below.
- **`autoInsertData(inputOrTable, inputData?, inputMetaData?, inputPreviousMetaData?, inputComparedMetaData?, inputRunQuery = true, inputInsertType?)`** – executes a full insert via the dialect-aware batching engine. `inputRunQuery: true` runs the queries via `runTransactionsWithConcurrency()`; `false` returns the `QueryInput[]` without running them.
- **`autoConfigureTable(inputOrTable, data?, currentMeta?, newMeta?, runQuery = true)`** – determines create vs. alter from a metadata comparison. `runQuery: true` applies immediately; `false` returns the queries for inspection.
- **`autoCreateTable(table, newMetaData, tableExists?, runQuery = true)`** – creates a new table. `runQuery: false` returns the `CREATE TABLE` queries without executing.
- **`autoAlterTable(table, tableChanges, tableExists?, runQuery = true)`** – alters a table from a computed diff. Same `runQuery` semantics.
- **`fetchTableMetadata(table)`** – looks up a table's metadata, returns `{ currentMetaData, tableExists }`.
- **`splitTableData(table, data, metaData)`** – when `autoSplit` is enabled, splits a wide dataset across multiple tables. Returns `InsertInput[]` for multi-table execution.
- **`handleMetadata(table, data, primaryKey?)`** – combines inference + comparison into one call. Returns `{ currentMetaData, newMetaData, mergedMetaData, initialComparedMetaData, changes }`.
- **`getMetaData(config, data, primaryKey?)`** – analyses sample data; returns a metadata map with type, length, nullability, uniqueness, key suggestions.
- **`compareMetaData(oldMeta, newMeta)`** – returns `{ changes: AlterTableChanges, updatedMetaData }`.
- **`autoSQLChunked(table, iterable, schema?, primaryKey?)`** *(v1.0.5+)* – streaming-friendly variant of `autoSQL` for an `AsyncIterable` of row chunks. The first non-empty chunk settles the key and creates or alters the table; later chunks only widen or add columns if their data needs it. Compatible with `useSchemaLock` and `useStagingInsert`. See [Streaming & large datasets](streaming.md#large-dataset-support-autosqlchunked).
- **`openStream(table, schema?, primaryKey?, opts?)`** *(v1.1.0+; `opts.sessionKey` for staging that survives between runs)* – opens a streaming session, returns an `AutoSQLStreamHandle`. See [Streaming & large datasets](streaming.md).

Each method works with the same `Database` instance.

### What a load returns

`autoSQL`, `autoSQLChunked` and a stream's `end()` also set:

- **`warnings`** — everything a `logger.warn` would have been told, such as an ambiguous number format. `preview` returns them too. Always an array.
- **`rejectedRows`** — how many rows went to `rejectedRowsTable` instead of the target. `success` is still `true`.
- **`refusedRows`** — on a failed load with `errorCode` `AUTOSQL_ROWS_REFUSED`: rows the database refused, which aren't stored anywhere. **The other rows are stored**, and `affectedRows` counts them. `error` gives the
  database's reason. To keep refused rows and let the load succeed, set `rejectedRowsTable`.
- **`dateOrders`** — how the day and month of each column with dates such as `03/04/2026` were read, such as `{ due: 'DMY' }`. See [`dateOrder`](configuration.md#time-zones).
- **`dateColumns`** — on a load refused with `AUTOSQL_DATE_ORDER`: the columns whose dates couldn't be read.
- **`repeatedRows`** — rows left out because a table without a primary key already had them. See [how a key is guessed](configuration.md#type-inference).
- **`keySource`** — who chose the primary key: `'caller'`, `'table'` (it was there already), `'inferred'`, or `'none'`.
- **`affectedRows`** on a failed `autoSQLChunked` counts the rows of the chunks that were already saved.

### Reading large results

`runQuery` returns the whole result at once. `queryStream` hands it over in batches:

```ts
const stream = db.queryStream('SELECT * FROM orders WHERE total > $1', { params: [100], maxRows: 50_000, timeoutMs: 60_000 });
for await (const rows of stream) {
  await send(rows); // the database waits while you work
}
if (stream.truncated) { /* maxRows or maxBytes left rows out */ }
```

| Option | Default | |
| --- | --- | --- |
| `params` | none | Values for the placeholders: `?` on MySQL, `$1` on Postgres, `@p0` on SQL Server |
| `batchSize` | 1000 | Rows in each batch. A batch also ends at about 8 MB |
| `maxRows`, `maxBytes` | none | Stop early and set `truncated`. Bytes are an estimate |
| `timeoutMs` | none | For the whole read, including connecting and your own work between batches. Past it while connecting, the call fails; a login still under way is closed once it ends, so set `connectTimeoutMs` too |
| `signal` | none | An `AbortSignal` |
| `statementTimeoutMs` | none | The server ends the query after this long, even if your process has died |
| `lockTimeoutMs` | none | How long the server waits for a lock |
| `idleTimeoutMs` | none | How long the server waits for you between batches |
| `timeZone` | the server's | The session's time zone, such as `UTC` or `+10:00` |
| `pgSettings` | the server's | Postgres only: `extra_float_digits`, `IntervalStyle`, `DateStyle` and `bytea_output`, which decide how values are written as text |

The last five are set on the server, inside the read transaction. Afterwards the connection is as it was, so nothing leaks into the next query.

| | Postgres | MySQL | MariaDB | SQL Server |
| --- | --- | --- | --- | --- |
| `statementTimeoutMs` | **each batch**, so set `timeoutMs` too. `57014` | the whole read, your own work included. `ER_QUERY_TIMEOUT` | as MySQL. `ER_STATEMENT_TIMEOUT` | refused: it has no such limit |
| `lockTimeoutMs` | `55P03` | whole seconds, rounded up. `ER_LOCK_WAIT_TIMEOUT` | as MySQL | `1222` |
| `idleTimeoutMs` | ends the read: `25P03` | whole seconds. Only counts once the server has more to send than the network holds. `PROTOCOL_CONNECTION_LOST` | as MySQL | refused |
| `timeZone` | an unknown one gives `22023` | `ER_UNKNOWN_TIME_ZONE`. Names other than `UTC` need the server's time zone tables | as MySQL | refused: its sessions have none |

A code in the table is what `error.code` holds. An option that a database can't keep to throws at once instead of being ignored.

⚠ **Dates and times arrive as JavaScript `Date`s, which keep milliseconds only.** To get microseconds, or a MySQL time exactly as stored, select the column as text: `col::text`, or `CAST(col AS CHAR)`.

- **It reads only.** MySQL and Postgres refuse writes. SQL Server has no read-only transactions, so there a write is rolled back.
- **It holds one connection until the loop ends.** `break` or an error ends it too. On MySQL that closes the connection, because the server can't be told to stop sending.
- **It throws,** with the driver's code on `error.code`. A stopped read throws `QueryAbortedError`, code `AUTOSQL_ABORTED`. A read that has begun is not tried again.
- On Postgres the query must be one a cursor accepts: `SELECT`, `VALUES` or `WITH`.

### Stopping a load

Pass `signal` in the options of `autoSQL`, `openStream`, or as the fifth argument of `autoSQLChunked`:

```ts
const result = await db.autoSQL('orders', rows, undefined, ['order_id'], { signal: AbortSignal.timeout(60_000) });
if (result.errorCode === 'AUTOSQL_ABORTED') { /* nothing from this load was committed */ }
```

The statement in progress is cancelled on the server, its transaction is rolled back, and staging is dropped. Table changes already made stay, and so do the chunks that `autoSQLChunked` had saved. A load whose commit has already been sent finishes normally.

## Key validation

Two opt-in checks stop a load whose primary key is wrong **before any DDL or write**. Both default to today's behaviour (no check), on `autoSQL(…, options)` and `openStream(…, opts)` alike:

| Option | Values | Fails with |
| --- | --- | --- |
| `onDuplicateKey` | `'last_wins'` (default: the last row is stored, with a warning) / `'error'` | `DuplicateKeyError` |
| `onNullKey` | `'driver'` (default, the database decides) / `'error'` | `NullKeyError` |

```ts
const r = await db.autoSQL('orders', rows, undefined, ['order_id'], { onDuplicateKey: 'error', onNullKey: 'error' });
if (!r.success && r.keyError) {
  r.errorCode;           // 'AUTOSQL_DUPLICATE_KEY' | 'AUTOSQL_NULL_KEY'
  r.keyError.keyColumns; // ['order_id']
  r.keyError.rowIndexes; // [3, 17] — positions in the `rows` you passed
}
```

- **The key checked** is the one the load will upsert on: the live table's key, or the hint / inferred key of a new table. A keyless load has nothing to check. A key column no row carries (a defaulted or auto-increment key) is skipped.
- Two more codes need no option: `AUTOSQL_MISSING_KEY`, when no row has a value for part of the table's key, and `AUTOSQL_DATE_ORDER`, for a date such as `03/04/2026` that could be day first or month first.
- **`autoSQL` never throws**, so the typed error arrives on the result: `errorCode` is `AUTOSQL_DUPLICATE_KEY` or `AUTOSQL_NULL_KEY`, `keyError` is the error instance, and `error` is its message. On a stream, `write()` rejects with the error itself (`instanceof DuplicateKeyError`).
- **Never a value.** The message and the error carry the key **column names and row indexes only**, because a key can be personal data. `rowIndexes` lists every row that shares its key with another row (the first occurrence included), ascending.
- **Null means** `null`, `undefined`, `''`, and the text `'null'` or `'\N'`, the spellings autosql already reads as NULL. A blank in a non-key column is never an error. The null check runs first, and a blank key is never counted as a duplicate.
- **Duplicates are compared as the database receives them**: `7` and `'7'` are one key, a composite key is compared as a tuple. It cannot see a collision only the database knows about: a case-insensitive collation (MySQL's default, `A@x.com` and `a@x.com`) or two spellings of one number. Normalise those before calling.
- **A blank under a key you hash or encrypt first is invisible.** If your pipeline turns the key into a digest before calling autosql, `''` is already a constant, non-null value by the time it arrives. Validate before you transform.
- **On a stream** the check runs per `write()` chunk against the `primaryKey` passed to `openStream`, and row indexes are positions within that chunk. A stream opened without a `primaryKey` has no declared key to check (autosql infers one at `end()`), so the options do nothing there. It does **not** catch a duplicate split across two `write()` calls: see [a re-sent page versus a source duplicate](streaming.md#a-re-sent-page-versus-a-source-duplicate).
- **`autoSplit` caveat.** When a wide load is split across tables, every part has the same key: the one the split tables already have, or else the caller's or guessed key. The check uses that key, so on existing split tables it can differ from the `primaryKey` you pass.
- **`autoSQLChunked` and `preview` do not take these options.**

## Preview / dry run

`db.preview(table, data, schema?, primaryKey?, options?)` computes exactly what an `autoSQL(table, data, …)` call **would** do — the inferred schema, whether the table is created or altered, the exact DDL, and any changes that would be blocked — **without writing anything**. It reads the current schema to compute the diff; nothing is created, altered, or inserted. Ideal for a "here's how your table will change" confirmation step in a UI, or a CI check.

```ts
const plan = await db.preview('orders', [
  { order_id: 1, amount: '1.234,56', country: 'US' },
]);

plan.tables[0].action;          // 'create' | 'alter' | 'noop'
plan.tables[0].ddl;             // ['ALTER TABLE `orders` ADD COLUMN …', …]  — NOT executed
plan.tables[0].changes;         // the AlterTableChanges diff (null on 'create')
plan.tables[0].inferredSchema;  // the MetadataHeader autosql inferred (incl. managed dwh_* columns)
plan.tables[0].currentSchema;   // the live table's schema, or null if it doesn't exist yet
plan.tables[0].blockedChanges;  // ["Would DROP column 'obsolete' — blocked; set deleteColumns: true", …]
plan.numberFormat;              // { thousands: '.', decimal: ',' } when a format was detected/set
plan.rowCount;                  // number of input rows
```

Returns an `AutoSQLPreview`: a `tables` array (one entry per target table — more than one when `autoSplit` applies, or when `addNested` makes tables, which come after their parent), the effective `numberFormat`, and the input `rowCount`. It runs the same inference/diff pipeline as `autoSQL` (surrogate keys, timestamps, number-format detection, splits), so the plan matches what a real load would do to those tables.

**Nested tables:** `autosql_position` appears among a new table's columns if the load would add it. Where a table has it, a load also deletes the rows past the end of each list it is sent. `preview` doesn't list those rows, and leaves out a nested table whose lists are all empty.

**`preview` vs `safeMode`:** `safeMode` runs a load but **skips DDL** (inserts into whatever the table already supports); `preview` runs **no** load and executes **no** DDL — it only reports what would happen.

## Convenience utilities

AutoSQL exposes the utilities that power `autoSQL`, usable independently: metadata analysis, SQL formatting, batching, config validation, and more.

### Type inference & normalisation

- **`predictType(value)`** – predicts a SQL-compatible type (`varchar`, `datetime`, `int`, etc.) from a single value.
- **`collateTypes(typeSetOrArray)`** – collapses a `Set`/`Array` of types to one compatible SQL type.
- **`normalizeNumber(input, thousands, decimal)`** – standardises a numeric value to SQL-safe form with optional locale indicators.
- **`calculateColumnLength(column, value, sqlLookup)`** – updates column length/decimal precision from input data.
- **`shuffleArray(array)`** – randomly reorders an array (used for sampling).
- **`isObject(val)`** – type-safe non-null-object check.

### Config & metadata tools

- **`validateConfig(config)`** – validates and merges `DatabaseConfig` with defaults.
- **`mergeColumnLengths(lengthA, lengthB)`** – the greater of two metadata column length states.
- **`setToArray(set)`** – converts a `Set` to an array.
- **`normalizeKeysArray(keys)`** – flattens/sanitizes arrays of key strings (e.g. primary keys).
- **`isValidDataFormat(data)`** – checks the input is a valid array of plain objects suitable for insert.

### Metadata inference & preparation

- **`initializeMetaData(headers)`** – a default metadata object from column headers (default flags, null types).
- **`getDataHeaders(data, config)`** – scans sample data to derive column names and infer initial metadata.
- **`predictIndexes(metaData, maxKeyLength?, primaryKey?, sampleData?)`** – suggests primary keys, unique constraints, indexes.
- **`updateColumnType(existingMeta, newValue)`** – adjusts a column's type/attributes from a new sample value.

### Insert planning & execution

- **`splitInsertData(data, config)`** – splits a dataset into batches meeting size/row-count constraints.
- **`getInsertValues(metaData, row, dialectConfig)`** – a row's values as a SQL-safe array, dialect-formatted.
- **`organizeSplitData(data, splitMetaData)`** – partitions a dataset by metadata groups for multi-table insert.
- **`organizeSplitTable(table, newMetaData, currentMetaData, dialectConfig)`** – generates split-metadata configs from structural divergence.
- **`estimateRowSize(metaData, dialect)`** – estimates a row's byte size, flags potential overflows.
- **`parseDatabaseMetaData(rows, dialectConfig?)`** – transforms SQL column descriptions into autosql metadata.
- **`tableChangesExist(alterTableChanges)`** – whether a proposed diff requires any schema change.
- **`isMetaDataHeader(obj)`** – type guard for a metadata header shape.

## Inference only: `autosql/infer`

Type and key inference without a database driver, connection code or worker threads:

```ts
import { getMetaData } from 'autosql/infer';

const columns = await getMetaData({ sqlDialect: 'pgsql' }, rows, ['order_id']);
```

It also exports `getDataHeaders`, `compareMetaData` and `buildColumnProfile`. It needs Node.js: it isn't made for browsers.
