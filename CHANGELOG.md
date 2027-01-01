## [Unreleased]

### ⚡ Performance
- **Small loads are about 2 to 4 times faster.** An `autoSQL` load of up to 100 rows into one table with a primary key no longer makes a staging table: one insert stores all of its rows or none as well. If
  the database refuses it, the load runs again through staging, so errors, `rejectedRowsTable` and what is stored stay the same. Loads without a key, with history, `bulkLoad`, `dropUniqueConstraints` or
  `onKeyCollision: 'error'`, and all streams and chunked loads, work as before. This is `useStagingInsert: 'auto'`, the new default. Set `true` to always use staging.
- **MariaDB: loads into split tables no longer wait seconds for the catalog.** With `autoSplit`, each load into a table that was already split looked up the keys of every column separately. For two parts
  with 178 columns together, that lookup went from 8.5 s to under 0.01 s. On MySQL it is about 20 times faster, from 0.13 s.

### ⚠️ Behavior change
- **`stats.staged` and the `staged` column of the run audit are `false` for a small load** that skipped staging.
- **`useStagingInsert: undefined` means the default.** It used to turn staging off.

## [4.3.1] - 2027-01-01

### 🐛 Bug fixes
- **A column with ISO dates in it settles the day and month order for other columns again.** Since 4.3.0, one `2026-04-01` among dates such as `26/03/2026` stopped that. A load into an existing date
  column was then refused with `AUTOSQL_DATE_ORDER`, and in a new table the unclear column stayed text. `31/12/2999` is accepted too, as `31/12/9999` was: both are ways to write "no end".
- **A day that doesn't exist, such as `31/4/2026`, no longer fails a new table.** The load failed with the database's own error and left an empty table, so trying again failed too. The column is now
  text, with every value as it was sent.
- **In an existing date column, such a day refuses the load with `AUTOSQL_DATE_ORDER`** and `dateColumns`, before anything is written. It was the database's own code, such as `22008`. A stream without
  `rejectedRowsTable` used to store the other rows and then fail; now it stores none. With `rejectedRowsTable`, streams and loads with `useStagingInsert: false` still set aside only that row.

### ⚡ Performance
- **Wide tables no longer hang while autosql looks for a key.** With many category-like columns and no clear key it tried every set of up to four columns, which took minutes or ran out of memory. Two rows
  that agree on some columns now rule out every other set of columns they agree on. 1,000 rows with 80 columns of repeating values: from over 14 s to about 0.02 s. The key it finds is the same.
- **A load only searches for a key if something uses it.** Since 4.0 a load takes its key from you, the table or a column's name, so the result was usually thrown away. What is left is the suggestion in
  the warning about a table without a key, and only if a `logger` is set. With 80 or more columns of random values that can still take seconds. `getMetaData` returns its guess as before.

## [4.3.0] - 2027-01-01

### ✨ New
- **Dates such as `3/4/2026`, `03.04.2026` and `03/04/2026 10:15 PM` are read,** once it is known whether the day or the month comes first. Until now only ten characters such as `03/04/2026` were.
  Without anything to show the order, a new column of them stays text.
- **More things settle the order:** one clear date in any of these ways of writing it, such as `26/3/2026`, and **rows that were stored before**. If a row with the same key is sent again and its
  `03/04/2026` is stored as 3 April, the source writes the day first. It takes two different dates that agree, and none that disagree.
- **`columnDateOrders`** sets the order for single columns, and goes before `dateOrder`.
- **The result has `dateOrders`**, the order of each column with such dates. Pass it on when you load more from the same source. A refused load has `dateColumns`, every column at fault.

### ⚠️ Behavior change
These can refuse a load that used to succeed, with `errorCode` `AUTOSQL_DATE_ORDER`. Those loads stored dates wrongly, or changed the table.
- **A date autosql can't read no longer turns a date column into text.** That is one with a two digit year (`03/04/26`), or one written like `3/4/2026` or `03/04/2026 10:15` when nothing shows the
  order. Nothing of that load is written; with `autoSQLChunked`, earlier chunks stay. It is refused in a new table too if `assumeSchema` declares the column as a date: the database read it by its
  own settings, and Postgres usually stored 4 March for `3/4/2026`. Set `dateOrder`, or send dates as `YYYY-MM-DD`.
- **A code written like a date no longer decides how real dates are read.** A value such as `13-05-4410` counted as proof of day first, so an unclear date in another column could be
  stored with day and month swapped. A column now settles the order for other columns only if all its values are real dates from 1900 to 2100, or `31/12/9999`, blanks aside. If nothing
  else settles it, an unclear column stays text in a new table, and a load into an existing date column is refused. Set `dateOrder` to load it. How a column reads its own values is unchanged.

### 🐛 Bug fixes
- **Nested tables take dates such as `03/04/2026`.** Any load with one in a nested list was refused, even if the list held a clear date too.
- **MariaDB: making a column optional keeps its default as it was.** A load with a null for a required column, or without that column, wrote the default back with a second pair of quotes. A
  text default `open` silently became `'open'`, quotes included. A time default failed the load with `ER_INVALID_DEFAULT`, which stopped tables made before 4.2.0 that have required times.
  This finds text defaults that were changed:
  `SELECT TABLE_NAME, COLUMN_NAME, COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'your_schema' AND COLUMN_DEFAULT LIKE '\'\'\'%';`
- **MariaDB: a time rule the server made up is dropped** when a load makes that column optional: `DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP`, or the zero date. Otherwise a later update
  could overwrite the time. Two limits: a column that every row leaves out keeps its rule, and a rule you wrote yourself can't be told apart from one MariaDB made. On MySQL the rule is
  yours and stays, unless `explicit_defaults_for_timestamp` is off.
- **MariaDB: a column of lists or objects can turn into text.** The load failed with `CONSTRAINT ... failed`, because MariaDB checks such a column for JSON.
- **MySQL with `explicit_defaults_for_timestamp` off can create a table with two or more required times.** It failed with `ER_INVALID_DEFAULT`. On such a server a new time column is optional.
- **`queryStream`: `timeoutMs` and `signal` also cover connecting** and starting the transaction. A server that accepted the login and then said nothing kept the call waiting for ever. Set
  `connectTimeoutMs` too: a login under way is only closed once it ends.
- **Postgres: asking a server without TLS for `ssl` has a code,** `AUTOSQL_SSL_UNSUPPORTED`, and isn't tried three times.

## [4.2.1] - 2026-12-31

### 🐛 Bug fixes
- **A load that could store only some of its rows says so.** A stream, or `autoSQL` with `useStagingInsert: false`, stores the good rows when the database refuses
  others. It then failed without an `errorCode`, and `affectedRows` was 0. Now `errorCode` is `AUTOSQL_ROWS_REFUSED`, `refusedRows` counts the rows that aren't
  stored, `affectedRows` counts the stored ones, and `error` has the database's reason. It also points out an empty key column, which is easy to miss:
  text such as `''` counts as empty unless you change `nullValues`.
- **An empty value in a key column refuses only its own row in a stream.** On Postgres, MySQL and SQL Server the whole load failed, because autosql tried to make the
  key column optional, which they don't allow. MariaDB already worked this way.
- **`affectedRows` counts the tables that were saved** when a load writes several, for example with `addNested`, and one of them fails.
- **`rejectedRowsTable` keeps the database's reason** for each row, instead of "failed after max retries".

### 🔧 Maintenance
- `js-yaml` 4.3.3 in the test tools, for GHSA-2xrw-5p2q-h55j. The published package never contained it.

## [4.2.0] - 2026-12-31

### ✨ New
- **`dialAddress`** connects to an IP address you have already checked, while `host` stays the name that TLS checks the certificate
  against. It closes the gap in which a second DNS lookup can lead to another server. It works the same on all three databases;
  before, only Postgres could do this, by hand.
- **Items of a nested list no longer overwrite each other when they have no id or line number.** autosql guessed a key such as
  order and product, so a second item with the same product replaced the first. A new nested table now gets
  `autosql_position`, the item's place in its list. If the list gets shorter, the rows past its end are deleted, which needs
  the `DELETE` right. Tables made before keep their key: drop and reload one to change it. See `addNested` in
  `docs/configuration.md`.
- **`queryStream`** reads a large result in batches, with limits on rows, bytes and time, in a read-only transaction. Reading
  400 MB took 46 to 114 MB of extra memory, against about 480 MB with `runQuery`. See `docs/api.md`.
- **`queryStream` can set limits on the server itself:** `statementTimeoutMs`, `lockTimeoutMs`, `idleTimeoutMs`, `timeZone`, and on Postgres
  `pgSettings`. They still end a query after your process has died, and nothing leaks into the next one. `docs/api.md` lists what each database supports.
- **`openStream` takes `assumeSchema`**, the types of columns you already know, as `autoSQL` does.
- **`abort()` says whether the staging table is gone.** A refused `DROP` was hidden, and the next stream with that `sessionKey` loaded the old rows
  again. `end()` now warns about it too.
- **`stagingState()` returns `rowsByCursor`.**
- **A stream's `end()` no longer holds every row in memory.** It keeps the first 10,000 rows and any later one that shows something
  new. With 150,000 rows on Postgres, 208 MB of extra memory became 35 MB or less. **A new table
  only benefits if you pass a `primaryKey`.** `docs/streaming.md` lists when all rows are still read.
- **`preview` includes the tables made by `addNested`**, with their columns, key and DDL. It still writes nothing.
- **`resumableStagingMaxAgeDays`** drops the staging tables of `sessionKey` streams that nobody came back for. Off by default, because it
  deletes staged rows: without it, only `abort()` drops them.
- **`autosql/infer`** gives you type and key inference without loading a database driver, connection code or worker threads.
- **Two more errors have an `errorCode`:** `AUTOSQL_MISSING_KEY` when no row has part of the table's key, and `AUTOSQL_DATE_ORDER` for a date
  that could be day first or month first.
- **A better key suggestion for reports.** The warning that a table has no primary key now suggests the date and every dimension, such as
  `date`, `campaign` and `device`, if they tell the rows of the load apart. It never suggests a measure such as `clicks`. autosql still
  doesn't use such a key by itself, because two sales on one day look the same as a row and its correction.

### ⚡ Performance
- **SQL Server: a stream's `write()` is about five times faster**: 2.3 s instead of 12.9 s for 20,000 rows. Each page is sent as one JSON
  value, which needs database compatibility level 130 or later. Older databases work as before.
- **Postgres: a stream's `write()` is about a quarter faster**, because each page is sent as arrays.
- **Large `autoSQL` loads are faster on Postgres and SQL Server**, by about 20 to 50% for 20,000 rows. Staging sends 1,000 rows per statement, not 100.
- **One bad row no longer makes a load send all its rows one by one.** A group of 100 that fails is halved until only the bad rows are left.

### ⚠️ Behavior change
- **Postgres and SQL Server: one key several times in an `autoSQL` load no longer fails it.** The last row wins, as on MySQL and in streams, and
  `result.warnings` says how many rows were replaced. This includes keys that autosql guessed. To refuse such a load, as before, set
  `onDuplicateKey: 'error'`.
- **MySQL: with `ssl` on, the server's certificate must belong to your `host`**, as on Postgres and SQL Server. Before, any
  certificate you trust was accepted, even another server's. **This stops connections whose `host` is an IP address or a name that
  isn't on the certificate.** Set `host` to a name on it, with `dialAddress` for an IP address, or `ssl.verifyIdentity: false` to
  skip the check. Nothing changes without `ssl`, or with `rejectUnauthorized: false`. A refusal has the `errorCode`
  `ERR_TLS_CERT_ALTNAME_INVALID`, as on Postgres; it was `HANDSHAKE_SSL_ERROR`.

### 🐛 Bug fixes
- **A large page is staged whole or not at all.** When a stream's page needed several statements, each was committed on its
  own with the cursor on it, so a failure part way recorded a page that was only partly staged. They now share one
  transaction.
- **MySQL: a page over `max_allowed_packet` no longer fails a stream.** It is split by size.
- **SQL Server: a page or a set of rejected rows of more than 1,000 rows no longer fails** on the limit of one `VALUES`
  list.
- **Postgres: an upsert with many columns no longer fails** on the 65,535-value limit, which 100 rows of more than 655
  columns reached.
- **Rejected rows are written in statements each engine accepts.** Postgres failed above 16,383 of them.
- **MariaDB before 10.10 (and MySQL before 8.0): a missing time is stored as null.** It was stored as the current time, without an error, because these
  servers make a `TIMESTAMP` column required unless told otherwise. On MariaDB, a required time also no longer changes to the current time when a
  later load updates the row without sending it.
  - **⚠ Existing tables keep the old column, and go on storing wrong times.** This finds the columns:
    `SELECT TABLE_NAME, COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'your_schema' AND DATA_TYPE = 'timestamp' AND IS_NULLABLE = 'NO';`
  - To repair one, use its own type: `ALTER TABLE your_table MODIFY COLUMN your_column TIMESTAMP NULL DEFAULT NULL;`. Then load the rows again, because the
    wrong times already stored can't be told from real ones.
- **MySQL: streams no longer cut a number at its thousands separator.** `"1,234.5"` sent as text into a decimal column was stored as `1`,
  without an error. **Check numbers with separators that were streamed into MySQL.** `autoSQL` was never affected.
- **MySQL: streams with `true`/`false` or a time ending in `Z` no longer load row by row.** MySQL refused such text, and
  each row was then sent on its own, about 14 ms each: an estimated 12 minutes for 50,000 rows, which now take 6 to 8 seconds.
- **MySQL: a streamed time with an offset is stored in UTC**, as `autoSQL` does. On a server set to another time zone it could be stored in that zone.
- **A stream whose merge fails sends its rows again in batches** before trying them one by one, on all three databases.
- **Postgres and SQL Server: loads work without a `schema` setting.** The second load into any table failed, because autosql looked for the
  table in a schema named after the database. It now uses the connection's own schema (`dbo` on SQL Server).
- **Postgres and SQL Server: history keeps every version when several loads add the same new row at once.** Some were lost.
  Loads with `addHistory` into one table now take turns for their final step.
- **`nullValues: []` works for keys too.** Checks on the key still took an empty text, `'null'` and `'\N'` for a missing value.
- **Postgres: a stream page can hold more than 65,535 values.** `write()` failed, for example with 10,000 rows of 8 columns.
- **Numbers from 1000 up are no longer taken for text when the load also has a decimal.** One `12.5` or `1,234.5` anywhere settled
  the number format, and then a plain `1000` didn't fit it. Streams were hit whatever you sent, and `autoSQL` when numbers came as
  strings. New columns became text, and existing number columns were changed to text, keys included. On SQL Server, a load that
  would change a key failed. **Columns that already turned into text stay text:** drop and reload the table, or change them by hand.
- **SQL Server: a statement can take longer than 15 seconds.** The driver's default limit failed any longer step of a load, after
  three tries. The other two databases never had one.

Found by loading one kind of value and then another into the same column, for every pair of 28 kinds, on every load path.
- **MySQL and Postgres: streams no longer round decimals.** A streamed `12.5` going into a MySQL floating-point column was stored
  as `13`, and into a Postgres `NUMERIC` without a scale it kept two decimals. **Check values streamed into such columns.**
- **A time and a date in one column are kept as text.** MySQL and SQL Server added a made-up day, so `13:14:15` became
  `2026-12-26 13:14:15` or `1900-01-01 13:14:15`. Postgres failed the load.
- **Postgres: a date column takes a datetime, and a datetime column one with a time zone.** The load failed.
- **`true` and `false` can go into a number column**, as `1` and `0`. The load failed.
- **Objects and lists can share a column with text or numbers.** The column became too short for them, and the load failed.
- **A column can grow into long text after autosql indexed it.** MySQL and SQL Server refused. autosql now drops its own index on
  that column, with a warning. It never drops an index you made.
- **MySQL: a column of other values can take a datetime with fractions of a second.** The `ALTER` was invalid SQL.
- **SQL Server: a whole-number column has room for its stored values when it turns into a decimal.** The load failed.
- **Postgres: `addHistory` works on tables with an object or list column.** Every load failed.
- **SQL Server: history keeps long text whole.** The history column was created one character wide, so later loads failed.

### ⚠ Known gaps
- If the whole key is a date and time, and the column later turns into text, re-sent rows are added instead of updated.

## [4.1.0] - 2026-12-26

### ✨ New
- **`connectTimeoutMs`** limits how long one attempt to connect may take, on all three databases. Unset, nothing changes:
  `pg` has no limit of its own, so a Postgres host that never answers could hold a load for minutes. It covers the
  network connection, TLS and the login, but not queries, or waiting for a free connection in a busy pool.
  - A failure has the code `AUTOSQL_CONNECT_TIMEOUT`, on `errorCode` or on the `code` of a thrown `ConnectTimeoutError`.
    Nothing was sent, so the call is safe to repeat.
  - Most calls try three times, one second apart: allow three times the setting plus two seconds. A load can take
    longer, because it also tries to clean up. See `docs/configuration.md`.
  - A host that dies during a load ends it, instead of every row being tried on its own.

### 🔒 Security
- **SQL Server: `testQuery()` no longer runs the statement it checks.** It parsed and then executed it.
- **SQL Server: three ways to inject SQL through a name are closed.** A quote in a schema name passed to `createSchema`, a quote in a
  table name when its key changes, and a look-alike bracket (`］`) in a table name when a column's type changes. Table names
  can come from JSON keys when `addNested` is on.
- **`runQuery()` can no longer be tricked into running a second statement on Postgres**, and is harder to trick on SQL Server. It
  misread some quotes, comments and names. On Postgres the server now refuses it too. T-SQL needs no `;` between
  statements, so **on SQL Server this check can't make untrusted SQL safe**. See `docs/security.md`.
- **MySQL: `mysql2` doesn't check that a TLS certificate belongs to your host** unless you set the new `ssl.verifyIdentity: true`.
  The default is unchanged.

### 🐛 Bug fixes
- **Postgres and SQL Server: losing an idle connection no longer ends the Node process.** When the server closed a pooled
  connection, in a restart or failover for example, the driver raised an `error` event that nothing listened for. It is now a
  warning, and the next query opens a new connection.
- **`testConnection()` returns `false` when the connection fails.** It always returned `true`.
- **A column that turns into text keeps the values already stored.** The new column only had room for the new text, so SQL Server
  cut a stored `2026-01-02` down to `2` without an error. Postgres failed such a load for any number, date or boolean, and
  MySQL for a date. **Text columns on SQL Server that began as dates may hold cut values:** reload them.
- **Postgres: a table with a time column can be loaded more than once.** The second load failed.
- **SQL Server: tables with names outside the database's code page work**, such as `注文`. Changing a column failed, and staging
  tables were left behind.
- **SQL Server: one schema can hold several `schemaHistoryTable`s.** Creating the second one failed.
- **Connection errors keep the driver's code** (`ECONNREFUSED`, for example) through `checkSchemaExists`, `openStream`,
  `autoSQL` and `establishConnection`, which used to drop it.

### 🧹 Internal
- **Code that was copied for each database is now shared**, about 800 lines less. The SQL autosql generates is unchanged.

## [4.0.0] - 2026-12-26

> **Data-safety release. Read "Behavior changes" before you upgrade:** some loads that used to report success now fail.
> Includes everything planned for 3.3.0, which was never published.
> If you run overlapping loads into one table, or use `bulkLoad` on MySQL or SQL Server, read the first three bug
> fixes. Figures and method: `docs/performance.md`.

### ⚠️ Behavior changes
- **`inferUnique` now defaults to `false`.** autosql no longer adds a `UNIQUE` constraint to every column whose values
  happened to differ in the first load. Those constraints made later loads fail or, on MySQL, overwrite another row.
  Existing tables keep their constraints. Set `inferUnique: true` for the old behaviour.
- **A row only ever updates the row with its own primary key.** On MySQL, a new row that shared any other unique value with
  a stored row overwrote it. On Postgres, a load without a key silently dropped such rows. Both now fail with the
  database's duplicate-key error, or go to `rejectedRowsTable` if you set one, as SQL Server already did. **Loads that
  used to report success can now fail**, usually on a `UNIQUE` constraint that 3.x added by itself. If it isn't a real
  rule, drop it, or set `dropUniqueConstraints: true`.
- **`insertType: 'INSERT'` now fails on an existing key in staged loads**, which is the default path. It was ignored there,
  and the stored row was overwritten. Use `'UPDATE'` if you re-send rows. With `rejectedRowsTable`, only the rows whose
  key exists are held back.
- **An explicit null clears the stored value, and a missing field keeps it.** Both used to be treated alike: a field missing
  from some rows was cleared, and a column that was null in every row was ignored. A column deleted at the source now
  keeps its data here. Send `null` to clear a value, and leave the field out to keep it. Set `absentFields: 'null'` or
  `excludeBlankColumns: true` for the old behaviour; `excludeBlankColumns` was documented before but did nothing.
- **A required column becomes nullable when a load leaves it out or sends null.** The load used to fail. The column keeps
  its exact type, default and indexes. Primary keys and `safeMode` are unaffected.
- **Dates such as `03/04/2026` are no longer guessed.** Postgres and SQL Server read them as 4 March without a warning, and
  MySQL failed. autosql now works out the order from the rest of the load (`26/03/2026` means day first). If nothing
  settles it, a new column stays text and an existing date column fails. The new `dateOrder` option sets it.
- **SQL Server: a new table's integer key is `BIGINT`, and a text key has room to grow**, because SQL Server can't widen a
  key later. Its driver returns `BIGINT` values as text (`'1'`). An existing key that is too small now fails with the steps
  to widen it.
- **A declared key that looks like a decimal is stored as text in a new table.** As a number, `'1.10'` replaced `'1.1'`.
- **A new table gets a guessed key only if a column surely identifies a row:** `id`, the table's own id (`order_id` or
  `orderId` in `orders`), or `uuid`/`guid`/`sid`/`uid`. What that id depends on joins it: an owner's id (`account_id`,
  `tenant_id`), the parent's id in a child table (`order_id` in `order_lines`), a line number or line id (`order_id` +
  `line_no`), and the id of a shop or place with one value throughout the first load. Other guesses, such as `customer_id`
  in `orders` or `date` + `campaign`, overwrote rows. **Such a table now has no key: a corrected row is added beside the old one**, and `warnings` suggests the key to
  pass. `autoSQL` leaves out exact repeats of stored rows that have their own id or a time of day (`repeatedRows`); chunks
  and streams don't. `preferCompositeKeys: true` accepts the guess instead. Existing keys stay; a weak one is reported.
- **`primaryKey: []` now means no key.** It was treated as unset, so autosql still guessed one. Leave it out if you want the
  guess. A table that already has a key keeps it, with a warning.
- **Nested tables link to their parent by name.** With `addNested`, a parent's `id` is now stored as `order_id` in
  `orders_items`, where it used to be stored as `id`, over the item's own. The key is the parent's plus the item's own id or
  line number. A nested table from 3.x keeps working while its items have no `id`. If they have one, the load fails and asks
  you to drop that table and load it again.
- **`autoSplit` refuses a table without a key**, because its parts couldn't be joined again. History is skipped for one, with
  a warning, where it used to fail the load.
- **A renamed source field becomes a new column.** With a cached `existingSchema`, autosql could rename a missing column to
  a new one of the same shape, so old `city` values became `town` values. It no longer guesses: the old column keeps its
  data. `preview()` reports the new column instead of a rename.
- **Streams store empty text, `'null'` and `'\N'` as null, like `autoSQL`.** They used to keep them as text in most loads.
  Set `nullValues: []` to keep such text exactly, on every path.
- **`runAudit` no longer stores the database's error message**, which can quote row values. It keeps the error code.

### ✨ Features
- **Results say more:** `warnings`, `rejectedRows` and `keySource` (who chose the primary key). A failed `autoSQLChunked`
  reports the rows it had already saved instead of 0. See `docs/api.md`.
- **`signal`** stops a load: the running statement is cancelled, its transaction rolled back and staging dropped.
- **`nullValues`** sets which text means null; `[]` stores text exactly.
- **`redactErrors`** keeps the database's messages out of results and logs.
- **`onKeyCollision: 'error'`** refuses keys that the database can't tell apart, such as `ABC` and `abc` on MySQL.

### ⚡ Performance
- **The unique-conflict check no longer compares every live row with every staged row.** Its cost was
  table rows × load rows: 1,000 rows into a 100,000-row MySQL table took 42 s and now takes 0.15 s.
- **SQL Server statements reuse their plans**, and staging batches are bound as one JSON parameter
  (`OPENJSON`, compatibility level 130+). Postgres binds them as arrays (`unnest`). Both fall back to
  `VALUES` for anything not provably equivalent.
- **Fewer round trips:** no transaction around an empty group, a lone SELECT or a lone DDL statement;
  Postgres sends all-DDL transactions as one message; MySQL adds a new table's indexes in one ALTER.
- **Cheaper introspection, type inference, value conversion and composite-key search.**

### 🐛 Bug Fixes
- **Overlapping loads into one table could lose or duplicate rows and still report success.** They shared one staging
  table. Each load now gets its own, named `temp_staging__<run id>__<table>`. Long table names are shortened to fit
  instead of failing the load. SQL Server plans each new table name afresh, which can add 10-20 ms to a load.
- **Opening a stream could drop another process's live stream** into the same table. Leftover staging tables from loads
  and streams are now dropped only once they are 24 hours old, so a load that runs longer than that can lose its staging
  table. Set `keepOrphanedStagingTables` to turn the cleanup off. Tables left by 3.x are never dropped automatically,
  because an older version may still be using them.
- **A connection lost during COMMIT could store rows twice**, when the load had no key or used `insertType: 'INSERT'`.
  autosql sent the rows again without knowing whether the first try had been saved. Such a load now fails with
  `errorCode: 'AUTOSQL_COMMIT_UNKNOWN'`: check the table before you retry. The per-row fallback no longer re-sends these
  rows or lists them as rejected. Loads that update on a key still retry by themselves.
- **`dropUniqueConstraints` could drop a constraint that nothing had broken**, on MySQL and SQL Server with
  `inferUnique: false`. It also never worked on Postgres or on SQL Server constraints. Now only repeated values in a
  single-column constraint cause a drop, and it works on all three. Loads into a table with a unique column no longer log
  a false duplicate warning or a false `schemaHistory` entry.
- **Streams ignored time-zone offsets on Postgres and SQL Server.** `10:00+05:00` was stored as 10:00 UTC instead of 05:00.
  **Zoned times with an offset other than `Z` that were streamed before need reloading.** Streams also read
  European-format numbers (`1.234`) and `sourceTimeZone` differently from `autoSQL`. They now match.
- **Fractional seconds were lost** when a time without a zone had three or more digits, and always on MySQL. New MySQL
  columns are `DATETIME(6)` or `TIMESTAMP(6)` when the data has fractions. An existing column without them cuts the
  fraction, where `10:00:00.75` used to be rounded up to the next second.
- **`'\N'` was read as null but stored as text.** It is now stored as null.
- **Nested items lost their own `id`**, and items of one parent then replaced each other: of three orders with two items each,
  MySQL kept three items and reported success, and Postgres failed. **Such nested tables need reloading.**
- **`autoSQLChunked` loaded nested items from the first chunk only.** From the second on, it sent the parent rows to the
  nested table instead, so the load failed, or stored rows without the items' values if those columns allowed null.
- **A caller's `primaryKey` could gain an extra column.** `['day', 'campaign']` also took in `channel`, although the first two
  were already unique, so a corrected `channel` was stored as a new row. Columns are now added only when they are needed.
- **The load that added or widened a key with `updatePrimaryKey` didn't use it yet**, so it failed on rows already stored.
- **SQL Server updated other rows when a load left out part of the key.** With the key `account_id` + `order_id`, a load of
  only `order_id` changed that order in every account. Such a load now fails on every database and names the column.
- **MySQL lost the primary key when a key change failed.** The old key now stays.
- **`runAudit` stored MySQL times in the host's time zone**, not UTC, and its warning said a failed load had succeeded.
- **The `booleanColumns` error and a JSON warning quoted row values.** They now give the row number or the cause only.
- **JavaScript `Date` values failed to load.**
- **A nested object failed the load**, because autosql tried to index its JSON column. JSON is never a key candidate now.
- **SQL Server stored nested objects as `[object Object]` from the second load on**, and so did any database for an object
  going into a text column. **Such rows need reloading.** They are now stored as JSON, and one too long for its column fails. A list in a text column is `[1,2]` instead of `1,2`.
- **A decimal going into an existing text column could be too long for it**, because the dot wasn't counted.
- **Overlapping loads lost history without an error**, on Postgres and SQL Server. Loads that changed one row at the same
  time saved the same old version, and the versions between them were gone: 298 of 1,175 in one test. Loads now lock
  the rows before they copy them. This also ends the deadlocks that such loads caused on MySQL and SQL Server.
- **History failed on two changes to a row with the same time:** within one second on MySQL, and within a few milliseconds
  elsewhere. New MySQL history tables keep microseconds. Otherwise the later change is stamped just after the last one, so
  in a MySQL history table from 3.x, quick changes can be stamped a few seconds ahead.
- **Streaming into a table that `autoSQL` created failed**, and so did the per-row fallback after its first retry, because
  the required `dwh_created_at` was left out.
- **History no longer records a change to a column that the load didn't send.**
- **`schemaHistory` reported false drift after a streamed load**, and logged a change on every load. It now records the
  table's creation, so drift is detected from the first load on, and only changes that were really made.
- **`result.metaData` left out columns the load didn't send**, so passing it back as `existingSchema` could fail later.
- **`autoSQLChunked` lost the values of a column that first appeared in a later chunk.**
- **Making a MySQL column nullable could change its type**, such as `INT UNSIGNED` to `INT`.
- **`bulkLoad` on SQL Server stored some values wrongly, without an error.** Times became NULL, datetimes moved by the
  host's time zone and lost their fractions, numbers past about 15 digits were rounded, and unreadable values became
  NULL. **Data loaded this way may need reloading.** The server now converts the values itself.
- **`bulkLoad` on MySQL stored a changed value where the default path fails** (`'12abc'` as 12, out-of-range numbers
  clamped, long text cut). Such a batch is now rolled back and goes through `INSERT`.
- **`sampling` missed rows outside the sample.** A blank there left the column NOT NULL or turned it into text, and a
  column that appeared only there was left out. It also shuffled the caller's array.
- **`decimalToVarchar` with `decimalMaxLength`** created a column too short for the value.
- **`preview()` with `upgradeCharset`** ran the conversion on MySQL. It now only reports it. A failed conversion is no
  longer logged as done.
- **A failed `ALTER` on MySQL or SQL Server** sent rollback DDL those servers reject. Columns already added are now left
  in place, with a warning: dropping them could delete another writer's data.
- **SQL Server: a staged load of 100 rows failed above ~40 columns** ("exceeds the maximum allowed number of
  4096 elements"). It now loads. `useStagingInsert: false` still has the limit.

### 🔒 Security
- **`mysql2` peer floor raised `^3.23.1` → `^3.25.0`** for GHSA-f763-mv98-7rv9 (SQL injection when the server
  runs in the non-default `NO_BACKSLASH_ESCAPES` mode). **Upgrade `mysql2` alongside autosql.**
  `mysql2` 3.26.0+ also refuses `caching_sha2_password` logins without TLS unless the server has that login
  cached (`PUBLIC_KEY_RETRIEVAL_NOT_ALLOWED`). Set `ssl`, or the new option below; `sshConfig` users need the
  option. See `docs/security.md`.
- **New `allowPublicKeyRetrieval` (MySQL).** Passed to `mysql2`; unset keeps the driver's default.
- **SQL Server users should be on `tedious` 20.4.1 or later** (GHSA-2mw9-3rwf-qwcg, a malicious server can hang
  the client). It comes with `mssql`; refresh your lockfile. The `mssql` peer range is unchanged.

### 🔧 Development
- The `mssql` driver surface and other untyped values now have real types; lint warnings go from 195 to 0.
  `DataRow` is unchanged.
- Code comments now only say why, in at most two lines. No behaviour change.
- Dev dependencies updated; `glob`, `minimatch` and `test-exclude` are overridden to their next majors to clear
  advisories in Jest's tooling. `npm audit` reports 0. TypeScript stays on 6 until `ts-jest` and
  `typescript-eslint` support 7.

### Notes
- MySQL column metadata now comes back in table order. The order was previously left to the query planner.

## [3.2.0] - 2026-12-05

> **Opt-in key validation and key-inference quality options, all additive.** Nothing changes unless
> you set an option: `onDuplicateKey` defaults to `'last_wins'` (no check), `onNullKey` to
> `'driver'` (the database decides), `extendHintWithUniqueId` to `false`, `minRowsForKeyInference`
> to `0`, and `excludeKeyCandidates` to unset. Existing `predictIndexes` behaviour is byte-for-byte
> unchanged by default.

### ✨ Features
- **`onDuplicateKey: 'last_wins' | 'error'`** on `autoSQL(…, options)` and `openStream(…, opts)`.
  `'error'` fails the load with a typed `DuplicateKeyError { keyColumns, rowIndexes }` when two rows
  of ONE `autoSQL` call (or one `write()` chunk) share a primary key, before any DDL or write. The
  message and error carry column names and row indexes only, never a key value. `autoSQL` still
  never throws, so the error arrives as `result.errorCode === 'AUTOSQL_DUPLICATE_KEY'` plus
  `result.keyError`; `write()` rejects with the error itself. Keys compare as the database receives
  them (`7` and `'7'` collide); collation and number-format collisions are not visible to it.
- **`onNullKey: 'driver' | 'error'`.** `'error'` fails with `NullKeyError { keyColumns, rowIndexes }`
  (`errorCode` `AUTOSQL_NULL_KEY`) for a `null`, `undefined`, `''`, `'null'` or `'\N'` key cell,
  before any statement, identically on the per-row, staging and bulk-copy paths. It cannot see a
  blank under a caller that hashes or encrypts the key before calling autosql: `''` has already
  become a constant, non-null value.
- **`extendHintWithUniqueId` (default `false`).** A `primaryKey` hint that is not unique on its own
  (a constant tenant column) plus a lone unique `id` / `*_id` column becomes `{hint} + id` instead of
  the hint alone, which merges every row of the tenant into one. Only an id-named column qualifies, so
  the 3.1.0 guarantee holds: a unique metric is never dragged into a hinted key.
- **`excludeKeyCandidates: string[]`.** Columns inference must never pick as a key, alone or in a
  composite (random-IV ciphertext is perfectly unique and so the ideal false key). An explicit
  `primaryKey` hint naming one still wins.
- **`minRowsForKeyInference` (default `0`).** Below it, no key is inferred: the table is left keyless
  (or gets the `surrogateKey`), an explicit hint is still honoured, and an existing table keeps its
  live key.
- **`DuplicateKeyError` and `NullKeyError`** are exported from the package root.

### 📝 Documentation
- **A re-sent stream page cannot be told from a source duplicate, and now that is written down.**
  A stream keeps one row per key (the last staged) so a resumed run can re-send a page; the same
  rule silently collapses a duplicate that is really in the source. `docs/streaming.md` has the
  table, and `tests/resent-page-vs-source-duplicate-live.test.ts` pins every case on MySQL, Postgres
  and SQL Server so a change is deliberate. Also pinned: a one-shot `autoSQL` with a source
  duplicate is NOT deduplicated (MySQL keeps the last row; Postgres and SQL Server fail the
  statement). `onDuplicateKey: 'error'` closes this only inside one `write()` chunk.

### Not included
- A driver-free `autosql/infer` entry point (the profile and key pick without `Database`, for a
  Worker or browser consumer) needs `getMetaData`'s flag computation split out of `metadata.ts`. It
  is a separate, optional release.
- `autoSQLChunked` and `preview` do not take the key-validation options.

## [3.1.0] - 2026-11-11

> **A caller-provided partial primary-key hint is no longer diluted by an unrelated column, and
> `updatePrimaryKey`'s existing widen path is hardened for a genuinely keyless table.** Nothing
> changes by default unless you already pass a `primaryKey` hint with non-unique columns (now
> correctly honored) or opt into the new `preferCompositeKeys`.

### ✨ Features
- **`preferCompositeKeys` (default `false`).** When `autoIndexing` finds no explicit `primaryKey`
  hint, it tries the composite-key search before falling back to a single best-guess column — so a
  column that merely happens to be unique in the current batch (a metric, a row-level id) can no
  longer get picked over a real, more stable composite the search would otherwise have found. Off by
  default (today's exact ordering is unchanged, since this can change inferred-key output for any
  existing keyless table); falls back to the single-column guess if no composite is found, so turning
  it on never produces a keyless table where the default would have found a key.

### 🐛 Bug Fixes
- **A `primaryKey` hint with non-unique columns could be silently diluted by an unrelated column.**
  Reproduced concretely: hinting `primaryKey: ["property_id", "date"]` where both are constant in the
  current batch (but must disambiguate once a second property/day lands) used to land
  `(property_id, date, sessions)` — a metric — in the key, because the single-key fallback has no
  notion of the hint and fires the moment any other column (here, a metric that happened to be fully
  unique in this batch) looks unique. A hint now always goes straight to the composite search, which
  already correctly combines the hint with the right columns; the result is the hint alone, or the
  hint plus a real composite — never the hint plus something unrelated.
- **MySQL: widening a genuinely keyless table's primary key via `updatePrimaryKey: true` no longer
  throws.** MySQL's bare `DROP PRIMARY KEY` errors outright on a table with no key at all (Postgres'
  `DROP CONSTRAINT IF EXISTS` and SQL Server's dynamic lookup already tolerated this). New
  `AlterTableChanges.primaryKeyExistedBefore` suppresses the DROP across all three dialects when
  there was nothing to drop — the actual shape of correcting a spec that initially declared no key.
- **Primary-key widen: the cached metadata now reflects the widened key immediately.**
  `compareMetaData`'s cached metadata never flipped `primary: true` onto a column that was only being
  ADDED to the key (nothing else about it changed), so the SAME run's own `INSERT ... ON
  CONFLICT`/`MERGE` — which reads the cache for its conflict key — kept targeting the OLD key right
  after the ALTER had just widened it live (an immediate failure on Postgres), and every later load
  recomputed the identical "change pending" forever. Fixed via a new `applyPendingPrimaryKeyFlags()`
  helper, applied by the dialect layer only when the ALTER actually runs — so a blocked
  (`updatePrimaryKey: false`) change never gets cached as if it had been applied.
- **Primary-key widen: a column that's new this run, or otherwise nullable, is no longer forced into
  the widened key.** Every dialect requires a primary-key column to be `NOT NULL`; a column added in
  the same call is forced nullable (existing rows have no value for it) and would have failed the
  whole `ALTER` (rolling back any unrelated, legitimate column adds bundled in the same call).
  Excluded from the widen candidate set in `compareMetaData`; picked up on a later run once the
  column is established and non-null.

## [3.0.1] - 2026-11-01

### 🐛 Bug Fixes
- **MySQL: a BIGINT value near int64's range no longer silently rounds, which could corrupt
  large ids and break uniqueness.** mysql2 returns BIGINT/large-DECIMAL columns as a lossy JS
  `Number` by default — any value outside `Number.MAX_SAFE_INTEGER` (2^53-1, ~9.007×10^15) rounds
  to the nearest representable double. Confirmed concretely: `9223372036854775807` and
  `9223372036854775806` (two genuinely distinct real int64 values) both round to
  `9223372036854776000`, so two different primary keys could collapse onto the same read-back
  value. Postgres and SQL Server's drivers already return these as exact strings by default; added
  `supportBigNumbers: true` to the mysql2 pool config to match — a value already inside the safe
  range is unaffected (still a `Number`), only a genuinely-too-big value switches from a wrong
  `Number` to an exact `String`, which autosql's own write path (`sqlize`) and type inference
  (`predictType`) already handle as input. Found while investigating an owner-raised concern about
  bigint id precision, after 3.0.0 had already been published.

### 🔒 Security
- **`deepmerge` pinned to `4.1.2`** to clear a prototype-pollution advisory (`CVE-2026-93753`) with
  no patched release — every version from `4.2.0` through latest (`4.3.1`) is vulnerable; `4.1.2`
  predates the vulnerable range. Dev-only (`jest-config`'s own transitive dependency), never
  shipped to a consumer.

## [3.0.0] - 2026-11-01

### 🐛 Bug Fixes
- **SQL Server: a bad password or inaccessible database now fails fast instead of retrying 3×
  and losing the real reason.** `normalizeError`'s `err.number` → `err.code` mapping only ever
  applies to QUERY-time errors (`RequestError`, which carries a real numeric code); a CONNECT-time
  failure (`ConnectionError`) never gets a `.number` at all — tedious gives it the generic `"ELOGIN"`
  code instead, which wasn't in `SQL_SERVER_PERMANENT_ERRORS`. The base retry loop therefore
  treated every login/database-access failure as transient, retried it `maxAttempts` times (~2s of
  delay), and surfaced only the generic `"Database connection failed after multiple attempts."`
  instead of the real `"Login failed for user '…'."`. `"ELOGIN"` is now in the permanent-errors
  list, found and fixed while adding test coverage for a gap found via an owner-directed test audit.
- **`WorkerHelper.run` no longer hangs forever on an empty `paramsArray`.** Its dispatch loop is
  bounded by `i < paramsArray.length`, so with zero params it never ran even once — and since
  `processNextTask` (reached only from inside that loop, or from a task's own completion callback)
  is the only place that resolves the returned promise, the call never settled at all. Added an
  early `return []` for the empty case. Unreachable from autosql's own two call sites today (both
  already guard `insertInput.length > 1` before calling), so this didn't affect any shipped
  behavior — closed as a latent trap for a future caller, found via the same test audit.

### 🧪 Test coverage
- **A full owner-directed test-coverage audit across the whole codebase**, run after the
  `no-explicit-any` initiative landed: every exported function/method with real branching or
  error-handling logic was checked against the test suite and classified as well-covered,
  happy-path-only, or completely untested. Closed every gap the audit found — 23 items across
  core orchestration, the 3 dialect adapters, the query builders, helpers, and the worker pool —
  adding real edge-case coverage (nulls, empty inputs, wrong types, cross-schema/cross-process
  scenarios, connect-vs-query-time error shapes) rather than just happy-path assertions. The two
  bug fixes above were both found in the course of writing this coverage, not the other way
  around. Full before/after: 1120 → 1287 tests, 158 → 179 suites.

### Breaking (types)

Running list of every exported/public signature whose TYPE changed as part of the `no-explicit-any`
initiative. None of these change runtime behavior by themselves (see the main entries below for
any that do) — they can only break a consumer's own TypeScript build against the new `.d.ts`.

- `Database.executeQuery` (`protected`): `Promise<any>` → `Promise<{ rows: any[]; affectedRows:
  number }>`, matching what all 3 dialect overrides already returned (765f247).
- `Database.connection` (`protected`): `any` → `unknown`.
- `Database.testQuery` (`public abstract`): `Promise<any>` → `Promise<{ success: true }>`, matching
  what all 3 dialect overrides already returned.
- `Database.executeQuery` (`protected abstract`): `client?: any` → `client?: unknown`;
  `Promise<{ rows: any[]; affectedRows: number }>` → `Promise<{ rows: DataRow[]; affectedRows:
  number }>`.
- `Database.acquireConnection` (`protected abstract`): `Promise<any>` → `Promise<unknown>`.
- `Database.releaseConnection`/`destroyConnection` (`protected abstract`): `client: any` →
  `client: unknown`.
- `Database.startTransaction`/`commit`/`rollback` (`public`): `client: any` → `client: unknown`.
- `Database.bulkLoadRows` (`public abstract`): `rows: any[][]` → `rows: unknown[][]`.

- `QueryResult.results` (public — present on every `runQuery`/`runTransaction`/`autoSQL` result):
  `any[]` → `DataRow[]`.
- `QueryWithParams.params` (public): `any[]` → `unknown[]`.
- `sqlize` (internal, `internals.ts`): return type `any` → `unknown`.
- `getInsertValues` (internal, `internals.ts`): return type `any[]` → `unknown[]`.
- `parseDatabaseMetaData` (internal, `internals.ts`): `rows` parameter `any[]` → `DataRow[]` (a
  concrete narrowing, not a move to `unknown` — reading `rows[i]` already assumed row objects).

- `calculateColumnLength` (internal, `internals.ts`): `column: any` → `column: ColumnDefinition`;
  `sqlLookupTable: any` → a structural `{ decimals: string[]; decimals_max_length?: number }` (not
  `DialectConfig` — the real field is `maxDecimalScale`, and switching to it would change the
  decimal cap this function hard-codes at `10` for every dialect; kept exactly as it was).
- `updateColumnType` (internal, not re-exported anywhere — `columnTypes.ts` only): `column: any` →
  `column: ColumnDefinition`.
- `ColumnDefinition.default`/`calculatedDefault` (public — every `ColumnDefinition` a consumer
  reads or writes via `assumeSchema`/`existingSchema`): `any` → `string | number | bigint | boolean
  | null`. Matches `renderColumnDefault`'s already-enforced contract (it throws today for any other
  type), so this isn't a new restriction — just naming the one that already exists.
- `ColumnDefinition.ddlDefault` (public): `any` → `string | null`. Written once, from a DB catalog
  query's `column_default`, and never read by autosql itself — purely informational for a consumer.

`client`/`rows` input-position narrowings (`executeQuery`, `releaseConnection`, `destroyConnection`,
`startTransaction`/`commit`/`rollback`, `bulkLoadRows`, and passing a `params` array in) don't break
any caller — anything assignable to `any` is also assignable to `unknown`. `connection`/
`acquireConnection` only matter to a consumer who extends `Database` directly with their own
dialect (uncommon — the 3 built-in dialects aren't exported). The ones a normal caller can actually
hit: `testQuery`'s return type (public on every `Database.create()` instance); `QueryResult.results`
(reading a field off it still gives `any` through `DataRow`, but assigning it, or building a
`QueryResult` with non-object elements — e.g. a test mock — doesn't typecheck anymore); reading
`.params` off a query-builder's output (`getInsertStatementQuery(...).params`, etc.).

- Starting the `no-explicit-any` lint initiative (owner go-ahead, breaking changes accepted — next
  release will be a major version bump): a new exported type, `DataRow` (`= Record<string, any>`),
  replaces ~90 call sites that previously wrote out `Record<string, any>` by hand for a caller's
  raw data row or a column-name→value filter map — including the public `InsertInput.data`,
  `autoSQL`/`autoSQLChunked`'s `data` parameter, and `getInsertStatementQuery`/
  `getInsertFromStagingQuery`/`getInsertChangedRowsToHistoryQuery`'s `data`/`pkFilter` parameters.
  **No behavior change** — `DataRow` is structurally identical to `Record<string, any>`, and a
  consumer's existing code keeps compiling as-is. This is a deliberate, one-time exception (see the
  comment above `DataRow` in `src/config/types.ts`): a data row's values are genuinely arbitrary,
  and every consumer already narrows them per-value with its own `typeof`/`instanceof` checks, so
  forcing a stricter declared type here would mean threading explicit type guards through the
  entire ingest pipeline — a redesign, not a lint fix. The remaining ~124 `no-explicit-any`
  findings (driver internals, `catch` blocks, worker IPC, bound-parameter arrays) are real,
  independent fixes and are being worked through module by module.
- `no-explicit-any` Group A: every `catch (error: any)` across `database.ts`/`autosql.ts`/
  `mysql.ts`/`utilities.ts`/`autoSQLStreamHandle.ts` dropped the annotation, narrowing with the
  `error instanceof Error ? error.message : String(error)` convention already used elsewhere.
  `driverErrorCode` is now exported from `database.ts` (was module-private) so other files reuse
  it instead of duplicating `(error as any)?.code`. **Minor additive behavior change**: the
  `autoSQL`/`autoSQLChunked` catch path that previously omitted `errorCode` on failure now
  includes it, matching every other failure path in this codebase.
- `no-explicit-any` Group B (driver internals — see the Breaking (types) section above for the
  exact signatures): `Database`'s connection/client-handling members narrowed from `any` to
  `unknown`, honest about the fact the base class never dereferences these itself — it only passes
  them through to the abstract methods each dialect implements. `mysql.ts`/`pgsql.ts` already cast
  at every access point (`this.connection as Pool`), so needed no changes beyond the signatures.
  `sqlserver.ts` didn't, because `mssql` ships no TypeScript types at all (confirmed: no `types`
  field, no `.d.ts`, no `@types/mssql`) — added a documented `MssqlDriver = any` alias (same
  one-exception-not-many pattern as `DataRow`) and a `declare connection: MssqlDriver` override so
  its existing uncasted `this.connection.*` accesses keep compiling. `mysql.ts` gained real mysql2
  types (`RowDataPacket`, and an intersection type for the `infileStreamFactory` per-query override
  mysql2's own `QueryOptions` type doesn't declare, even though the driver accepts it at runtime).
  `escapeCopyValue`/`sqlServerBulkCoerce` (bulk-load value coercion) now narrow explicitly to
  string/number/boolean/bigint before stringifying instead of risking `[object Object]` — **real
  fixes, not false positives**: an unexpected value reaching these now throws instead of silently
  writing a corrupt row. The throw is caught by `bulkLoadStaging`, same as any other `bulkLoadRows`
  failure, so the practical effect is a fallback to per-row `INSERT` (with a `bulkLoad failed for
  '<table>', falling back to INSERT` warning) rather than a corrupt bulk load, not a new error
  surfacing to the caller. `sqlServerBulkCoerce`'s behavior for every input it already handled is
  unchanged, including a `Date` reaching a non-date-typed column. **Found and fixed along the
  way**: `sqlserver.ts`'s `normalizeError` had two if/else-if branches that did the exact same thing
  regardless of which one matched (dead branching, not a behavior difference) — collapsed to one.
- `no-explicit-any` Group C (bound-parameter arrays and the types that feed them — see the Breaking
  (types) section above for the exact signatures): `QueryWithParams.params` and every local
  `params: any[]` across the 3 insert builders, `insertBuilderShared.ts`, `streamHelpers.ts`, and
  `schemaHistory.ts` narrowed to `unknown[]` — composes cleanly with `sqlize`/`getInsertValues`/
  `flattenInsertParams`'s return types, also narrowed (`any`/`any[]` → `unknown`/`unknown[]`), since
  their output is exactly what ends up in those params arrays. `QueryResult.results` and
  `parseDatabaseMetaData`'s `rows` parameter narrowed to `DataRow[]`, matching `executeQuery`'s rows
  (Group B). **No behavior change** — confirmed via `tsc --noEmit -p tsconfig.eslint.json` (which
  type-checks `tests/` too) in addition to the full suite, both clean. Two call sites in `sqlize`/
  `getInsertValues` that stringify an `unknown` value after excluding one case from it (not a plain
  instanceof/typeof check — see those functions' own comments) still need `no-base-to-string`'s real
  exemption technique (extracting the `String()` call into its own function taking a bare
  `unknown`), same as `database.ts`'s Group A helper; **this is an exemption for a narrowing the
  rule gets right, used only because the existing behavior (stringify whatever's left, including an
  unexpected object, same as before) is being deliberately preserved — not a fix**. Where an
  unexpected object actually corrupting data mattered (`escapeCopyValue`/`sqlServerBulkCoerce`,
  Group B), the real fix was narrowing the type and throwing instead.
- `no-explicit-any` Group D (worker IPC — `worker.ts`/`workerPool.ts`/`workerHelper.ts`, none of
  which are public): one shared pair of types (new file `workers/workerTypes.ts`) used at both ends
  of the `worker_threads` message channel instead of narrowing each end separately —
  `WorkerTaskMessage` (parent → worker) and `WorkerTaskResult` (worker → parent, the outcome of an
  actual task) plus `WorkerResultMessage` (`WorkerTaskResult` or the `__closeConnection__` shutdown
  ack — only the raw `worker.on("message", ...)` handler, which filters the ack out immediately,
  needs the wider type). `WorkerPool`'s `dbConfig` is now `Partial<DatabaseConfig>` (it only reads
  `workerTaskTimeout`/`maxWorkers` itself; full validation happens downstream in the worker
  thread's own `Database.create()`). **Minor additive normalization**: `worker.ts`'s `errorCode`
  now comes from the same `driverErrorCode()` helper as everywhere else instead of a local
  `String(error.code)` — an empty-string code now normalizes to `undefined` (was `""`), and a
  non-string/non-number code is dropped instead of blindly stringified. The `"test"` debug method's
  echoed value changed from template-literal interpolation to `String(params)` — identical output
  for the primitives this test-only method is ever called with. **3 test files needed real
  narrowing, not casts back to `any`** — `tests/worker-pool.test.ts`/`worker-config-clone.test.ts`
  were reading `.result`/`.error` off the IPC result without checking `.success` first, previously
  masked by `any`; fixed with an explicit `if (!result.success) ...`/`if (result.success) ...`
  guard before each access, same discriminated-union check a real consumer would now need to write.
  One fixture (`sshClient: {}`) needed an explicit cast — `stripNonCloneable`'s own `any` parameter
  type had been masking a pre-existing gap (the field was already properly typed `Client`/
  `ClientChannel`, nothing new there). **Found and fixed along the way**: `worker.on("error", ...)`'s
  `err` was implicitly `any` — confirmed in `@types/node` itself (`worker_threads.d.ts` types this
  listener as `(err: any) => void`, not `Error`, even though Node always passes a real `Error`
  here) — annotated explicitly rather than inheriting it.
- `no-explicit-any` misc helpers, batch 1 (inspector params — free for callers, `any` is always
  assignable to `unknown`): `isInput` (`insertBuilderShared.ts`), `predictType`
  (`columnTypes.ts`), `isBooleanDomainValue`/`assertBooleanColumn`/`isNullish` (`metadata.ts`),
  `classifySeparatorFormat` (`numberFormat.ts`), `streamCell` (`streamHelpers.ts`), `isObject`/
  `normalizeNumber`/`isMetadataHeader` (`utilities.ts`) all narrowed their value-inspecting
  parameter to `unknown`. `isMetadataHeader`'s own body needed one cast (`input as Record<string,
  unknown>`) to index into the narrowed-to-`{}` type. Three call sites (`isBooleanDomainValue`,
  `streamCell`, `predictType`) that stringify an `unknown` value after excluding some cases from it
  needed the same `no-base-to-string` exemption technique as Group C (extract the `String()` call
  into its own function taking a bare `unknown`) to preserve existing behavior exactly — none of
  these are real fixes, see Group C's entry above for why. **Found and fixed along the way**:
  `predictType` had a redundant `data !== null` check — `data === null` was already excluded by an
  earlier `return null` at the top of the function, so the second check could never be true
  (confirmed by `tsc`, not just the lint rule) — removed.
- `no-explicit-any` misc helpers, batch 2 (concrete narrowings — see the Breaking (types) section
  above for the exact signatures): `calculateColumnLength`/`updateColumnType` (internal helpers,
  dead internally — no production call sites, reachable only via `internals.ts`/their own module
  export) narrowed `column`/`sqlLookupTable` to real types. `ColumnDefinition.default`/
  `calculatedDefault`/`ddlDefault` narrowed from `any`, and `metaDataInterim.uniqueSet` (internal,
  not re-exported) from `Set<any>` to `Set<unknown>`. `metadata.ts`'s `let normalized: any` (local)
  → `unknown`. `schemaHistory.ts`'s `(val as any)[k]` → `(val as Record<string, unknown>)[k]`.
  `ssh.ts`'s `sshConfig: any` → the real `ssh2.ConnectConfig` type (`ssh2`'s types were already
  imported in this file for `Client`/`ClientChannel`). **Found and fixed along the way**:
  `calculateColumnLength` read `column.length` directly in two `Math.max(column.length, ...)`
  calls with no fallback — since `ColumnDefinition.length` is optional, a fresh column with no
  length set yet made this silently produce and store `NaN`, a pre-existing bug `any` was hiding
  (the sibling `column.decimal` read 3 lines above already had the `?? 0` guard this was missing).
  Added the matching guard; this is the only real behavior change in this batch — everything else
  is a pure type narrowing.
- **Fixed: `AutoSQLStreamHandle.end()`'s docblock contradicted its actual behavior** — it claimed
  "Rejects on failure and must be awaited," but every failure path there is caught and resolves to
  `{success: false, error, errorCode}` instead (same never-rejects contract as
  `Database.runQuery`/`runTransaction`). Docblock corrected; no behavior change. Also:
  `write()`/`end()`'s internal errors (failed create/widen/insert/read of the staging table) now
  attach `.code` from the underlying `QueryResult.errorCode`, matching the structured-error-code
  convention used elsewhere in autosql, so a caller can branch on the failure type instead of
  string-matching the message. Found and reported by a peer session reading this code for an
  unrelated integration.
- Continuing the lint rollout (2.8.0): `restrict-template-expressions`/`restrict-plus-operands`
  dropped from 116 findings to 4 (the 4 remaining overlap the deferred `no-explicit-any` work, so
  both rules stayed at `warn` until that initiative finished — see below, where they're promoted
  to `error`). `src/` now allows `number` in template literals (numbers always stringify
  predictably; `any`/`unknown`/nullish/boolean/RegExp stay disallowed) — a config change, not a
  loosening of the rules that actually catch bugs.
  - **Error-message wording changed** at ~25 call sites: a bare `${error}` interpolation (which
    relied on an object's default `toString()`) is now `error instanceof Error ? error.message :
    String(error)`, matching the convention already used elsewhere in this codebase. For a thrown
    JS `Error`, this means the message text itself is unchanged but loses its `"Error: "`/driver
    class-name prefix (e.g. `"Error: connection refused"` → `"connection refused"`). A handful of
    `${result.error}` sites (where `error?: string` on a failed `QueryResult`) now read `${result.error
    ?? "unknown error"}` instead of printing the literal string `"undefined"` when a driver failure
    didn't set `.error`.
  - `Database`'s abstract `executeQuery` now declares its real return type
    (`Promise<{ rows: any[]; affectedRows: number }>`) instead of `Promise<any>`, matching what the
    3 dialect overrides already implement — no behavior change.
- Continuing the lint rollout: `no-unnecessary-condition` promoted to `error` for `src/` (owner
  asked to continue past this brief's original "its own future initiative" note). All 126 findings
  triaged by hand, not pattern-fixed: most were a genuinely dead check (removed), but a real chunk
  were **false positives** caused by `noUncheckedIndexedAccess` not being set in `tsconfig.json` —
  a `Record<string, X>`/array lookup the type system calls "always defined" even though the
  key/index isn't statically guaranteed (a lazily-initialized grouped-by-table map, a cross-object
  metadata lookup, a regex capture group, `insertInput[i]` indexed by a loop variable over a
  different array's length). Those, plus a handful of genuine public-API-boundary guards (a plain-
  JS caller can violate what the TS type promises — e.g. `Database.create`'s dialect check,
  `validateConfig`, two functions re-exported via `internals.ts`), got a scoped inline exception
  with a one-line reason instead of being deleted, same pattern as `no-misused-spread`. No behavior
  change — ~40 exceptions mark exactly the sites a future `noUncheckedIndexedAccess` initiative
  would turn into real, provable fixes.
- Continuing the lint rollout: `no-non-null-assertion` promoted to `error` for `src/`. Every `!`
  was replaced with a real fix rather than silenced: an assertion helper that throws a clear error
  instead of a bare non-null assertion on a lazily-initialized field, capturing a value once before
  a closure instead of re-reading it from a getter each time, an explicit get-or-create for a Map,
  or a real `!== null`/`!== undefined` check.
  - **Behavior change**: `getInsertStatementQuery`, `getInsertFromStagingQuery`, and
    `getInsertChangedRowsToHistoryQuery` called with a table-name string (instead of an
    `InsertInput`) and no `metaData` now throw a clear `"metaData is required…"` error immediately.
    Previously this reached a raw `TypeError` from `Object.keys(undefined)` further down the same
    call. Omitting `data` is unchanged — still the existing `No data provided for insert into table
    "…"` message, just thrown one function earlier.
- **`no-explicit-any` initiative COMPLETE.** Every one of the original ~214 findings across `src/`
  got real type-design work — concrete types where one already existed (mysql2/pg/ssh2's own
  types, or this repo's own `ColumnDefinition`), `unknown` + narrowing wherever a value is
  genuinely arbitrary, and exactly 6 documented `eslint-disable-next-line` exceptions for shapes
  with no TypeScript types available at all (see `DataRow` in `src/config/types.ts`, `copyFrom` in
  `pgsql.ts`, `MssqlDriver` and the 3 TLS-options locals in `sqlserver.ts`). Several real bugs were
  found and fixed along the way (see the "misc helpers" and worker-IPC entries above for the
  specifics), not just type-checking noise. `@typescript-eslint/no-explicit-any` promoted to
  `error` for `src/`; `restrict-template-expressions` and `restrict-plus-operands` (left at `warn`
  above pending this) promoted to `error` too, now that their last shared findings are gone.
  All public/exported signature changes are listed in the Breaking (types) section at the top of
  this file.

## [2.8.0] - 2026-10-25

- **`PostgresIndexQueryBuilder.getUniqueIndexesQuery`'s `schema` parameter is now actually applied.**
  It was accepted but silently dropped — `pg_class.relname` isn't schema-qualified, so without a
  `pg_namespace` join a unique-index lookup could match a same-named table's index in a *different*
  schema. MySQL's sibling already scopes by `table_schema`; every `PgDatabase` caller already passes
  `this.getConfig().schema`, so this was live whenever a schema is configured, not theoretical. Found
  while standing up a linter (`no-unused-vars`).
- **`npm run lint` now exists** (ESLint, flat config), and `src/` enforces real standards rather
  than a tolerant landing config: `strictTypeChecked` (102 rules) adopted wholesale instead of a
  hand-picked set, with each rule's findings fixed and promoted to `error` one at a time (now
  includes `no-unnecessary-type-assertion`, `return-await`, `no-confusing-void-expression`,
  `require-await`, `prefer-const`/`no-var`, `use-unknown-in-catch-callback-variable`,
  `no-dynamic-delete`, `prefer-reduce-type-parameter`, `no-redundant-type-constituents`,
  `no-wrapper-object-types`, `no-unnecessary-type-parameters`, `no-base-to-string`,
  `no-unsafe-function-type`, `unified-signatures`, and `no-misused-spread` — the last two needed a
  design decision rather than a blind fix; `no-explicit-any`, `no-unnecessary-condition`, and
  `no-non-null-assertion` stay `warn`, each its own future initiative). Module-scope constant
  naming converged to Google's TS style guide's scope-based rule (`error` for `src/`). A config bug
  meant `strictTypeChecked`'s own rule options (e.g. `return-await`'s stricter mode,
  `consistent-type-imports` itself) were silently dropped or never applied; fixed.
  - **Behavior notes from the mechanical fixes:** `renderColumnDefault` now throws a clear error
    for a column default that isn't string/number/bigint/boolean/null/undefined, instead of
    silently stringifying an object to `'[object Object]'` into a raw SQL `DEFAULT` clause.
    `normalizeResultKeys` (exported via `internals.ts`) dropped its unused generic type parameter —
    its return type was always the wider `Record<string, any>` regardless, so no caller narrowing
    is lost.
- **Coverage floor pinned in CI** (`jest.config.js` `coverageThreshold`) so statement/branch/
  function/line coverage can only go up from here, not slide silently.
- Internal: the byte-identical `getAddPrimaryKeyQuery` body and the near-identical trailing
  `CREATE INDEX` loop (all three dialect query builders), the three per-dialect stream-merge cast
  functions, the TLS `rejectUnauthorized`/`sshConfig`-conflict warning, and `acquireSchemaLock`'s
  stale-connection handling (mysql/pgsql) are now each one shared implementation instead of 2-3
  copies. No behaviour change — each was proven unchanged with a characterization test before the
  move.
- Internal: full-codebase comment audit — doc comments trimmed to state what a thing does, inline
  comments trimmed to why (and only when something is non-obvious), restated-the-code comments
  removed. ~460 lines cut/condensed across `src/`. No behaviour change, though it did catch and fix
  a couple of inaccurate/misplaced comments along the way.
- **Documentation restructured.** The README had grown to 1,063 lines, with real duplication
  between its "Configuration" and "Insert Options" sections (the same option documented twice).
  It's now a ~110-line quick start, with everything else moved to `docs/`: `configuration.md`
  (the full `DatabaseConfig` reference, de-duplicated), `api.md` (the `Database` class, preview,
  utilities), `streaming.md` (`openStream`, resuming, cursors, `autoSQLChunked`),
  `schema-history.md` (drift detection, multi-writer locks), `security.md` (SSH/TLS/least-
  privilege), and `local-development.md` (the Docker test setup). Also fixed two gaps found while
  consolidating: the multi-writer safety docs never mentioned SQL Server's advisory-lock mechanism,
  and the TLS section contradicted itself about which dialects it covers.

## [2.7.0] - 2026-10-22

> **Staging tables can survive between runs, and carry their own resume point.** Give `openStream` a
> `sessionKey` and a later run picks up the same staging table instead of starting over, so a load too
> large to finish in one run can make progress without putting partial data in the target table. Pass
> a `cursor` with each `write()` and `stagingState()` tells the next run where to continue, so the
> resume point lives in the same table as the rows it describes rather than somewhere that can expire
> independently of them. Nothing changes unless you pass a `sessionKey`.

### ✨ Features
- **Resumable stream staging: `openStream(table, schema?, primaryKey?, { sessionKey })`.** Staging
  identity used to be per-invocation by construction. `openStream` generated a run id, named the
  staging table from it, and dropped prior staging tables for that target first (default
  `keepOrphanedStagingTables: false`). A retry therefore deleted the pages the failed attempt had
  already landed. Nothing could attach to an existing staging table either:
  `keepOrphanedStagingTables: true` kept the table but left it unreachable, because no later call
  could work out its name.

  So a load too big for one run could never finish. The only other option was writing pages straight
  to the target table, which leaves partial data live when a run fails.

  `sessionKey` names the load session, not one run of it. Derive it from something that outlives an
  attempt, such as a connection or destination id. Derive it from a run or attempt id and every retry
  gets a fresh table, so resuming quietly becomes restarting.
  - The staging table name is a pure function of the key. The key is hashed, so a caller-supplied
    string cannot affect the identifier's shape or length.
  - A later `openStream` with the same key adopts the existing table and keeps appending.
  - **`handle.adopted`** reports whether anything was carried over. Read it if you track your own
    resume point. `false` means there was no table to attach to, so nothing carried over and you need
    to re-send from the start. A stored high-water mark trusted against a non-adopted stream silently
    drops every row before that mark. A table that exists but holds no rows yet reports `true`,
    because its column set was adopted.
  - **A cursor, so the next run knows where to continue.** `write(chunk, { cursor })` records your
    cursor beside the rows, and **`stagingState()`** returns
    `{ stagedRows, cursors, lastCursor, firstStagedAt, lastStagedAt }`. It reads the staging table
    rather than the handle, so it works on a stream whose rows a different process staged, which is
    the case that matters after a lambda dies. Resume from `lastCursor` and **re-send that page**: a
    run that died part way through one cannot know how much landed, so the duplicates are expected
    and autosql collapses them at merge, keeping the last-staged row per key. That is why a cursor
    requires a `primaryKey`: without one there is nothing to deduplicate on, so it is refused rather
    than letting duplicates reach the target. Same at-least-once contract Singer and Fivetran use.

    Three staging-only columns carry this, and none reaches the target: `_autosql_cursor`,
    `_autosql_staged_at` (from the **database** clock, so hosts don't interleave clock skew) and
    `_autosql_seq` (monotonic, and the actual ordering, because cursors are opaque strings and MySQL
    `DATETIME` ties within a second). `_autosql_` is a reserved prefix. `_autosql_staged_at` is for
    staleness, not sequence: if `lastStagedAt` is older than you will resume from, `abort()` instead
    of appending this week's pages onto last month's.
  - **`handle.suspend()`** stops without merging and without dropping, leaving the table for a later
    run. `end()` merges and `abort()` discards, so neither of them covers "I got part of the way
    through, I'll be back". It throws on a stream opened without a `sessionKey`, where the table could
    never be found again.
- **A drifted source widens the staging table.** A column that turns up after the staging table was
  created gets added to it (`ALTER TABLE ... ADD`), which is what autosql does everywhere else.
  Staging is all text, so there is never a type to widen, only columns to add. Added columns are
  nullable, so rows staged by earlier runs read `NULL` for them, which is what they were. `end()`
  infers over the whole staging table, so the new column reaches the target through the normal DDL
  path. `handle.widenedColumns` lists what was added.

  Widening obeys **`safeMode`**, the existing switch for whether autosql runs DDL at all. With
  `safeMode: true` there is no DDL to widen with, so an unknown column is refused rather than dropped,
  because dropping it loses data. A keyless stream keeps the old refusal: its column set came from its
  own first chunk moments earlier, so an unknown key there is a caller inconsistency rather than a
  source that changed between runs.

### 🐛 Bug Fixes
- **A failed `end()` no longer destroys a resumable stream's accumulated rows.** `end()` dropped the
  staging table in a `finally` with no condition on it. For a stream spanning runs, a merge failure
  that a retry would have cleared (lock timeout, connection blip) threw away everything earlier runs
  had staged. A resumable stream whose rows did not reach the target now keeps its table and warns.
  Retry `end()`, or call `abort()` to discard on purpose. Per-run streams are unchanged, since their
  table is no use after the call.

  One caveat on that retry: `end()` is only safe to repeat under `insertType: 'UPDATE'` with a primary
  key, where the merge upserts. Under `'INSERT'`, or with no key, a retry re-sends the rows the
  per-row fallback had already landed and duplicates them. Without a key, reconcile instead of
  retrying blind.
- **`sshConfig` on SQL Server is now refused instead of silently not tunnelling.** The base
  `establishConnection` opens the tunnel for every dialect, but only the mysql and pgsql drivers hand
  the resulting stream to their driver. On SQL Server the tunnel was opened on the bastion and then
  bypassed: the mssql pool connected **directly** while the caller believed the traffic was tunnelled.
  If the server happened to be reachable directly, that meant an unencrypted connection nobody asked
  for; if it was not, the failure pointed at the database rather than at the ignored tunnel. Setting
  `sshConfig` or `sshStream` with `sqlDialect: "sqlserver"` now throws from `validateConfig`, before a
  tunnel is opened, and the message says to use a VPN, peering, or `ssl` instead. MySQL and Postgres
  are unaffected.
- **A re-sent page no longer corrupts the inferred key.** Dedup had to happen before inference, not
  only at merge. A resumed run re-sends the page it died on, so a key legitimately appears twice in
  staging, and inference reading that decided the key was not unique and WIDENED it: re-sending rows
  keyed on `id` produced a composite `(id, name)` primary key on the target. Staging rows are now
  collapsed to the last-staged row per key before anything infers a schema from them.
- **Orphan cleanup no longer drops a table a resume is about to adopt.** The sweep matches on target
  table and prefix, so it caught session-keyed tables as well, and not only the opening session's. It
  would also have dropped a different session key's in-progress load into the same target.

### ⚠ Known gaps
- **Staging lifetime is not bounded yet.** A table that survives between runs also survives a
  connection being deleted or a sync being abandoned, which is storage in the target warehouse that
  nobody asked for. The plan is a session registry table (`session_key`, `staging_table`, `target`,
  `created_at`, `last_write_at`). A TTL based on table age will not work evenly, because Postgres does
  not expose a table creation time. Until the registry lands, call `abort()` when you retire a session.
- **autosql does not serialise writers.** One writer per session key is the caller's job. Two streams
  sharing a key both append, and the rows duplicate at merge.
- autosql owns no part of the resume point. It knows nothing about pagination, cursors, or job runs.
  Its contribution is that the staging table is still there and you may keep appending to it.

### 🧹 Internal
- **Comments across `src` condensed to the reasoning**, 1,979 lines down to 1,641 across 26 files. A
  comment now carries what you cannot recover from reading the code; the mechanics live in this file
  and the README. Out went stale refactor narration, restatement of the next line, decorative banner
  dividers, and one comment that was simply wrong (it still said `openStream` was guarded on SQL
  Server, which stopped being true in 2.5.0). The dialect traps all stay, because that is the
  expensive knowledge: `tinyint(1)` having to be read from `COLUMN_TYPE`, `bigint` auto-increment
  needing BIGSERIAL rather than SERIAL, SQL Server error 5074 on retyping an indexed column, and the
  rest. No behaviour change, and none is possible: compiling before and after with `--removeComments`
  leaves all 110 emitted `.js` and `.d.ts` files byte-identical.

## [2.6.0] - 2026-10-03

> **Opt out of inferred `UNIQUE` constraints, and `createSchema` reports failures.** Two new options,
> `inferUnique` and `inferAdditionalUniques`, stop autosql adding `UNIQUE` constraints from one batch's
> data, which on a composite-key table let MySQL upserts overwrite other rows. Both default to `true`, so
> nothing changes unless you set them. `createSchema` now throws with the driver code when the CREATE is
> refused instead of reporting success.

### 🐛 Bug Fixes
- **`createSchema` now reports a failed CREATE.** It ignored the query result, and `runQuery` returns
  `success: false` on a SQL error instead of throwing, so a refused `CREATE SCHEMA` still reported success.
  A login without `CREATE ON DATABASE` "created" the schema, and the load then failed with
  `schema "…" does not exist`, which points away from the missing grant. It now throws with the schema
  name, the driver message and the driver code on `error.code` (Postgres `42501`, MySQL
  `ER_DBACCESS_DENIED_ERROR`). An existing schema still succeeds (`IF NOT EXISTS`).
- **`createSchema` returns `{ [schemaName]: true }`**, matching `checkSchemaExists`. The old
  `success: true` key is still returned for existing callers but is deprecated; read `[schemaName]` or
  rely on the throw.

### ✨ Features
- **Opt out of inferred `UNIQUE` constraints.** A column that is 100% distinct within a batch gets a
  `UNIQUE` constraint at CREATE TABLE, even when the caller passed a `primaryKey`. Within one batch an `id`
  is always distinct, so a table keyed `PRIMARY KEY (conn, id)` also got `UNIQUE(id)`, and usually
  `UNIQUE(name)` and `UNIQUE(conn)` too. On MySQL, `ON DUPLICATE KEY UPDATE` fires on any unique index, so
  connection B's `id = r1` overwrote connection A's row; Postgres failed the load with a unique violation.
  Two new options, both defaulting to `true` (today's behaviour, no change unless you set them):
  - **`inferAdditionalUniques: false`** infers uniques only for a **new table with no explicit primary
    key** (call argument or `config.primaryKey`). An existing table gains no inferred unique on CREATE or
    ALTER; uniques already on it are kept, and `dropUniqueConstraints` works as before. Recommended
    whenever you pass a composite key.
  - **`inferUnique: false`** never infers a `UNIQUE` constraint. Wins over `inferAdditionalUniques`.

  Primary-key, index and pseudounique prediction are unchanged either way; only the `UNIQUE` constraint
  is dropped. `preview()` reports the same DDL a real load would run. Standalone `getMetaData` applies
  `inferUnique` and the primary-key rule (it can't see the live table); loads also apply the
  existing-table rule. The lower-level `getDataHeaders` profiler still reports raw in-batch uniqueness.

## [2.5.2] - 2026-10-01

> **Wider driver support, tested at both ends.** `mssql` 12 is now supported alongside 11, and the `pg`
> floor drops to 8.0.3. CI now runs the full live suite twice: once on the latest drivers and once on the
> lowest version each peer range allows. No API or behavior changes.

### ✨ Features
- **`mssql` peer range widened to `^11.0.1 || ^12.0.0`.** mssql 12's only breaking change (config objects
  are no longer cloned) doesn't affect autosql, which builds a fresh config per pool. mssql 9 and 10 stay
  unsupported: they pull in `@azure/identity` below 4.2.1, which carries an elevation-of-privilege advisory.
- **`pg` peer floor lowered from `^8.16.3` to `^8.0.3`.** pg 8.0.0 to 8.0.2 exit silently on connect under
  current Node, so 8.0.3 is the real minimum. pg 7 stays unsupported because it doesn't verify TLS
  certificates by default.

### 🔧 Maintenance
- New CI workflow with a `latest` and a `floor` driver leg against live MySQL, Postgres and SQL Server. The
  floor versions are read from `peerDependencies`, so the tested floor can't drift from the claimed one.
- Dev toolchain: TypeScript 6, jest 30.5, ts-jest 29.4.12, `@types/*` refreshed. Emitted declarations still
  typecheck under TypeScript 5.9.
- `.npmrc` sets `min-release-age=14`, so installs only take versions published at least 14 days ago.
  `.nvmrc` pins Node 24.21.0.
- `brace-expansion` dev override bumped to `^5.0.12` (DoS advisories, test toolchain only).
- `schema-lock-concurrency-cap` moved out of the unit run, since it needs a live database.

## [2.5.1] - 2026-09-14

> **Security maintenance.** Patches two high-severity advisories in dependencies. No API or behavior changes.

### 🔒 Security
- **`mysql2` — bumped floor to a patched release.** The `mysql2` peer dependency floor is raised to
  `^3.23.1` (dev/CI installs `^3.24.4`) to clear two advisories:
  [GHSA-3f6p-5ww8-9rcr](https://github.com/advisories/GHSA-3f6p-5ww8-9rcr) (high — auth-plugin downgrade to
  `mysql_clear_password` can leak plaintext credentials, patched 3.22.0) and
  [GHSA-rgwj-5xj2-c3m3](https://github.com/advisories/GHSA-rgwj-5xj2-c3m3) (moderate — unbounded zlib inflate
  in the compressed-protocol handler allows a decompression-bomb DoS, patched 3.23.1). `mysql2` is an
  optional peer dependency; consumers using it should ensure they are on `>= 3.23.1`.
- **`js-yaml` — dev-only, override bumped to `^4.3.2`.** Clears
  [GHSA-2883-xcg3-v3hh](https://github.com/advisories/GHSA-2883-xcg3-v3hh) (high — `maxTotalMergeKeys` does
  not limit CPU use for empty merge sources). Transitive test-toolchain dependency only; not shipped in the
  published package.

## [2.5.0] - 2026-08-19

> **SQL Server reaches full feature parity, plus a run-audit table and tz-aware fidelity.** SQL Server now
> supports IDENTITY introspection, `schemaHistory`, `rejectedRowsTable`, streaming (`openStream`),
> bulk-copy (`bulkLoad`), row-level history + split tables, the atomic history+degradation combo,
> `ALTER COLUMN` on indexed columns, and advisory locks (`useSchemaLock` via `sp_getapplock`) — matching
> MySQL/Postgres. New opt-in **`runAudit`** persists one row per load to a managed table.
> Timezone-aware (`datetimetz`) values now keep their offset where the target type stores one. All additive
> and backward-compatible.

### 🐛 Bug Fixes
- **SQL Server `useSchemaLock` now works.** `acquireSchemaLock` invoked `sp_getapplock` with a phantom
  wrapper proc and an output param the proc doesn't accept, so every acquire threw
  `@ret is not a parameter for procedure sp_getapplock` — `useSchemaLock: true` was effectively broken on
  SQL Server (latent, since it defaults to `false`). It now calls `sp_getapplock` directly and reads its
  status via the RETURN value, so per-table advisory locks work on all three dialects.
- **Timezone-aware columns keep their offset.** A value with an explicit offset (`2024-01-15T10:00:00+05:00`,
  inferred as `datetimetz`) was normalised to a UTC instant before storage, discarding the offset. It's now
  preserved on the dialects whose type stores one — SQL Server `datetimeoffset` (the offset survives) and
  Postgres `timestamptz` (the correct instant is stored). MySQL `timestamp` can't hold an offset, so it
  still UTC-normalises (unchanged). Plain `datetime`/`timestamp` columns are unaffected.

### ✨ New
- **`runAudit` — persisted run-audit table (spec-3 / F1).** Opt-in (`runAudit: true`): the engine writes one
  row per top-level load (`autoSQL` / `autoSQLChunked` / stream `end()`) to a managed table (`autosql_runs`,
  configurable via `runAuditTable` / `runAuditSchema`) — timestamp, target, success/error, row counts,
  affected rows, duration, rows/sec, per-phase timings, and staged/bulk flags — so a caller gets run history
  without wiring a `logger.stats` sink or writing SQL. Works on MySQL / Postgres / SQL Server. Best-effort:
  a failed audit write warns and never fails the load. One row per top-level call (not per chunk / per worker).

### ✨ New — SQL Server feature parity (spec-2 slices 1–4)
- **IDENTITY introspection.** SQL Server table introspection now reports `IDENTITY` columns as
  auto-increment (via `COLUMNPROPERTY(... 'IsIdentity')`), matching MySQL `AUTO_INCREMENT` / Postgres
  `nextval`. Fixes two latent issues on re-load: a re-introspected identity column no longer shows
  spurious drift, and `surrogateKey` stays sticky to its existing identity surrogate (detected by the
  auto-increment flag) instead of thrashing the primary key on run 2.
- **`schemaHistory` on SQL Server.** The schema-history bootstrap + record/detect queries now emit T-SQL
  (`BIGINT IDENTITY`, `NVARCHAR(MAX)`, `DATETIME2`, `TOP`, `OUTPUT INSERTED.id`) instead of Postgres-only
  DDL; `schemaHistory: true` is now supported on SQL Server (drift detection included). The former
  fail-loud guard is removed.
- **`rejectedRowsTable` (dead-letter) on SQL Server.** The rejected-rows table + insert builders now emit
  T-SQL; opt-in per-row degradation diverts bad rows to the dead-letter table on SQL Server (direct and
  staging paths). The former fail-loud guard is removed.
- **Row-level history (`addHistory`) and split tables (`autoSplit`) verified on SQL Server** — already
  implemented, now covered by live tests.
- **Streaming (`openStream`) on SQL Server (spec-4 slice B).** The stream builders now emit T-SQL —
  `NVARCHAR(MAX)` staging (`IF OBJECT_ID` guard), `@pN` chunk inserts, and a `MERGE … WITH (HOLDLOCK)`
  end-of-stream merge with `CAST(NULLIF(…))` text→typed casts. `write()` splits each chunk to stay under
  SQL Server's 2,100-parameter request cap. Orphaned-staging cleanup and `abort()` work on SQL Server too.
  The former fail-loud guard is removed.
- **Bulk-copy (`bulkLoad`) on SQL Server (spec-4 slice C).** `bulkLoadRows` now uses the `mssql`
  `request.bulk` TDS bulk-copy API — it derives a typed `sql.Table` from the column metadata and bulk-loads
  the staging table, instead of always falling back to parameterised INSERT. Any failure still falls back
  to INSERT, so correctness is unconditional; `bulkLoad` is now genuinely faster on SQL Server for large loads.

### 🐛 Bug Fixes
- **SQL Server `surrogateKey` re-ingest now appends (spec-4 §3.7).** A surrogate-key load re-ingested on
  SQL Server was updating in place (row count stayed flat) instead of appending like MySQL/Postgres. The
  insert-from-staging `MERGE` matched on the surrogate primary key, which is excluded from the insert and
  regenerated in the staging clone, so it self-matched. It now merges only on primary keys that are
  actually written; a surrogate (DB-generated) key falls through to a plain `INSERT`, so the real table
  assigns fresh keys and rows append — matching the other dialects.
- **Atomic `rejectedRowsTable` + `addHistory` on SQL Server (spec-4 §3.8).** The zero-window atomic path
  (each PK's before-image capture + merge in one transaction, diverting unrecoverable rows) now works on
  SQL Server too — the SQL Server insert builders gained the per-PK `pkFilter` form (`@pN`, `MERGE` scoped
  to one key). The combo is no longer rejected at construction on any dialect.
- **SQL Server `ALTER COLUMN` on an indexed column (spec-4 §3.6).** A column *type* change (e.g. INT→BIGINT)
  on a column backed by an index or unique constraint used to fail on SQL Server (err 5074). The alter now
  wraps a type-change in one batch — drop the single-column indexes/unique constraints on the column, alter,
  then recreate them. Length/nullability changes are unaffected (they don't hit 5074); composite indexes are
  left as-is (a documented edge).

## [2.4.0] - 2026-08-16

### ✨ New
- **`db.preview(table, data, …)` — dry run.** Computes exactly what an `autoSQL(table, data, …)` call
  **would** do — the inferred schema, the create/alter/noop decision, the exact `CREATE`/`ALTER` DDL,
  and any changes that would be **blocked** without an opt-in (dropping a column, changing the primary
  key, dropping a unique constraint) — **without writing anything**. It reads the current schema to
  compute the diff; nothing is created, altered, or inserted (verified by live integrity tests: a new
  table still doesn't exist and an existing table is byte-identical after a preview). Mirrors the
  `autoSQL` signature and runs the same pipeline (surrogate keys, timestamps, number-format detection,
  splits), so the plan matches a real load. Returns an `AutoSQLPreview` (a per-table `tables` array,
  the effective `numberFormat`, and `rowCount`); `AutoSQLPreview` / `TablePreview` are exported.
  Distinct from `safeMode` (which runs a load but skips DDL) — `preview` runs no load and executes no
  DDL.

## [2.3.1] - 2026-08-16

### 📝 Documentation
- **README brought current with 2.1–2.3.** Corrected the number-separator docs (they described the
  pre-2.3.0 "single separator = decimal" behaviour, which automatic detection now supersedes); added a
  **Number formats** section covering `numberFormat` / `numberFormatMinEvidence`, zero-config
  consensus, and the A24c ambiguity warning; documented `logger.stats` + `QueryResult.stats`
  (`QueryStats` run metrics), SSH **`hostFingerprint`** host-key verification, automatic leading-zero
  identifier preservation, and the `existingSchema` option / DDL-preview (`runQuery: false`).

### 🐛 Bug Fixes
- **`autoSQLChunked` forwards early termination to the source `chunks` iterator.** The first-chunk peek
  (added in 2.3.0) took over manual iteration, so when a load errored mid-stream the for-await's
  automatic `.return()` reached the internal wrapper, not the source — a DB-cursor/stream-backed
  `chunks` would not run its cleanup. It now forwards `.return()` to the source in a `finally`.

## [2.3.0] - 2026-08-16

> **Locale-aware number ingestion.** Zero-config detection of the dataset's number format, an explicit
> `numberFormat` preset, and a warning for the genuinely-ambiguous `"1,234"` shape — plus a fix so the
> per-row degradation fallback (and therefore `openStream`) normalizes values like the bulk path. All
> backward-compatible. Note: number-format **consensus is automatic** — a dataset that pairs an
> ambiguous `"1,234"` with a decisive `"1,234,567"` now reads the ambiguous value as `1234` (previously
> `1.234`); pass `numberFormat`/separators to override, or rely on the once-per-run detection log.

### ✨ New
- **`DatabaseConfig.numberFormat` — regional number-format preset (`"US"` / `"EU"` / `"IN"`).** Sugar
  over `thousandsSeparator`/`decimalSeparator`: it resolves to those fields in `validateConfig`, so a
  known source locale disambiguates lone-separator values through the **same** path that type inference
  and value storage already use (no new plumbing). `"US"`/`"IN"` = thousands `,`, decimal `.` (Indian
  lakh/crore grouping is accepted automatically — it shares US separators); `"EU"` = thousands `.`,
  decimal `,`. Explicit `thousandsSeparator`/`decimalSeparator` still take precedence. Omit it to use
  the auto-detection heuristic.
- **Automatic dataset-level number-format detection (zero-config).** When neither explicit separators
  nor `numberFormat` are given, autosql now infers the format from **structural evidence in the data
  itself** — a value that can only be one layout (e.g. `"1,234,567"` → comma is thousands, or `"12,5"`
  → comma is decimal) votes, and the ambiguous `"1,234"` shape abstains. Evidence is pooled across
  **all columns** (one format per dataset, since a single source doesn't mix US and EU), so a decisive
  column resolves an ambiguous sibling: `amt: "1,234"` next to `total: "1,234,567"` stores `1234`, no
  config. It's **self-contained** (reads only the batch — no extra DB queries), resolved once per load
  and **locked** (across chunks only column lengths grow, never the format), logs the detected format
  via `logger.log`, and falls back to assume-decimal + the A24c warning when evidence is absent or
  genuinely contradictory. `numberFormatMinEvidence` (default 1) raises the vote floor. Applies to
  `autoSQL`, `autoSQLChunked` **and `openStream`** — separators now flow through every load path,
  including the per-row degradation fallback (see the Bug Fixes entry below).

### 🛡️ Robustness
- **Ambiguous single-separator numbers now warn once per column (A24c).** A lone `,` or `.` followed by
  exactly three digits (e.g. `"1,234"`) is genuinely ambiguous between thousands-grouping (`1234`) and a
  decimal (`1.234`) — and only three trailing digits are ambiguous, since a trailing thousands group is
  always three digits in both Western and Indian formats. autosql still assumes decimal, but now logs a
  one-per-run warning (via `logger.warn`) naming the affected **numeric** column(s), so you can set
  `numberFormat` / separators when the guess is wrong. Suppressed when separators are supplied; silent
  for text columns that merely contain such a value.

### 🐛 Bug Fixes
- **The per-row degradation fallback now normalizes values like the bulk path (`sqlize`).**
  `perRowInsertWithRetry` built its INSERT from raw row objects (no `sqlize`), while the bulk direct
  path normalizes them — so when a load *degraded to per-row*, values were stored differently (or
  rejected): a locale number like `"1,234"`/`"1.234"`, a decimal needing half-up rounding, a
  timezone-normalized datetime, a canonicalized boolean. It now pre-sqlizes each row exactly as the
  bulk path does, so degradation stores identical values. This also makes **`openStream` honour
  `numberFormat` and consensus** — a stream's bulk merge is a DB `CAST` that rejects grouped numbers
  and always degrades to per-row, which previously bound them raw.

## [2.2.0] - 2026-08-16

> **Audit-remediation release.** Two independent code audits of 2.1.0 (Opus + Fable) produced 25
> prioritised findings; this release fixes all of them (or defers a few with documented rationale),
> plus a requested `sourceTimeZone` override for going global. The headline is **silent
> data-corruption fixes** (timezone shifting, decimal truncation, history over-capture, introspected
> defaults bound as values) and **fail-loud hardening** (no more silently-dropped rejected rows,
> false-positive drift, or worker crashes). Also: SSH host-key verification, an opt-in unique-drop
> gate, cross-dialect upsert/DDL consistency, and internal test/refactor guardrails (a non-UTC test
> zone, a DB preflight health check, a cross-dialect conformance matrix, and unified insert builders).
> Backwards-compatible with 2.1.0 except for the documented behaviour changes below — each is a
> correctness fix or a new default-safe gate; the pre-existing corrupt/silent behaviour is the only
> thing that changes.

### ✨ New
- **`DatabaseConfig.sourceTimeZone` — opt-in timezone override for zoneless datetimes.** Set an IANA
  zone (e.g. `"America/New_York"`, `"Australia/Sydney"`, `"UTC"`) and a datetime **without** an offset
  (e.g. `"2024-01-15 12:00:00"`) is interpreted as local time in that zone and stored as the
  corresponding **UTC instant** (DST-correct, both hemispheres). Inputs that already carry a zone
  (`…Z` / `+05:00`) are unaffected (already absolute), and `date`/`time` columns are never shifted.
  Omit it (the default) to store zoneless values exactly as given. No new dependency (uses `Intl`);
  an invalid zone is rejected up front by `validateConfig`. Note: this normalises the stored *instant*
  for plain `datetime`/`timestamp`; full `timestamptz` offset round-tripping remains a separate item.

### ⚠️ Behavior change
- **Timezone-naive datetimes are no longer shifted by the host's UTC offset (A1).** `sqlize` parsed a
  zoneless datetime string through `new Date()`, which reads it in the **Node process's local zone**,
  then re-emitted UTC — so the same input was stored differently depending on where the process ran
  (invisible on a UTC host/CI). Zoneless values are now normalised **textually** (wall-clock preserved,
  no `Date` involved); only zone-qualified inputs are converted to UTC (they carry an absolute
  instant); `date`/`time` columns keep the wall-clock regardless of any zone. Result is host-timezone
  independent. Offset-bearing (`+02:00`) and fractional-second inputs, previously mangled by the
  cleaning step, now normalise correctly.
- **Decimal values now round half-up instead of truncating downward (A4).** With a `decimalMaxLength`
  cap, a value with more fractional digits than the cap was **always truncated** (`2.675` → `2.67`) —
  a systematic downward bias (notably on currency) — because the rounding step operated on
  already-truncated digits. Rounding is now exact half-up (away from zero, matching MySQL/Postgres),
  computed with string/digit arithmetic so it is correct at any magnitude. (This supersedes the
  `precision > 15` truncation fallback from 2.0.0's D-G, which existed only to avoid float error.)
- **Unique constraints are no longer auto-dropped without opt-in (A10).** When incoming data collided
  with a `UNIQUE` constraint (staged data hitting an existing unique, or a batch with duplicates in a
  previously-unique column), autosql **silently and permanently dropped the constraint** — including a
  user-defined one — to force the load through. This is now gated behind **`dropUniqueConstraints`
  (default `false`)**, mirroring `deleteColumns`/`updatePrimaryKey`: by default the constraint is kept
  and a warning is logged naming it (the load then fails loud on Postgres, or upserts on the secondary
  unique on MySQL); set `dropUniqueConstraints: true` to restore the auto-drop (still warned).

### 🐛 Bug Fixes
- **Row-level history no longer records unchanged rows on incremental loads (A2).** The before-image
  capture `LEFT JOIN`ed the full target table against the staged batch, so on an incremental load
  every row **not** in the batch was written to the history table on every run (history growth
  proportional to table size, not batch size). It now `INNER JOIN`s, capturing a before-image only for
  the rows the merge actually changes. Fixed on MySQL, Postgres, and SQL Server.
- **Introspected column defaults are no longer stored as literal values (A3).** When loading into a
  pre-existing table (Postgres/SQL Server) whose column has a DDL `DEFAULT`, a row with a NULL/omitted
  value for that column could store the introspected **default expression string** (e.g.
  `'active'::character varying`, `CURRENT_TIMESTAMP`) as the value. Introspected defaults are now kept
  separate from the value-substitution path; a missing value becomes `NULL` (or the DB's own default),
  never the expression. (MySQL was unaffected — it does not introspect the default.)
- **Failed graceful-degradation diverts now fail loud instead of silently dropping rows (A5).** When a
  row failed the load and was diverted to `rejectedRowsTable`, the divert writes were unchecked — so a
  broken/incompatible rejects table (missing privilege, wrong shape) swallowed the rows while the load
  still reported `success: true`. Both divert paths now check the result and **throw** if the divert
  itself fails, so no row is ever lost silently. `rejectedRowsTable` is also now rejected up front on
  SQL Server (its builder emits Postgres-only DDL — previously a guaranteed silent loss; parity deferred).
- **Schema-drift detection no longer false-positives on every run (A6).** With `schemaHistory`, the
  recorded baseline checksum was taken over the *inferred* schema while the drift check compared the
  *introspected* schema — different shapes for the same table — so under `strictDriftDetection` it threw
  and **blocked every load after the first** (and warned falsely otherwise). The baseline is now recorded
  from a post-migration re-introspection, so both sides are introspection-derived and match for an
  unchanged table; genuine out-of-band changes are still detected.
- **The schema-history subsystem no longer fails silently (A19).** A failed history-table bootstrap now
  throws (opt-in feature that can't work fails loud); an unrecordable migration-start now warns;
  `detectSchemaDrift` distinguishes "no baseline / first run" from "couldn't read the live table" (the
  latter now warns instead of silently reporting no drift); a dead table-existence check is fixed; and
  `schemaHistory` is rejected up front on SQL Server (Postgres-only bootstrap; parity deferred).
- **Ambiguous single-row insert failures are no longer retried into duplicates (A15).** On the per-row
  degradation path, `runQuery`'s internal retry could re-execute a non-idempotent `INSERT` whose failure
  was ambiguous (connection dropped after the server applied it), duplicating the row. That path (which
  already owns an outer retry loop) now runs each insert once. `runQuery` gained an optional per-call
  attempts override; the default retry behavior is unchanged.
- **Postgres primary-key changes are now atomic (A9).** The adapter injected literal `COMMIT;`/`BEGIN;`
  around a PK change, splitting the migration into three transactions — a failure partway through could
  leave the table with no primary key while the call reported failure. The drop/alter/add now run in one
  transaction (Postgres DDL is transactional).
- **Postgres type-conversion `ALTER … USING` casts now name real Postgres types (A12).** Conversions like
  `→ double` / `→ tinyint` / `→ datetime` emitted `::double` / `::tinyint` / `::datetime` (local inference
  tokens that don't exist in Postgres), so the ALTER failed at execution while MySQL/SQL Server succeeded.
  The cast target is now translated to the server type.
- **Cross-dialect upsert consistency (A11).** With no updatable columns, a duplicate key now skips on all
  three dialects (MySQL previously errored on a bare INSERT; it now emits a no-op self-update). The SQL
  Server `MERGE` now takes `WITH (HOLDLOCK)` to prevent a concurrent-upsert double-insert race.
- **`schemaHistory` table references are now escaped consistently (A13).** The history module built its
  table references by splitting on `.` instead of routing through `escapeIdentifier`, which corrupted any
  schema/table name containing a dot and bypassed the identifier guards; it now escapes schema and table
  the same way the rest of the engine does.
- **Sparse columns are inferred as nullable, not spuriously NOT-NULL/unique (A17).** A column that first
  appeared partway through the data had its earlier absences uncounted, so it looked NOT-NULL and unique
  — a spurious primary-key candidate the same batch then failed to insert. Rows before a column's first
  value now count as nulls, so it infers nullable.
- **Streaming (`openStream`) no longer silently drops columns or mangles objects (A18).** A key that first
  appeared in a later row/chunk was silently dropped (its column didn't exist in the staging table); the
  first chunk's columns are now the union of its rows, and a genuinely new later column fails loud instead
  of vanishing. Object/array values are JSON-serialised (were becoming `"[object Object]"`), matching the
  `autoSQL` batch path.

### 🛡️ Robustness
- **`runTransaction` never rejects, even on connection-pool failure (A16).** The pool acquire was
  awaited outside the retry guard, so pool exhaustion / an acquire timeout could escape as an unhandled
  rejection and crash a caller relying on the "always resolves to a result" contract. It now returns
  `{ success: false }` like every other failure.
- **The worker path no longer crashes with a configured `logger`, and cleans up its connections (A8/A14).**
  With `useWorkers` (the default), passing a `logger` (or using an SSH tunnel) threw `DataCloneError`
  when the config was cloned to the worker, crashing the load; the non-cloneable fields are now stripped
  before spawning. `maxWorkers` is now honoured, the pool is capped at the number of tasks, and a
  single-table load skips workers entirely (no thread/connection-pool overhead). Workers are now shut
  down gracefully — each closes its database connections before the thread is terminated — instead of
  being killed abruptly and leaking server-side connections on every worker-backed load.
- **Assorted low-severity hardening.** `openStream` fails fast on SQL Server (A20) instead of emitting
  Postgres-shaped SQL that failed mid-stream; SQL Server unrecoverable connect errors (login failed /
  cannot open database) are classified and no longer retried (A21); the single-statement guard
  (`isValidSingleQuery`) is now a proper tokenizer (A23) that no longer mis-parses comments straddling
  string literals, doubled quotes, or dollar-quoting; a connection whose `ROLLBACK` failed is discarded
  rather than returned to the pool (A24); composite-key uniqueness checks are unambiguous (A24); and
  `estimateRowSize` counts varchar bytes per dialect (A25) so table auto-splitting doesn't under-trigger
  on multibyte columns.

### 🔒 Security
- **SSH tunnels now verify the host key (A7).** The `ssh2` tunnel performed **no** host-key
  verification — it accepted whatever key the server presented, so the tunnel that protects the DB
  credentials in transit was silently MITM-able. New `SSHKeys.hostFingerprint` (OpenSSH `SHA256:…`
  form, from `ssh-keyscan <host> | ssh-keygen -lf -`) pins the bastion's key and refuses a mismatch;
  when it's omitted the tunnel still connects but logs a loud warning that its identity is unverified
  (parity with the TLS `rejectUnauthorized: false` warning). Also: `setSSH` no longer mutates the
  caller's `sshKeys` object, and SSH debug output routes through the configured logger, not `console`.

### 🔧 Maintenance
- **Tests run in a non-UTC timezone by default** (`TZ=Australia/Sydney`, overridable) so
  timezone-sensitive bugs like A1 can't hide behind a UTC-only CI host; the date tests assert a
  non-UTC offset so a misconfigured harness fails loud rather than passing vacuously.
- **DB preflight health check for the live suite.** If a test database is unreachable, the full run
  now fails fast with one clear, actionable message (`npm run db:up`) instead of dozens of tests
  failing with a cryptic, empty-message `ECONNREFUSED`. Docker Compose gained per-service healthchecks
  and `db:up` waits for healthy; the unit run excludes all `*-live` tests by convention so it stays
  database-free.

## [2.1.0] - 2026-08-15

> Adds encrypted-connection support (`ssl`, all three dialects) and BYOD/least-privilege hardening:
> structured `errorCode`, up-front identifier-length validation, and documented non-destructive
> operating guarantees. Backwards-compatible with 2.0.0 (the identifier check only affects names that
> previously failed mid-load or were silently truncated by Postgres).

### ✨ New
- **TLS/`ssl` passthrough for the connection (`DatabaseConfig.ssl`).** Previously only an SSH tunnel (`sshConfig`) could encrypt the connection; there was no way to connect over direct TLS (e.g. a managed Postgres / RDS that requires SSL, or a customer MySQL host). `ssl` accepts `true` (enable TLS with default verification) or an object (`ca`, `cert`, `key`, `rejectUnauthorized`, `servername`). **Works on all three dialects:** MySQL (`mysql2`) and Postgres (`pg`) receive it as the driver `ssl` object (mysql2 rejects `ssl: true`, so it's normalised to `{}`); **SQL Server maps it automatically** onto the `mssql` driver's `encrypt` / `trustServerCertificate` / `cryptoCredentialsDetails` (custom CA, mutual TLS, SNI) options — so the same `{ ca, rejectUnauthorized }` config works everywhere. `rejectUnauthorized: false` logs a warning that verification is off. Omitted **or `false`** → byte-for-byte the previous plaintext behaviour. Verified live against all three databases (a real encrypted session + rejection of an untrusted self-signed cert).
- **SQL Server now honors `DatabaseConfig.ssl`** — it is mapped automatically onto the `mssql` driver's TLS options (`encrypt` / `trustServerCertificate` / `cryptoCredentialsDetails`), so the same `{ ca, rejectUnauthorized }` config works on SQL Server as on MySQL/Postgres (see the `ssl` entry above).
- **`QueryResult.errorCode`** now carries the driver's structured error code on a failed query — mysql2's `code` (e.g. `ER_TABLEACCESS_DENIED_ERROR`), Postgres's SQLSTATE (e.g. `42501`), or SQL Server's error number — so a caller can branch on the exact failure (e.g. surface which `GRANT` is missing) without string-matching the message. It is populated on direct `runQuery`/`runTransaction` results **and** threaded through to a failing `autoSQL()`/`autoSQLChunked()` top-level result (worker and direct execution paths alike). The human-readable `error` message is unchanged.

### ⚠️ Behavior change
- **Over-long SQL identifiers now fail loudly instead of being emitted or silently truncated.** A table/column name (source-derived, or an autosql-derived staging/history name built from it) that exceeds the dialect's identifier limit now throws a clear error at generation time. Previously MySQL/SQL Server let the database reject it mid-load, and **Postgres silently truncated** it, which could collide two distinct names on the same table. The limit is measured the way each dialect counts it — Postgres by UTF-8 **bytes** (63), MySQL by Unicode **code points** (64), SQL Server by UTF-16 code units (128) — so a legal international/astral-character name is not false-rejected. Generated constraint/index names are byte-safe, so they never produce a name the check then rejects. Well-formed identifiers within the limit are unaffected.

### 🔧 Maintenance
- **Documented the least-privilege / BYOD operating guarantees** (verified, no behaviour change): autosql only ever issues DDL/DML inside `config.schema`; it never emits `DROP DATABASE`/`DROP SCHEMA` and never drops the target table (with `deleteColumns:false` + `updatePrimaryKey:false`, the only drops are its own `temp_staging__*` tables); `autoSQL()` does not implicitly create the schema (it assumes it exists, so a least-privilege user without `CREATE SCHEMA` works); the default load path is parameterised `INSERT` (no `LOAD DATA LOCAL INFILE`/`FILE` privilege unless `bulkLoad` is opt-in); and `closeConnection()` fully drains the pool.

## [2.0.0] - 2026-08-01

> **Major bump:** this release contains breaking changes — `startTransaction`/`commit`/`rollback` now
> require a pinned-connection argument (previously silent no-ops), decimals preserve full precision by
> default instead of rounding to 6, and a bare `0`/`1` now infers as an integer instead of a boolean.
> See the ⚠️ Behavior change entries below. Also adds the SQL Server / Azure SQL adapter, native
> bulk-copy (`bulkLoad`), opt-in graceful degradation (`rejectedRowsTable`) across all load paths with
> transactional row-level history, and a ~8× faster inference path.

### ⚠️ Behavior change
- **High-precision decimals are preserved by default instead of silently rounded.** `decimalMaxLength` previously defaulted to **6**, so any value with more than 6 fractional digits was silently rounded on insert (e.g. `3.14159265358979323846` → `3.141592` on both MySQL and Postgres). It now has **no hard default**: a decimal is stored at the full scale the data needs, up to the dialect's numeric limit (`maxDecimalScale` — MySQL 30, SQL Server 38, Postgres 16383). Set `decimalMaxLength` to deliberately cap scale (e.g. `2` for currency). When a value's scale exceeds the cap it is rounded **with a warning** (no longer silent), or — with the new opt-in **`decimalToVarchar: true`** — the column is stored as text (`varchar`) to preserve the exact value. `forceStringColumns` remains the per-column exact-text option. (Design: decisions.md D-G.)

### 🐛 Bug Fixes (robustness)
- **The direct-insert path now honours `config.insertType`.** On the non-streaming direct path (`useStagingInsert: false`), the bulk batch insert defaulted straight to `UPDATE` (upsert) and ignored a configured `insertType: "INSERT"` — so a duplicate primary key was silently upserted instead of erroring, even though the per-row degradation fallback *did* honour `insertType` (an inconsistency). `autoInsertData` now falls back to `config.insertType` (then `UPDATE`) when the input carries none; the staging-population callers pass an explicit `insertType`, so they are unaffected, and the default (no `insertType` set) is unchanged.
- **Decimal precision is no longer under-counted (mixed-scale overflow fix).** Precision was computed as `max(row's integer digits + running scale)` per value, so when the widest-integer value and the widest-scale value were *different* rows the total precision was too small and the load overflowed on insert — e.g. `[10.5, 20.0, 5.25]` inferred `decimal(3,2)`, which cannot store `10.5` (`numeric field overflow` on Postgres, out-of-range on MySQL). Precision is now `maxIntegerDigits + maxScale` taken as independent running maxes, so `[10.5, 20.0, 5.25]` → `decimal(4,2)`. Affected all dialects.

### ⚡ Performance
- **Inference is ~8× faster (first-load / one-off throughput).** `predictType` ran `JSON.parse` inside a try/catch on **every** value — and a non-JSON string (the common case: names, codes, dates, free text) triggered a thrown exception each time, which is very slow in V8. The `JSON.parse` is now gated on the value actually looking like JSON (starts with `[`, `{`, or `"`), which is behaviour-identical (the parse result only ever affected arrays/objects/quoted-strings; numbers/booleans/dates are matched by the regex chain first). `predictType` went from ~107k to ~2.35M values/s, and end-to-end `getMetaData` from ~5k to ~40k rows/s in the benchmark. (Recurring loads already skip inference via `assumeSchema`/`existingSchema`; this is the win for first loads and one-offs.)
- **Type-aware inference fast path.** `predictType` now short-circuits native JS values before the string path: a `boolean` returns `boolean` directly, and a finite `number` is typed without the per-value `JSON.parse` + regex chain + `normalizeNumber` (exponential form is checked first so a huge integer still types as `exponent`, not `int`). Results are identical to the string path — verified across boundary widths, decimals, exponentials and booleans. (JSON sources deliver most values as native numbers/booleans; strings still take the full path.)
- **Opt-in benchmark suite — `npm run bench`.** A performance-regression harness kept out of the normal test run (matches `*.bench.ts`, not `*.test.ts`). The inference benchmark asserts a **scaling invariant** — 10× the rows must stay well under ~20× the time — which catches an accidental `O(n²)` regression independent of machine/DB speed; the live benchmark reports per-dialect rows/s with a generous catastrophic-slowdown ceiling. Run it before merging a change to the inference or load hot paths.
- **Bounded composite-primary-key search (P4).** When no single unique key exists, `predictIndexes` searches column combinations for a unique composite key — an unbounded `O(2^N)` subset search (each combination scanned over the full dataset), a real hang risk on a wide, key-less table. The search is now capped at `maxCompositeKeyColumns` (config, default `4`); real composite keys are well within that, and the cap turns the worst case into a bounded search. Raise it only to auto-detect a genuine 5+ column natural key.
- **`resolveConflicts` skips a catalog round-trip on the common staging load.** The unique-index + primary-key introspection (`getUniqueIndexesQuery`/`getPrimaryKeysQuery`) that `resolveConflicts` ran on every staged load with a unique constraint is now **derived from the metadata already introspected during table configuration** — `getTableMetaDataQuery` additionally returns each column's non-primary unique-index name(s) (`ColumnDefinition.uniqueName`), sourced from the same catalog view as the drop path so the constraint is dropped by its real database name. Deriving is gated to the case where it is provably identical to the live catalog — a stable-schema load where every unique carries a real introspected name; any structural change this run (a dropped unique, a primary-key change, a newly-added unique), an inferred/just-created unique with no real name yet, or a column in more than one unique index falls back to live introspection. Net: one fewer round-trip on the overwhelmingly common idempotent re-ingest, with no change in which constraints are (or aren't) dropped. All three dialects (MySQL/Postgres/SQL Server); verified live end-to-end (introspection skipped, correct constraint dropped by real name). (Design: decisions.md D-J / D-M.)

### ✨ New
- **Opt-in per-row graceful degradation on the default (staging) load path, with zero-window row-level history.** Previously only the direct (`useStagingInsert:false`) and streaming paths degraded gracefully; the default atomic staging merge (`INSERT…SELECT … ON CONFLICT`) was all-or-nothing. Now, when `rejectedRowsTable` is set, a staging merge that fails rolls back (as before) and then retries the failed table **row-by-row** — landing the good rows and diverting unrecoverable ones to `rejectedRowsTable` — instead of failing the whole load. **Without `rejectedRowsTable` the path stays atomic/fail-loud (unchanged default).** When `addHistory` is also on, the retry captures each row's before-image and merges it **in the same transaction**, so row-level history and the data change commit — or roll back — together: a diverted row leaves neither a data change nor a before-image, with no window in between. Every non-degraded history load is unchanged (server-clock `NOW()`/`CURRENT_TIMESTAMP`, byte-for-byte). MySQL + Postgres; the `addHistory` + `rejectedRowsTable` combination errors up-front on SQL Server (row-level history there is unverified — D-F). "Zero-window" means history↔data atomicity specifically; it does not change the pre-existing resolveConflicts↔merge ordering. (Design: decisions.md D-K/D-L/D-N/D-O.)
- **`upgradeCharset` (opt-in, default `false`, MySQL only) — migrate a pre-existing table's columns to utf8mb4 (R8).** Pinning the connection charset and defaulting new tables to `utf8mb4` does not fix a **pre-existing 3-byte `utf8`/`utf8mb3` column** on a table AutoSQL didn't create — it still rejects 4-byte characters (emoji, some CJK) with `Incorrect string value`. With `upgradeCharset: true`, configuring an existing table first detects text columns whose charset differs from the target (`charset`, default `utf8mb4`) and, if any, runs one `ALTER TABLE ... CONVERT TO CHARACTER SET utf8mb4 COLLATE …` before insert. Convergent (once every text column matches, it's a no-op — no repeat ALTER on re-ingest) and best-effort (a `CONVERT` that fails, e.g. an over-long index where 4 bytes/char exceeds the key-length limit, is logged and skipped, not fatal). Real tables only (not staging temp tables). No-op on Postgres (`UTF8` already stores 4-byte characters).
- **Blocked schema changes are now surfaced (R9).** `deleteColumns` and `updatePrimaryKey` default to `false` (the safe default), so a column drop or primary-key change can be *computed* from the incoming data and then silently not applied. AutoSQL now logs a warning (via the configured `logger`) naming the affected columns and the flag to set — so "the schema changed and AutoSQL didn't apply it" is observable instead of silent. Fires once, on the real table only (not staging temp tables), and only on a genuine computed change (no spurious warning on an unchanged re-ingest).

### 🔧 Maintenance
- **Confirmed: credentials are never logged (R7).** Audited both dialect connection paths — the library logs schema/identifier/error-message detail but never the config object or the `password`. A driver's own error string may include the host/user (its convention), never the secret. Added a regression test that drives a failed (wrong-password) connection and asserts the password never appears in any `log`/`warn`/`error` output. (Secrets-at-rest / vault-KMS is a product-layer concern, out of the engine's scope.)
- **`npm audit` is clean (0 vulnerabilities).** Production was always unaffected — the package ships no regular `dependencies`, only optional `mysql2`/`pg`/`pg-copy-streams`/`ssh2`. The remaining dev-only test-tooling advisories (handlebars, js-yaml, brace-expansion, @babel/core) are resolved via `overrides` pinned to each advisory's actual fixed version, plus a lockfile regeneration that made the pre-existing `handlebars@4.7.9` override effective (the committed lock had a stale `4.7.8`). No consumer-facing change.

### 🐛 Bug Fixes (robustness)
- **Adding a new column to a populated table no longer fails on Postgres.** A column added to an existing table is now emitted nullable — pre-existing rows have no value for it, so forcing `NOT NULL` either errored on Postgres (`column "x" contains null values`) or silently back-filled `0`/`''` on MySQL. A column that can back-fill (a calculated timestamp, or one with an explicit default) keeps `NOT NULL`.
- **A new column that arrives with no data (all null) is deferred, not mis-typed.** Such a column has no inferable type; it previously errored on MySQL (`varchar` with no length) or would have been guessed as `varchar` (locking it, so later int/date data collates back to strings). It is now deferred — created with the correct type when a later batch first carries data. (Made unconditional; `excludeBlankColumns: false` no longer forces a guessed-type placeholder. Existing blank columns are unaffected.)
- **Postgres: an integer column added or retyped via `ALTER` no longer emits a display width.** The ADD/MODIFY builders rendered `smallint(3)` / `int(11)` (invalid Postgres — `syntax error at or near "("`); they now match `CREATE` and emit a bare integer type.
- **MySQL small-integer columns no longer round-trip as boolean (data-loss fix).** A small integer (≤255) was inferred as `tinyint` and, for single-digit values, rendered as `tinyint(1)` — MySQL's boolean convention — so introspection read it back as `boolean`. On the next load that produced a `boolean→int` conversion (`SET x = CASE WHEN x THEN 1 ELSE 0 END`) that collapsed values to `0/1` and duplicated keys. Fixed on both sides: MySQL never emits a display width for `tinyint` (boolean is always `TINYINT(1)`, applied consistently across CREATE/ADD/MODIFY), and introspection reads `COLUMN_TYPE` so only `tinyint(1)` maps to boolean.
- **Postgres widening an existing column on re-ingest no longer fails.** The modify path comma-joined multiple sub-actions under one `ALTER COLUMN` (`... SET DATA TYPE x, SET DEFAULT y`), which Postgres rejects at the bare second action (`syntax error at or near "DEFAULT"`). Each action is now its own `ALTER COLUMN`, and a degenerate `SET DEFAULT NULL` (an introspection artefact) is no longer emitted.
- **Orphaned staging tables no longer corrupt the next load.** A run that crashed before cleanup left a `temp_staging__*` table that `CREATE TABLE IF NOT EXISTS` then reused with its stale schema. The staging create now drops any leftover first, so the temp table always matches the current real table.
- **Boolean values are normalized to `0`/`1` before insert.** A string flag (`"true"`/`"false"`, `"TRUE"`, `"t"`/`"f"`, `"yes"`/`"no"` — the form CSV and most text sources deliver) reached the driver unchanged: MySQL rejected it against a `TINYINT(1)` (`Incorrect integer value: 'true'`) and the raw distinct strings also inflated sampled cardinality into a spurious `UNIQUE`. `sqlize` now canonicalizes any boolean-domain value to `"1"`/`"0"` (accepted by both MySQL `tinyint` and Postgres `boolean`); an out-of-domain value is left unchanged so the DB surfaces it. Affects both plain inference of literal `true`/`false` and the new `booleanColumns` hint.
- **Postgres streaming: a small-integer column no longer fails to merge.** The stream-merge cast mapped `int`/`smallint`/`bigint` but not `tinyint`/`mediumint`, so a `tinyint` column fell through uncast and the text→smallint `INSERT ... SELECT` from staging was rejected (`column "x" is of type smallint but expression is of type text`). `tinyint`→`smallint` and `mediumint`→`integer` are now cast (matching the CREATE-path translation). This was previously masked because a bare `0`/`1` inferred as boolean; the R3 change (0/1 → integer) surfaced it.

### 🐛 Bug Fixes (encoding)
- **Connection charset is now pinned.** The MySQL pool set no `charset`, so mysql2 negotiated its default (historically 3-byte `utf8_general_ci`) and a 4-byte character (emoji, some CJK) threw `Incorrect string value: '\xF0\x9F...'` on insert **even against a utf8mb4 table** — the bytes couldn't cross the wire. The pool now pins `charset` (defaults to the dialect's `utf8mb4`, overridable via `config.charset`). The Postgres pool now pins `client_encoding: 'UTF8'` (overridable via `config.encoding`) as defense-in-depth against locale-derived client defaults.
- **Sample-derived `UNIQUE` is re-validated against the full dataset.** With `sampling` enabled, the `unique`/`pseudounique` flags were computed from the sample only, so a column unique across the sample but duplicated in the unsampled remainder could get a `UNIQUE` constraint (and be chosen as the primary key), then fail on insert of the full data. The few columns still flagged `unique` are now re-checked against the whole dataset and demoted (to `pseudounique` when still highly distinct) if duplicates exist. No effect when sampling is off (flags already reflect the full dataset).
- **Postgres `bigint` auto-increment now maps to `BIGSERIAL`.** It was mapped to plain `SERIAL` (int4), silently capping the sequence at ~2.1 billion — a real ceiling for large tables. `int` still maps to `SERIAL`.
- **Timestamps on existing tables that lack them are now created.** With `addTimestamps` + staging on, ingesting into a table without the `dwh_*` columns failed (`column "dwh_created_at" ... does not exist`): the columns were added to the insert metadata after schema comparison, so they never entered the `ALTER`. They are now folded into `addColumns`, and the `NOT NULL` `dwh_created_at` is added with `DEFAULT CURRENT_TIMESTAMP` so pre-existing rows backfill (their true creation time is unknown, so alter-time is used). Re-ingestion still populates the per-row value.
- **Staging no longer double-applies schema changes.** The staging temp table (`CREATE TABLE AS SELECT` from the already-configured real table) was being re-`ALTER`ed with the real table's `addColumns`, hitting "duplicate column" whenever a column was added in the same run. Staging configuration is now a no-op (the CTAS copy already matches).

### ⚠️ Behavior change
- **A bare `0`/`1` now types as an integer, not a boolean (R3).** AutoSQL previously inferred any value in `{0, 1}` as boolean (`TINYINT(1)` on MySQL, `boolean` on Postgres) — a data-modelling error for the common case of small integer keys, counts, and coded categories (it also broke integer comparisons: `WHERE id = 1` on Postgres → `operator does not exist: boolean = integer`). Boolean is now inferred **only** from the literals `true`/`false`. Columns that store a real flag as `0`/`1` opt in via the new **`booleanColumns`** config hint. **Upgrade note:** a column previously created as boolean purely from `0`/`1` data will convert to integer on its next ingest — this is **lossless** (`true`→1, `false`→0, `null`→null) and **convergent** (it happens once; a later `true`/`false` batch does not flip it back). The R10 destructive path stays closed: post-R10 introspection maps only `tinyint(1)`→boolean and never emits a tinyint display width, so an integer column can no longer be misread as boolean. (Edge case, document-only: a legacy MySQL `tinyint(1)` physically holding values >1 would collapse those to 1 under the boolean→int `CASE WHEN` — a pre-R10 artifact, not created by this change.)

### ✨ New
- **Per-run performance metrics — `QueryResult.stats` + `logger.stats`.** Every load — `autoSQL`, `autoSQLChunked`, and the streaming `end()` — now reports its throughput and per-phase timings: `stats = { table, rows, affectedRows, durationMs, rowsPerSecond, phases: { prepare, configure, load }, staged, bulkLoad }`. The same object is passed to an optional structured `logger.stats(stats)` sink. A pipeline can capture these to persist a load-stats history (throughput trends, phase breakdown, batch sizing) without parsing log strings. `prepare` = input prep + schema inference/resolution, `configure` = CREATE/ALTER DDL, `load` = staging populate + merge (or direct insert). For a chunked load the phases aggregate across chunks; for a stream they cover `end()` (the flush). A throwing stats sink can never break a load.
- **SQL Server / Azure SQL support (new destination, core ETL path).** A `SqlServerDatabase` adapter (driver: `mssql`) adds `sqlDialect: "sqlserver"` — the first destination beyond MySQL/Postgres. It's a Class-A row-store, so it reuses the existing inference + staging/upsert model. Supported and live-tested: create + insert, multilingual/emoji round-trip (text stored as `NVARCHAR`), idempotent re-ingest (introspection via `sys.*`/`INFORMATION_SCHEMA`), **MERGE**-based upsert, and add-column schema evolution. T-SQL specifics handled: `[bracket]` identifiers, `IDENTITY(1,1)`, `@p`-style parameters, `sp_getapplock` schema locks, and the mssql transaction API. A docker `sqlserver` service (`mcr.microsoft.com/azure-sql-edge`) is included for local testing. Not yet implemented for SQL Server (falls back or is unsupported): bulk-copy (`bulkLoad` → INSERT fallback), streaming, schema history, split tables, and retyping an *indexed* column — see `decisions.md` D-F.
- **`booleanColumns` (opt-in).** Column names to always store as a boolean flag. By default only `true`/`false` infer boolean (see the behavior change above); use this hint for columns that encode a flag as `0`/`1` (or `true`/`false`) so they are created as boolean. Mirrors `forceStringColumns`. A value outside the boolean domain (`0`, `1`, `true`, `false`, case-insensitive, plus null/blank) is **rejected with an error** rather than silently coerced — forcing a column to boolean is lossy (unlike forcing to string), so an unexpected value like `2` or `"yes"` is surfaced, not hidden.
- **`sanitizeInvalidChars` (opt-in, default `false`).** Strips characters a SQL text column cannot store from string values before insert — NUL bytes (which hard-fail Postgres with `invalid byte sequence for encoding UTF8` / `unsupported Unicode escape sequence`) and unpaired UTF-16 surrogates (replaced with U+FFFD). Well-formed text, including emoji and non-ASCII scripts, is untouched. Enable when ingesting free-text that may contain pasted/garbage bytes; connection charset pinning does not address these.
- **Configurable connection-pool size — `connectionLimit`.** The driver pool size was hardcoded to 5 (MySQL `connectionLimit` / Postgres `max`), bottlenecking parallel/worker loads. It is now configurable via `connectionLimit` (default 5). (Also fixes `getMaxConnections()` on MySQL, which read the wrong path and always reported 5.)
- **`autoSQL` returns its resolved schema.** The `QueryResult` now includes `metaData` — the final `MetadataHeader` used for the load, including managed columns (`dwh_*` timestamps, an auto-increment surrogate). Callers can cache this and pass it back to skip re-introspection on the next load.
- **Skip-introspection fast path — `autoSQL(..., { existingSchema })`.** Pass a prior run's resolved `metaData` back as `existingSchema` and AutoSQL skips live introspection of the target table (the main per-run DB round-trip for a stable pipeline). Use in steady state only; drop it on a load error or detected drift so AutoSQL re-introspects.
- **`buildColumnProfile(metaData, otherTables?)`.** Derives a physical "column profile" from a resolved schema — per column: type, key role, cardinality, an FK-candidate (by name), and a semantic *hint* (identifier / flag / time / dimension / measure / attribute). It describes the data, not its business meaning (no DB access); it's the input a semantic-layer generator can build on.
- **Provided-schema fast path — `autoSQL(table, data, schema?, primaryKey?, { assumeSchema })`.** When the caller already knows the schema (e.g. a mapped-in column spec), pass it as `assumeSchema`: if it declares every column in the data, per-value type inference is skipped entirely; if it declares only some, the rest are inferred and the declared columns win. Sparse column definitions are filled with sensible defaults. Besides the compute saving on recurring loads, declared columns are authoritative — so this side-steps inference footguns (e.g. small integers being mis-typed as boolean) for the columns it covers.
- **Bulk-load fast path — `bulkLoad` (opt-in, default `false`).** When enabled, staging inserts populate the temp table via the driver-native bulk primitive instead of parameterised multi-row `INSERT`: **Postgres `COPY … FROM STDIN`** (requires the optional `pg-copy-streams` dependency) and **MySQL `LOAD DATA LOCAL INFILE`** (needs server-side `local_infile=1`). Typically far faster on large loads (no per-row parse/plan). Values are serialized to a shared tab-delimited format (`\N` NULL, backslash-escaped tab/newline/carriage-return/backslash) that round-trips multilingual text, emoji, and embedded control characters. Upsert semantics are unchanged — only the staging populate is bulk; the merge step still does the `ON CONFLICT`/`ON DUPLICATE`. If the bulk path fails (e.g. `local_infile` disabled, or `pg-copy-streams` not installed) it **logs a warning and falls back to the normal `INSERT` path**, so the load still succeeds. Staging-only (no effect when `useStagingInsert: false`).
- **`surrogateKey` (opt-in, default `false`).** When a dataset has no natural primary key, adds an auto-increment surrogate (`BIGINT AUTO_INCREMENT` / `BIGSERIAL`, column `autosql_id`, overridable via `surrogateKeyColumn`) so the table can still be created and Postgres upserts have a conflict target. A natural key always takes precedence. The surrogate is **sticky** to the existing table, so re-ingestion is idempotent (a coincidentally-unique later batch cannot introduce a competing key, and an existing table without a surrogate never gains one). Auto-increment columns are excluded from generated `INSERT` column lists so the database assigns them. Note: a surrogate is unique per physical insert, so every ingest **appends** — upsert (`insertType: "UPDATE"`) never matches an existing row. Not compatible with `addHistory`, `addNested`, or `autoSplit` (rejected by config validation).

---

## [1.4.2] - 2026-07-05
### 🔒 Security
- **Streaming SQL injection fixed.** The streaming builders (`openStream` → `write()`/`end()`) interpolated caller JSON keys (column names) and table/schema identifiers with bare quotes and no quote-doubling — an identifier break-out injection that the rest of the library already escaped. All streaming identifiers now route through the central escape module, and cast lengths are validated.
- **Compensating-DDL injection fixed.** The MySQL best-effort DDL-rollback builder (reached when a DDL transaction fails) had the same raw-identifier flaw with inferred column names, plus unvalidated type/length. Now escaped and validated. A full sweep also hardened the remaining raw identifier sites in the dialect adapters (alter-path table/index names, schema-existence helpers). Only config-derived schema-history identifiers remain raw (not attacker-reachable).

### 🐛 Bug Fixes (re-audit)
- **Staging + `updatePrimaryKey` fixed.** `useStagingInsert` defaults to `true`, so setting `updatePrimaryKey: true` hard-failed `autoSQL` on the first fresh table — the staging temp table (`CREATE TABLE AS SELECT`, no keys) was PK-reconciled and emitted `DROP`/`ADD PRIMARY KEY` on a keyless table. Primary-key reconciliation is now skipped for staging tables (the real target is untouched); PG `DROP CONSTRAINT` is now `IF EXISTS`.
- **Per-call `schema` override now applies to every statement.** ~15 DDL/staging/index builder wrappers still read the shared instance schema after the AsyncLocalStorage refactor, so `autoSQL(table, data, otherSchema)` created the table in one schema and inserted into another. All wrappers now use the effective (context) schema.
- **Schema-lock timeout no longer double-releases** a pooled connection (both dialects). **Postgres serialization failures (`40001`) now retry** via the whole-transaction retry (they were misclassified as permanent). **`recordMigrationStart` returns `undefined`** (not `0`) on failure so callers don't run `UPDATE … WHERE id = 0`.
- **Postgres:** each `RENAME COLUMN` is emitted as its own `ALTER TABLE` (Postgres rejects renames combined with other actions).
- **Type inference:** `UNIQUE` is confirmed for dense unique columns (was mislabeled `pseudounique`); sampling re-evaluates the type on non-sampled rows (wide values no longer overflow); out-of-range `DD/MM`/`MM/DD` dates are rejected; index/key checks gate on byte length for multibyte data; `datetimetz` is preserved when collating with `date`; negative leading-zero strings (`-007`) stay text; `exponent` length handling corrected.

---

## [1.4.1] - 2026-07-05
### 🐛 Bug Fixes (schema history)
- **Version-race resilience.** `recordMigrationStart` computes `version = MAX(version)+1` against a `UNIQUE(table_name, version)` constraint; without a schema lock, concurrent migrations could collide. It now retries (recomputing the version) on a unique-constraint violation instead of failing the migration.
- **Stale `pending` sweep.** Orphaned `pending` starts (from crashed runs) older than 1h are best-effort marked `failed` so they don't linger.

### 🔒 Security / tooling
- Pin the transitive dev dependency `handlebars` to `4.7.9` via `overrides` (high-severity advisory; not shipped in the package). Raise Jest `testTimeout` to 30s for DB integration tests. Add a `test:unit` script (`jest.unit.config.js`) for fast no-DB runs.

---

## [1.4.0] - 2026-07-05
### 🐛 Bug Fixes (concurrency)
- **Per-call schema is now isolated per operation.** Passing a `schema` to `autoSQL`/`autoSQLChunked`/`openStream` previously mutated the shared `Database` config schema and restored it in a `finally`. Concurrent calls with different schemas on one instance raced on that shared field (queries against the wrong schema; the restore could leave the config permanently wrong), and `openStream` held the mutation for the whole stream lifetime. Each schema-scoped operation now runs inside an `AsyncLocalStorage` context and `getConfig()` resolves the schema from it without mutating the instance, so concurrent operations stay isolated.

### ✨ New
- `Database.runWithSchema(schema, fn)` — run an operation with an effective schema override for its async duration without mutating instance config.

---

## [1.3.1] - 2026-07-05
### 🐛 Bug Fixes (concurrency)
- **Schema-history record id.** `recordMigrationStart` returned a wrong/zero id, leaving the history row stuck at `pending` and drift detection without a baseline. MySQL read the id from a separate `SELECT LAST_INSERT_ID()` that ran on a different pooled connection (LAST_INSERT_ID is connection-scoped) — it now runs in one connection-pinned transaction. PostgreSQL failed outright with `"inconsistent types deduced for parameter $1"` (schema-history recording was entirely broken on PG) — fixed with an explicit `$1::varchar` cast.
- **Stream orphan cleanup no longer drops a live stream's staging table.** Concurrent streams to the same table share the `${prefix}${table}__` name pattern the cleanup scans; staging tables of streams open on the same instance are now excluded. (Cross-process concurrency still needs a DB-side liveness marker.)
- **PostgreSQL advisory-lock key widened to 64-bit** (two int4 keys via sha256, `pg_advisory_lock(int4, int4)`) so distinct table names no longer collide onto the same lock and serialize. Also release any stale lock connection before overwriting the registry entry (prevents a pooled-connection leak) on both dialects.

---

## [1.3.0] - 2026-07-05
### 🐛 Bug Fixes (transaction atomicity)
- **`runTransaction` is now atomic.** Previously `START TRANSACTION`, the statements, and `COMMIT`/`ROLLBACK` each ran through a freshly acquired/released pool connection, so a transaction's statements scattered across different connections in autocommit mode — atomicity held only by luck (sequential reuse of the same idle connection) and broke under `runTransactionsWithConcurrency`, with rollback running on an unrelated connection. Transactions now acquire **one** connection and run all statements plus BEGIN/COMMIT/ROLLBACK on it. **PostgreSQL transactional DDL rollback now actually works.**
- **Transaction-level retry.** Transient errors (deadlock/serialization) now retry the whole transaction rather than a single statement (which can't succeed once the transaction is aborted). DDL-containing batches run exactly once, since MySQL implicitly commits before DDL and re-running would double-apply non-idempotent DML in mixed batches.

### ⚠️ Behavior change
- `startTransaction` / `commit` / `rollback` now require a pinned connection argument and throw otherwise (previously they were silent no-ops against throwaway connections). Use `runTransaction` for atomic multi-statement work.

---

## [1.2.0] - 2026-07-05
### 🔒 Security
- **SQL identifier escaping.** All interpolated identifiers (table/column/schema/index/constraint names, which originate from arbitrary JSON keys and `metaData`) are now quote-escaped at generation time, and type tokens/lengths are validated. Closes DDL/DML injection via crafted column names. Output is byte-identical for well-formed identifiers.
- **DEFAULT value validation.** Column defaults are validated (`assertSafeDefaultExpression`) to reject statement separators, comment introducers, commas, and unbalanced quotes before they reach the statement.
- **No value double-escaping.** `getInsertValues(..., sqlize=true)` no longer applies quote/backslash escaping to values that are then parameter-bound, so `O'Brien` is stored correctly instead of `O''Brien`.

### 🐛 Bug Fixes (type inference — fidelity-first)
- Scientific-notation columns now emit the `exponent` type (→ `DOUBLE`/`NUMERIC`) instead of the invalid `exponential`, which produced invalid DDL.
- Leading-zero digit strings (`"007"`, `"07030"`, phone numbers) stay `varchar` identifiers instead of being coerced to integers (which dropped the leading zeros).
- Plain `0/1` digit strings (`"10"`, `"100"`) type as numbers, not `BINARY` (which right-pads with `\0`).
- The date regex is fully anchored, so partial matches like `"2021-05-05 is my birthday"` are no longer coerced to `date`.
- TEXT/MEDIUMTEXT/LONGTEXT promotion and max-key-length checks are now byte-aware, preventing silent truncation of multibyte (CJK/emoji) data. `VARCHAR(n)` sizing stays char-based.
- An explicitly requested primary key on a long/text/decimal column is honored instead of being silently dropped by the auto-index length guard.
- The id-like primary-key preference is anchored to `^id$`/`_id$`, so ordinary words ending in `id` (`paid`, `void`, `grid`) are no longer mistaken for identifier columns.

### ✨ What's New
- **`thousandsSeparator` / `decimalSeparator` config** — locale-aware number parsing. Set both to disambiguate values like `"1.000"` (1 vs 1000); omit both to use the existing auto-heuristic.

---

## [1.1.0] - 2026-03-25
### ✨ What's New

#### Streaming inserts
- **`openStream(table, schema?, primaryKey?)`** — new streaming API for writing large or incremental datasets without holding everything in memory.
  - Returns an `AutoSQLStreamHandle` with `write(chunk)`, `end()`, and `abort()` methods.
  - **Connectivity check on open** — a `SELECT 1` is issued immediately when the stream is opened so that bad credentials or unreachable hosts surface before any data is written.
  - **Staging-table isolation** — each stream run gets its own staging table (e.g. `autosql_stream__users__a3f9b2c1`). All staging columns are untyped (`LONGTEXT` / `TEXT`) to accept arbitrary raw values. The actual target schema is inferred at merge time.
  - **Lazy staging table creation** — the staging table is not created until the first `write()` call, when the column names of the incoming chunk are known.
  - **Atomic merge on `end()`** — at close time, autosql reads the staging data, runs the full `getMetaData` → `compareMetaData` → `configureTables` pipeline, then issues a bulk `INSERT … SELECT` with dialect-specific type casts (`CAST(col AS …)` for MySQL, `col::type` for PostgreSQL).
  - **Per-row fallback** — if the bulk merge fails, autosql retries each row individually. Failed rows trigger a schema widening pass (`compareMetaData`) before each retry round. Up to `streamMaxRetries` (default `3`) rounds are attempted.
  - **Rejected-rows table (opt-in)** — if `rejectedRowsTable` is configured, rows that cannot be merged after all retries are written to that table instead of throwing. Without this option, unrecoverable rows throw.
  - **`abort()`** — drops the staging table without merging. Safe to call even if no data has been written yet (no-op if staging table was never created).
  - **`keepOrphanedStagingTables`** (default `false`) — on `openStream`, autosql scans for and drops leftover staging tables from previous runs that were never cleanly ended. Set to `true` to preserve them (useful for debugging).
  - Works with `useSchemaLock: true` — the advisory lock is held only during the merge's DDL phase, then released before inserts begin.
  - Works with `schemaHistory: true` — a history record is written for any DDL applied during the merge.
  - New config options: `streamingStagingPrefix` (default `"autosql_stream__"`), `streamMaxRetries` (default `3`), `rejectedRowsTable`, `rejectedRowsSchema`, `keepOrphanedStagingTables` (default `false`).

#### Schema history
- **`schemaHistory: true`** — opt-in audit log of every DDL operation applied to a table.
  - A `autosql_schema_history` table (configurable via `schemaHistoryTable` / `schemaHistorySchema`) is created automatically the first time a DDL event occurs.
  - Each migration writes a `pending` record, then updates to `applied`, `failed`, or `rolled_back` as the operation completes. Includes the full before/after schema snapshot and a sha256 checksum.
  - Version numbers are assigned atomically using `INSERT … SELECT MAX(version)+1` with a UNIQUE constraint, preventing duplicate version numbers under concurrent writers.
  - MySQL schema: `BIGINT AUTO_INCREMENT`, `DATETIME`, `JSON` columns. PostgreSQL: `BIGSERIAL`, `TIMESTAMPTZ`, `JSONB`.
- **Drift detection** — on every `autoSQL` call, autosql computes a sha256 checksum of the current live schema and compares it to the last `applied` history record.
  - Enabled by default when `schemaHistory: true`. Disable with `detectDrift: false`.
  - If drift is detected: warns by default. Set `strictDriftDetection: true` to throw `SchemaDriftError` instead.
  - Checksums are computed over key-sorted JSON (`stableStringify`) so column insertion order never affects the result.
- **`detectSchemaDrift(db, table)`** — exported standalone function for detecting schema drift outside of `autoSQL`.
- **`getSchemaAt(db, table, at)`** — exported function for point-in-time schema reconstruction. Returns the `MetadataHeader` from the last `applied` history record before the given timestamp.
- **`computeChecksum(schema)`** — exported function that returns the 64-char hex sha256 used internally for drift detection.
- New config options: `schemaHistory` (default `false`), `schemaHistoryTable` (default `"autosql_schema_history"`), `schemaHistorySchema`, `detectDrift` (default `true`), `strictDriftDetection` (default `false`).

### 🔧 Internal
- `src/helpers/schemaHistory.ts` added — schema history bootstrap, migration record helpers, drift detection, and `getSchemaAt`.
- `src/helpers/streamHelpers.ts` added — staging table creation, staging insert, merge-from-staging (with type casts), orphan search, and rejected-rows query builders.
- `SchemaDriftError` added to `src/errors.ts` and exported from the package root.
- `AutoSQLStreamHandle` exported as a type from the package root.
- `getSchemaAt`, `detectSchemaDrift`, and `computeChecksum` added to the stable public API (`src/index.ts`).

---

## [1.0.5] - 2026-03-25
### ✨ What's New

#### Type inference
- **`forceStringColumns`** — column names in this list are always stored as `varchar`, bypassing numeric inference. Use for phone numbers, zip codes, padded codes, account numbers, and any other string-encoded identifier that happens to look numeric.

#### Table naming
- **`stagingPrefix` / `historyTableSuffix`** — staging and history table names are now fully configurable. Defaults remain `temp_staging__` and `__history`. Per-call overrides flow through `InsertInput` to all query builders.

#### DDL safety
- **DDL rollback on failure** — if `configureTables` fails after partially applying an `ALTER TABLE`, autosql now attempts a compensating pass to restore the previous schema.
  - PostgreSQL: DDL is transactional — `runTransaction` already issued a `ROLLBACK`. No compensating queries are needed; a warning is still emitted for any dropped columns since data is unrecoverable.
  - MySQL: best-effort compensating `ALTER TABLE` is emitted — added columns are dropped (`IF EXISTS`), modified columns are restored to their `previousType`, renamed columns are renamed back. Dropped columns emit a warning (data cannot be recovered regardless).

#### Workers
- **Worker fallback** — if the compiled `worker.js` is not present (e.g. running via `ts-node` without building first), workers are disabled automatically with a warning instead of throwing an unhandled error. Execution continues on the main thread.

#### Large-dataset support
- **`autoSQLChunked`** — new method for datasets too large to hold in memory. Accepts an `AsyncIterable<Record<string,any>[]>` of chunks.
  - The **first chunk** runs the full pipeline: schema inference (`getMetaData`), comparison (`compareMetaData`), and table configuration (`configureTables` / `CREATE` or `ALTER TABLE`).
  - **Subsequent chunks** reuse the schema established by the first chunk and skip directly to insert — no repeated inference, no repeated DDL.
  - Compatible with both the direct insert path and the staging insert path (`useStagingInsert: true`).
  - Works with `useSchemaLock: true` — the advisory lock is held only during the first-chunk DDL phase, then released before any inserts begin.

#### Multi-writer safety
- **Advisory locks (`useSchemaLock` / `schemaLockTimeout`)** — opt-in per-table advisory locks prevent race conditions when two processes call `autoSQL` on the same table simultaneously.
  - MySQL: `GET_LOCK('autosql_schema__<table>', timeout)` on a dedicated pool connection held for the duration of schema inference + DDL.
  - PostgreSQL: `pg_try_advisory_lock(djb2_hash(<table>))` polled every 500 ms on a dedicated pool client.
  - If the lock cannot be acquired within `schemaLockTimeout` seconds (default `30`), throws `SchemaLockTimeoutError` (exported from the package root). The lock is released before inserts begin — concurrent inserts are never blocked.
  - Disabled by default (`useSchemaLock: false`) — no overhead for single-writer deployments.

### 🐛 Bug Fixes
- Fixed varchar→text promotion gap: long values that appear only in the non-sampled portion of the dataset (`remainingData`) now correctly trigger text-type promotion (`varchar` → `text` → `mediumtext` → `longtext`).
- Fixed rename detection: replaced O(n²) column fingerprint comparison with O(n) approach. Ambiguous renames (multiple columns with identical type + length + nullability) are now correctly left as drop + add rather than incorrectly matched.
- Fixed `validateConfig` missing defaults: `categorical`, `maxVarcharLength`, `insertStack`, `insertType`, `safeMode`, `deleteColumns`, `stagingPrefix`, `historyTableSuffix`, `useSchemaLock`, and `schemaLockTimeout` are now fully populated so `getConfig()` always returns a complete config.
- Fixed `insertHistory` ignoring the configurable `historyTableSuffix` — history table names now respect the configured suffix end-to-end.
- Fixed `extractNestedInputs` not propagating `stagingPrefix`/`historyTableSuffix` to nested `InsertInput` objects.
- Fixed SQL injection in PostgreSQL `getViewDependenciesQuery` — replaced string interpolation with parameterized `$1`/`$2`.
- Fixed `autoInsertData` non-null assertion (`!`) on `metaData`; replaced with a runtime guard that throws a clear descriptive error.
- Consolidated duplicate `isMetadataHeader` type guard — removed the weaker version from `types.ts`, kept the stronger one in `utilities.ts`.
- Fixed `validateConfig` not rejecting `schemaLockTimeout <= 0`.

### 🔧 Internal
- Worker error handler added to `WorkerPool` — crashed workers now resolve their pending task with an error rather than hanging the queue indefinitely.
- Worker message handler wrapped in try/catch — errors thrown inside a worker method are now caught and returned as `{ success: false }` rather than producing unhandled rejections.
- `src/errors.ts` added — `SchemaLockTimeoutError` lives here; additional typed error classes will be added as new features are introduced.
- `src/internals.ts` added for internal utility exports (not part of the stable public API).
- Public API surface narrowed in `src/index.ts`; `AlterTableChanges` and `SchemaLockTimeoutError` added to stable exports.

---

## [1.0.4] - 2025-08-11
### 🐛 Bug Fixes
- Updated length calculation when converting from a decimal type to a non-decimal type.  
  - In `1.0.3`, we added `+1` to account for the decimal point.  
  - In `1.0.4`, we now add `trueMaxDecimal` as well, as we found that in cases where the decimal was rounded due to exceeding `databaseConfig.decimalMaxLength`, the resulting length on conversion to `varchar` could still mismatch. This ensures the length matches the literal string being stored after rounding.

## [1.0.3] - 2025-08-09
### 🐛 Bug Fixes
- Fixed issue where going from decimal column to varchar column would result in length that was insufficient by 1. This was due to not counting the decimal point (since length was just set to length + decimal)
- Added a step before inserting data into staging table to alter the staging tables to reflect any other alterations that were made to the primary table.

## [1.0.2] - 2025-07-31
### 🐛 Bug Fixes
- Fixed issue where `package.json` dependencies were accidentally set to `^latest` instead of specific versions. This broke clean installs and has now been corrected.
- Corrected sampling behavior: when `sampling = 0`, the engine mistakenly applied the `samplingMinimum` instead of returning the full dataset. This caused inaccurate index prediction on large datasets.

## [1.0.1] - 2025-07-30
### ✨ What's New
- Added `excludeBlankColumns` feature to ignore completely empty columns across all rows.
- Updated test suite and README to document the new configuration flag.
- Upgraded all dependencies to their latest stable versions.

## [1.0.0] - 2025-04-02
### 🚨 Breaking Changes
- This is a complete rewrite of the library.
- All previous APIs have been replaced with a new architecture and new function names.

### ✨ What's New
- Entirely new class-based design
- Better error handling, logging, and modularity
- Improved performance and flexibility

### 💥 Upgrade Instructions
If you're not ready to upgrade, you can lock your version to `^0.7.6` in `package.json`.