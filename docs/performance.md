# Performance

"After" is 4.0.0, measured 2026-12-26 on one Windows 11 machine (24 threads, Node 26) against the Docker databases in
`tests/docker-init`. "Before" is commit `e5a71e0`, measured there a day earlier. Something else used about 20% of the
CPU during the 4.0.0 runs. Absolute times will differ elsewhere; compare ratios.

## End-to-end upsert (`autoSQL` defaults, median ms)

Nine columns, one of them unique besides the key. Since 4.0 that column gets no `UNIQUE` constraint by default, which
saves the conflict check: part of the gain. **Floor** is the bare driver replaying only the statements the default
staging load needs, prebuilt, with no inference or conversion. It is a separate run, so a few ms either way is noise.

| Rows | Postgres before / after / floor | MySQL before / after / floor | SQL Server before / after / floor |
|---|---|---|---|
| 1 | 40 / 23 / 22 | 83 / 59 / 61 | 124 / 73 / 66 |
| 100 | 53 / 26 / 26 | 99 / 68 / 62 | 509 / 77 / 72 |
| 1,000 | 326 / 88 / 70 | 658 / 143 / 128 | 4,064 / 134 / 112 |
| 10,000 | 15,019 / 611 / 527 | 44,505 / 841 / 651 | 51,247 / 730 / 662 |
| 1,000 into a 100,000-row table | 7,534 / 86 / – | 42,268 / 154 / – | 17,625 / 174 / – |

Creating a 100-row table: 84 → 41 (Postgres), 233 → 138 (MySQL), 530 → 108 (SQL Server). 100,000 rows on
Postgres now take 5.5 s; there is no "before" figure, because the old check would have run for many minutes.

p99 (100 samples) at 1 row: 54 → 29, 108 → 76, 292 → 186. The "before" figures for the last two rows are
single runs. First load in a fresh process, 1 row: 122 → 62, 375 → 207, 436 → 323. Peak memory is about
level, except SQL Server at 10,000 rows (130 → 168 MB, over more loads than the "before" run).

## Where the time goes, by dataset shape

Median ms after the changes (`bench/phases.js`, rows x columns). "Staging" is creating and dropping the
staging table plus START/COMMIT; "catalog" is introspection plus the unique-conflict check; "CPU" is
autosql's own inference, conversion and overhead.

| Shape | Postgres: total = staging + insert + merge + catalog + CPU | MySQL | SQL Server |
|---|---|---|---|
| 1 x 8 | 23 = 13 + 2 + 2 + 5 + 1 | 62 = 54 + 2 + 2 + 4 + 1 | 67 = 24 + 4 + 16 + 5 + 18 |
| 1 x 60 | 29 = 13 + 2 + 2 + 11 + 2 | 70 = 60 + 2 + 2 + 4 + 2 | 104 = 27 + 7 + 40 + 8 + 20 |
| 100 x 8 | 25 = 12 + 3 + 2 + 5 + 3 | 64 = 52 + 3 + 2 + 3 + 4 | 73 = 24 + 6 + 16 + 5 + 21 |
| 100 x 60 | 62 = 17 + 14 + 8 + 10 + 12 | 103 = 63 + 15 + 5 + 4 + 16 | 118 = 28 + 16 + 34 + 7 + 31 |
| 5,000 x 8 | 286 = 20 + 136 + 81 + 7 + 40 | 417 = 60 + 231 + 45 + 3 + 44 | 373 = 26 + 190 + 81 + 5 + 66 |
| 5,000 x 8, all text | 354 = 20 + 118 + 122 + 7 + 83 | 447 = 60 + 244 + 63 + 4 + 81 | 414 = 24 + 186 + 88 + 5 + 104 |
| 5,000 x 8, distinct timestamps | 410 = 20 + 127 + 93 + 7 + 165 | 708 = 61 + 244 + 94 + 4 + 309 | 503 = 24 + 201 + 87 + 5 + 186 |
| 2,000 x 60 | 398 = 21 + 125 + 121 + 12 + 120 | 596 = 74 + 307 + 97 + 4 + 130 | 484 = 26 + 227 + 63 + 8 + 147 |
| 2,000 x 8, long text | 307 = 25 + 193 + 52 + 7 + 25 | 573 = 113 + 401 + 34 + 3 + 16 | 731 = 26 + 498 + 139 + 5 + 48 |

Stages are separate medians, so they don't add up exactly. Large shapes are 3-5 samples.

## Tables without a key

`autoSQL` looks for rows that such a table already has. Median ms for 1,000 rows into a 100,000-row table with a time column:

| Load | Postgres | MySQL | SQL Server |
|---|---|---|---|
| Plain insert (`insertType: 'INSERT'`) | 74 | 140 | 121 |
| New rows | 77 | 156 | 470 |
| Rows sent again | 69 | 139 | 778 |
| Rows sent again, all 100,000 with the same time | 344 | 1,563 | 7,520 |

The last row is the worst case, because every stored row has to be compared. If most rows share one time, pass a
`primaryKey`, or use `insertType: 'INSERT'` where nothing is sent twice.

## The bound

A staged upsert needs at least 9 round trips: introspect, clone, START/INSERT/COMMIT, START/merge/COMMIT and
drop. COMMIT can't share a message with the rows it commits: if the connection dropped, the server could
commit alone and the retry would store the rows twice.

| 1 row | 9 x round trip | + server work | = floor | autosql |
|---|---|---|---|---|
| Postgres | 9 x 1.1 = 10 | 12 | 22 | 23 |
| MySQL | 9 x 1.3 = 12 | 49, nearly all durable staging DDL | 61 | 59 |
| SQL Server | 9 x 2.6 = 23 | 43 | 66 | 73 |

- **Small loads are bound by round trips and staging DDL.** Going lower needs a different staging design
  (session temporary tables, or a reused staging table), which has not been tried. `useStagingInsert: false`
  skips staging (12 ms on MySQL, 10 ms on Postgres for 1 row) but gives up the staged merge.
- **Large loads are bound by the server.** At 10,000 rows on Postgres, inserting into staging (258 ms) and
  merging (244 ms) are 95% of the 527 ms floor.
- **From 1,000 rows, autosql adds 10-30% to the floor**, mostly type inference and per-value conversion.
- **Avoid `useStagingInsert: false` for wide rows on SQL Server.** Past 2,098 values per statement (100 rows x 21
  columns) each value is inlined: 100 rows x 30 columns takes 2.6 s, against 0.1 s with staging. Lower `insertStack`, or
  use the staged default.
- **This is the floor for the default statement sequence, not for the hardware.** `bulkLoad: true` lowers it
  and stays opt-in. Since 4.2.0, staging on Postgres and SQL Server sends 1,000 rows per statement, not the 100 measured here.

## Reproducing

```bash
npm run db:up
npx tsc --outDir <dir>                                               # once per version to compare
node bench/load.js  --dist <dir> --dialect mysql --rows 1000 --samples 20
node bench/load.js  --dist <dir> --dialect mysql --rows 1000 --existing 100000 --samples 5
node bench/floor.js --dist <dir> --dialect mysql --rows 1000
node bench/phases.js --dist <dir> --dialect mysql                    # time per stage, by dataset shape
```

A build outside the repo needs `NODE_PATH=<repo>/node_modules`. Run one at a time: parallel runs share the
databases and distort each other. Use `127.0.0.1`, not `localhost`: Docker Desktop's IPv6 relay on Windows
adds ~40 ms to every 20-70 KB write.
