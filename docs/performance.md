# Performance

Measured 2026-12-25 on one Windows 11 machine (24 threads, Node 26) against the Docker databases in
`tests/docker-init`. "Before" is commit `e5a71e0`. Absolute times will differ elsewhere; compare ratios.

## End-to-end upsert (`autoSQL` defaults, median ms)

Nine columns with one unique column besides the key. **Floor** is the bare driver replaying only the
statements the default staging load needs, prebuilt, with no inference, conversion or conflict check.

| Rows | Postgres before / after / floor | MySQL before / after / floor | SQL Server before / after / floor |
|---|---|---|---|
| 1 | 40 / 26 / 23 | 83 / 67 / 59 | 124 / 91 / 75 |
| 100 | 53 / 29 / 25 | 99 / 72 / 58 | 509 / 105 / 80 |
| 1,000 | 326 / 95 / 76 | 658 / 169 / 135 | 4,064 / 204 / 124 |
| 10,000 | 15,019 / 691 / 656 | 44,505 / 979 / 636 | 51,247 / 802 / 616 |
| 1,000 into a 100,000-row table | 7,534 / 155 / – | 42,268 / 153 / – | 17,625 / 213 / – |

Creating a 100-row table: 84 → 46 (Postgres), 233 → 168 (MySQL), 530 → 161 (SQL Server). 100,000 rows on
Postgres now take 6.9 s; there is no "before" figure, because the old check would have run for many minutes.

p99 (100 samples) at 1 row: 54 → 34, 108 → 88, 292 → 187. The "before" figures for the last two rows are
single runs. First load in a fresh process, 1 row: 122 → 86, 375 → 250, 436 → 368. Peak memory is about
level, except SQL Server at 10,000 rows (130 → 192 MB, over 7 loads rather than 1).

## Where the time goes, by dataset shape

Median ms after the changes (`bench/phases.js`, rows x columns). "Staging" is creating and dropping the
staging table plus START/COMMIT; "catalog" is introspection plus the unique-conflict check; "CPU" is
autosql's own inference, conversion and overhead.

| Shape | Postgres: total = staging + insert + merge + catalog + CPU | MySQL | SQL Server |
|---|---|---|---|
| 1 x 8 | 27 = 13 + 2 + 4 + 9 + 0 | 70 = 58 + 1 + 1 + 6 + 1 | 97 = 32 + 4 + 14 + 21 + 23 |
| 1 x 60 | 53 = 14 + 2 + 5 + 33 + 0 | 86 = 67 + 2 + 2 + 11 + 3 | 216 = 34 + 7 + 81 + 42 + 26 |
| 100 x 8 | 28 = 13 + 4 + 4 + 7 + 0 | 80 = 63 + 3 + 3 + 6 + 4 | 109 = 30 + 6 + 14 + 31 + 26 |
| 100 x 60 | 75 = 16 + 11 + 18 + 21 + 7 | 120 = 70 + 15 + 5 + 15 + 15 | 233 = 32 + 16 + 50 + 80 + 32 |
| 5,000 x 8 | 359 = 23 + 139 + 145 + 15 + 37 | 480 = 77 + 243 + 99 + 34 + 41 | 458 = 28 + 186 + 81 + 95 + 63 |
| 5,000 x 8, all text | 418 = 18 + 124 + 184 + 16 + 75 | 584 = 76 + 243 + 134 + 51 + 90 | 517 = 28 + 190 + 92 + 104 + 105 |
| 5,000 x 8, distinct timestamps | 533 = 25 + 151 + 231 + 22 + 105 | 746 = 88 + 250 + 103 + 75 + 226 | 711 = 34 + 217 + 98 + 254 + 135 |
| 2,000 x 60 | 605 = 28 + 127 + 322 + 45 + 89 | 718 = 100 + 317 + 111 + 95 + 102 | 924 = 31 + 235 + 105 + 413 + 126 |
| 2,000 x 8, long text | 394 = 29 + 237 + 88 + 14 + 12 | 821 = 181 + 505 + 91 + 21 + 15 | 835 = 29 + 519 + 131 + 97 + 54 |

Stages are separate medians, so they don't add up exactly. Large shapes are 3-5 samples.

## The bound

A staged upsert needs at least 9 round trips: introspect, clone, START/INSERT/COMMIT, START/merge/COMMIT and
drop. COMMIT can't share a message with the rows it commits: if the connection dropped, the server could
commit alone and the retry would store the rows twice.

| 1 row | 9 x round trip | + server work | = floor | autosql |
|---|---|---|---|---|
| Postgres | 9 x 1.1 = 10 | 13 | 23 | 26 |
| MySQL | 9 x 1 = 9 | 50, nearly all durable staging DDL | 59 | 67 |
| SQL Server | 9 x 3.8 = 34 | 41 | 75 | 91 |

- **Small loads are bound by round trips and staging DDL.** Going lower needs a different staging design
  (session temporary tables, or a reused staging table), which has not been tried. `useStagingInsert: false`
  skips staging (8 ms on MySQL, 11 ms on Postgres for 1 row) but gives up the staged merge.
- **Large loads are bound by the server.** At 10,000 rows on Postgres, inserting into staging (294 ms) and
  merging (344 ms) are 97% of the 656 ms floor, and autosql is within about 5% of it.
- **MySQL and SQL Server keep a 13-65% gap**, mostly the unique-conflict check and per-value conversion.
- **Avoid `useStagingInsert: false` for wide rows on SQL Server.** Past 2,098 values per statement (100 rows x 21
  columns) each value is inlined: 100 rows x 30 columns takes ~9 s, as it did before. Lower `insertStack`, or
  use the staged default.
- **This is the floor for the default statement sequence, not for the hardware.** `bulkLoad: true` and a
  larger `insertStack` lower it; both stay opt-in.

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
