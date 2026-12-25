// End-to-end load benchmark for one compiled build, in one fresh process.
//
//   node bench/load.js --dist dist --dialect pgsql --rows 1000 --samples 100 [--mode upsert|create]
//                      [--shape unique|plain] [--existing 100000] [--bulk] [--direct] [--label before]
//
// --existing N re-sends the last --rows rows of an N-row table: a small incremental page into a big table.
//
// To compare builds, compile each one (`npx tsc --outDir <dir>`) and alternate runs of the two.
// Prints one JSON line. `coldMs` is the process's first load, module loading excluded (`requireMs`).
const path = require("path");
const { CONFIGS, makeOrders, percentile } = require("./common");

const arg = (name, fallback) => { const i = process.argv.indexOf(`--${name}`); return i === -1 ? fallback : process.argv[i + 1]; };
const flag = (name) => process.argv.includes(`--${name}`);
const dist = path.resolve(arg("dist", "dist"));
const dialect = arg("dialect", "pgsql"), n = Number(arg("rows", 1000)), samples = Number(arg("samples", 20));
const mode = arg("mode", "upsert"), shape = arg("shape", "unique");
const TABLE = "bench_orders";

(async () => {
    const t0 = performance.now();
    const { Database } = require(path.join(dist, "index.js"));
    const requireMs = performance.now() - t0;
    const existing = Number(arg("existing", 0));
    const all = makeOrders(Math.max(n, existing), shape), rows = all.slice(-n);
    const db = Database.create({ ...CONFIGS[dialect], bulkLoad: flag("bulk"), useStagingInsert: !flag("direct") });
    const must = (r) => { if (!r.success) throw new Error(r.error); return r; };
    const drop = async () => must(await db.runQuery(db.dropTableQuery(TABLE)));
    const load = async () => {
        const t = performance.now();
        must(await db.autoSQL(TABLE, rows, undefined, ["id"]));
        return performance.now() - t;
    };
    await db.establishConnection();
    await drop();
    if (existing > 0) {
        const seed = Database.create({ ...CONFIGS[dialect], bulkLoad: true });
        await seed.establishConnection();
        must(await seed.autoSQL(TABLE, all, undefined, ["id"]));
        await seed.closeConnection();
    }
    const times = [];
    const coldMs = await load(); // creates the table, unless --existing seeded it
    if (mode === "create") {
        for (let i = 0; i < samples; i++) { await drop(); times.push(await load()); }
    } else {
        for (let i = 0; i < samples; i++) times.push(await load());
    }
    const count = must(await db.runQuery({ query: `SELECT COUNT(*) AS c FROM test_schema.${TABLE}`, params: [] })).results[0];
    if (Number(Object.values(count)[0]) !== all.length) throw new Error(`row count ${JSON.stringify(count)} != ${all.length}`);
    await drop();
    await db.closeConnection();
    const round = (x) => Math.round(x * 10) / 10;
    console.log(JSON.stringify({
        label: arg("label", path.basename(dist)), dialect, mode, shape, rows: n, ...(existing && { existing }), samples,
        p50: round(percentile(times, 50)), p99: samples >= 100 ? round(percentile(times, 99)) : null, max: round(Math.max(...times)),
        coldMs: round(coldMs), requireMs: round(requireMs),
        peakRssMb: Math.round(process.resourceUsage().maxRSS / 1024),
    }));
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
