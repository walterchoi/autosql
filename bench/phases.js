// Where one autoSQL upsert spends its time, by stage, across dataset shapes.
//
//   node bench/phases.js --dist dist --dialect pgsql [--shapes narrow,wide,...] [--ms 4000]
//
// Stages are timed from outside by wrapping the compiled build's own functions, so the same script works
// on any version. Statement stages are wall time inside the driver, server work included. `other` is
// what no wrapper covers: placeholder text, promise scheduling, pool checkout.
const path = require("path");
const { CONFIGS, percentile } = require("./common");

const arg = (name, fallback) => { const i = process.argv.indexOf(`--${name}`); return i === -1 ? fallback : process.argv[i + 1]; };
const dist = path.resolve(arg("dist", "dist")), dialect = arg("dialect", "pgsql"), budgetMs = Number(arg("ms", 4000));
const TABLE = "bench_phases";

const cell = {
    int: (i) => i % 5000, dec: (i) => ((i * 7919) % 100000) / 100, bool: (i) => i % 3 === 0,
    date: (i) => `2026-0${1 + (i % 9)}-15`, ts: (i) => `2026-01-${String(1 + (i % 28)).padStart(2, "0")}T0${i % 10}:00:00Z`,
    cat: (i) => `status-${i % 12}`, uniqTs: (i) => new Date(1767225600000 + i * 1000).toISOString(),
    json: (i) => ({ tags: ["a", "b", i % 7], nested: { n: i % 100 } }), long: (i) => `${i % 50} ` + "lorem ipsum dolor sit amet ".repeat(35),
};
/** rows × columns. `kinds` cycles over the non-key columns; `strings` delivers every value as text, like a CSV. */
const shape = (rows, cols, kinds, strings = false) => () => Array.from({ length: rows }, (_, i) => {
    const row = { id: strings ? String(100000 + i) : 100000 + i };
    for (let c = 1; c < cols; c++) {
        const kind = kinds[(c - 1) % kinds.length], v = cell[kind](i + c);
        row[`${kind}_${c}`] = strings && typeof v !== "object" ? String(v) : v;
    }
    return row;
});
const MIXED = ["int", "dec", "cat", "date", "ts", "bool"];
const SHAPES = {
    "1x8": shape(1, 8, MIXED), "1x60": shape(1, 60, MIXED), "100x8": shape(100, 8, MIXED), "100x60": shape(100, 60, MIXED),
    "5000x3": shape(5000, 3, MIXED), "5000x8": shape(5000, 8, MIXED), "5000x8-csv": shape(5000, 8, MIXED, true),
    "2000x60": shape(2000, 60, MIXED), "5000x8-timestamps": shape(5000, 8, ["uniqTs"]),
    "2000x8-json": shape(2000, 8, ["json", "int"]), "2000x8-longtext": shape(2000, 8, ["long", "int"]),
};

const totals = {};
let depth = 0, childMs = 0;
/** Exclusive (self) time of a synchronous function, so nested wrapped calls aren't counted twice. */
function wrapSync(module, name, stage) {
    const original = module[name];
    if (typeof original !== "function") return;
    module[name] = function (...args) {
        const outer = childMs; childMs = 0; depth++;
        const t = performance.now();
        try { return original.apply(this, args); } finally {
            const took = performance.now() - t;
            totals[stage] = (totals[stage] ?? 0) + took - childMs;
            childMs = outer + took; depth--;
        }
    };
}
const statementStage = (sql) =>
    /INFORMATION_SCHEMA|pg_attribute|pg_index|sys\.indexes|information_schema/.test(sql) && !/temp_staging__/.test(sql) ? "db: introspect"
        : /SELECT COUNT\(\*\) FROM|SUM\(CASE WHEN/.test(sql) && /temp_staging__/.test(sql) ? "db: conflict check"
        : /^\s*(START|BEGIN|COMMIT)/.test(sql) && sql.length < 30 ? "db: start/commit"
        : /INSERT INTO \S*temp_staging__/.test(sql) ? "db: insert staging"
        : /(INSERT INTO|MERGE INTO)/.test(sql) ? "db: merge" : "db: staging ddl";

(async () => {
    const load = (f) => require(path.join(dist, f));
    // Patch before index.js loads the modules that call these through their namespace.
    wrapSync(load("helpers/numberFormat.js"), "resolveDatasetSeparators", "cpu: separators");
    wrapSync(load("helpers/keys.js"), "predictIndexes", "cpu: key search");
    const { Database } = load("index.js");
    const metadata = load("helpers/metadata.js");
    wrapSync(metadata, "getMetaData", "cpu: infer types"); // runs synchronously up to its last await
    const db = Database.create(CONFIGS[dialect]);
    await db.establishConnection();
    const execute = db.executeQuery.bind(db);
    let dbMs = 0;
    const timed = async (sql, fn) => {
        const t = performance.now();
        try { return await fn(); } finally {
            const took = performance.now() - t, stage = statementStage(sql);
            totals[stage] = (totals[stage] ?? 0) + took; dbMs += took;
        }
    };
    db.executeQuery = (q, client) => timed(typeof q === "string" ? q : q.query, () => execute(q, client));
    if (db.executeTransactionScript) {
        const script = db.executeTransactionScript.bind(db);
        db.executeTransactionScript = (qs, client) => timed(qs.map((q) => q.query).find((q) => /INSERT/.test(q)) ?? "ddl", () => script(qs, client));
    }
    wrapSync(db.autoSQLHandler, "autoInsertData", "cpu: bind + statement text");

    for (const name of arg("shapes", Object.keys(SHAPES).join(",")).split(",")) {
        const rows = SHAPES[name]();
        const run = async () => { const r = await db.autoSQL(TABLE, rows, undefined, ["id"]); if (!r.success) throw new Error(`${name}: ${r.error}`); };
        await db.runQuery(db.dropTableQuery(TABLE));
        for (let i = 0; i < 3; i++) await run();
        const samples = [], began = performance.now();
        while (samples.length < 3 || (performance.now() - began < budgetMs && samples.length < 60)) {
            for (const k of Object.keys(totals)) delete totals[k];
            const t = performance.now();
            await run();
            const total = performance.now() - t;
            samples.push({ total, ...totals, other: total - Object.values(totals).reduce((a, b) => a + b, 0) });
        }
        const stages = [...new Set(samples.flatMap((s) => Object.keys(s)))].filter((k) => k !== "total");
        const p50 = (k) => Math.round(percentile(samples.map((s) => s[k] ?? 0), 50) * 10) / 10;
        console.log(JSON.stringify({ label: arg("label", path.basename(dist)), dialect, shape: name, n: samples.length, total: p50("total"),
            stages: Object.fromEntries(stages.map((k) => [k, p50(k)]).sort((a, b) => b[1] - a[1])) }));
    }
    await db.runQuery(db.dropTableQuery(TABLE));
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
