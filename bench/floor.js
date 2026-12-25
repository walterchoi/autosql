// The floor for one upsert: bare drivers issuing only the statements autosql's documented default needs
// (introspect → clone staging → INSERT the rows in `insertStack` batches, in a transaction → merge, in a
// transaction → drop staging), with every statement and parameter prebuilt outside the timer. No
// inference, conversion or conflict check. Whatever autosql takes beyond this is its own overhead.
//
//   node bench/floor.js --dialect pgsql --rows 1000 --samples 100 [--shape unique|plain] [--dist dist]
const path = require("path");
const { CONFIGS, makeOrders, percentile } = require("./common");
const arg = (name, fallback) => { const i = process.argv.indexOf(`--${name}`); return i === -1 ? fallback : process.argv[i + 1]; };
const dialect = arg("dialect", "pgsql"), n = Number(arg("rows", 1000)), samples = Number(arg("samples", 20));
const TABLE = "bench_floor";

(async () => {
    const { Database } = require(path.resolve(arg("dist", "dist"), "index.js"));
    const db = Database.create(CONFIGS[dialect]);
    await db.establishConnection();
    const must = (r) => { if (!r.success) throw new Error(r.error); return r; };
    must(await db.runQuery(db.dropTableQuery(TABLE)));
    const rows = makeOrders(n, arg("shape", "unique"));
    // Record the statements a real upsert sends, then replay just the essential ones on the raw driver.
    must(await db.autoSQL(TABLE, rows, undefined, ["id"]));
    const recorded = [];
    const runTransaction = db.runTransaction.bind(db);
    db.runTransaction = (qs) => { recorded.push(...qs); return runTransaction(qs); };
    must(await db.autoSQL(TABLE, rows, undefined, ["id"]));
    db.runTransaction = runTransaction;
    const text = (q) => (typeof q === "string" ? q : q.query);
    const staging = recorded.filter((q) => text(q).includes("temp_staging__"));
    const isInsert = (q) => typeof q !== "string" && q.params?.length > 0;
    const clone = staging.find((q) => /^(CREATE TABLE|IF OBJECT_ID\(.*IS NULL)/s.test(text(q)));
    const inserts = staging.filter(isInsert);
    const merge = staging.find((q) => !isInsert(q) && /^\s*(INSERT INTO|MERGE)/.test(text(q)));
    const drop = db.dropTableQuery(`temp_staging__${TABLE}`);
    const introspect = db.getTableMetaDataQuery("test_schema", TABLE);
    if (!clone || !merge || inserts.length !== Math.ceil(n / 100)) throw new Error("could not identify the essential statements");

    // Raw driver calls: one pinned connection, so there is no pool checkout either.
    let send, begin, commit;
    if (dialect === "pgsql") {
        const c = await db.connection.connect();
        send = (q) => c.query(q.query, q.params?.length ? q.params : undefined);
        begin = () => c.query("BEGIN"); commit = () => c.query("COMMIT");
    } else if (dialect === "mysql") {
        const c = await db.connection.getConnection();
        send = (q) => c.query(q.query, q.params);
        begin = () => c.query("BEGIN"); commit = () => c.query("COMMIT");
    } else {
        const sql = require("mssql");
        let tx = null;
        send = (q) => {
            const r = tx ? new sql.Request(tx) : db.connection.request();
            (q.params ?? []).forEach((v, i) => r.input(`p${i}`, typeof v === "string" && v.length > 4000 ? sql.NVarChar(sql.MAX) : sql.NVarChar(4000), v));
            return q.params?.length ? r.query(q.query) : r.batch(q.query);
        };
        begin = async () => { tx = new sql.Transaction(db.connection); await tx.begin(); };
        commit = async () => { const t = tx; tx = null; await t.commit(); };
    }
    const phases = { introspect: [], clone: [], insert: [], merge: [], drop: [], total: [] };
    for (let i = 0; i <= samples; i++) {
        const marks = [performance.now()];
        const mark = () => marks.push(performance.now());
        await send(introspect); mark();
        await send(clone); mark();
        await begin(); for (const q of inserts) await send(q); await commit(); mark();
        await begin(); await send(merge); await commit(); mark();
        await send(drop); mark();
        if (i === 0) continue; // warm-up
        ["introspect", "clone", "insert", "merge", "drop"].forEach((k, j) => phases[k].push(marks[j + 1] - marks[j]));
        phases.total.push(marks[5] - marks[0]);
    }
    const rtt = [];
    for (let i = 0; i < 50; i++) { const t = performance.now(); await send({ query: "SELECT 1" }); rtt.push(performance.now() - t); }
    const round = (x) => Math.round(x * 10) / 10;
    must(await db.runQuery(db.dropTableQuery(TABLE)));
    console.log(JSON.stringify({ label: "floor", dialect, rows: n, samples, p50: round(percentile(phases.total, 50)), max: round(Math.max(...phases.total)), rttMs: round(percentile(rtt, 50)), phaseP50: Object.fromEntries(Object.entries(phases).filter(([k]) => k !== "total").map(([k, v]) => [k, round(percentile(v, 50))])) }));
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
