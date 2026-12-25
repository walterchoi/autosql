import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow, QueryResult } from "../../src/config/types";
import { escapeIdentifier } from "../../src/db/utils/escape";

// An explicit null clears the stored value. A field that wasn't sent keeps it, because a column deleted at the source
// may survive only here. Missing and null used to be stored alike, and a missing required column failed the load.

type Load = (db: any, rows: DataRow[]) => Promise<QueryResult>;

export const absentFieldsSuite = (config: DatabaseConfig) => describe(`missing fields and nulls (${config.sqlDialect})`, () => {
    const q = (n: string) => escapeIdentifier(n, config.sqlDialect);
    const TABLE = "absent_fields", HISTORY = `${TABLE}__history`, REJECTS = `${TABLE}_rejects`;
    const ref = (t: string) => `${q("test_schema")}.${q(t)}`;
    const opened: any[] = [];
    let admin: any, session = 0;
    const open = async (extra: Partial<DatabaseConfig> = {}): Promise<any> => {
        const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, ...extra });
        opened.push(db);
        await db.establishConnection();
        return db;
    };
    const run = async (sql: string) => { const r = await admin.runQuery(sql); expect(r.error).toBeUndefined(); return r.results as DataRow[]; };
    const stored = async () => (await run(`SELECT id, city, v FROM ${ref(TABLE)} ORDER BY id`))
        .map(r => [Number(r.id), r.city, r.v === null ? null : Number(r.v)]);
    const drop = async () => { for (const t of [TABLE, HISTORY, REJECTS]) await admin.runQuery(admin.getDropTableQuery(t)); };

    const viaAutoSQL: Load = (db, rows) => db.autoSQL(TABLE, rows, undefined, ["id"]);
    const viaStream = (resumable: boolean): Load => async (db, rows) => {
        const s = await db.openStream(TABLE, undefined, ["id"], resumable ? { sessionKey: `absent-${process.pid}-${session++}` } : undefined);
        for (const row of rows) await s.write([row]).catch(async (e: Error) => { if (resumable) throw e; }); // a plain stream fixes its columns
        return s.end();
    };
    const wholeStream: Load = async (db, rows) => { const s = await db.openStream(TABLE, undefined, ["id"]); await s.write(rows); return s.end(); };
    const viaChunks: Load = (db, rows) => {
        async function* chunks() { yield rows.slice(0, 1); if (rows.length > 1) yield rows.slice(1); }
        return db.autoSQLChunked(TABLE, chunks(), undefined, ["id"]);
    };
    const PATHS: [string, Partial<DatabaseConfig>, Load][] = [
        ["staged", {}, viaAutoSQL],
        ["staged with history", { addHistory: true, historyTables: [TABLE] }, viaAutoSQL],
        ["staged bulk", { bulkLoad: true }, viaAutoSQL],
        ["direct", { useStagingInsert: false }, viaAutoSQL],
        ["chunked", {}, viaChunks],
        ["stream", {}, wholeStream],
        ["resumable stream", {}, viaStream(true)],
    ];
    const SEED = [{ id: 1, city: "Perth", v: 1 }, { id: 2, city: "Paris", v: 2 }];
    const load = async (l: Load, db: any, rows: DataRow[]) => { const r = await l(db, rows); expect(r.error).toBeUndefined(); return r; };

    beforeAll(async () => { admin = await open(); await admin.createSchema("test_schema"); });
    // All but the first, which the suite keeps: Postgres runs out of connections when every suite holds its own.
    afterEach(async () => { await Promise.all(opened.splice(1).map(d => d.closeConnection())); });
    afterAll(async () => { await drop(); await Promise.all(opened.map(d => d.closeConnection())); });

    describe.each(PATHS)("%s", (label, options, via) => {
        // Made by autoSQL, so city and dwh_created_at are NOT NULL.
        beforeEach(async () => { await drop(); await load(viaAutoSQL, admin, SEED); });

        test("a field missing from some rows keeps the stored value", async () => {
            await load(via, await open(options), [{ id: 1, v: 9 }, { id: 2, city: "Rome", v: 8 }, { id: 3, v: 3 }]);
            expect(await stored()).toEqual([[1, "Perth", 9], [2, "Rome", 8], [3, null, 3]]);
        });

        test("a field missing from every row leaves the column alone, even a required one", async () => {
            await load(via, await open(options), [{ id: 1, v: 9 }, { id: 3, v: 3 }]);
            expect(await stored()).toEqual([[1, "Perth", 9], [2, "Paris", 2], [3, null, 3]]);
        });

        test("null clears the value, alone or beside rows that lack the field", async () => {
            const db = await open(options);
            await load(via, db, [{ id: 1, city: null, v: 9 }]);
            expect(await stored()).toEqual([[1, null, 9], [2, "Paris", 2]]);
            // MySQL history is keyed to the second, so it can't hold two changes to one row within it.
            if (label === "staged with history" && config.sqlDialect === "mysql") await new Promise(r => setTimeout(r, 1100));
            await load(via, db, [{ id: 1, city: "Oslo", v: 1 }]);
            if (label === "staged with history" && config.sqlDialect === "mysql") await new Promise(r => setTimeout(r, 1100));
            await load(via, db, [{ id: 2, city: null, v: 8 }, { id: 1, v: 7 }]);
            expect(await stored()).toEqual([[1, "Oslo", 7], [2, null, 8]]);
        });

        test("a text key works too, in a table with another collation", async () => {
            await drop();
            const text = { mysql: "VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_swedish_ci", pgsql: "VARCHAR(20)", sqlserver: "NVARCHAR(20) COLLATE Latin1_General_BIN2" }[config.sqlDialect];
            await run(`CREATE TABLE ${ref(TABLE)} (id ${text} NOT NULL PRIMARY KEY, city VARCHAR(20) NULL, v INT NULL)`);
            await run(`INSERT INTO ${ref(TABLE)} (id, city, v) VALUES ('k1', 'Perth', 1), ('k2', 'Paris', 2)`);
            await load(via, await open({ ...options, addTimestamps: false }), [{ id: "k1", v: 9 }, { id: "k2", city: "Rome", v: 8 }]);
            expect((await run(`SELECT id, city, v FROM ${ref(TABLE)} ORDER BY id`)).map(r => [r.id, r.city, Number(r.v)])).toEqual([["k1", "Perth", 9], ["k2", "Rome", 8]]);
        });

        test("absentFields 'null' stores null for a field missing from some rows", async () => {
            await load(via, await open({ ...options, absentFields: "null" }), [{ id: 2, city: "Rome", v: 8 }, { id: 1, v: 9 }]);
            expect(await stored()).toEqual([[1, null, 9], [2, "Rome", 8]]);
        });

        test("excludeBlankColumns ignores a column that is null in every row", async () => {
            await load(via, await open({ ...options, excludeBlankColumns: true }), [{ id: 1, city: null, v: 9 }]);
            expect(await stored()).toEqual([[1, "Perth", 9], [2, "Paris", 2]]);
        });

        if (label === "staged with history") test("history records real changes only", async () => {
            const db = await open(options);
            await load(via, db, [{ id: 1, v: 1 }]);
            await load(via, db, [{ id: 1, v: 1 }, { id: 2, city: "Rome", v: 2 }]);
            const rows = await run(`SELECT id, city FROM ${ref(HISTORY)}`);
            expect(rows.map(r => [Number(r.id), r.city])).toEqual([[2, "Paris"]]);
        });

        if (label === "resumable stream" || (config.sqlDialect === "mysql" && label === "staged")) {
            test("a key sent twice keeps what each row supplied", async () => {
                await load(via, await open(options), [{ id: 1, city: "Oslo" }, { id: 1, v: 7 }, { id: 2, v: 5 }]);
                expect(await stored()).toEqual([[1, "Oslo", 7], [2, "Paris", 5]]);
            });
        }

        if (label === "direct" || label === "staged" || label === "staged with history") {
            test("the per-row fallback follows the same rules, and keeps autosql's own columns", async () => {
                await run(`ALTER TABLE ${ref(TABLE)} ADD CONSTRAINT absent_fields_ck CHECK (v < 100)`);
                const db = await open({ ...options, rejectedRowsTable: REJECTS });
                await load(via, db, [{ id: 1, v: 50 }, { id: 2, city: "Rome", v: 60 }, { id: 3, v: 120 }]);
                expect(await stored()).toEqual([[1, "Perth", 50], [2, "Rome", 60]]);
            });
        }
    });

    test("a column made nullable keeps its exact type, and its index", async () => {
        await drop();
        const type = { mysql: "INT UNSIGNED", pgsql: "NUMERIC(9,3)", sqlserver: "NUMERIC(9,3)" }[config.sqlDialect];
        await run(`CREATE TABLE ${ref(TABLE)} (id INT NOT NULL PRIMARY KEY, city VARCHAR(33) NOT NULL, v ${type} NOT NULL)`);
        await run(`CREATE INDEX absent_v ON ${ref(TABLE)} (v)`);
        await run(`CREATE INDEX absent_city ON ${ref(TABLE)} (city)`);
        await run(`INSERT INTO ${ref(TABLE)} (id, city, v) VALUES (1, 'Perth', ${config.sqlDialect === "mysql" ? "4000000000" : "123456.789"})`);
        await load(viaAutoSQL, await open({ addTimestamps: false }), [{ id: 2 }]);
        const cols = await run(`SELECT column_name AS name, is_nullable AS nullable, character_maximum_length AS len, numeric_precision AS p, numeric_scale AS s${config.sqlDialect === "mysql" ? ", column_type AS t" : ""} FROM information_schema.columns WHERE table_schema = 'test_schema' AND table_name = '${TABLE}'`);
        const col = (n: string) => cols.find(c => c.name === n) as DataRow;
        expect([col("city").nullable, Number(col("city").len)]).toEqual(["YES", 33]);
        expect(col("v").nullable).toBe("YES");
        if (config.sqlDialect === "mysql") expect(col("v").t).toBe("int unsigned");
        else expect([Number(col("v").p), Number(col("v").s)]).toEqual([9, 3]);
        await run(`DROP INDEX absent_v${config.sqlDialect === "pgsql" ? "" : ` ON ${ref(TABLE)}`}`.replace("absent_v", config.sqlDialect === "pgsql" ? `${q("test_schema")}.absent_v` : "absent_v"));
    });

    test("result.metaData still describes a column the load left out", async () => {
        await drop();
        const db = await open();
        await load(viaAutoSQL, db, SEED);
        const second = await load(viaAutoSQL, db, [{ id: 1, v: 5 }]);
        expect(second.metaData?.city).toMatchObject({ type: "varchar", allowNull: true });
        const third = await db.autoSQL(TABLE, [{ id: 1, city: "Oslo", v: 6 }], undefined, ["id"], { existingSchema: second.metaData });
        expect(third.error).toBeUndefined();
        expect(await stored()).toEqual([[1, "Oslo", 6], [2, "Paris", 2]]);
    });
});
