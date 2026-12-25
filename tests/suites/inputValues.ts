import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow, QueryResult } from "../../src/config/types";
import { escapeIdentifier } from "../../src/db/utils/escape";

// Ordinary values that used to fail, or were stored changed without an error. Every path must store the same thing.

type Load = (db: any, rows: DataRow[], key?: string[]) => Promise<QueryResult>;

export const inputValuesSuite = (config: DatabaseConfig) => describe(`input values (${config.sqlDialect})`, () => {
    const dialect = config.sqlDialect;
    const q = (n: string) => escapeIdentifier(n, dialect);
    const TABLE = "input_values";
    const ref = `${q("test_schema")}.${q(TABLE)}`;
    const opened: any[] = [];
    let admin: any;
    const open = async (extra: Partial<DatabaseConfig> = {}): Promise<any> => {
        const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, addTimestamps: false, ...extra });
        opened.push(db);
        await db.establishConnection();
        return db;
    };
    const drop = () => admin.runQuery(admin.getDropTableQuery(TABLE));
    const run = async (sql: string) => { const r = await admin.runQuery(sql); expect(r.error).toBeUndefined(); return r.results as DataRow[]; };
    const typeOf = async (column: string) => (await admin.getTableMetaData("test_schema", TABLE))[column].type;
    /** As UTC text, so the drivers' own Date conversion can't hide a shift. */
    const times = async (): Promise<string[]> => {
        const zoned = (await typeOf("at")) === "datetimetz";
        const text = dialect === "mysql" ? "DATE_FORMAT(at, '%Y-%m-%d %H:%i:%s.%f')"
            : dialect === "pgsql" ? `to_char(at${zoned ? " AT TIME ZONE 'UTC'" : ""}, 'YYYY-MM-DD HH24:MI:SS.US')`
            : `CONVERT(varchar(26), ${zoned ? "CAST(SWITCHOFFSET(at, '+00:00') AS datetime2)" : "CAST(at AS datetime2)"}, 121)`;
        return (await run(`SELECT ${text} AS a FROM ${ref} ORDER BY id`)).map(r => String(r.a).slice(0, 26).replace(/\.0+$/, ""));
    };
    const withIds = (values: unknown[], column = "at"): DataRow[] => values.map((v, i) => ({ id: i + 1, [column]: v }));

    const PATHS: [string, Partial<DatabaseConfig>, Load][] = [
        ["staged", {}, (db, rows, key = ["id"]) => db.autoSQL(TABLE, rows, undefined, key)],
        ["direct", { useStagingInsert: false }, (db, rows, key = ["id"]) => db.autoSQL(TABLE, rows, undefined, key)],
        ["stream", {}, async (db, rows, key = ["id"]) => { const s = await db.openStream(TABLE, undefined, key); await s.write(rows); return s.end(); }],
    ];

    beforeAll(async () => { admin = await open(); await admin.createSchema("test_schema"); });
    beforeEach(drop);
    // All but the first, which the suite keeps: Postgres runs out of connections when every suite holds its own.
    afterEach(async () => { await Promise.all(opened.splice(1).map(d => d.closeConnection())); });
    afterAll(async () => { await drop(); await Promise.all(opened.map(d => d.closeConnection())); });

    describe.each(PATHS)("%s", (label, options, load) => {
        const ok = async (rows: DataRow[], extra: Partial<DatabaseConfig> = {}) => {
            const r = await load(await open({ ...options, ...extra }), rows);
            expect(r.error).toBeUndefined();
        };

        test("fractional seconds are kept, with or without a zone", async () => {
            await ok(withIds(["2026-01-01 10:00:00.123456", "2026-01-02T11:00:00.75", "2026-01-03 12:00:00"]));
            expect(await times()).toEqual(["2026-01-01 10:00:00.123456", "2026-01-02 11:00:00.750000", "2026-01-03 12:00:00"].map(t => dialect === "sqlserver" ? t.replace(".123456", ".1234560").slice(0, 26) : t));
            await drop();
            await ok(withIds(["2026-01-01T10:00:00.123456Z", "2026-01-02T11:00:00.75Z"]));
            expect((await times()).map(t => t.slice(0, 22))).toEqual(["2026-01-01 10:00:00.12", "2026-01-02 11:00:00.75"]);
        });

        test("an offset changes the stored instant", async () => {
            await ok(withIds(["2026-01-01T10:00:00+05:00", "2026-01-02T11:00:00-03:00"]));
            expect(await times()).toEqual(["2026-01-01 05:00:00", "2026-01-02 14:00:00"]);
        });

        test("a column without fractions cuts them, never rounding into the next second", async () => {
            const type = { mysql: "DATETIME", pgsql: "TIMESTAMP(0)", sqlserver: "DATETIME2(0)" }[dialect];
            await run(`CREATE TABLE ${ref} (id INT NOT NULL PRIMARY KEY, at ${type} NULL)`);
            await ok(withIds(["2026-01-01 23:59:59.75"]));
            expect(await times()).toEqual(["2026-01-01 23:59:59"]);
        });

        test("JavaScript Date values are stored as the instant they are", async () => {
            await ok(withIds([new Date("2026-01-01T10:00:00.123Z"), new Date("2026-01-02T11:00:00Z")]));
            expect(await times()).toEqual(["2026-01-01 10:00:00.123", "2026-01-02 11:00:00"].map(t => t.includes(".") ? t + "000" : t));
        });

        test.each([
            ["day first, settled by another row", { at: ["03/04/2026", "26/03/2026"] }, ["2026-04-03", "2026-03-26"]],
            ["month first, settled by another row", { at: ["03/04/2026", "03/26/2026"] }, ["2026-03-04", "2026-03-26"]],
            ["day first, settled by another column", { at: ["03/04/2026", "05/06/2026"], other: ["26/03/2026", "01/02/2026"] }, ["2026-04-03", "2026-06-05"]],
        ])("dates: %s", async (_name, columns: { at: string[]; other?: string[] }, expected) => {
            await ok(columns.at.map((at, i) => ({ id: i + 1, at, ...(columns.other && { other: columns.other[i] }) })));
            expect(await typeOf("at")).toBe("date");
            expect(await times()).toEqual(expected.map(d => `${d} 00:00:00`));
        });

        test("dates whose order nothing settles, or that conflict, stay as text", async () => {
            for (const values of [["03/04/2026", "05/06/2026"], ["26/03/2026", "03/26/2026"]]) {
                await drop();
                await ok(withIds(values));
                expect(await typeOf("at")).toBe("varchar");
                expect((await run(`SELECT at FROM ${ref} ORDER BY id`)).map(r => r.at)).toEqual(values);
            }
        });

        test("a column's own evidence beats another column's", async () => {
            await ok([{ id: 1, at: "03/04/2026", us: "03/26/2026" }, { id: 2, at: "26/03/2026", us: "01/02/2026" }]);
            expect(await times()).toEqual(["2026-04-03 00:00:00", "2026-03-26 00:00:00"]);
            expect(await typeOf("us")).toBe("date");
        });

        test("dateOrder settles it, and refuses a date that doesn't fit", async () => {
            await ok(withIds(["03/04/2026"]), { dateOrder: "DMY" });
            expect(await times()).toEqual(["2026-04-03 00:00:00"]);
            const r = await load(await open({ ...options, dateOrder: "MDY" }), withIds(["26/03/2026"]));
            expect(r.success).toBe(false);
            expect(r.error).toMatch(/dateOrder/);
            expect(await times()).toEqual(["2026-04-03 00:00:00"]);
        });

        test("an unsettled date going into a date column fails clearly", async () => {
            await run(`CREATE TABLE ${ref} (id INT NOT NULL PRIMARY KEY, at DATE NULL)`);
            const r = await load(await open(options), withIds(["03/04/2026"]));
            expect(r.success).toBe(false);
            expect(r.error).toMatch(/dateOrder/);
            expect(await run(`SELECT id FROM ${ref}`)).toEqual([]);
            expect(await typeOf("at")).toBe("date");
        });

        test("nested objects are stored as JSON", async () => {
            await ok(withIds([{ city: "A" }, { city: "B" }, { city: "C" }], "addr"));
            const rows = await run(`SELECT addr FROM ${ref} ORDER BY id`);
            expect(rows.map(r => typeof r.addr === "string" ? JSON.parse(r.addr) : r.addr)).toEqual([{ city: "A" }, { city: "B" }, { city: "C" }]);
        });

        test("later loads store nested objects and lists as JSON too", async () => {
            const nested = [{ id: 1, addr: { city: "A" }, list: [1, 2] }, { id: 2, addr: { city: "B" }, list: [3] }];
            await ok(nested);
            await ok([{ id: 3, addr: { city: "a much longer city name" }, list: [{ a: 1 }, 5, 6, 7, 8, 9] }]);
            const rows = await run(`SELECT addr, list FROM ${ref} WHERE id = 3`);
            const parse = (v: unknown) => typeof v === "string" ? JSON.parse(v) : v;
            expect([rows[0].addr, rows[0].list].map(parse)).toEqual([{ city: "a much longer city name" }, [{ a: 1 }, 5, 6, 7, 8, 9]]);
        });

        test("an object too long for a text column fails, and is never stored as [object Object]", async () => {
            await ok([{ id: 1, note: "short" }]);
            const r = await load(await open(options), [{ id: 2, note: { was: "text", now: "an object that is longer" } }]);
            expect(r.success).toBe(label === "stream");
            expect((await run(`SELECT note FROM ${ref}`)).map(r => String(r.note)).join()).not.toContain("[object");
        });

        test("a small first id doesn't stop larger ones later", async () => {
            await ok([{ id: 1, v: "a" }, { id: 2, v: "b" }]);
            await ok([{ id: 40000, v: "c" }]);
            await ok([{ id: 5_000_000_000, v: "d" }]);
            expect((await run(`SELECT id FROM ${ref} ORDER BY id`)).map(r => Number(r.id))).toEqual([1, 2, 40000, 5_000_000_000]);
        });

        test("a declared key that looks like a decimal keeps its text", async () => {
            await ok([{ id: "1.1", v: 1 }, { id: "1.2", v: 2 }]);
            await ok([{ id: "1.10", v: 3 }]);
            expect((await run(`SELECT id, v FROM ${ref} ORDER BY v`)).map(r => [r.id, Number(r.v)])).toEqual([["1.1", 1], ["1.2", 2], ["1.10", 3]]);
        });

        test("European numbers mean the same on every path", async () => {
            await ok(withIds(["1.234.567", "1.234"], "n"));
            expect((await run(`SELECT n FROM ${ref} ORDER BY id`)).map(r => Number(r.n))).toEqual([1234567, 1234]);
        });
    });

    test("without a key, a nested object never becomes one", async () => {
        const r = await (await open()).autoSQL(TABLE, [{ addr: { city: "A" } }, { addr: { city: "B" } }]);
        expect(r.error).toBeUndefined();
        expect((await admin.getTableMetaData("test_schema", TABLE)).addr.primary).toBe(false);
    });

    test("dates stay settled across chunks", async () => {
        async function* chunks() {
            yield withIds(["26/03/2026"]);
            yield [{ id: 2, at: "03/04/2026" }];
        }
        expect((await (await open()).autoSQLChunked(TABLE, chunks(), undefined, ["id"])).error).toBeUndefined();
        expect(await times()).toEqual(["2026-03-26 00:00:00", "2026-04-03 00:00:00"]);
    });

    if (dialect === "sqlserver") test("an existing small integer key fails with the steps to fix it", async () => {
        await run(`CREATE TABLE ${ref} (id TINYINT NOT NULL PRIMARY KEY, v INT)`);
        const r = await (await open()).autoSQL(TABLE, [{ id: 40000, v: 1 }], undefined, ["id"]);
        expect(r.success).toBe(false);
        expect(r.error).toMatch(/primary key[\s\S]*DROP CONSTRAINT[\s\S]*ALTER COLUMN[\s\S]*ADD PRIMARY KEY/);
    });
});
