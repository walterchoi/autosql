import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";

export const largeStreamSuite = (config: DatabaseConfig) => describe(`a stream of more than 10,000 rows (${config.sqlDialect})`, () => {
    const TABLE = "large_stream", REF = `test_schema.${TABLE}`, ROWS = 11_000;
    const long = "注文 ".repeat(100).trim();
    let db: any;
    const run = async (sql: string): Promise<DataRow[]> => { const r = await db.runQuery(sql); expect(r.error).toBeUndefined(); return r.results; };
    const make = (offset: number, rare: Record<number, DataRow> = {}) => Array.from({ length: ROWS }, (_, i): DataRow => ({ id: offset + i, note: "short", qty: i % 9, ...rare[i] }));
    const start = async (options = {}) => {
        const stream: any = await db.openStream(TABLE, undefined, ["id"], options);
        return { stream, readAll: jest.spyOn(stream, "readAllStaged") };
    };
    const one = async (id: number) => (await run(`SELECT note, qty FROM ${REF} WHERE id = ${id}`))[0];

    beforeAll(async () => {
        db = Database.create({ ...config, schema: "test_schema", useWorkers: false, addTimestamps: false, updatePrimaryKey: false });
        await db.establishConnection();
        await db.createSchema("test_schema");
    });
    beforeEach(async () => { await db.runQuery(db.getDropTableQuery(TABLE)); });
    afterAll(async () => { await db.runQuery(db.getDropTableQuery(TABLE)); await db.closeConnection(); });

    test("rare values late in the load still shape the table, new or not, and not every row is read back", async () => {
        const { stream, readAll } = await start();
        await stream.write(make(0, { 10_500: { note: null }, 10_600: { note: long }, 10_700: { qty: 70_000 } }));
        expect(await stream.end()).toMatchObject({ success: true, stats: { rows: ROWS } });
        const again = await start();
        await again.stream.write(make(ROWS, { 10_500: { qty: null }, 10_600: { note: long + long }, 10_700: { qty: 12.5 } }));
        expect(await again.stream.end()).toMatchObject({ success: true, stats: { rows: ROWS } });

        expect(readAll).not.toHaveBeenCalled();
        expect(again.readAll).not.toHaveBeenCalled();
        expect(Number((await run(`SELECT COUNT(*) AS n FROM ${REF}`))[0].n)).toBe(2 * ROWS);
        expect(await one(10_500)).toMatchObject({ note: null });
        expect(await one(10_600)).toMatchObject({ note: long });
        expect(Number((await one(10_700)).qty)).toBe(70_000);
        expect(await one(ROWS + 10_500)).toMatchObject({ qty: null });
        expect(await one(ROWS + 10_600)).toMatchObject({ note: long + long });
        expect(Number((await one(ROWS + 10_700)).qty)).toBe(12.5);
    }, 60000);

    test("a value that a re-sent page replaced doesn't decide the type", async () => {
        const { stream, readAll } = await start({ sessionKey: "large" });
        await stream.write(make(0, { 10_900: { qty: "wrong" } }));
        await stream.write([{ id: 10_900, note: "fixed", qty: 5 }]);
        expect(await stream.end()).toMatchObject({ success: true, stats: { rows: ROWS } });
        expect(readAll).not.toHaveBeenCalled();
        expect((await db.autoSQLHandler.fetchTableMetadata(TABLE)).currentMetaData.qty.type).toMatch(/int/);
        expect(await one(10_900)).toMatchObject({ note: "fixed" });
    }, 60000);

    test.each(["stream", "autoSQL"])("large numbers without grouping stay numbers beside a decimal (%s)", async via => {
        const rows = [{ id: "1000", note: "a", qty: "12.5" }, { id: "2000000", note: "b", qty: "1234.56" }];
        if (via === "autoSQL") expect((await db.autoSQL(TABLE, rows, undefined, ["id"])).error).toBeUndefined();
        else {
            const { stream } = await start();
            await stream.write(rows);
            expect((await stream.end()).error).toBeUndefined();
        }
        const { id, qty } = (await db.autoSQLHandler.fetchTableMetadata(TABLE)).currentMetaData;
        expect([id.type, qty.type]).toEqual([expect.stringMatching(/int/), "decimal"]);
        expect(Number((await one(2000000)).qty)).toBe(1234.56);
    });

    test("no key is suggested for a table without one, because a repeat may not have been read", async () => {
        const report = (day: number, repeat = false) => Array.from({ length: ROWS }, (_, i): DataRow => ({ date: `2026-01-0${day}`, campaign: `c${repeat && i === ROWS - 1 ? 0 : i}`, clicks: i % 9 }));
        // dwh_created_at marks a table that autosql made.
        const first = await db.autoSQL(TABLE, report(1).slice(0, 50).map(row => ({ ...row, dwh_created_at: "2026-01-01T00:00:00Z" })));
        expect(first.warnings.join()).toMatch(/has no primary key/);
        const stream: any = await db.openStream(TABLE);
        const readAll = jest.spyOn(stream, "readAllStaged");
        await stream.write(report(2, true));
        const result = await stream.end();
        expect(result).toMatchObject({ success: true, stats: { rows: ROWS } });
        expect(readAll).not.toHaveBeenCalled();
        expect(result.warnings.join()).toMatch(/has no primary key/);
        expect(result.warnings.join()).not.toMatch(/primaryKey: \[/);
    }, 60000);

    test("a connection that drops while reading is made up for by reading everything", async () => {
        const { stream, readAll } = await start();
        await stream.write([{ id: 1, note: "a", qty: 1 }]);
        const broken = jest.spyOn(db, "queryStream").mockImplementation(async function* () { throw new Error("connection lost"); });
        try { expect(await stream.end()).toMatchObject({ success: true, affectedRows: 1 }); } finally { broken.mockRestore(); }
        expect(readAll).toHaveBeenCalledTimes(1);
    });
});
