import { Database } from "../utils/testConfig";
import type { DatabaseConfig } from "../../src/config/types";

// The new column only had room for the new text. SQL Server cut a stored 2026-01-02 down to "2"; the others failed the load.
export const changeToTextSuite = (config: DatabaseConfig) => describe(`a column that turns into text (${config.sqlDialect})`, () => {
    const TABLE = "change_to_text";
    let db: any;
    beforeAll(async () => {
        db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
        await db.establishConnection();
        await db.createSchema("test_schema");
    });
    beforeEach(async () => { await db.runQuery(db.getDropTableQuery(TABLE)); });
    afterAll(async () => { await db.runQuery(db.getDropTableQuery(TABLE)); await db.closeConnection(); });

    test.each([
        ["a small number", 7, /^7$/],
        ["a negative number", -32000, /^-32000$/],
        ["a large number", -9007199254740991, /^-9007199254740991$/],
        ["a decimal", -12345.678, /^-12345\.678$/],
        ["a boolean", false, /^(false|0)$/],
        ["a date", "2026-01-02", /^2026-01-02/],
        ["a time", "13:14:15", /^13:14:15/],
        ["a datetime", "2026-01-02T03:04:05Z", /^2026-01-02 03:04:05/],
        ["a datetime with a fraction", "2026-01-02T03:04:05.123456Z", /^2026-01-02 03:04:05\.123456/],
    ])("%s already stored is kept whole", async (_name, stored, expected) => {
        expect((await db.autoSQL(TABLE, [{ id: 1, v: stored }], undefined, ["id"])).error).toBeUndefined();
        expect((await db.autoSQL(TABLE, [{ id: 2, v: "x" }], undefined, ["id"])).error).toBeUndefined();
        const { results } = await db.runQuery(`SELECT id, v FROM test_schema.${TABLE} ORDER BY id`);
        expect(results.map((r: { v: unknown }) => r.v)).toEqual([expect.stringMatching(expected), "x"]);
    });

    // Postgres calls the type "time without time zone", which autosql took for a different one.
    test("a time column can be loaded again", async () => {
        for (const [id, v] of [[1, "13:14:15"], [2, "14:15:16"]]) expect((await db.autoSQL(TABLE, [{ id, v }], undefined, ["id"])).error).toBeUndefined();
        expect((await db.autoSQLHandler.fetchTableMetadata(TABLE)).currentMetaData.v.type).toBe("time");
    });
});
