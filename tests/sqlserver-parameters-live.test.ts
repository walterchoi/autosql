import { Database } from "../src/db/database";
import type { DataRow } from "../src/config/types";
import { SQLSERVER_TEST_CONFIG } from "./utils/allDialects";

// SQL Server binds string parameters at one fixed width so its plans are reused, via sp_executesql, which
// allows 2,100 parameters and 4,000 characters per nvarchar(n). Loads beyond either limit must still work.
describe("SQL Server parameter limits (live)", () => {
    const TABLE = "ss_parameter_limits";
    let db: Database;
    beforeAll(async () => {
        db = Database.create({ ...SQLSERVER_TEST_CONFIG, useWorkers: false });
        await db.establishConnection();
        await db.createSchema("test_schema");
    });
    afterEach(async () => {
        await db.closeConnection();
        db = Database.create({ ...SQLSERVER_TEST_CONFIG, useWorkers: false }); // back to the staged default
        await db.establishConnection();
    });
    beforeEach(async () => { await db.runQuery(db.dropTableQuery(TABLE)); });
    afterAll(async () => { await db.runQuery(db.dropTableQuery(TABLE)); await db.closeConnection(); });

    const roundTrip = async (rows: DataRow[]) => {
        const loaded = await db.autoSQL(TABLE, rows, undefined, ["id"]);
        expect(loaded.error).toBeUndefined();
        const read = await db.runQuery({ query: `SELECT * FROM test_schema.${TABLE} ORDER BY id`, params: [] });
        return read.results ?? [];
    };

    test.each([
        ["staged, under the limit", 10, true], ["staged, over it", 40, true],
        ["direct MERGE, under the limit", 10, false], ["direct MERGE, over it", 30, false],
    ])("100 rows load: %s (%i columns)", async (_name, columns, useStagingInsert) => {
        await db.closeConnection();
        db = Database.create({ ...SQLSERVER_TEST_CONFIG, useWorkers: false, useStagingInsert });
        await db.establishConnection();
        const rows = Array.from({ length: 100 }, (_, i) => Object.fromEntries([["id", i + 1], ...Array.from({ length: columns - 1 }, (_c, c) => [`c${c}`, `v${i}-${c}`])]) as DataRow);
        const read = await roundTrip(rows);
        expect(read).toHaveLength(100);
        expect(read[99]).toMatchObject(rows[99]);
    }, 120_000); // the over-limit MERGE inlines every value and takes ~9 s alone, several times that on a busy machine

    test("a wide staged batch still loads when array binding is refused", async () => {
        const refused = jest.spyOn(db, "getArrayInsertBuilder").mockResolvedValue(null);
        const rows = Array.from({ length: 100 }, (_, i) => Object.fromEntries(Array.from({ length: 45 }, (_c, c) => c === 0 ? ["id", i + 1] : [`c${c}`, `v${i}-${c}`])) as DataRow);
        expect(await roundTrip(rows)).toHaveLength(100);
        refused.mockRestore();
    });

    test("strings either side of 4,000 characters are stored whole", async () => {
        const rows = [3999, 4000, 4001, 9000].map((n, i) => ({ id: i + 1, body: "é".repeat(n - 1) + "$" }));
        expect((await roundTrip(rows)).map(r => r.body as string)).toEqual(rows.map(r => r.body));
    });
});
