import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

const VALUES: Record<string, unknown[]> = {
    flags: [true, false, null],
    "flags as text": ["true", "FALSE", "true"],
    "times in UTC": ["2026-01-02T03:04:05Z", "2026-01-02T23:59:59Z", null],
    "times with an offset": ["2026-01-02T03:04:05+05:00", "2026-01-02T23:00:00-08:00", "2026-01-02T03:04:05+00:00"],
    "grouped numbers": ["1,234.5", "12.5", "1,000,000.25"],
    "grouped whole numbers": ["1,234,567", "1000", "12"],
    "European numbers": ["1.234,5", "12,5", "1.000.000,25"],
    "one ambiguous number": ["1,234", "1000", "12"],
    exponents: ["1.5e3", "12", "-2.5E-3"],
};

describe.each(Object.values(LIVE_DATABASES))("stream merge on $sqlDialect", config => {
    const tables = ["stream_values_a", "stream_values_b"];
    let db: Database;
    beforeEach(async () => {
        db = Database.create({ ...config, useWorkers: false });
        // A server that isn't on UTC: MySQL turns an offset into the session's own time.
        if (config.sqlDialect === "mysql") {
            await db.establishConnection();
            (db as any).connection.pool.on("connection", (connection: any) => connection.query("SET time_zone = '+10:00'"));
        }
        for (const table of tables) await db.runQuery(db.getDropTableQuery(table));
    });
    afterEach(async () => {
        for (const table of tables) await db.runQuery(db.getDropTableQuery(table));
        await db.closeConnection();
    });

    test.each(Object.entries(VALUES))("%s are stored as autoSQL stores them, and not row by row", async (_name, values) => {
        const rows = values.map((v, i) => ({ id: i + 1, v }));
        const loaded = await db.autoSQL(tables[0], rows, undefined, ["id"]);
        const stream = await db.openStream(tables[1], undefined, ["id"]);
        const rowByRow = jest.spyOn(stream as any, "_perRowMerge");
        await stream.write(rows);
        const streamed = await stream.end();
        expect([loaded.error, streamed.error]).toEqual([undefined, undefined]);
        expect(rowByRow).not.toHaveBeenCalled();
        const read = async (table: string) => (await db.runQuery(`SELECT id, v FROM ${config.schema}.${table} ORDER BY id`)).results;
        expect(await read(tables[1])).toEqual(await read(tables[0]));
    });
});
