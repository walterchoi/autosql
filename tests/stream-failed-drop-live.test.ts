import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

describe.each(Object.values(LIVE_DATABASES))("a staging table that can't be dropped on $sqlDialect", config => {
    const table = "failed_drop";
    let db: Database;
    let staging: string | undefined;
    const open = (sessionKey?: string) => db.openStream(table, undefined, ["id"], { sessionKey });
    /** What a login without the DROP right gets: an answer, not a rejection. */
    const refuseDrops = () => {
        const run = db.runTransaction.bind(db);
        return jest.spyOn(db, "runTransaction").mockImplementation((queries, ...rest) => {
            const text = typeof queries[0] === "string" ? queries[0] : queries[0].query;
            const now = new Date();
            return /^DROP TABLE.*autosql_stream__/.test(text) ? Promise.resolve({ start: now, end: now, duration: 0, success: false, error: "DROP denied", errorCode: "42501" }) : run(queries, ...rest);
        });
    };
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => {
        jest.restoreAllMocks();
        for (const name of [table, staging]) if (name) await db.runQuery(db.getDropTableQuery(name));
        await db.closeConnection();
    });

    test("abort() says so, and what the database answered", async () => {
        const stream = await open("failed-drop");
        await stream.write([{ id: 1 }, { id: 2 }], { cursor: "p1" });
        await stream.write([{ id: 3 }], { cursor: "p2" });
        await stream.write([{ id: 3 }], { cursor: "p2" });
        expect(await stream.stagingState()).toMatchObject({ stagedRows: 4, cursors: ["p1", "p2"], rowsByCursor: { p1: 2, p2: 2 } });
        const drops = refuseDrops();
        const refused = await stream.abort();
        staging = refused.stagingTable;
        expect(refused).toMatchObject({ dropped: false, error: "DROP denied", errorCode: "42501" });
        drops.mockRestore();
        const again = await open("failed-drop");
        expect(again.adopted).toBe(true);
        expect(await again.abort()).toEqual({ dropped: true, stagingTable: staging });
        expect((await open("failed-drop")).adopted).toBe(false);
    });

    test("end() still succeeds, with a warning that the rows would load again", async () => {
        const stream = await open("failed-drop");
        await stream.write([{ id: 1 }], { cursor: "p1" });
        staging = (await stream.stagingState(), (stream as any).stagingTable);
        refuseDrops();
        const result = await stream.end();
        expect(result.success).toBe(true);
        expect(result.warnings?.join()).toMatch(/could not drop the staging table .*DROP denied.*would load its rows again/);
    });

    test("abort() on a stream that never wrote has nothing to drop", async () => {
        expect((await (await open()).abort()).dropped).toBe(true);
    });
});
