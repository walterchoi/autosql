import { AutoSQLHandler } from "../src/db/autosql";

// A live stream's staging table matches the same name pattern as an orphan, so cleanup must not drop it.

function makeMockDb(listedTables: string[], dropCalls: string[]) {
    return {
        runWithSchema: (_s: any, fn: any) => fn(),
        getConfig: () => ({
            sqlDialect: "mysql" as const,
            schema: "s",
            streamingStagingPrefix: "autosql_stream__",
            keepOrphanedStagingTables: false,
        }),
        updateSchema: jest.fn(),
        runQuery: jest.fn().mockImplementation((q: { query: string }) => {
            if (q.query === "SELECT 1") return Promise.resolve({ success: true, results: [{ 1: 1 }] });
            if (q.query.includes("information_schema.tables")) {
                return Promise.resolve({ success: true, results: listedTables.map((t) => ({ table_name: t })) });
            }
            return Promise.resolve({ success: true, results: [] });
        }),
        runTransaction: jest.fn().mockImplementation((qs: { query: string }[]) => {
            dropCalls.push(qs.map((x) => x.query).join(" "));
            return Promise.resolve({ success: true });
        }),
        warn: jest.fn(),
        error: jest.fn(),
    } as any;
}

describe("stream orphan cleanup", () => {
    test("does not drop the staging table of a live stream on the same instance", async () => {
        const listedTables: string[] = [];
        const dropCalls: string[] = [];
        const db = makeMockDb(listedTables, dropCalls);
        const handler = new AutoSQLHandler(db);

        const handle = await handler.openStream("users");
        const liveName = (handle as any).stagingTable as string;

        // "deadbeef" stands for a leftover from a crashed run.
        listedTables.push(liveName, "autosql_stream__users__deadbeef");
        dropCalls.length = 0;

        await handler._cleanupOrphanedStreamTables("users", "autosql_stream__");

        const dropped = dropCalls.join(" | ");
        expect(dropped).toContain("deadbeef");
        expect(dropped).not.toContain(liveName);

        await handle.abort();
        dropCalls.length = 0;
        listedTables.length = 0;
        listedTables.push(liveName);
        await handler._cleanupOrphanedStreamTables("users", "autosql_stream__");
        expect(dropCalls.join(" | ")).toContain(liveName);
    });
});
