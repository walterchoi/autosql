import { AutoSQLHandler } from "../src/db/autosql";
import { createStagingStamp, createLoadStagingPrefix, isExpiredLoadStagingTable } from "../src/helpers/stagingNames";
import { buildStreamStagingTableName, buildResumableStagingTableName } from "../src/helpers/streamHelpers";
import { getTempTableName } from "../src/helpers/utilities";

// Another process's live stream looks just like a leftover, so only age can tell them apart.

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

const DAY = 24 * 60 * 60 * 1000;
const streamTable = (age: number) => buildStreamStagingTableName("users", "autosql_stream__", createStagingStamp(Date.now() - age));

describe("stream orphan cleanup", () => {
    test("drops only this table's streams that are over 24 hours old", async () => {
        const old = streamTable(DAY + 60_000);
        const recent = streamTable(DAY - 60_000); // may be another process's live stream
        const dropCalls: string[] = [];
        const db = makeMockDb([
            old, recent,
            "autosql_stream__users__deadbeef", // pre-4.0 name: no time, and an older version may be using it
            buildResumableStagingTableName("users", "autosql_stream__", "conn-1"),
            old.replace("users", "users2"),
            "autosql_stream__users__customers1",
        ], dropCalls);
        await new AutoSQLHandler(db)._cleanupOrphanedStreamTables("users", "autosql_stream__");
        expect(dropCalls).toHaveLength(1);
        expect(dropCalls[0]).toContain(old);
    });

    test("never drops a stream this instance still has open, however old", async () => {
        const listed: string[] = [];
        const dropCalls: string[] = [];
        const handler = new AutoSQLHandler(makeMockDb(listed, dropCalls));
        const handle = await handler.openStream("users");
        listed.push((handle as any).stagingTable as string);
        dropCalls.length = 0;
        const later = jest.spyOn(Date, "now").mockReturnValue(Date.now() + 2 * DAY);
        try {
            await handler._cleanupOrphanedStreamTables("users", "autosql_stream__");
            expect(dropCalls).toHaveLength(0);
            handler.releaseStreamStaging(listed[0]);
            await handler._cleanupOrphanedStreamTables("users", "autosql_stream__");
            expect(dropCalls).toHaveLength(1);
        } finally { later.mockRestore(); }
    });
});

describe("load staging sweep", () => {
    const at = (age: number, table = "users") => getTempTableName(table, createLoadStagingPrefix("temp_staging__", Date.now() - age));
    test("recognises only expired staging tables of the same target", () => {
        const long = "t".repeat(60);
        expect(isExpiredLoadStagingTable(at(DAY + 60_000), "users", "temp_staging__")).toBe(true);
        expect(isExpiredLoadStagingTable(at(DAY + 60_000, long), long, "temp_staging__")).toBe(true);
        expect(isExpiredLoadStagingTable(at(DAY - 60_000), "users", "temp_staging__")).toBe(false);
        expect(isExpiredLoadStagingTable(at(DAY + 60_000, "users2"), "users", "temp_staging__")).toBe(false);
        expect(isExpiredLoadStagingTable("temp_staging__users", "users", "temp_staging__")).toBe(false);
        expect(isExpiredLoadStagingTable("users", "users", "temp_staging__")).toBe(false);
    });
});
