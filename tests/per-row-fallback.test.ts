import { Database } from "../src/db/database";
import type { MetadataHeader } from "../src/config/types";

// maxRetries=1 skips the widening pass between rounds, which has its own block below.

const META: MetadataHeader = { id: { type: "int" } };
const BAD_ID = "999"; // sqlized id that the stub rejects

function makeHandler(extraConfig: Record<string, any> = {}) {
    const db: any = Database.create({
        sqlDialect: "pgsql", host: "localhost", user: "u", password: "p", database: "d",
        ...extraConfig,
    });
    // The rows' already normalized values, encoded so the stub can refuse a statement that holds the bad one.
    db.getInsertStatementQuery = (_table: string, rows: any[]) => ({ query: JSON.stringify(rows), params: [] });
    db.runWriteOnce = jest.fn(async (q: any) => {
        const rows = JSON.parse(q.query);
        return rows.some((vals: any[]) => String(vals[0]) === BAD_ID) ? { success: false, error: "boom" } : { success: true, affectedRows: rows.length };
    });
    db.runTransaction = jest.fn(async () => ({ success: true }));
    return { db, handler: db.autoSQLHandler as any };
}

describe("perRowInsertWithRetry — non-streaming graceful degradation", () => {
    test("inserts good rows and diverts an unrecoverable row to rejectedRowsTable", async () => {
        const { db, handler } = makeHandler({ rejectedRowsTable: "rej" });
        const rows = [{ id: 1 }, { id: 999 }, { id: 3 }];

        const { inserted, rejected } = await handler.perRowInsertWithRetry("t", rows, META, "INSERT", 1);

        expect(inserted).toBe(2);
        expect(rejected).toEqual([{ id: 999 }]);
        // One call creates the rejected-rows table and one inserts into it.
        expect(db.runTransaction).toHaveBeenCalledTimes(2);
    });

    test("throws (does not silently drop) when a row is unrecoverable and rejectedRowsTable is unset", async () => {
        const { db, handler } = makeHandler();
        const rows = [{ id: 1 }, { id: 999 }];

        await expect(handler.perRowInsertWithRetry("t", rows, META, "INSERT", 1))
            .rejects.toThrow(/failed to insert/i);
        expect(db.runTransaction).not.toHaveBeenCalled();
    });

    test("one bad row among 1,000 costs a few statements, not 1,000", async () => {
        const { db, handler } = makeHandler({ rejectedRowsTable: "rej" });
        const rows = Array.from({ length: 1000 }, (_, i) => ({ id: i + 1 }));

        const { inserted, rejected } = await handler.perRowInsertWithRetry("t", rows, META, "INSERT", 1);

        expect(inserted).toBe(999);
        expect(rejected).toEqual([{ id: 999 }]);
        expect(db.runWriteOnce.mock.calls.length).toBeLessThan(30);
    });

    test("no diversion when every row succeeds", async () => {
        const { db, handler } = makeHandler({ rejectedRowsTable: "rej" });
        const rows = [{ id: 1 }, { id: 2 }];

        const { inserted, rejected } = await handler.perRowInsertWithRetry("t", rows, META, "INSERT", 1);

        expect(inserted).toBe(2);
        expect(rejected).toEqual([]);
        expect(db.runTransaction).not.toHaveBeenCalled();
    });
});

describe("perRowInsertWithRetry — widens between rounds, then succeeds (maxRetries > 1)", () => {
    // Metadata inference runs for real, so the wider length comes from the failing row. Only the DDL step is stubbed.
    const WIDE_META: MetadataHeader = { id: { type: "int" }, name: { type: "varchar", length: 5 } };

    function makeWideningHandler() {
        const db: any = Database.create({ sqlDialect: "pgsql", host: "localhost", user: "u", password: "p", database: "d" });
        db.getInsertStatementQuery = (_table: string, rows: any[]) => ({ query: JSON.stringify(rows), params: [] });
        db.runWriteOnce = jest.fn(async (q: any) => {
            const rows = JSON.parse(q.query);
            return rows.some(([, name]: any[]) => String(name).length > 5) && handler.configureTables.mock.calls.length === 0
                ? { success: false, error: "value too long for column 'name'" }
                : { success: true, affectedRows: rows.length };
        });
        db.runTransaction = jest.fn(async () => ({ success: true }));
        const handler = db.autoSQLHandler as any;
        handler.configureTables = jest.fn().mockResolvedValue([{ success: true }]);
        return { db, handler };
    }

    test("round 1 fails on a too-short column, configureTables widens it, round 2 succeeds", async () => {
        const { db, handler } = makeWideningHandler();
        const rows = [{ id: 1, name: "ok" }, { id: 2, name: "a_very_long_name" }];

        const { inserted, rejected } = await handler.perRowInsertWithRetry("t", rows, WIDE_META, "INSERT", 2);

        expect(inserted).toBe(2); // id:1 on round 1, id:2 on round 2
        expect(rejected).toEqual([]);
        expect(db.runTransaction).not.toHaveBeenCalled();

        // previousMetaData must still be the original object, not overwritten by the widened one.
        expect(handler.configureTables).toHaveBeenCalledTimes(1);
        const widenInput = handler.configureTables.mock.calls[0][0][0];
        expect(widenInput.data).toEqual([{ id: 2, name: "a_very_long_name" }]);
        expect(widenInput.previousMetaData).toBe(WIDE_META);
        expect(widenInput.metaData.name.length).toBeGreaterThan(5);
    });

    test("a schema-widening failure (configureTables rejects) doesn't abort the retry — round 2 still runs, and still fails since nothing actually widened", async () => {
        const db: any = Database.create({ sqlDialect: "pgsql", host: "localhost", user: "u", password: "p", database: "d" });
        db.getInsertStatementQuery = (_table: string, rows: any[]) => ({ query: JSON.stringify(rows), params: [] });
        db.runWriteOnce = jest.fn(async () => ({ success: false, error: "value too long for column 'name'" }));
        db.runTransaction = jest.fn(async () => ({ success: true }));
        const handler = db.autoSQLHandler as any;
        handler.configureTables = jest.fn().mockRejectedValue(new Error("ALTER TABLE denied"));

        const rows = [{ id: 1, name: "a_very_long_name" }];

        await expect(handler.perRowInsertWithRetry("t", rows, WIDE_META, "INSERT", 2))
            .rejects.toThrow(/failed to insert after 2 retry round\(s\)/);

        expect(handler.configureTables).toHaveBeenCalledTimes(1); // the rejection must not abort the loop
        expect(db.runWriteOnce).toHaveBeenCalledTimes(2);
    });
});
