import { recordMigrationStart } from "../src/helpers/schemaHistory";

// version is MAX(version)+1 under a unique constraint, so without a schema lock two migrations can pick the same one.

function makeDb(insertResults: { success: boolean; error?: string; results?: any[] }[]) {
    let call = 0;
    return {
        getConfig: () => ({ sqlDialect: "mysql" as const, schema: "s" }),
        runQuery: jest.fn().mockResolvedValue({ success: true }), // sweepStalePending
        runTransaction: jest.fn().mockImplementation(() => Promise.resolve(insertResults[call++])),
        warn: jest.fn(), // called when a migration start cannot be recorded (A19)
    } as any;
}

describe("schema-history version-race handling", () => {
    test("retries on a unique-constraint collision and returns the eventual id", async () => {
        const db = makeDb([
            { success: false, error: "ER_DUP_ENTRY: Duplicate entry '3' for key 'uq_table_version'" },
            { success: true, results: [{ id: 7 }] },
        ]);
        const id = await recordMigrationStart(db, "t", {}, {});
        expect(id).toBe(7);
        expect((db.runTransaction as jest.Mock)).toHaveBeenCalledTimes(2);
    });

    test("does not retry on a non-collision failure", async () => {
        const db = makeDb([{ success: false, error: "ER_BAD_FIELD_ERROR: Unknown column" }]);
        const id = await recordMigrationStart(db, "t", {}, {});
        expect(id).toBeUndefined();
        expect((db.runTransaction as jest.Mock)).toHaveBeenCalledTimes(1);
    });
});
