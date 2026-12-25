import { Database } from "../src/db/database";
import type { InsertInput, MetadataHeader, AlterTableChanges } from "../src/config/types";

// This DROP runs after the load released its schema lock, so it must take the lock again to stay serialized.
// Spies are used because a real concurrency test would be timing-flaky.

const meta: MetadataHeader = {
    id: { type: "int", primary: true },
    code: { type: "varchar", unique: true, uniqueName: "uq_code" },
};
const noChanges = (): AlterTableChanges => ({
    addColumns: {}, modifyColumns: {}, dropColumns: [], renameColumns: [],
    nullableColumns: [], noLongerUnique: [], primaryKeyChanges: [],
});
// This metadata is derivable, so resolveConflicts skips live introspection and goes straight to the DROP path.
const input = (): InsertInput[] => [{
    table: "t", data: [{ id: 1, code: "x" }], previousMetaData: null, metaData: meta,
    comparedMetaData: { changes: noChanges(), updatedMetaData: meta },
} as InsertInput];

function setup(over: Record<string, any> = {}) {
    const db: any = Database.create({ sqlDialect: "pgsql", host: "h", user: "u", password: "p", database: "d", dropUniqueConstraints: true, schemaLockTimeout: 30, ...over });
    db.getConstraintConflictQuery = jest.fn().mockReturnValue({ query: "conflict", params: [] });
    db.getDropUniqueConstraintQuery = jest.fn().mockReturnValue({ query: "DROP", params: [] });
    db.runTransactionsWithConcurrency = jest.fn(async (groups: any[]) =>
        groups.map((g: any) => (g?.[0]?.query === "conflict"
            ? { success: true, results: [{ uq_code: 1 }] }
            : { success: true })));
    db.acquireSchemaLock = jest.fn().mockResolvedValue(undefined);
    db.releaseSchemaLock = jest.fn().mockResolvedValue(undefined);
    db.warn = jest.fn();
    return { db, staging: db.autoSQLHandler.staging };
}

describe("resolveConflicts — serializes the unique-constraint DROP under the schema lock (2f)", () => {
    test("useSchemaLock:true → acquires + releases the table's schema lock around the DROP", async () => {
        const { db, staging } = setup({ useSchemaLock: true });
        await staging.resolveConflicts(input());
        expect(db.acquireSchemaLock).toHaveBeenCalledWith("t", 30);
        expect(db.releaseSchemaLock).toHaveBeenCalledWith("t");
        expect(db.getDropUniqueConstraintQuery).toHaveBeenCalledWith("t", "uq_code");
    });

    test("useSchemaLock:false → no lock (nothing to serialize on); DROP still runs", async () => {
        const { db, staging } = setup({ useSchemaLock: false });
        await staging.resolveConflicts(input());
        expect(db.acquireSchemaLock).not.toHaveBeenCalled();
        expect(db.releaseSchemaLock).not.toHaveBeenCalled();
        expect(db.getDropUniqueConstraintQuery).toHaveBeenCalledWith("t", "uq_code");
    });

    test("useSchemaLock:true → releases the lock even if the DROP throws (finally)", async () => {
        const { db, staging } = setup({ useSchemaLock: true });
        db.runTransactionsWithConcurrency = jest.fn(async (groups: any[]) => {
            if (groups?.[0]?.[0]?.query === "conflict") return [{ success: true, results: [{ uq_code: 1 }] }];
            throw new Error("drop boom");
        });
        await expect(staging.resolveConflicts(input())).rejects.toThrow("drop boom");
        expect(db.acquireSchemaLock).toHaveBeenCalledWith("t", 30);
        expect(db.releaseSchemaLock).toHaveBeenCalledWith("t");
    });
});
