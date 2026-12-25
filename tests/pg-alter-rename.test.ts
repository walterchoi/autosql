import { PostgresTableQueryBuilder } from "../src/db/queryBuilders/pgsql/tableBuilder";
import type { AlterTableChanges, QueryInput } from "../src/config/types";

const sql = (q: QueryInput): string => (typeof q === "string" ? q : q.query);

// Postgres rejects RENAME COLUMN combined with any other action in one ALTER TABLE (M1).

describe("Postgres ALTER splits RENAME COLUMN into its own statement", () => {
    test("a rename co-occurring with an add is emitted as a separate ALTER TABLE", () => {
        const changes: AlterTableChanges = {
            addColumns: { added_col: { type: "varchar", length: 20 } },
            modifyColumns: {},
            dropColumns: [],
            renameColumns: [
                { oldName: "old_a", newName: "new_a" },
                { oldName: "old_b", newName: "new_b" },
            ],
            nullableColumns: [],
            noLongerUnique: [],
            primaryKeyChanges: [],
        };

        const queries = PostgresTableQueryBuilder.getAlterTableQuery("t", changes, "s").map(sql);

        const renameStmts = queries.filter((q) => q.includes("RENAME COLUMN"));
        expect(renameStmts).toHaveLength(2);
        for (const stmt of renameStmts) {
            expect(stmt).not.toContain(",");
            expect(stmt).not.toContain("ADD COLUMN");
        }
        expect(renameStmts.some((q) => q.includes('RENAME COLUMN "old_a" TO "new_a"'))).toBe(true);
        expect(renameStmts.some((q) => q.includes('RENAME COLUMN "old_b" TO "new_b"'))).toBe(true);

        expect(queries.some((q) => q.includes("ADD COLUMN") && !q.includes("RENAME"))).toBe(true);
    });
});
