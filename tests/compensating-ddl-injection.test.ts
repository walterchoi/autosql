import { buildCompensatingDDL } from "../src/helpers/compensatingDDL";
import { MYSQL_CONFIG } from "../src/db/config/mysqlConfig";
import { escapeIdentifier } from "../src/db/utils/escape";
import type { AlterTableChanges, MetadataHeader, QueryInput } from "../src/config/types";

const sql = (q: QueryInput): string => (typeof q === "string" ? q : q.query);

// Column names come from caller JSON keys, so an unescaped backtick in the rollback DDL allows SQL injection (H3).

describe("compensating DDL escapes identifiers (H3)", () => {
    const evil = "a`, DROP COLUMN x, ADD COLUMN evil INT-- ";

    test("malicious column names in rename/modify/add are quote-escaped and validated", () => {
        const changes: AlterTableChanges = {
            addColumns: { [evil]: { type: "int" } },
            modifyColumns: { [evil]: { type: "varchar", length: 10, previousType: "int" } },
            dropColumns: [],
            renameColumns: [{ oldName: "old_col", newName: evil }],
            nullableColumns: [],
            noLongerUnique: [],
            primaryKeyChanges: [],
        };
        const meta: MetadataHeader = { [evil]: { type: "int" }, old_col: { type: "int" } };

        const { queries } = buildCompensatingDDL("t", changes, meta, MYSQL_CONFIG, "s");
        expect(queries.length).toBeGreaterThan(0);

        const esc = escapeIdentifier(evil, "mysql");
        for (const q of queries) {
            const stmt = sql(q);
            expect(stmt).toContain(esc);
            // A single backtick here would close the identifier early.
            expect(stmt).not.toContain("`a`, DROP COLUMN x");
        }
    });
});
