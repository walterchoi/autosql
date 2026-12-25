import { Database } from "../src/db/database";
import type { AlterTableChanges } from "../src/config/types";

// A COMMIT inside the primary-key change would leave the table with no key if a later step fails (A9).
describe("Postgres PK change is a single transaction (A9)", () => {
    test("getAlterTableQuery emits no embedded COMMIT;/BEGIN; around the PK change", async () => {
        const db: any = Database.create({
            sqlDialect: "pgsql", schema: "test_schema", updatePrimaryKey: true,
            host: "h", user: "u", password: "p", database: "d",
        });
        const changes: AlterTableChanges = {
            addColumns: {}, modifyColumns: {}, dropColumns: [], renameColumns: [],
            nullableColumns: [], noLongerUnique: [], primaryKeyChanges: ["id"],
        };
        const queries = await db.getAlterTableQuery("mytable", changes);
        const allSql = queries.map((q: any) => q.query).join("\n");

        expect(allSql).not.toMatch(/\bCOMMIT\b/i);
        expect(allSql).not.toMatch(/\bBEGIN\b/i);
        expect(allSql).toMatch(/DROP CONSTRAINT|DROP PRIMARY KEY/i);
        expect(allSql).toMatch(/ADD (CONSTRAINT|PRIMARY KEY)/i);
    });
});
