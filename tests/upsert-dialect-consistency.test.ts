import { Database } from "../src/db/database";

// With nothing to update, a duplicate key must be skipped; a bare MySQL INSERT would error.
// The SQL Server MERGE needs a lock or two concurrent upserts can both insert the same key (A11).
describe("upsert with no updatable columns is consistent across dialects (A11)", () => {
    const header: any = {
        id: { type: "int", primary: true },
        calc: { type: "int", calculated: true, updatedCalculated: false }, // protected, so not updatable
    };
    const rows = [{ id: 1, calc: 5 }];
    const mk = (d: string) => Database.create({ sqlDialect: d as any, host: "h", user: "u", password: "p", database: "d" }) as any;

    test("MySQL emits a no-op self-update (skip), not a bare INSERT that errors", () => {
        const { query } = mk("mysql").getInsertStatementQuery("t", rows, header, "UPDATE");
        expect(query).toMatch(/ON DUPLICATE KEY UPDATE `id` = IF\(`t`\.`id` <=> VALUES\(`id`\), `t`\.`id`, .+\)$/);
    });

    test("Postgres emits ON CONFLICT ... DO NOTHING (skip)", () => {
        const { query } = mk("pgsql").getInsertStatementQuery("t", rows, header, "UPDATE");
        expect(query).toMatch(/ON CONFLICT \("id"\) DO NOTHING/);
    });

    test("SQL Server MERGE holds a lock (WITH (HOLDLOCK)) and skips (no WHEN MATCHED)", () => {
        const { query } = mk("sqlserver").getInsertStatementQuery("t", rows, header, "UPDATE");
        expect(query).toMatch(/MERGE INTO .+ WITH \(HOLDLOCK\) AS target/);
        expect(query).not.toMatch(/WHEN MATCHED/);
    });
});
