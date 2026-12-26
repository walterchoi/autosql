import { Database } from "../src/db/database";
import type { MetadataHeader } from "../src/config/types";

const meta: MetadataHeader = { id: { type: "int", primary: true }, val: { type: "int" } };

describe("atomic staging degradation + history — plumbing", () => {
    test("getInsertFromStagingQuery scopes the merge to one primary key when pkFilter is given", () => {
        for (const [dialect, placeholder] of [["mysql", "= ?"], ["pgsql", "= $1"], ["sqlserver", "= @p0"]] as const) {
            const db: any = Database.create({ sqlDialect: dialect, host: "h", user: "u", password: "p", database: "d", schema: "s" });
            const q = db.getInsertFromStagingQuery("t", meta, "UPDATE", { id: 5 });
            expect(q.query).toMatch(/WHERE/i);
            expect(q.query).toContain(placeholder);
            expect(q.params).toEqual([5]);
            const whole = db.getInsertFromStagingQuery("t", meta, "UPDATE");
            expect(whole.params).toEqual([]);
            expect(whole.query).not.toMatch(/WHERE/i);
        }
    });

    test("getInsertChangedRowsToHistoryQuery scopes the before-image to one primary key when pkFilter is given", () => {
        for (const dialect of ["mysql", "pgsql", "sqlserver"] as const) {
            const db: any = Database.create({ sqlDialect: dialect, host: "h", user: "u", password: "p", database: "d", schema: "s" });
            const q = db.getInsertChangedRowsToHistoryQuery("t", { ...meta, dwh_as_at: { type: "datetime", fractionDigits: dialect === "mysql" ? 6 : undefined } }, { id: 5 });
            expect(q.query).toMatch(/dwh_as_at/);
            expect(q.query).toMatch(/= \?|= \$1|= @p0/);
            // MySQL needs no lookup of the last history time, which would be scoped too.
            expect(q.params).toEqual(dialect === "mysql" ? [5] : [5, 5]);
            // No params because the timestamp comes from the server's NOW().
            const whole = db.getInsertChangedRowsToHistoryQuery("t", meta);
            expect(whole.params).toEqual([]);
        }
    });
});
