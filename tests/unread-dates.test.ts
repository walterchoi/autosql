import { fitToTable } from "../src/helpers/fitToTable";
import { isUnreadDate } from "../src/helpers/dateOrder";
import { Database } from "../src/db/database";
import { AutoSQLHandler } from "../src/db/autosql";
import type { DatabaseConfig, MetadataHeader } from "../src/config/types";

const config: DatabaseConfig = { sqlDialect: "pgsql" };
const columns = (type: string): MetadataHeader => ({ due: { type, allowNull: true } });

describe("a date autosql can't read, sent to a date column", () => {
    // Inference isn't always what types the column: assumeSchema declares it, and sampling may miss the value.
    test.each(["date", "varchar"])("is refused, whether the load looks like %s", inferred => {
        expect(() => fitToTable(columns(inferred), [{ due: "2026-01-02" }, { due: "03/04/26" }], columns("date"), config)).toThrow(/can't read/);
    });

    test("is taken by a text column", () => {
        expect(() => fitToTable(columns("varchar"), [{ due: "03/04/26" }], columns("varchar"), config)).not.toThrow();
    });
});

// A schema that declares every column never reaches fitToTable.
describe("a declared schema covering every column", () => {
    test("still refuses a date it can't read, for a table that has a date column", async () => {
        const db = Database.create(config);
        const handler = new AutoSQLHandler(db as ConstructorParameters<typeof AutoSQLHandler>[0]);

        const load = handler.handleMetadata("t", [{ due: "03/04/26" }], undefined, { existingSchema: columns("date"), assumeSchema: columns("date") });

        await expect(load).rejects.toMatchObject({ code: "AUTOSQL_DATE_ORDER" });
    });
});

describe("what counts as a date autosql can't read", () => {
    test.each(["03/04/26", "3.4.26", "03/04/2026 25:15", "03/04/2026 13:15 PM", "3/4/26 10:15"])("%s", value => {
        expect(isUnreadDate(value)).toBe(true);
    });

    test.each(["2026-04-03", "03/04/2026", "3/4/2026", "03/04/2026, 10:15:00 AM", "26-03-2026T10:15", "03/04/2026 10:15", "1.2.3456.7", "12/2026", "3/4"])("not %s", value => {
        expect(isUnreadDate(value)).toBe(false);
    });
});
