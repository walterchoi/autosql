import { fitToTable } from "../src/helpers/fitToTable";
import type { DatabaseConfig, MetadataHeader } from "../src/config/types";

const config: DatabaseConfig = { sqlDialect: "pgsql" };
const columns = (type: string): MetadataHeader => ({ due: { type, allowNull: true } });

describe("a date autosql can't read, sent to a date column", () => {
    // Inference isn't always what types the column: assumeSchema declares it, and sampling may miss the value.
    test.each(["date", "varchar"])("is refused, whether the load looks like %s", inferred => {
        expect(() => fitToTable(columns(inferred), [{ due: "2026-01-02" }, { due: "3/4/2026" }], columns("date"), config)).toThrow(/can't read/);
    });

    test("is taken by a text column", () => {
        expect(() => fitToTable(columns("varchar"), [{ due: "3/4/2026" }], columns("varchar"), config)).not.toThrow();
    });
});
