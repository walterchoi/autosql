import { getDataHeaders } from "../src/helpers/metadata";
import type { DatabaseConfig } from "../src/config/types";

// Guessing varchar for an all-null column would lock it, so later int or date data would collate back to varchar (R12, D-C).

describe("all-null column deferral (R12)", () => {
    test("an all-null column is excluded from inference (no guessed type), even with excludeBlankColumns:false", async () => {
        const cfg = { sqlDialect: "mysql", excludeBlankColumns: false } as DatabaseConfig;
        const meta = await getDataHeaders([{ id: 1000, notes: null }, { id: 1001, notes: null }], cfg);
        expect(meta.notes).toBeUndefined();
        expect(meta.id).toBeDefined();
    });

    test("a column with real data is typed and kept", async () => {
        const cfg = { sqlDialect: "mysql", excludeBlankColumns: false } as DatabaseConfig;
        const meta = await getDataHeaders([{ id: 1000, notes: 500 }, { id: 1001, notes: 600 }], cfg);
        expect(meta.notes).toBeDefined();
        expect(meta.notes.type).toBe("smallint");
    });
});
