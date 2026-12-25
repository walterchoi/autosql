import { getDataHeaders } from "../src/helpers/metadata";
import type { DatabaseConfig } from "../src/config/types";

const BASE: DatabaseConfig = { sqlDialect: "pgsql", autoIndexing: false };

// Rows before a column first appears must count as nulls, or a sparse column looks NOT NULL and unique.
// It could then become a primary key that the same batch fails to insert (A17).
describe("sparse late-appearing columns infer as nullable (A17)", () => {
    test("a column present in 1 of 4 rows is nullable, not NOT-NULL", async () => {
        const data = [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4, code: "X" }];
        const r = await getDataHeaders(data, BASE);
        expect(r.code.allowNull).toBe(true);
    });

    test("a column present in every row is unaffected (still NOT-NULL, still unique-capable)", async () => {
        const data = [{ id: 1 }, { id: 2 }, { id: 3 }];
        const r = await getDataHeaders(data, BASE);
        expect(r.id.allowNull).toBe(false);
    });
});
