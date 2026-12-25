import { getDataHeaders } from "../src/helpers/metadata";
import type { DatabaseConfig } from "../src/config/types";

// If the distinct-value cap is tied to the pseudounique ratio, a truly unique column saturates near 0.9N
// and can never be flagged unique (I1).

const config = { sqlDialect: "mysql" } as DatabaseConfig;

describe("unique detection for dense columns", () => {
    test("a fully-unique column across 100 rows is labeled unique, not pseudounique", async () => {
        const data = Array.from({ length: 100 }, (_, i) => ({ id: i + 1, category: i % 5 }));
        const meta = await getDataHeaders(data, config);

        expect(meta.id.unique).toBe(true);
        expect(meta.id.pseudounique).not.toBe(true);

        expect(meta.category.unique).not.toBe(true);
    });

    test("a 95%-unique column is pseudounique, not unique", async () => {
        // 95 distinct values in 100 rows
        const data = Array.from({ length: 100 }, (_, i) => ({ v: i < 95 ? i : 0 }));
        const meta = await getDataHeaders(data, config);

        expect(meta.v.unique).not.toBe(true);
        expect(meta.v.pseudounique).toBe(true);
    });
});
