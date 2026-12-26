import { buildHistoryQuery as buildHistoryQueryRaw } from "../src/db/queryBuilders/shared/insertBuilderShared";
import type { ResolvedHistory, HistoryHooks } from "../src/db/queryBuilders/shared/insertBuilderShared";
import type { MetadataHeader, QueryWithParams } from "../src/config/types";

// It always returns the object form, so narrow the union once here rather than at every call.
const buildHistoryQuery: (...args: Parameters<typeof buildHistoryQueryRaw>) => QueryWithParams =
    buildHistoryQueryRaw as any;

// Stand-in hooks, so the assertions cover buildHistoryQuery's own logic and not one dialect's SQL.

const hooks: HistoryHooks = {
    colDiff: (a, b) => `DIFF(${a},${b})`,
    now: () => "NOW()",
};

function resolved(header: MetadataHeader): ResolvedHistory {
    return { table: "t", header };
}

describe("buildHistoryQuery", () => {
    test("a composite primary key joins on EVERY key column, ANDed", () => {
        const header: MetadataHeader = {
            a: { type: "int", primary: true },
            b: { type: "int", primary: true },
            val: { type: "varchar" },
        };
        const { query } = buildHistoryQuery("sqlserver", resolved(header), hooks, undefined);
        expect(query).toContain("ON t1.[a] = t2.[a] AND t1.[b] = t2.[b]");
    });

    test("a calculated column is excluded from the diff condition but still carried into the history row", () => {
        const header: MetadataHeader = {
            id: { type: "int", primary: true },
            val: { type: "varchar" },
            dwh_loaded_at: { type: "datetime", calculated: true },
        };
        const { query } = buildHistoryQuery("sqlserver", resolved(header), hooks, undefined);
        expect(query).toContain("[val], [dwh_loaded_at], [dwh_as_at]");
        expect(query).toContain("t1.[val], t1.[dwh_loaded_at], NOW()");
        // Calculated columns are carried into history but must not count as a change.
        expect(query).toContain("WHERE DIFF(t1.[val],t2.[val]);");
        expect(query).not.toContain("dwh_loaded_at,t2");
    });

    test("no pkFilter: the WHERE clause is just the diff condition, no params", () => {
        const header: MetadataHeader = { id: { type: "int", primary: true }, val: { type: "varchar" } };
        const { query, params } = buildHistoryQuery("sqlserver", resolved(header), hooks, undefined);
        expect(query.trim().endsWith("WHERE DIFF(t1.[val],t2.[val]);")).toBe(true);
        expect(params).toEqual([]);
    });

    test("pkFilter (single key): adds an ANDed filter clause with a bound param", () => {
        const header: MetadataHeader = { id: { type: "int", primary: true }, val: { type: "varchar" } };
        const { query, params } = buildHistoryQuery("sqlserver", resolved(header), hooks, undefined, { id: 42 });
        expect(query).toContain("WHERE (DIFF(t1.[val],t2.[val])) AND t1.[id] = @p1;");
        // The filter also limits the lookup of the last history time.
        expect(query).toContain("WHERE s.[id] = @p0 GROUP BY s.[id]");
        expect(params).toEqual([42, 42]);
    });

    test("pkFilter (composite key): one placeholder per key column, in declared order", () => {
        const header: MetadataHeader = {
            a: { type: "int", primary: true },
            b: { type: "int", primary: true },
            val: { type: "varchar" },
        };
        const { query, params } = buildHistoryQuery("sqlserver", resolved(header), hooks, undefined, { a: 1, b: 2 });
        expect(query).toContain("t1.[a] = @p2 AND t1.[b] = @p3");
        expect(params).toEqual([1, 2, 1, 2]);
    });

    test("a pre-existing dwh_as_at in the header is excluded (it's the history table's own key, not the source's)", () => {
        const header: MetadataHeader = {
            id: { type: "int", primary: true },
            dwh_as_at: { type: "datetime" },
        };
        const { query } = buildHistoryQuery("sqlserver", resolved(header), hooks, undefined);
        // buildHistoryQuery appends dwh_as_at itself, so a table that already has it must not get it twice.
        expect(query.split("SELECT")[0].match(/dwh_as_at/g)?.length).toBe(1);
        expect(query).not.toContain("t1.[dwh_as_at]");
    });

    test("a schema prefix is applied to both the history table and the source/temp table references", () => {
        const header: MetadataHeader = { id: { type: "int", primary: true }, val: { type: "varchar" } };
        const { query } = buildHistoryQuery("sqlserver", resolved(header), hooks, "myschema");
        expect(query).toContain("INSERT INTO [myschema].[t__history]");
        expect(query).toContain("FROM [myschema].[t] t1");
        expect(query).toContain("INNER JOIN [myschema].[temp_staging__t] t2");
    });
});
