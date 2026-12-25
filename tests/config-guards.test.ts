import { validateConfig } from "../src/helpers/utilities";

// That these options really work on SQL Server is proven in sqlserver-rejected-rows-live and sqlserver-schema-history-live.
describe("config guards — SQL Server now accepts rejectedRowsTable + schemaHistory (spec-2)", () => {
    test("rejectedRowsTable is allowed on SQL Server (T-SQL dead-letter builder, slice 4)", () => {
        expect(() => validateConfig({ sqlDialect: "sqlserver", rejectedRowsTable: "rejects" } as any)).not.toThrow();
    });
    test("schemaHistory is allowed on SQL Server (T-SQL bootstrap, slice 3)", () => {
        expect(() => validateConfig({ sqlDialect: "sqlserver", schemaHistory: true } as any)).not.toThrow();
    });
    test("both remain allowed on MySQL / Postgres", () => {
        expect(() => validateConfig({ sqlDialect: "pgsql", rejectedRowsTable: "rejects" } as any)).not.toThrow();
        expect(() => validateConfig({ sqlDialect: "mysql", schemaHistory: true } as any)).not.toThrow();
    });
    test("the rejectedRowsTable + addHistory ATOMIC combo is now allowed on SQL Server too (spec-4 §3.8)", () => {
        // The live proof for SQL Server is in sqlserver-atomic-degradation-live.
        expect(() => validateConfig({ sqlDialect: "sqlserver", rejectedRowsTable: "rejects", addHistory: true, useStagingInsert: true, historyTables: ["t"] } as any)).not.toThrow();
        expect(() => validateConfig({ sqlDialect: "pgsql", rejectedRowsTable: "rejects", addHistory: true, useStagingInsert: true, historyTables: ["t"] } as any)).not.toThrow();
    });
});
