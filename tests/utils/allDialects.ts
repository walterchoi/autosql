import type { DatabaseConfig } from "../../src/config/types";
import { DB_CONFIG } from "./testConfig";

/** mysql + pgsql from the shared test config, plus the SQL Server container the sqlserver-*-live tests use. */
export const SQLSERVER_TEST_CONFIG: DatabaseConfig = {
    sqlDialect: "sqlserver", host: "localhost", user: "sa", password: "Str0ng!Passw0rd",
    database: "master", schema: "test_schema", port: 1433,
};

export const ALL_DIALECT_CONFIGS: DatabaseConfig[] = [
    ...Object.values(DB_CONFIG).filter((c) => c.sqlDialect !== "sqlserver"),
    SQLSERVER_TEST_CONFIG,
];
