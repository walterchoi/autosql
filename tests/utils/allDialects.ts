import type { DatabaseConfig } from "../../src/config/types";
import { DB_CONFIG } from "./testConfig";
import { testPort } from "./testPorts";

/** Same container that the sqlserver-*-live tests use; it is not part of the shared DB_CONFIG. */
export const SQLSERVER_TEST_CONFIG: DatabaseConfig = {
    sqlDialect: "sqlserver", host: "localhost", user: "sa", password: "Str0ng!Passw0rd",
    database: "master", schema: "test_schema", port: testPort("sqlserver"),
};

export const ALL_DIALECT_CONFIGS: DatabaseConfig[] = [
    ...Object.values(DB_CONFIG).filter((c) => c.sqlDialect !== "sqlserver"),
    SQLSERVER_TEST_CONFIG,
];
