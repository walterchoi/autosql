import type { DatabaseConfig } from "../../src/config/types";
import { DB_CONFIG } from "./testConfig";
import { testPort } from "./testPorts";

/** testConfig's DB_CONFIG has no SQL Server entry. */
export const LIVE_DATABASES: Record<"mysql" | "pgsql" | "sqlserver", DatabaseConfig> = {
    mysql: DB_CONFIG.mysql,
    pgsql: DB_CONFIG.pgsql,
    sqlserver: { sqlDialect: "sqlserver", host: "localhost", port: testPort("sqlserver"), user: "sa", password: "Str0ng!Passw0rd", database: "master" },
};
