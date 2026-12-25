import fs from "fs";
import path from "path";
import { Database } from "../../src/db/database";
import type { DatabaseConfig } from "../../src/config/types";
import { isValidSingleQuery } from "../../src/db/utils/validateQuery";

const CONFIG_PATH = path.resolve(__dirname, "./config.local.json");

export const DB_CONFIG: Record<string, DatabaseConfig> = fs.existsSync(CONFIG_PATH)
    ? (JSON.parse(fs.readFileSync(CONFIG_PATH, "utf-8")) as Record<string, DatabaseConfig>)
    : {
          mysql: {
              sqlDialect: "mysql",
              host: "localhost",
              user: "root",
              password: "root",
              database: "mysql",
              schema: "test_schema",
              port: 3306,
              // The test server has no TLS, and a fresh container has no cached logins (docs/security.md).
              allowPublicKeyRetrieval: true,
              updatePrimaryKey: true,
              addTimestamps: true
          },
          pgsql: {
              sqlDialect: "pgsql",
              host: "localhost",
              user: "test_user",
              password: "test_password",
              database: "postgres",
              schema: "test_schema",
              port: 5432,
              updatePrimaryKey: true,
              addTimestamps: true
          }
      };

export { Database, isValidSingleQuery };