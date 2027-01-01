import fs from "fs";
import path from "path";
import { Database } from "../../src/db/database";
import type { DatabaseConfig } from "../../src/config/types";
import { isValidSingleQuery } from "../../src/db/utils/validateQuery";
import { assertTestPort, testPort } from "./testPorts";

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
              port: testPort("mysql"),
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
              port: testPort("pgsql"),
              updatePrimaryKey: true,
              addTimestamps: true
          }
      };

// A local config can name any port, so it is held to the same rule.
for (const config of Object.values(DB_CONFIG)) if (config.port !== undefined) assertTestPort(config.port);

export { Database, isValidSingleQuery };