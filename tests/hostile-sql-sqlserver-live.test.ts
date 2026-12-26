import { hostileSqlSuite } from "./suites/hostileSql";
import { LIVE_DATABASES } from "./utils/liveDatabases";

hostileSqlSuite(LIVE_DATABASES.sqlserver);
