import { uniqueKeptSuite } from "./suites/uniqueKept";
import { LIVE_DATABASES } from "./utils/liveDatabases";

uniqueKeptSuite(LIVE_DATABASES.sqlserver);
