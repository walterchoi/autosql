import { repeatedRowsSuite } from "./suites/repeatedRows";
import { LIVE_DATABASES } from "./utils/liveDatabases";

repeatedRowsSuite(LIVE_DATABASES.sqlserver);
