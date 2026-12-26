import { nestedKeysSuite } from "./suites/nestedKeys";
import { LIVE_DATABASES } from "./utils/liveDatabases";

nestedKeysSuite(LIVE_DATABASES.sqlserver);
