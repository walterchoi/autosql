import { concurrentStagingSuite } from "./suites/concurrentStaging";
import { LIVE_DATABASES } from "./utils/liveDatabases";

concurrentStagingSuite(LIVE_DATABASES.sqlserver);
