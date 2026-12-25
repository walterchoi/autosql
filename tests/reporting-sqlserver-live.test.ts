import { reportingSuite } from "./suites/reporting";
import { LIVE_DATABASES } from "./utils/liveDatabases";

reportingSuite(LIVE_DATABASES.sqlserver);
