import { historyTimesSuite } from "./suites/historyTimes";
import { LIVE_DATABASES } from "./utils/liveDatabases";

historyTimesSuite(LIVE_DATABASES.sqlserver);
