import { commitUnknownSuite } from "./suites/commitUnknown";
import { LIVE_DATABASES } from "./utils/liveDatabases";

commitUnknownSuite(LIVE_DATABASES.sqlserver);
