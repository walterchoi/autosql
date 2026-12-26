import { queryStreamSuite } from "./suites/queryStream";
import { LIVE_DATABASES } from "./utils/liveDatabases";

queryStreamSuite(LIVE_DATABASES.sqlserver);
