import { largeStreamSuite } from "./suites/largeStream";
import { LIVE_DATABASES } from "./utils/liveDatabases";

largeStreamSuite(LIVE_DATABASES.sqlserver);
