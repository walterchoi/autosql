import { connectTimeoutSuite } from "./suites/connectTimeout";
import { LIVE_DATABASES } from "./utils/liveDatabases";

connectTimeoutSuite(LIVE_DATABASES.sqlserver);
