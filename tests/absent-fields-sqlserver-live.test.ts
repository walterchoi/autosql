import { absentFieldsSuite } from "./suites/absentFields";
import { LIVE_DATABASES } from "./utils/liveDatabases";

absentFieldsSuite(LIVE_DATABASES.sqlserver);
