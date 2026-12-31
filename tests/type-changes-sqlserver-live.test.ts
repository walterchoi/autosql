import { typeChangesSuite } from "./suites/typeChanges";
import { LIVE_DATABASES } from "./utils/liveDatabases";

typeChangesSuite(LIVE_DATABASES.sqlserver);
