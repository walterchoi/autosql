import { keyDesignSuite } from "./suites/keyDesign";
import { LIVE_DATABASES } from "./utils/liveDatabases";

keyDesignSuite(LIVE_DATABASES.sqlserver);
