import { guessedKeysSuite } from "./suites/guessedKeys";
import { LIVE_DATABASES } from "./utils/liveDatabases";

guessedKeysSuite(LIVE_DATABASES.sqlserver);
