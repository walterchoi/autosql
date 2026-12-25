import { mergeRulesSuite } from "./suites/mergeRules";
import { LIVE_DATABASES } from "./utils/liveDatabases";

mergeRulesSuite(LIVE_DATABASES.sqlserver);
