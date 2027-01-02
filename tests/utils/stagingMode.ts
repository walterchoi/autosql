import { DEFAULTS } from "../../src/config/defaults";

// Most tests load a few rows, which skip staging by default. So they stage here, as they were written to.
// AUTOSQL_TEST_STAGING=auto runs them with the real default instead.
if (process.env.AUTOSQL_TEST_STAGING !== "auto") DEFAULTS.useStagingInsert = true;
