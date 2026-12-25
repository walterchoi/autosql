// Deadlock victim (1205) and lock timeout (1222) are left out on purpose: they are transient and
// must reach runTransaction's whole-transaction retry.
export const SQL_SERVER_PERMANENT_ERRORS = [
  "102",   // Incorrect syntax
  "156",   // Incorrect syntax near a keyword
  "207",   // Invalid column name
  "208",   // Invalid object name
  "245",   // Conversion failed
  "515",   // Cannot insert NULL into a NOT NULL column
  "547",   // Foreign key or check violation
  "2627",  // Unique or primary key violation
  "2601",  // Duplicate key row in a unique index
  "4060",  // Cannot open database
  "18456", // Login failed
  "229",   // Permission denied
  "8114",  // Error converting data type
  "8152",  // String or binary data would be truncated
  "ELOGIN", // tedious's connect-time login failure, which never gets a numeric code
];
