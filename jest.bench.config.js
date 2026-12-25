/** Kept out of `npm test` so everyday runs stay fast; run before merging a change to the inference or load hot paths. */
const base = require('./jest.config.js');

module.exports = {
  ...base,
  // Skips the DB check so the inference benchmarks run without a database.
  globalSetup: undefined,
  testMatch: ['**/*.bench.ts'],
  // Large datasets need more than the default 30s.
  testTimeout: 120000,
};
