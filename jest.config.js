// A non-UTC default so timezone bugs can't hide behind a UTC CI host (A1); `TZ=UTC npm test` overrides it.
// Set here because workers read TZ at startup, and changing it mid-run is unreliable, especially on Windows.
process.env.TZ = process.env.TZ || "Australia/Sydney";

module.exports = {
  preset: "ts-jest",
  testEnvironment: "node",
  // No test connects to a database's standard port unless AUTOSQL_TEST_STANDARD_PORTS says so.
  setupFiles: ["<rootDir>/tests/utils/guardPorts.ts", "<rootDir>/tests/utils/stagingMode.ts"],
  testTimeout: 30000,
  transform: {
    "^.+\\.tsx?$": ["ts-jest", { useESM: true }]
  },
  moduleFileExtensions: ["ts", "tsx", "js", "mjs", "cjs"],
  moduleNameMapper: {
    "^(\\.{1,2}/src/.*)\\.js$": "$1.ts"
  },
  extensionsToTreatAsEsm: [".ts"],
  // Fails fast with a clear message when a test database is unreachable.
  globalSetup: "<rootDir>/tests/utils/globalSetup.ts",
  // A floor, not a target: a few points under the full suite's coverage on CI.
  // Only meaningful for the full suite; the unit-only subset would fail it.
  coverageThreshold: {
    global: {
      statements: 85,
      branches: 74,
      functions: 83,
      lines: 87
    }
  }
};
