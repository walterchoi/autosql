// The suites create and drop tables, so none of them uses a database's standard port by default: whatever listens there is
// somebody's own.
const DEFAULTS = { mysql: 33306, pgsql: 35432, sqlserver: 31433 } as const;

export const STANDARD_PORTS = [1433, 3306, 5432];

/** Set `AUTOSQL_TEST_STANDARD_PORTS=1` to run against a server on a standard port on purpose. */
export function assertTestPort(port: number): number {
    if (STANDARD_PORTS.includes(port) && !process.env.AUTOSQL_TEST_STANDARD_PORTS) {
        throw new Error(`Tests don't connect to the standard port ${port}. Set AUTOSQL_TEST_STANDARD_PORTS=1 if that server is yours to write to.`);
    }
    return port;
}

export function testPort(dialect: keyof typeof DEFAULTS): number {
    return assertTestPort(Number(process.env[`AUTOSQL_TEST_${dialect.toUpperCase()}_PORT`] || DEFAULTS[dialect]));
}
