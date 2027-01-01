// The ports are those of the test databases: tests/utils/testPorts.ts.
// 127.0.0.1, not `localhost`: Docker Desktop on Windows can route that over an IPv6 relay that stalls ~40ms per write.
const CONFIGS = {
    pgsql: { sqlDialect: "pgsql", host: "127.0.0.1", user: "test_user", password: "test_password", database: "postgres", schema: "test_schema", port: Number(process.env.AUTOSQL_TEST_PGSQL_PORT || 35432) },
    mysql: { sqlDialect: "mysql", host: "127.0.0.1", user: "root", password: "root", database: "mysql", schema: "test_schema", port: Number(process.env.AUTOSQL_TEST_MYSQL_PORT || 33306), allowPublicKeyRetrieval: true },
    sqlserver: { sqlDialect: "sqlserver", host: "127.0.0.1", user: "sa", password: "Str0ng!Passw0rd", database: "master", schema: "test_schema", port: Number(process.env.AUTOSQL_TEST_SQLSERVER_PORT || 31433) },
};

/** `shape: "unique"` adds a second unique column besides the key; "plain" does not. */
function makeOrders(n, shape = "unique") {
    const regions = ["north", "south", "east", "west"];
    return Array.from({ length: n }, (_, i) => {
        const row = {
            id: 100000 + i,
            region: regions[i % 4],
            amount: ((i * 7919) % 100000) / 100,
            qty: 1 + (i % 50),
            active: i % 3 === 0,
            event_date: `2026-0${1 + (i % 9)}-15`,
            created: `2026-01-${String(1 + (i % 28)).padStart(2, "0")}T00:00:${String(i % 60).padStart(2, "0")}Z`,
            note: `status note ${i % 40} – Zürich`,
        };
        if (shape === "unique") row.order_ref = `ORD-${String(i).padStart(8, "0")}`;
        return row;
    });
}

function percentile(samples, p) {
    const sorted = [...samples].sort((a, b) => a - b);
    return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)];
}

module.exports = { CONFIGS, makeOrders, percentile };
