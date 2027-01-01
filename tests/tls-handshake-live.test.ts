import { DB_CONFIG, Database } from "./utils/testConfig";
import { testPort } from "./utils/testPorts";

// Both Docker databases present a self-signed certificate, so rejectUnauthorized:true must fail if verification is real.

// SQL Server's pool connects eagerly, unlike mysql and pg, so the rejection comes from establishConnection.
describe("TLS handshake (live) for SQLSERVER", () => {
    const CFG = { sqlDialect: "sqlserver" as const, host: "localhost", user: "sa", password: "Str0ng!Passw0rd", database: "master", port: testPort("sqlserver"), useWorkers: false };

    test("rejectUnauthorized:false connects with encryption on", async () => {
        const db = Database.create({ ...CFG, ssl: { rejectUnauthorized: false } });
        await db.establishConnection();
        try {
            const r = await db.runQuery({ query: "SELECT encrypt_option FROM sys.dm_exec_connections WHERE session_id = @@SPID", params: [] });
            expect(r.success).toBe(true);
            expect(String((r.results![0] as any).encrypt_option)).toBe("TRUE");
        } finally {
            await db.closeConnection();
        }
    }, 20000);

    test("rejectUnauthorized:true REJECTS the untrusted self-signed cert at connect time", async () => {
        const db = Database.create({ ...CFG, ssl: { rejectUnauthorized: true } });
        await expect(db.establishConnection()).rejects.toThrow(/connection failed/i);
        await db.closeConnection().catch(() => {});
    }, 20000);
});

Object.values(DB_CONFIG)
    .filter(c => c.sqlDialect === "mysql" || c.sqlDialect === "pgsql")
    .forEach((config) => {
        describe(`TLS handshake (live) for ${config.sqlDialect.toUpperCase()}`, () => {
            const sslInUse = async (db: Database): Promise<boolean> => {
                if (config.sqlDialect === "mysql") {
                    const r = await db.runQuery({ query: "SHOW SESSION STATUS LIKE 'Ssl_cipher'", params: [] });
                    if (!r.success || !r.results?.length) return false;
                    const cipher = String((r.results[0] as any).Value ?? Object.values(r.results[0])[1] ?? "");
                    return cipher.length > 0;
                }
                const r = await db.runQuery({ query: "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()", params: [] });
                return !!(r.success && r.results?.[0] && Object.values(r.results[0])[0] === true);
            };

            test("rejectUnauthorized:false connects over a real (encrypted) TLS session", async () => {
                const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, ssl: { rejectUnauthorized: false } });
                await db.establishConnection();
                try {
                    expect(await sslInUse(db)).toBe(true);
                } finally {
                    await db.closeConnection();
                }
            });

            test("rejectUnauthorized:true REJECTS the untrusted self-signed cert (verification is real)", async () => {
                const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, ssl: { rejectUnauthorized: true } });
                await db.establishConnection();
                try {
                    const r = await db.runQuery({ query: "SELECT 1 AS one", params: [] });
                    expect(r.success).toBe(false);
                    expect(String(r.error)).toMatch(/ssl|tls|handshake|certificate|self.?signed|depth/i);
                } finally {
                    await db.closeConnection();
                }
            }, 20000);
        });
    });
