import { Database, DB_CONFIG } from "./utils/testConfig";
import type { DatabaseConfig } from "../src/config/types";
import fs from "fs";

const driverVersion = (JSON.parse(fs.readFileSync(require.resolve("mysql2/package.json"), "utf8")) as { version: string }).version;

// A caching_sha2_password login the server has not cached, over each kind of connection. Each case gets a
// fresh user, because one successful login caches the password and hides the problem.
describe("MySQL first login of an uncached caching_sha2_password user (live)", () => {
    let admin: Database;
    let serial = 0;
    const users: string[] = [];
    const exec = async (sql: string) => { const r = await admin.runQuery({ query: sql, params: [] }); if (!r.success) throw new Error(r.error); };
    beforeAll(async () => { admin = Database.create(DB_CONFIG.mysql); await admin.establishConnection(); });
    afterAll(async () => {
        for (const u of users) await exec(`DROP USER IF EXISTS '${u}'@'%'`);
        await admin.closeConnection();
    });
    const firstLogin = async (extra: Partial<DatabaseConfig>) => {
        const user = `autosql_pk_${process.pid}_${serial++}`;
        users.push(user);
        await exec(`CREATE USER '${user}'@'%' IDENTIFIED WITH caching_sha2_password BY 'Pk_test_1'`);
        await exec(`GRANT SELECT ON test_schema.* TO '${user}'@'%'`);
        const db = Database.create({ ...DB_CONFIG.mysql, user, password: "Pk_test_1", database: "test_schema", allowPublicKeyRetrieval: undefined, ...extra });
        await db.establishConnection();
        try { return await db.runQuery({ query: "SELECT 1 AS ok", params: [] }, 1); } finally { await db.closeConnection(); }
    };

    // The refusal arrived in mysql2 3.26.0; CI also runs the lowest supported version, 3.25.0.
    const [major, minor] = driverVersion.split(".").map(Number);
    const refuses = major > 3 || (major === 3 && minor >= 26);
    test(`without TLS, mysql2 ${driverVersion} ${refuses ? "refuses it, with a code that names the cause" : "still allows it"}`, async () => {
        expect(await firstLogin({})).toMatchObject(refuses ? { success: false, errorCode: "PUBLIC_KEY_RETRIEVAL_NOT_ALLOWED" } : { success: true });
    });
    test("allowPublicKeyRetrieval: true connects", async () => {
        expect(await firstLogin({ allowPublicKeyRetrieval: true })).toMatchObject({ success: true });
    });
    test("ssl connects without needing it", async () => {
        expect(await firstLogin({ ssl: { rejectUnauthorized: false } })).toMatchObject({ success: true });
    });
});
