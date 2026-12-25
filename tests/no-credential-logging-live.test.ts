import { DB_CONFIG, Database } from "./utils/testConfig";

// Driver messages may include the host or user, but the password must never reach any log channel (R7).

const SENTINEL_PASSWORD = "S3NTINEL_wrong_pw_do_not_log_9x7q";

Object.values(DB_CONFIG).forEach((config) => {
    describe(`no credential logging (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        test("a failed connection never logs the password", async () => {
            const logs: string[] = [];
            const capture = (m: any) => logs.push(String(m));
            const db = Database.create({
                ...config,
                password: SENTINEL_PASSWORD,
                logger: { log: capture, warn: capture, error: capture },
                maxQueryAttempts: 1,
            } as any);

            // These may throw. Only what gets logged along the way matters.
            try {
                await db.establishConnection();
                await db.runQuery({ query: "SELECT 1 AS one", params: [] });
            } catch {
                /* expected: authentication failure */
            } finally {
                await db.closeConnection().catch(() => {});
            }

            const joined = logs.join("\n");
            expect(joined).not.toContain(SENTINEL_PASSWORD);
        });
    });
});
