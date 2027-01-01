// `setupFiles` doesn't cover this file.
import "./guardPorts";
import { DB_CONFIG } from "./testConfig";
import { Database } from "../../src/db/database";

// Otherwise an unreachable database fails dozens of tests with an empty error message.
export default async function globalSetup(): Promise<void> {
    const entries = Object.entries(DB_CONFIG);
    const MAX_ATTEMPTS = 8; // about 20 s per database (each probe about 2 s, plus 1 s between attempts)
    const unreachable: string[] = [];

    for (const [name, config] of entries) {
        let ok = false;
        let lastErr = "";
        for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            const db = Database.create(config);
            try {
                await db.establishConnection();
                const r = await db.runQuery({ query: "SELECT 1 AS ok", params: [] });
                if (r.success) ok = true;
                else lastErr = r.error || "connection failed";
            } catch (e: any) {
                lastErr = e?.code || e?.message || String(e);
            } finally {
                try { await db.closeConnection(); } catch { /* ignore */ }
            }
            if (ok) break;
            if (attempt < MAX_ATTEMPTS) await new Promise((res) => setTimeout(res, 1000));
        }
        if (!ok) {
            unreachable.push(`${name} (${config.sqlDialect} @ ${config.host || "localhost"}:${config.port ?? "?"}) — ${lastErr || "no connection"}`);
        }
    }

    if (unreachable.length) {
        throw new Error(
            `\n\n❌ Database preflight failed — these test databases are not reachable:\n` +
            unreachable.map((u) => `   • ${u}`).join("\n") +
            `\n\nStart them (and wait for healthy), then re-run the suite:\n` +
            `   npm run db:up\n\n` +
            `This check exists so a DB-down run fails clearly here, instead of as dozens of empty\n` +
            `ECONNREFUSED errors deep in the live tests.\n`
        );
    }
}
