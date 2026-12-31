import net from "net";
import tls from "tls";
import type { AddressInfo } from "net";
import { Database } from "../src/db/database";
import type { DatabaseConfig } from "../src/config/types";
import { TEST_CERT, TEST_KEY } from "./fixtures/tlsCert";

type Dialect = "mysql" | "pgsql";
const servers: net.Server[] = [];
afterEach(() => { for (const server of servers.splice(0)) server.close(); });

/** Speaks just enough of each protocol to reach TLS, then records the name asked for and whether the login followed. */
async function tlsServer(dialect: Dialect) {
    const seen = { sni: [] as (string | undefined)[], logins: 0 };
    const secureContext = tls.createSecureContext({ cert: TEST_CERT, key: TEST_KEY });
    const server = net.createServer(socket => {
        socket.on("error", () => undefined);
        if (dialect === "mysql") {
            // Protocol 10, thread 1, salts, capabilities with SSL (0x0800) and secure auth, utf8mb4.
            const body = Buffer.concat([Buffer.from([10]), Buffer.from("8.0.40\0"), Buffer.from([1, 0, 0, 0]), Buffer.from("12345678\0"),
                Buffer.from([0x0b, 0xaa, 45, 2, 0, 0x08, 0x80, 21]), Buffer.alloc(10), Buffer.from("123456789012\0"), Buffer.from("mysql_native_password\0")]);
            socket.write(Buffer.concat([Buffer.from([body.length, 0, 0, 0]), body]));
        }
        socket.once("data", (request: Buffer) => { // the client asks for TLS
            // mysql2 sends the start of its handshake right behind the request.
            socket.pause();
            const rest = request.subarray(dialect === "mysql" ? 36 : 8);
            if (rest.length > 0) socket.unshift(rest);
            if (dialect === "pgsql") socket.write("S");
            const secure = new tls.TLSSocket(socket, { isServer: true, secureContext, SNICallback: (name, done) => { seen.sni.push(name); done(null, secureContext); } });
            secure.on("error", () => undefined).once("data", () => { seen.logins++; secure.destroy(); });
        });
    });
    servers.push(server);
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    return { seen, port: (server.address() as AddressInfo).port };
}

describe.each(["mysql", "pgsql"] as const)("dialAddress and TLS (%s)", dialect => {
    const query = async (host: string, ssl: object = {}) => {
        const { seen, port } = await tlsServer(dialect);
        const db = Database.create({ sqlDialect: dialect, host, dialAddress: "127.0.0.1", port, user: "u", password: "p", connectTimeoutMs: 3000, ssl: { ca: TEST_CERT, ...ssl } });
        const result = await db.runQuery("SELECT 1", 1);
        await db.closeConnection();
        return { ...seen, error: result.error ?? "", errorCode: result.errorCode };
    };

    test("checks the certificate against the name, and asks for that name", async () => {
        const { sni, logins } = await query("db.autosql.test");
        expect(sni).toEqual(["db.autosql.test"]);
        expect(logins).toBe(1);
    });

    test("refuses a server whose certificate is for another name, before sending the login", async () => {
        const { sni, logins, error, errorCode } = await query("other.autosql.test");
        expect(sni).toEqual(["other.autosql.test"]);
        expect(logins).toBe(0);
        expect(error).toMatch(/altnames|does not match/i);
        expect(errorCode).toBe("ERR_TLS_CERT_ALTNAME_INVALID");
    });

    if (dialect !== "mysql") return;

    test("verifyIdentity left undefined still checks the name", async () => {
        expect((await query("other.autosql.test", { verifyIdentity: undefined })).logins).toBe(0);
    });

    test("verifyIdentity: false accepts a trusted certificate for another name", async () => {
        expect((await query("other.autosql.test", { verifyIdentity: false })).logins).toBe(1);
    });

    test("rejectUnauthorized: false skips the name check too", async () => {
        expect((await query("other.autosql.test", { rejectUnauthorized: false })).logins).toBe(1);
    });

    test("an IP address as host is refused, and the error says what to set", async () => {
        const { logins, error } = await query("127.0.0.1");
        expect(logins).toBe(0);
        expect(error).toMatch(/Set `host` to a name on the certificate.*dialAddress/);
    });
});

describe("dialAddress validation", () => {
    const make = (extra: Partial<DatabaseConfig>) => () => Database.create({ sqlDialect: "mysql", host: "db.example.com", dialAddress: "192.0.2.1", ...extra });
    test.each([
        ["a name", { dialAddress: "db.example.com" }], ["an empty string", { dialAddress: "" }], ["no host", { host: undefined }], ["another IP as host", { host: "192.0.2.9" }],
        ["an SSH tunnel", { sshConfig: { host: "b", port: 22, username: "u", destination_address: "d", destination_port: 1 } }],
    ] as [string, Partial<DatabaseConfig>][])("refuses %s", (_name, extra) => { expect(make(extra)).toThrow("dialAddress"); });
    test.each([{}, { dialAddress: "2001:db8::1" }, { host: "192.0.2.1" }])("accepts %p", extra => { expect(make(extra)).not.toThrow(); });
});
