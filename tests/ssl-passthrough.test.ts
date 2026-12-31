// mysql2 rejects `ssl: true`, so it must become an object; pg takes `true` as is (SDH-598).

jest.mock("mysql2/promise", () => ({ createPool: jest.fn(() => ({ pool: { config: {} } })) }));
jest.mock("pg", () => ({ Pool: jest.fn(() => ({ options: {}, on: jest.fn() })) }));

import mysql from "mysql2/promise";
import pg from "pg";
import { Database } from "../src/db/database";

const mysqlCreatePool = mysql.createPool as unknown as jest.Mock;
const pgPool = (pg as any).Pool as jest.Mock;

const base = { host: "h", user: "u", password: "p", database: "d" };
const poolCfgMysql = async (ssl?: any) => {
    mysqlCreatePool.mockClear();
    const db: any = Database.create({ sqlDialect: "mysql", ...base, ...(ssl !== undefined ? { ssl } : {}) });
    await db.establishDatabaseConnection();
    return mysqlCreatePool.mock.calls[0][0];
};
const poolCfgPg = async (ssl?: any) => {
    pgPool.mockClear();
    const db: any = Database.create({ sqlDialect: "pgsql", ...base, ...(ssl !== undefined ? { ssl } : {}) });
    await db.establishDatabaseConnection();
    return pgPool.mock.calls[0][0];
};

describe("ssl passthrough", () => {
    describe("MySQL (mysql2 rejects ssl:true, and only checks the host name if asked)", () => {
        test("ssl:true → an object that checks the host name", async () => {
            expect((await poolCfgMysql(true)).ssl).toEqual({ verifyIdentity: true });
        });
        test("ssl object is passed through, plus the host name check", async () => {
            const ssl = { ca: "PEM", rejectUnauthorized: true, servername: "db.example.com" };
            expect((await poolCfgMysql(ssl)).ssl).toEqual({ ...ssl, verifyIdentity: true });
        });
        test("omitted → no ssl key (back-compat)", async () => {
            expect("ssl" in (await poolCfgMysql(undefined))).toBe(false);
        });
    });

    describe("Postgres (pg accepts ssl:true and the object directly)", () => {
        test("ssl:true → ssl:true", async () => {
            expect((await poolCfgPg(true)).ssl).toBe(true);
        });
        test("ssl object is passed through as-is", async () => {
            const ssl = { ca: "PEM", rejectUnauthorized: true };
            expect((await poolCfgPg(ssl)).ssl).toEqual(ssl);
        });
        test("omitted → no ssl key (back-compat)", async () => {
            expect("ssl" in (await poolCfgPg(undefined))).toBe(false);
        });
    });

    // mysql2 3.26+ refuses to fetch the server's RSA key without TLS unless told to. Weakening that must be
    // the caller's explicit choice, so an unset option must not reach the driver at all.
    describe("MySQL allowPublicKeyRetrieval", () => {
        const poolCfg = async (extra: object) => {
            mysqlCreatePool.mockClear();
            await (Database.create({ sqlDialect: "mysql", ...base, ...extra }) as any).establishDatabaseConnection();
            return mysqlCreatePool.mock.calls[0][0];
        };
        test.each([true, false])("%s is passed through", async (value) => {
            expect((await poolCfg({ allowPublicKeyRetrieval: value })).allowPublicKeyRetrieval).toBe(value);
        });
        test("omitted → left to the driver", async () => {
            expect("allowPublicKeyRetrieval" in (await poolCfg({}))).toBe(false);
        });
    });

    describe("§5 ssl:false == omit (no ssl key)", () => {
        test("mysql: ssl:false → no ssl key", async () => {
            expect("ssl" in (await poolCfgMysql(false))).toBe(false);
        });
        test("pgsql: ssl:false → no ssl key", async () => {
            expect("ssl" in (await poolCfgPg(false))).toBe(false);
        });
    });

    const warnFor = async (dialect: "mysql" | "pgsql", ssl: any) => {
        const warn = jest.fn();
        const db: any = Database.create({ sqlDialect: dialect, ...base, ...(ssl !== undefined ? { ssl } : {}), logger: { warn } });
        await db.establishDatabaseConnection();
        return warn;
    };
    describe("§6/§7 rejectUnauthorized:false warning", () => {
        test("mysql warns when rejectUnauthorized:false", async () => {
            expect(await warnFor("mysql", { rejectUnauthorized: false })).toHaveBeenCalledWith(expect.stringMatching(/verification is DISABLED/i));
        });
        for (const [label, ssl] of [["ssl:true", true], ["verify object", { rejectUnauthorized: true }], ["omitted", undefined], ["ssl:false", false]] as const) {
            test(`does NOT warn for ${label} (mysql & pgsql)`, async () => {
                expect(await warnFor("mysql", ssl)).not.toHaveBeenCalledWith(expect.stringMatching(/verification is DISABLED/i));
                expect(await warnFor("pgsql", ssl)).not.toHaveBeenCalledWith(expect.stringMatching(/verification is DISABLED/i));
            });
        }
    });

    test("§9 warns when both ssl and sshStream are set", async () => {
        const warn = jest.fn();
        const db: any = Database.create({ sqlDialect: "mysql", ...base, ssl: true, sshStream: {} as any, logger: { warn } });
        await db.establishDatabaseConnection();
        expect(warn).toHaveBeenCalledWith(expect.stringMatching(/both `ssl` and `sshConfig`/i));
    });
});

// SQL Server maps `ssl` onto tedious's own options instead of passing the object through.
describe("§8 SQL Server ssl → tedious options mapping", () => {
    const opts = (ssl?: any) => (Database.create({ sqlDialect: "sqlserver", host: "h", user: "u", password: "p", database: "d", ...(ssl !== undefined ? { ssl } : {}) }) as any).sqlServerTlsOptions();

    test("omitted → local default (encrypt off, trust self-signed)", () => {
        expect(opts(undefined)).toEqual({ encrypt: false, trustServerCertificate: true });
    });
    test("false → same as omitted", () => {
        expect(opts(false)).toEqual({ encrypt: false, trustServerCertificate: true });
    });
    test("true → encrypt on, verify against system CAs", () => {
        expect(opts(true)).toEqual({ encrypt: true, trustServerCertificate: false });
    });
    test("{ca, rejectUnauthorized:true} → encrypt on, verify, ca in cryptoCredentialsDetails", () => {
        expect(opts({ ca: "PEM", rejectUnauthorized: true })).toEqual({
            encrypt: true, trustServerCertificate: false, cryptoCredentialsDetails: { ca: "PEM" },
        });
    });
    test("{rejectUnauthorized:false} → encrypt on, trustServerCertificate (skip verify)", () => {
        expect(opts({ rejectUnauthorized: false })).toEqual({ encrypt: true, trustServerCertificate: true });
    });
    test("mutual TLS + SNI map into cryptoCredentialsDetails", () => {
        expect(opts({ cert: "C", key: "K", servername: "db.example.com" })).toEqual({
            encrypt: true, trustServerCertificate: false, cryptoCredentialsDetails: { cert: "C", key: "K", servername: "db.example.com" },
        });
    });

    test("{rejectUnauthorized:false} also warns that verification is disabled", () => {
        const warn = jest.fn();
        const db: any = Database.create({ sqlDialect: "sqlserver", host: "h", user: "u", password: "p", database: "d", ssl: { rejectUnauthorized: false }, logger: { warn } });
        db.sqlServerTlsOptions();
        expect(warn).toHaveBeenCalledWith(expect.stringMatching(/verification is DISABLED/i));
    });
    test("{rejectUnauthorized:true} does NOT warn", () => {
        const warn = jest.fn();
        const db: any = Database.create({ sqlDialect: "sqlserver", host: "h", user: "u", password: "p", database: "d", ssl: { rejectUnauthorized: true }, logger: { warn } });
        db.sqlServerTlsOptions();
        expect(warn).not.toHaveBeenCalled();
    });
});
