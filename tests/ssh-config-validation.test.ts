import fs from "fs/promises";
import os from "os";
import path from "path";

// ssh2's Client is stubbed because a real connect() needs a live SSH server.

(globalThis as any).__capturedSshConnectConfigs = [];

jest.mock("ssh2", () => {
    class FakeClient {
        private errCb?: (err: Error) => void;
        on(event: string, cb: (err: Error) => void) {
            if (event === "error") this.errCb = cb;
            return this;
        }
        connect(cfg: unknown) {
            (globalThis as any).__capturedSshConnectConfigs.push(cfg);
            // Fail quickly: only the arguments passed to connect() matter here.
            process.nextTick(() => this.errCb?.(new Error("mock: no real connection attempted")));
        }
    }
    return { Client: FakeClient };
});

// Must load after the ssh2 mock above is registered.
const { setSSH } = require("../src/helpers/ssh");

beforeEach(() => { (globalThis as any).__capturedSshConnectConfigs = []; });

describe("setSSH — synchronous validation", () => {
    test("a missing username throws before any connection attempt", async () => {
        await expect(setSSH({ host: "h", destination_address: "d", destination_port: 1 } as any))
            .rejects.toThrow("No SSH username provided in sshKeys config.");
        expect((globalThis as any).__capturedSshConnectConfigs).toHaveLength(0);
    });

    test("outlier: an entirely falsy sshKeys also throws the username error, not a TypeError", async () => {
        await expect(setSSH(undefined as any)).rejects.toThrow("No SSH username provided in sshKeys config.");
    });

    test("private_key_path resolves into the connect config when private_key isn't set directly", async () => {
        const tmpFile = path.join(os.tmpdir(), `autosql-ssh-key-test-${Date.now()}.pem`);
        await fs.writeFile(tmpFile, "FAKE-PRIVATE-KEY-CONTENTS");
        try {
            await expect(
                setSSH({
                    username: "u", host: "h", destination_address: "d", destination_port: 1,
                    private_key_path: tmpFile,
                } as any)
            ).rejects.toThrow(); // the mock Client always rejects

            const configs = (globalThis as any).__capturedSshConnectConfigs;
            expect(configs).toHaveLength(1);
            expect(configs[0].privateKey).toBe("FAKE-PRIVATE-KEY-CONTENTS");
        } finally {
            await fs.unlink(tmpFile).catch(() => {});
        }
    });

    test("private_key (direct) takes priority — private_key_path is never read when it's set", async () => {
        const tmpFile = path.join(os.tmpdir(), `autosql-ssh-key-unused-${Date.now()}.pem`);
        await fs.writeFile(tmpFile, "SHOULD-NOT-BE-READ");
        try {
            await expect(
                setSSH({
                    username: "u", host: "h", destination_address: "d", destination_port: 1,
                    private_key: "DIRECT-KEY-CONTENTS", private_key_path: tmpFile,
                } as any)
            ).rejects.toThrow();

            const configs = (globalThis as any).__capturedSshConnectConfigs;
            expect(configs[0].privateKey).toBe("DIRECT-KEY-CONTENTS");
        } finally {
            await fs.unlink(tmpFile).catch(() => {});
        }
    });
});
