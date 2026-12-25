import crypto from "crypto";
import { sshHostKeyFingerprint, fingerprintMatches } from "../src/helpers/ssh";

// ssh2 does no host key verification by default, which allows a man-in-the-middle (A7).
describe("SSH host-key fingerprint verification (A7)", () => {
    const key = Buffer.from("a-fake-host-key-blob-for-testing");
    // Computed independently, in OpenSSH format with the base64 padding stripped.
    const ref = "SHA256:" + crypto.createHash("sha256").update(key).digest("base64").replace(/=+$/, "");

    test("produces the OpenSSH SHA256:base64 form (not hex, no padding)", () => {
        const fp = sshHostKeyFingerprint(key);
        expect(fp).toBe(ref);
        expect(fp).toMatch(/^SHA256:[A-Za-z0-9+/]+$/);
    });

    test("matches the correct fingerprint (tolerating the SHA256: prefix and padding)", () => {
        expect(fingerprintMatches(key, ref)).toBe(true);
        expect(fingerprintMatches(key, ref.replace(/^SHA256:/, ""))).toBe(true);
        expect(fingerprintMatches(key, ref + "==")).toBe(true);
    });

    test("rejects a wrong fingerprint", () => {
        const other = "SHA256:" + crypto.createHash("sha256").update(Buffer.from("different")).digest("base64").replace(/=+$/, "");
        expect(fingerprintMatches(key, other)).toBe(false);
        expect(fingerprintMatches(key, "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")).toBe(false);
    });

    test("tolerates a lower-case 'sha256:' prefix", () => {
        expect(fingerprintMatches(key, ref.replace(/^SHA256:/, "sha256:"))).toBe(true);
    });

    test("refuses a case-flipped digest (base64 is case-sensitive)", () => {
        const [prefix, digest] = ref.split(":");
        const flipped = `${prefix}:${[...digest].map(ch => (ch === ch.toUpperCase() ? ch.toLowerCase() : ch.toUpperCase())).join("")}`;
        expect(flipped).not.toBe(ref); // the negative check means nothing if the flip changed nothing
        expect(fingerprintMatches(key, flipped)).toBe(false);
    });
});
