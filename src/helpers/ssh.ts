import { readFile } from "fs/promises";
import crypto from "crypto";
import type { Client, ClientChannel } from "ssh2";
import type * as ssh2 from "ssh2";
import type { SSHKeys, DatabaseConfig } from "../config/types";

// Same format as `ssh-keyscan host | ssh-keygen -lf -`, so users can paste what it prints.
export function sshHostKeyFingerprint(key: Buffer): string {
    return "SHA256:" + crypto.createHash("sha256").update(key).digest("base64").replace(/=+$/, "");
}

// Base64 is case-sensitive, so the digest must not be lower-cased.
export function fingerprintMatches(key: Buffer, expected: string): boolean {
    const norm = (fp: string) => fp.trim().replace(/^SHA256:/i, "").replace(/=+$/, "");
    return norm(sshHostKeyFingerprint(key)) === norm(expected);
}

export async function setSSH(sshKeys: SSHKeys, logger?: DatabaseConfig["logger"]): Promise<{ stream: ClientChannel; sshClient: Client }> {
  // eslint-disable-next-line @typescript-eslint/naming-convention -- a class reference, not data
  let SSHClient: typeof ssh2.Client;

  try {
    // Lazy: ssh2 is an optional peer dependency, needed only when sshConfig is set.
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    SSHClient = (require("ssh2") as typeof ssh2).Client;
  } catch {
    throw new Error(
      `SSH tunnel config specified but 'ssh2' is not installed. Please run: npm install ssh2`
    );
  }

  // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- plain-JS callers can omit sshConfig or its username.
  if (!sshKeys || !sshKeys.username) {
    throw new Error("No SSH username provided in sshKeys config.");
  }

  // Read into a local: the caller may reuse its sshKeys object.
  let privateKey = sshKeys.private_key;
  if (sshKeys.private_key_path && !privateKey) {
    privateKey = await readFile(sshKeys.private_key_path, "utf-8");
  }

  const warn = logger?.warn ?? ((m: string) => { console.warn(m); });

  const sshConfig: ssh2.ConnectConfig = {
    host: sshKeys.host,
    port: sshKeys.port,
    username: sshKeys.username,
    readyTimeout: sshKeys.timeout ?? 10000,
    ...(sshKeys.password && { password: sshKeys.password }),
    ...(privateKey && { privateKey }),
    ...(sshKeys.debug && {
      debug: (msg: string) => {
        if (msg.includes("Outgoing") || msg.includes("Client")) {
          (logger?.log ?? ((m: string) => { console.log(m); }))(msg);
        }
      }
    })
  };

  // Without a `hostVerifier`, ssh2 accepts any key the server presents, so a man-in-the-middle goes unnoticed (A7).
  if (sshKeys.hostFingerprint) {
    const hostFingerprint = sshKeys.hostFingerprint;
    sshConfig.hostVerifier = (key: Buffer): boolean => {
      const ok = fingerprintMatches(key, hostFingerprint);
      if (!ok) {
        warn(`SSH host-key verification FAILED for ${sshKeys.host}: presented key ${sshHostKeyFingerprint(key)} does not match the pinned hostFingerprint. Refusing the tunnel.`);
      }
      return ok;
    };
  } else {
    warn(`SSH tunnel to ${sshKeys.host} is connecting WITHOUT host-key verification (no 'hostFingerprint' set). The bastion's identity is not checked, so the tunnel — and the database credentials it carries — are susceptible to a man-in-the-middle. Set sshKeys.hostFingerprint (e.g. from 'ssh-keyscan -t ed25519 <host> | ssh-keygen -lf -') to verify.`);
  }

  const sshClient = new SSHClient();

  const stream: ClientChannel = await new Promise((resolve, reject) => {
    sshClient
      .on("ready", () => {
        sshClient.forwardOut(
          sshKeys.source_address ?? "127.0.0.1",
          sshKeys.source_port ?? 0,
          sshKeys.destination_address,
          sshKeys.destination_port,
          (err, stream) => {
            if (err) { reject(err); return; }

            stream.on("close", () => sshClient.end());
            resolve(stream);
          }
        );
      })
      .on("error", reject)
      .connect(sshConfig);
  });

  return { stream, sshClient };
}
