import crypto from 'crypto';

/** Leftovers younger than this may belong to a load that is still running. */
export const STAGING_MAX_AGE_SECONDS = 24 * 60 * 60;

// Postgres' limit, the smallest of the three; it would silently truncate a longer name.
const MAX_IDENTIFIER_LENGTH = 63;
const STAMP = /^([0-9a-z]{6})[0-9a-f]{6}$/;

/** Starts with the time in base-36 seconds, because Postgres and MySQL can't reliably say when a table was created. */
export function createStagingStamp(now: number = Date.now()): string {
    return Math.floor(now / 1000).toString(36).padStart(6, '0') + crypto.randomBytes(3).toString('hex');
}

/** False for anything that isn't one of our stamps, so another table is never treated as a leftover. */
export function isExpiredStagingStamp(stamp: string, now: number = Date.now()): boolean {
    const match = STAMP.exec(stamp);
    if (!match) return false;
    return Math.floor(now / 1000) - parseInt(match[1], 36) > STAGING_MAX_AGE_SECONDS;
}

/** Hashes the tail of a long table name, so two long names sharing a start stay distinct. */
export function fitTableName(table: string, reserved: number): string {
    const room = MAX_IDENTIFIER_LENGTH - reserved;
    if (Buffer.byteLength(table, 'utf8') <= room) return table;
    const hash = crypto.createHash('sha256').update(table).digest('hex').slice(0, 8);
    let head = table;
    while (head.length > 0 && Buffer.byteLength(head, 'utf8') > room - hash.length - 1) head = head.slice(0, -1);
    return `${head}_${hash}`;
}

/** Unique per load: two loads sharing a staging table would drop or merge each other's rows. */
export function createLoadStagingPrefix(basePrefix: string, now?: number): string {
    return `${basePrefix}${createStagingStamp(now)}__`;
}

/** Tables named before 4.0 carry no time, so they never match: an older version may still be using them. */
export function isExpiredLoadStagingTable(name: string, table: string, basePrefix: string, now?: number): boolean {
    if (!name.startsWith(basePrefix)) return false;
    const stamp = name.slice(basePrefix.length, basePrefix.length + 12);
    const prefix = `${basePrefix}${stamp}__`;
    return name === prefix + fitTableName(table, prefix.length) && isExpiredStagingStamp(stamp, now);
}
