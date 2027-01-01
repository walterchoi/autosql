import type { Client as SSHClient, ClientChannel } from "ssh2";
import type { DuplicateKeyError, NullKeyError } from "../errors";

// Values are arbitrary caller JSON; every consumer narrows per value, so `any` avoids a guard at ~90 call sites.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type DataRow = Record<string, any>;

export interface ColumnDefinition {
  type: string | null;
  length?: number;
  allowNull?: boolean;
  /** False means duplicates were seen. Leave it unset when unknown, or a real constraint could be dropped. */
  unique?: boolean;
  /** From introspection, never guessed: MySQL names a unique after its column, so an invented name breaks `DROP INDEX`. */
  uniqueName?: string;
  index?: boolean;
  pseudounique?: boolean;
  categorical?: boolean;
  singleValue?: boolean;
  primary?: boolean;
  autoIncrement?: boolean;
  // renderColumnDefault throws on any other type.
  default?: string | number | bigint | boolean | null;
  /** DDL expression from the catalog. Kept out of `default`, which is bound as a row value and would store its text (A3). */
  ddlDefault?: string | null;
  decimal?: number;
  /** Fractional second digits, when the column has fewer or more than the dialect's default (MySQL 0, others all). */
  fractionDigits?: number;
  calculated?: boolean;
  updatedCalculated?: boolean;
  calculatedDefault?: string | number | bigint | boolean | null;
  previousType?: string;
  tableName?: string[];
}

export type MetadataHeader = Record<string, ColumnDefinition>;

/** `existingSchema` (N1) must be autosql's last resolved schema: missing managed columns would be re-added.
 * Drop it on a load error or detected drift. */
export interface AutoSQLOptions {
  assumeSchema?: MetadataHeader;
  existingSchema?: MetadataHeader;
  /** Default `'last_wins'` does no check. `'error'` fails the call with `DuplicateKeyError` before any DDL or write.
   * Cannot see collation collisions (case-insensitive MySQL). See docs/api.md, "Key validation". */
  onDuplicateKey?: 'last_wins' | 'error';
  /** Default `'driver'` leaves it to the database. `'error'` fails with `NullKeyError` before any DDL or write.
   * Cannot see a blank that the caller hashed or encrypted first. */
  onNullKey?: 'driver' | 'error';
  signal?: AbortSignal;
}

export interface OpenStreamOptions {
  /** Covers every `write()` and `end()`. */
  signal?: AbortSignal;
  /** Identifies the load session, not one run: a run id would give each retry a fresh table and restart the load.
   * One writer per key: autosql does not serialise them. See docs/streaming.md. */
  sessionKey?: string;
  /** Checked per `write()` chunk against the declared `primaryKey`; does nothing without one.
   * Rows re-sent across chunks are not an error: they still merge to one row. */
  onDuplicateKey?: 'last_wins' | 'error';
  /** Checked per `write()` chunk against the declared `primaryKey`; does nothing without one. */
  onNullKey?: 'driver' | 'error';
  /** Types for columns you already know, such as text for a code with leading zeros. The rest are inferred, and so is what you
   * leave out of a column, such as `allowNull`. A column that no row has is not added. */
  assumeSchema?: MetadataHeader;
}

/** `dropped: false` means the staged rows are still there, and the next stream with this `sessionKey` takes them up again. */
export interface AbortResult {
  dropped: boolean;
  stagingTable: string;
  error?: string;
  errorCode?: string;
}

export interface TablePreview {
  table: string;
  action: 'create' | 'alter' | 'noop';
  /** Includes managed columns (dwh_* timestamps, surrogate key). */
  inferredSchema: MetadataHeader;
  /** `null` if the table does not exist yet. */
  currentSchema: MetadataHeader | null;
  /** `null` on `create`. */
  changes: AlterTableChanges | null;
  ddl: string[];
  /** Changes that need an opt-in flag, e.g. `deleteColumns` to drop a column. */
  blockedChanges: string[];
}

/** Writes nothing, unlike `safeMode`, which loads the data but skips DDL. */
export interface AutoSQLPreview {
  warnings: string[];
  /** More than one entry when `autoSplit` or nested extraction applies. */
  tables: TablePreview[];
  /** Omitted when the default heuristic applies. */
  numberFormat?: { thousands: string; decimal: string };
  rowCount: number;
}

export type KeySource = "caller" | "table" | "inferred" | "none";
export type DateOrder = "DMY" | "MDY";
export type supportedDialects = "mysql" | "pgsql" | "sqlserver";

export interface AlterTableChanges {
  addColumns: MetadataHeader;
  modifyColumns: MetadataHeader;
  dropColumns: string[];
  renameColumns: { oldName: string; newName: string }[];
  nullableColumns: string[];
  noLongerUnique: string[];
  primaryKeyChanges: string[];
  /** MySQL's `DROP PRIMARY KEY` errors on a keyless table, so `false` suppresses it. Undefined counts as `true`. */
  primaryKeyExistedBefore?: boolean;
}
  
export interface DatabaseConfig {
      sqlDialect: supportedDialects;
      host?: string;
      /** Connect to this IP address instead of looking up `host`, which stays the name for TLS. For an address you have already
       * checked, so that a second lookup can't lead somewhere else. */
      dialAddress?: string;
      user?: string;
      password?: string;
      database?: string;
      port?: number;
      schema?: string;
      table?: string;
      /** Default 5. Raise for parallel or worker loads, but stay under the server's own limit. */
      connectionLimit?: number;
      /** Milliseconds for one attempt to connect; most calls make three. Unset keeps the driver's own limit, and `pg` has none.
       * Doesn't cover queries, waiting for a free connection, or the SSH handshake (`sshConfig.timeout`). */
      connectTimeoutMs?: number;

      metaData?: {
        [tableName: string]: MetadataHeader;
      };
      existingMetaData?: {
        [tableName: string]: MetadataHeader;
      };
      updatePrimaryKey?: boolean;
      /** Unset: autosql guesses one for a new table. `[]`: the table gets no key. */
      primaryKey?: string[];

      /** Default false, used only when no natural key is found. Such a table appends on every load, never upserts.
       * Not compatible with `addHistory`, `addNested` or `autoSplit`. */
      surrogateKey?: boolean;
      /** Default `"autosql_id"`. */
      surrogateKeyColumn?: string;
      engine?: string;
      charset?: string;
      collate?: string;
      encoding?: string;

      /** MySQL only, default false. Converts text columns on a pre-existing table to `charset`, best-effort. */
      upgradeCharset?: boolean;

      pseudoUnique?: number;
      categorical?: number;
      autoIndexing?: boolean;
      /** Default false: the single-column fallback runs first and can pick a column unique only in this batch.
       * A `primaryKey` hint is always composite-first. */
      preferCompositeKeys?: boolean;
      /** Default false. Adds a lone unique `id` / `*_id` column to a `primaryKey` hint that is not unique on its own. */
      extendHintWithUniqueId?: boolean;
      /** Never inferred as a key, e.g. random-IV ciphertext, which looks ideal. An explicit `primaryKey` still wins. */
      excludeKeyCandidates?: string[];
      /** Default 0 (always infer). Under about ten rows nearly every column looks unique. */
      minRowsForKeyInference?: number;
      /** Default false: a column that is distinct in one load may repeat in the next. False wins over `inferAdditionalUniques`. */
      inferUnique?: boolean;
      /** Default true. Set false for composite keys: a stray `UNIQUE(id)` on MySQL lets an upsert overwrite another key's row. */
      inferAdditionalUniques?: boolean;
      /** Unset keeps full scale up to the dialect limit. Past the cap, values are rounded with a warning. */
      decimalMaxLength?: number;
      /** Default false. Stores the exact value as text instead of rounding when the scale exceeds the cap. */
      decimalToVarchar?: boolean;
      maxKeyLength?: number;
      /** Default 4. The search is O(2^N) and can hang on a wide table with no natural key. */
      maxCompositeKeyColumns?: number;
      maxVarcharLength?: number,

      sampling?: number;
      samplingMinimum?: number;

      insertType?: "UPDATE" | "INSERT";
      insertStack?: number;
      /** Default false, requires `useStagingInsert`. Falls back to INSERT on error. Postgres needs `pg-copy-streams`. */
      bulkLoad?: boolean;

      safeMode?: boolean;
      deleteColumns?: boolean;

      /** Default false: the load fails instead, so one batch can't remove a uniqueness guarantee. */
      dropUniqueConstraints?: boolean;

      autoSplit?: boolean;

      addTimestamps?: boolean;
      /** Default 'auto': staging, except for a small load that one plain insert stores just as safely. `true` always stages, `false` never does.
       * `bulkLoad` and `addHistory` need staging. */
      useStagingInsert?: boolean | "auto";
      addHistory?: boolean;
      historyTables?: string[];
      addNested?: boolean;
      nestedTables?: string[];
      /** Default false: null clears the stored value. True leaves out a column that is null in every row of the load. */
      excludeBlankColumns?: boolean;
      /** For dates such as 03/04/2026. Unset, the order is worked out from the load, and text is kept if nothing settles it. */
      dateOrder?: DateOrder;
      /** Text that means null. Default `['', 'null', '\\N']`. `[]` stores text exactly as sent. */
      nullValues?: string[];
      /** `'error'` fails a load whose keys differ only in ways the database ignores (ABC and abc). Needs staging. */
      onKeyCollision?: "database" | "error";
      /** Default false. True keeps the database's own messages, which can quote row values, out of results and logs. */
      redactErrors?: boolean;
      /** `dateOrder` for single columns, which goes before it. During a load it also holds what was worked out; null means nothing settled it. */
      columnDateOrders?: Record<string, DateOrder | null>;
      /** Default `'keep'`: a field missing from a row keeps the stored value when the row updates. `'null'` clears it. */
      absentFields?: "keep" | "null";

      /** Default false because it mutates data: strips NUL bytes and unpaired surrogates, which Postgres rejects. */
      sanitizeInvalidChars?: boolean;

      useWorkers?: boolean;
      maxWorkers?: number;

      /** Seconds per task, default 0 (disabled). Only guards a worker that is alive but stuck. */
      workerTaskTimeout?: number;

      /** Stored as varchar, for identifiers that look numeric (phone numbers, zip codes, padded codes). */
      forceStringColumns?: string[];

      /** Needed for `0`/`1` flags, which infer as integers. Values outside the boolean domain are rejected, not coerced. */
      booleanColumns?: string[];

      /** Set both separators or neither. Unset auto-detects. */
      thousandsSeparator?: string;
      decimalSeparator?: string;

      /** `"US"` and `"IN"` read `1,234.5`; `"EU"` reads `1.234,5`. Explicit separators win. */
      numberFormat?: "US" | "EU" | "IN";

      /** Default 1. Unambiguous values needed to trust a detected layout; raise it to tolerate stray values. */
      numberFormatMinEvidence?: number;

      /** IANA zone assumed for datetimes without one, which are then stored as UTC. Unset stores them as given. */
      sourceTimeZone?: string;

      /** Default false. Set true when concurrent processes may write the same table, or their schema diffs race. */
      useSchemaLock?: boolean;
      /** Seconds, default 30, then throws `SchemaLockTimeoutError`. */
      schemaLockTimeout?: number;

      /** Default false. */
      schemaHistory?: boolean;
      /** Default `"autosql_schema_history"`. */
      schemaHistoryTable?: string;
      /** Default: same as `schema`. */
      schemaHistorySchema?: string;
      /** Default false (warn only). */
      strictDriftDetection?: boolean;
      /** Default true. Only applies with `schemaHistory`. */
      detectDrift?: boolean;

      /** Default false. One row per top-level load; a failed audit write never fails the load. */
      runAudit?: boolean;
      /** Default `"autosql_runs"`. */
      runAuditTable?: string;
      /** Default: same as `schema`. */
      runAuditSchema?: string;

      /** Default `"autosql_stream__"`. */
      streamingStagingPrefix?: string;
      /** Per-row widening retry rounds after a bulk insert or merge fails. Default 3, minimum 1. */
      streamMaxRetries?: number;
      /** Rows still failing after per-row retries go here instead of failing the load. */
      rejectedRowsTable?: string;
      /** Default: same as `schema`. */
      rejectedRowsSchema?: string;
      /** Default false: leftovers over 24 hours old are dropped by the next load or stream into the same table. */
      keepOrphanedStagingTables?: boolean;
      /** Drop the staging table of a `sessionKey` stream when its last row is this many days old. Unset: only `abort()` drops it. */
      resumableStagingMaxAgeDays?: number;

      /** Default `"temp_staging__"`. */
      stagingPrefix?: string;
      /** Default `"__history"`. */
      historyTableSuffix?: string;

      /** When omitted, nothing is written to stdout/stderr. Pass `console` to see output. */
      logger?: {
          log?: (msg: string) => void;
          warn?: (msg: string) => void;
          error?: (msg: string) => void;
          /** Called once per successful load. */
          stats?: (stats: QueryStats) => void;
      };

      /** `true` uses the driver's default verification. `rejectUnauthorized: false` is for dev or self-signed certs only.
       * Not supported together with `sshConfig`. */
      ssl?: boolean | {
        ca?: string;
        cert?: string;
        key?: string;
        rejectUnauthorized?: boolean;
        servername?: string;
        /** MySQL only, default `true`: checks that the certificate belongs to `host`. The other databases always do. */
        verifyIdentity?: boolean;
      };
      /** MySQL only. Lets `caching_sha2_password` log in without TLS on `mysql2` 3.26+. Prefer `ssl`; see docs/security.md. */
      allowPublicKeyRetrieval?: boolean;

      sshConfig?: SSHKeys;
      sshStream?: ClientChannel | null;
      sshClient?: SSHClient;
}

export interface SSHKeys {
  host: string;
  port: number;
  username: string;
  password?: string;
  private_key_path?: string;
  private_key?: string;
  /** "SHA256:abc123...", from `ssh-keyscan -t ed25519 <host> | ssh-keygen -lf -`.
   * Unset connects without verifying the host, leaving a MITM window, and logs a warning. */
  hostFingerprint?: string;
  timeout?: number;
  debug?: boolean;
  source_address?: string;
  source_port?: number;
  destination_address: string;
  destination_port: number;
}

export type QueryInput = string | QueryWithParams;
export type QueryWithParams = {
  query: string;
  params?: unknown[];
  /** Set only when running it twice stores the same rows as once, so it can run again after a lost COMMIT reply. */
  replaySafe?: boolean;
  /** Leaves its rows out of `affectedRows`. */
  uncounted?: boolean;
};

export interface TranslateMap {
    serverToLocal: Record<string, string>;
    localToServer: Record<string, string>;
  }
  
export interface DialectConfig {
    dialect: supportedDialects;
    requireLength: string[];
    optionalLength: string[];
    noLength: string[];
    decimals: string[];
    translate: TranslateMap;
    defaultTranslation: Record<string, string>;
    sqlize: SqlizeRule[]
    engine: string;
    charset: string;
    collate: string;
    encoding: string;
    maxIndexCount?: number;
    /** Fractional digits the dialect's decimal type can hold; the default scale ceiling. */
    maxDecimalScale: number;
}

export interface InsertResult { 
  start: Date; 
  end: Date; 
  duration: number; 
  affectedRows: number 
}

export interface InsertInput {
  table: string,
  data: DataRow[],
  metaData: MetadataHeader,
  previousMetaData: AlterTableChanges | MetadataHeader | null,
  comparedMetaData?: { changes: AlterTableChanges, updatedMetaData: MetadataHeader, untouched?: MetadataHeader },
  /** Columns that some rows lack and must keep. Staging marks which rows. */
  absentColumns?: string[],
  /** Set when rows that are already stored should be left out, for a table without a key. */
  repeatColumn?: string,
  /** History input only: the columns the load writes. */
  writtenColumns?: string[],
  /** History input only: compares a text key the way the history table does. */
  keyComparisons?: Record<string, (expression: string) => string>,
  runQuery?: boolean,
  /** Set by `preview()`: nothing may be written, not even the best-effort steps `runQuery: false` still runs. */
  dryRun?: boolean,
  insertType?: "UPDATE" | "INSERT",
  stagingPrefix?: string,
  historyTableSuffix?: string
}

export interface QueryResult {
    /** Loads only. Everything a logger's `warn` would have been told. */
    warnings?: string[];
    /** Loads only: rows written to `rejectedRowsTable` instead of the target. */
    rejectedRows?: number;
    /** Failed loads only, with `errorCode` `AUTOSQL_ROWS_REFUSED`: rows that aren't stored anywhere. The others are, and `affectedRows` counts them. */
    refusedRows?: number;
    /** Loads only: how the day and month of each column with dates such as 03/04/2026 were read. Pass it on to other loads from the same source. */
    dateOrders?: Record<string, DateOrder>;
    /** Failed loads only, with `errorCode` `AUTOSQL_DATE_ORDER`: the columns whose dates couldn't be read. */
    dateColumns?: string[];
    /** Loads only: rows not added because a table without a primary key already had them. */
    repeatedRows?: number;
    /** Loads only: who chose the primary key. */
    keySource?: KeySource;
    start: Date; 
    end: Date; 
    duration: number;
    affectedRows?: number 
    success: boolean;
    results?: DataRow[];
    error?: string;
    /** mysql2 `code`, Postgres SQLSTATE, SQL Server error number, or autosql's own `AUTOSQL_*` code. */
    errorCode?: string;
    table?: string;
    /** Includes managed columns. Pass back as `existingSchema` to skip introspection on the next load. */
    metaData?: MetadataHeader;
    /** Only set on a successful load. */
    stats?: QueryStats;
    /** Set when `onDuplicateKey` or `onNullKey` stopped the load, so `rowIndexes` need not be parsed from `error`. */
    keyError?: DuplicateKeyError | NullKeyError;
}

/** Durations are wall-clock milliseconds. */
export interface QueryStats {
    table: string;
    rows: number;
    /** As reported by the database: inserts plus updates. */
    affectedRows: number;
    durationMs: number;
    /** Input rows, not affected rows. */
    rowsPerSecond: number;
    phases: {
        /** Inference, introspection and schema comparison. */
        prepare?: number;
        /** CREATE / ALTER. */
        configure?: number;
        /** Staging populate and merge, or the direct insert. */
        load?: number;
    };
    staged: boolean;
    /** The `bulkLoad` setting, so still true when the load fell back to INSERT. */
    bulkLoad: boolean;
}

export interface metaDataInterim {
  [key: string]: {
    uniqueSet: Set<unknown>;
    uniqueSaturated: boolean;
    valueCount: number;
    nullCount: number;
    types: Set<string>;
    collated_type?: string;
    length: number;
    byteLength: number;
    decimal: number;
    trueMaxDecimal: number;
    // Kept apart from `decimal` because the widest integer and the widest scale can come from different rows.
    intLen?: number;
  }
}

export interface SqlizeRule {
  regex: string;
  replace: string;
  type: true | string[]; // `true` = apply to all types
}