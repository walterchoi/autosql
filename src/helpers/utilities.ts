import { DEFAULTS, DEFAULT_LENGTHS, MYSQL_MAX_ROW_SIZE, POSTGRES_MAX_ROW_SIZE, MAX_COLUMN_COUNT } from "../config/defaults";
import type { DatabaseConfig, MetadataHeader, DialectConfig, AlterTableChanges, supportedDialects, SqlizeRule, QueryResult, DataRow, ColumnDefinition } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import crypto from 'crypto';
export function isObject(val: unknown): boolean {
    return val !== null && typeof val === "object";
}

export function shuffleArray<T>(array: T[]): T[] {
    for (let i = array.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [array[i], array[j]] = [array[j], array[i]];
    }
    return array;
}

export function validateConfig(config: DatabaseConfig): DatabaseConfig {
    try {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- validateConfig is the public entry point validating external config; a plain-JS caller can omit sqlDialect despite the TS type.
        if (!config.sqlDialect) {
            throw new Error("Please provide a sqlDialect (such as pgsql, mysql) as part of the configuration object.");
        }

        const defaultConfig: DatabaseConfig = {
            sqlDialect: config.sqlDialect,
            pseudoUnique: DEFAULTS.pseudoUnique,
            categorical: DEFAULTS.categorical,
            autoIndexing: DEFAULTS.autoIndexing,
            preferCompositeKeys: DEFAULTS.preferCompositeKeys,
            extendHintWithUniqueId: DEFAULTS.extendHintWithUniqueId,
            minRowsForKeyInference: DEFAULTS.minRowsForKeyInference,
            inferUnique: DEFAULTS.inferUnique,
            inferAdditionalUniques: DEFAULTS.inferAdditionalUniques,
            sampling: DEFAULTS.sampling,
            samplingMinimum: DEFAULTS.samplingMinimum,
            metaData: config.metaData || {},
            maxKeyLength: DEFAULTS.maxKeyLength,
            maxCompositeKeyColumns: DEFAULTS.maxCompositeKeyColumns,
            maxVarcharLength: DEFAULTS.maxVarcharLength,
            autoSplit: DEFAULTS.autoSplit,
            insertStack: DEFAULTS.insertStack,
            insertType: DEFAULTS.insertType as "UPDATE" | "INSERT",
            safeMode: DEFAULTS.safeMode,
            deleteColumns: DEFAULTS.deleteColumns,
            useWorkers: DEFAULTS.useWorkers,
            maxWorkers: DEFAULTS.maxWorkers,
            workerTaskTimeout: DEFAULTS.workerTaskTimeout,
            useStagingInsert: DEFAULTS.useStagingInsert,
            addHistory: DEFAULTS.addHistory,
            addTimestamps: DEFAULTS.addTimestamps,
            decimalToVarchar: DEFAULTS.decimalToVarchar,
            addNested: DEFAULTS.addNested,
            excludeBlankColumns: DEFAULTS.excludeBlankColumns,
            stagingPrefix: DEFAULTS.stagingPrefix,
            historyTableSuffix: DEFAULTS.historyTableSuffix,
            sanitizeInvalidChars: DEFAULTS.sanitizeInvalidChars,
            bulkLoad: DEFAULTS.bulkLoad,
            upgradeCharset: DEFAULTS.upgradeCharset,
            surrogateKey: DEFAULTS.surrogateKey,
            surrogateKeyColumn: DEFAULTS.surrogateKeyColumn,
            useSchemaLock: DEFAULTS.useSchemaLock,
            schemaLockTimeout: DEFAULTS.schemaLockTimeout,
            schemaHistory: DEFAULTS.schemaHistory,
            schemaHistoryTable: DEFAULTS.schemaHistoryTable,
            strictDriftDetection: DEFAULTS.strictDriftDetection,
            detectDrift: DEFAULTS.detectDrift,
            streamingStagingPrefix: DEFAULTS.streamingStagingPrefix,
            streamMaxRetries: DEFAULTS.streamMaxRetries,
            keepOrphanedStagingTables: DEFAULTS.keepOrphanedStagingTables,
        };

        const merged = { ...defaultConfig, ...config };

        if (merged.insertStack !== undefined && merged.insertStack <= 0) {
            throw new Error("insertStack must be greater than 0.");
        }
        if (merged.maxWorkers !== undefined && merged.maxWorkers < 1) {
            throw new Error("maxWorkers must be at least 1.");
        }
        if (merged.workerTaskTimeout !== undefined && merged.workerTaskTimeout < 0) {
            throw new Error("workerTaskTimeout must be 0 (disabled) or a positive number of seconds.");
        }
        if (merged.pseudoUnique !== undefined && (merged.pseudoUnique <= 0 || merged.pseudoUnique > 1)) {
            throw new Error("pseudoUnique must be between 0 (exclusive) and 1 (inclusive).");
        }
        if (merged.categorical !== undefined && (merged.categorical <= 0 || merged.categorical >= 1)) {
            throw new Error("categorical must be between 0 (exclusive) and 1 (exclusive).");
        }
        if (merged.addHistory && !merged.useStagingInsert) {
            throw new Error("addHistory requires useStagingInsert to be enabled.");
        }
        if (merged.schemaLockTimeout !== undefined && merged.schemaLockTimeout <= 0) {
            throw new Error("schemaLockTimeout must be greater than 0.");
        }
        if (merged.streamMaxRetries !== undefined && merged.streamMaxRetries < 1) {
            throw new Error("streamMaxRetries must be at least 1.");
        }
        // Only mysql/pgsql hand the SSH tunnel's stream to their driver; on SQL Server it would be
        // opened then silently bypassed, connecting direct while the caller believes it's tunnelled.
        if (merged.sqlDialect === "sqlserver" && (merged.sshConfig || merged.sshStream)) {
            throw new Error(
                "SSH tunnelling is not supported on SQL Server: the mssql driver is not given the tunnel's stream, "
                + "so the connection would be made directly and NOT through the tunnel. Remove `sshConfig`/`sshStream` "
                + "and reach the server another way (VPN, peering, or `ssl` for encryption in transit)."
            );
        }
        if (merged.minRowsForKeyInference !== undefined
            && (!Number.isInteger(merged.minRowsForKeyInference) || merged.minRowsForKeyInference < 0)) {
            throw new Error("minRowsForKeyInference must be a non-negative integer (0 = always infer).");
        }
        if (merged.excludeKeyCandidates !== undefined
            && (!Array.isArray(merged.excludeKeyCandidates) || merged.excludeKeyCandidates.some(c => typeof c !== "string"))) {
            throw new Error("excludeKeyCandidates must be an array of column names.");
        }
        if (merged.numberFormatMinEvidence !== undefined
            && (!Number.isInteger(merged.numberFormatMinEvidence) || merged.numberFormatMinEvidence < 1)) {
            throw new Error("numberFormatMinEvidence must be a positive integer (>= 1).");
        }
        if ((merged.thousandsSeparator === undefined) !== (merged.decimalSeparator === undefined)) {
            throw new Error("thousandsSeparator and decimalSeparator must be provided together.");
        }
        if (merged.numberFormat !== undefined) {
            // Sugar: resolves to thousandsSeparator/decimalSeparator, the fields sqlize reads. IN
            // shares US separators (lakh/crore grouping is handled by normalizeNumber).
            const numberFormats: Record<string, { thousands: string; decimal: string }> = {
                US: { thousands: ",", decimal: "." },
                IN: { thousands: ",", decimal: "." },
                EU: { thousands: ".", decimal: "," },
            };
            const preset = numberFormats[merged.numberFormat];
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- this IS the validation for an unsupported numberFormat value; numberFormats is a bracket-indexed lookup (noUncheckedIndexedAccess isn't set).
            if (!preset) {
                throw new Error(`Invalid numberFormat "${merged.numberFormat}": expected one of ${Object.keys(numberFormats).join(", ")}.`);
            }
            // Explicit separators win (checking one suffices — enforced above to be supplied together).
            if (merged.thousandsSeparator === undefined) {
                merged.thousandsSeparator = preset.thousands;
                merged.decimalSeparator = preset.decimal;
            }
        }
        if (merged.sourceTimeZone !== undefined) {
            // Validate up front (fail loud) — a bad zone would otherwise surface per-row inside
            // sqlize's try/catch, which swallows it and silently skips the conversion.
            try {
                new Intl.DateTimeFormat("en-US", { timeZone: merged.sourceTimeZone });
            } catch {
                throw new Error(`Invalid sourceTimeZone "${merged.sourceTimeZone}": must be a valid IANA time zone name (e.g. "America/New_York", "Australia/Sydney", "UTC").`);
            }
        }
        if (merged.surrogateKey) {
            // A surrogate is unique per physical insert, so these features are incoherent with it:
            // history diffs join on the primary key (nothing to match), nested extraction keys
            // child tables off the parent key, and split tables would each need their own key.
            const incompatible = [
                merged.addHistory && "addHistory",
                merged.addNested && "addNested",
                merged.autoSplit && "autoSplit",
            ].filter(Boolean);
            if (incompatible.length > 0) {
                throw new Error(`surrogateKey is not compatible with: ${incompatible.join(", ")}.`);
            }
        }

        return merged;
    } catch (error) {
        throw error;
    }
}

export function calculateColumnLength(column: ColumnDefinition, dataPoint: string, sqlLookupTable: { decimals: string[]; decimals_max_length?: number }) {
    if (column.type !== null && sqlLookupTable.decimals.includes(column.type)) {
        column.decimal = column.decimal ?? 0;

        const decimalLen = dataPoint.includes(".") ? dataPoint.split(".")[1].length + 1 : 0;
        column.decimal = Math.max(column.decimal, decimalLen);
        column.decimal = Math.min(column.decimal, sqlLookupTable.decimals_max_length || 10);

        const integerLen = dataPoint.split(".")[0].length;
        // `?? 0`: column.length is optional — without this, Math.max(undefined, x) was silently
        // producing NaN for a fresh column that had no length set yet (a pre-existing bug `any`
        // hid; found while giving this function a real type).
        column.length = Math.max(column.length ?? 0, integerLen + column.decimal + 3);
    } else {
        column.length = Math.max(column.length ?? 0, dataPoint.length);
    }
}

const NOT_PLAIN = -2;

/**
 * For a canonical `-?digits[.digits]` string: the index of its dot, or -1 without one. `NOT_PLAIN` for
 * anything else. Lets the common case skip normalizeNumber's separator analysis.
 */
function plainNumberDot(s: string): number {
    const n = s.length;
    const start = n > 0 && s.charCodeAt(0) === 45 ? 1 : 0;
    let dot = -1;
    for (let i = start; i < n; i++) {
        const c = s.charCodeAt(i);
        if (c >= 48 && c <= 57) continue;
        if (c !== 46 || dot !== -1 || i === start) return NOT_PLAIN;
        dot = i;
    }
    return n === start || dot === n - 1 ? NOT_PLAIN : dot;
}

export function normalizeNumber(input: unknown, thousandsIndicatorOverride?: string, decimalIndicatorOverride?: string, onAmbiguousSeparator?: () => void): string | null {
    if ((thousandsIndicatorOverride && !decimalIndicatorOverride) || (!thousandsIndicatorOverride && decimalIndicatorOverride)) {
        throw new Error("Both 'thousandsIndicatorOverride' and 'decimalIndicatorOverride' must be provided together.");
    }
    let inputStr = String(input)
    if (!thousandsIndicatorOverride) {
        const dot = plainNumberDot(inputStr);
        if (dot !== NOT_PLAIN) {
            // Already canonical. Same A24c ambiguity signal as the general path below.
            if (onAmbiguousSeparator && dot !== -1 && inputStr.length - dot === 4) {
                const intDigits = inputStr.charCodeAt(0) === 45 ? dot - 1 : dot;
                if (intDigits <= 3) onAmbiguousSeparator();
            }
            return inputStr;
        }
    }
    let overridden: boolean = false
    if(thousandsIndicatorOverride && decimalIndicatorOverride) {
        const thousandsIndicators = [",", "#*#*", "%*%*"];
        const decimalIndicators = [".", "%*%*", "#*#*"];
        const usedThousands = thousandsIndicatorOverride;
        const usedDecimal = decimalIndicatorOverride;
        const unusedThousands = thousandsIndicators.filter(ind => ind !== usedThousands && ind !== usedDecimal)[0];
        const unusedDecimal = decimalIndicators.filter(ind => ind !== usedThousands && ind !== usedDecimal)[0];
        overridden = true
        let tempinputStr = inputStr.replaceAll(usedThousands, unusedThousands);
        tempinputStr = tempinputStr.replaceAll(usedDecimal, unusedDecimal);

        tempinputStr = tempinputStr.replaceAll(unusedThousands, ",").replaceAll(unusedDecimal, ".");

        inputStr = tempinputStr;
    }

    if (inputStr.includes("-") && inputStr.indexOf("-") !== 0) return null;

    const isNegative = inputStr.startsWith("-");
    if (isNegative) inputStr = inputStr.slice(1);

    if (!inputStr || /[^0-9., `']/.test(inputStr)) return null; // ` and ' allowed: Swiss number format

    const dotCount = (inputStr.match(/\./g) || []).length;
    let commaCount = (inputStr.match(/,/g) || []).length;

    // Swiss format: no commas but apostrophes present → treat apostrophes as thousands separators
    if (commaCount === 0 && inputStr.includes("'")) {
        inputStr = inputStr.replace(/'/g, ",");
        commaCount = (inputStr.match(/,/g) || []).length;
    }
    if (commaCount === 0 && inputStr.includes("`")) {
        inputStr = inputStr.replace(/`/g, ","); 
        commaCount = (inputStr.match(/,/g) || []).length;
    }

    inputStr = inputStr.replace(/ /g, "");

    if (
        !/\d/.test(inputStr) ||
        (dotCount > 1 && commaCount > 1) ||
        inputStr.includes(".,") || inputStr.includes(",.") ||
        /\d[.,]{2,}\d/.test(inputStr) // double separators like "1..234"
    ) {
        return null;
    }

    const firstComma = inputStr.indexOf(",");
    const lastComma = inputStr.lastIndexOf(",")
    const firstDot = inputStr.indexOf(".");
    const lastDot = inputStr.lastIndexOf(".")

    // Both separators present but their relative order is ambiguous (one repeats, or interleaves
    // with the other) — can't tell which is the decimal point.
    if (firstComma !== -1 && firstDot !== -1 &&
        (
            (firstComma < firstDot && dotCount > 1) ||
            (firstDot < firstComma && commaCount > 1) ||
            (firstComma < firstDot && firstDot < lastComma) ||
            (firstDot < firstComma && firstComma < lastDot)
        )
    )
    {
        return null;
    }

    let thousandsIndicator = "";
    let decimalIndicator = "";

    if(overridden) {
        thousandsIndicator = ","
        decimalIndicator = "."
    } else if (dotCount === 1 && commaCount === 1) {
        thousandsIndicator = firstComma < firstDot ? "," : ".";
        decimalIndicator = thousandsIndicator === "," ? "." : ",";
    } else if (dotCount > 1) {
        thousandsIndicator = ".";
        decimalIndicator = ",";
    } else if (commaCount > 1) {
        thousandsIndicator = ",";
        decimalIndicator = ".";
    } else {
        // Only one separator exists, assume it is the decimal separator
        thousandsIndicator = "";
        decimalIndicator = dotCount === 1 ? "." : ",";
        // A24c: a lone separator with exactly 3 trailing digits is the one shape that could equally be
        // a Western or Indian thousands group ("1,234" -> 1234), since Indian 2-digit groups are only
        // ever middle. We assume decimal but signal the ambiguity so the caller can warn.
        if (onAmbiguousSeparator) {
            const [before, after] = inputStr.split(decimalIndicator);
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- array destructuring from .split() isn't covered by strict's element typing (noUncheckedIndexedAccess isn't set); `after` genuinely can be undefined if decimalIndicator doesn't appear in inputStr.
            if (after !== undefined && after.length === 3 && before.length >= 1 && before.length <= 3) {
                onAmbiguousSeparator();
            }
        }
    }

    const decimalSplit = inputStr.split(decimalIndicator);

    if (decimalSplit.length > 2) return null;

    let preDecimal = decimalSplit[0];
    const postDecimal = decimalSplit[1] || "";

    if (thousandsIndicator) {
        const thousandsSplit = preDecimal.split(thousandsIndicator);
    
        if(thousandsSplit.length == 1) {
            const part = thousandsSplit[0];
            if(part.length > 3) {
                return null;
            }
        } else {
            // Detect Indian-style vs Western-style grouping
            const isWesternFormat = thousandsSplit.length > 1 && thousandsSplit.every((part, i) =>
                (i === 0 ? part.length <= 3 : part.length === 3)
            );

            const isIndianFormat = thousandsSplit.length > 1 && thousandsSplit.every((part, i) =>
                (i === 0 ? part.length <= 2 : i === thousandsSplit.length - 1 ? part.length === 3 : part.length === 2)
            );

            if (!isWesternFormat && !isIndianFormat) return null;
        }
        preDecimal = thousandsSplit.join("");
    }

    const normalized = `${isNegative ? "-" : ""}${preDecimal}${postDecimal ? "." + postDecimal : ""}`;
    return normalized;
}

export function mergeColumnLengths(lengthA?: string, lengthB?: string): string | undefined {
    if (!lengthA && !lengthB) return undefined;

    const parseLength = (length: string) => {
        const parts = length.split(",").map(Number);
        return parts.length === 2 ? parts : [parts[0], 0];
    };

    const [lenA, decA] = lengthA ? parseLength(lengthA) : [0, 0];
    const [lenB, decB] = lengthB ? parseLength(lengthB) : [0, 0];

    return `${Math.max(lenA, lenB)},${Math.max(decA, decB)}`;
}

export function setToArray<T>(inputSet: Set<T>): T[] {
    return [...inputSet];
}

export function parseDatabaseLength(lengthStr?: string): { length?: number; decimal?: number } {
    if (!lengthStr) return {};
    
    const parts = lengthStr.split(",").map(Number);
    const length = isNaN(parts[0]) ? undefined : parts[0];
    const decimal = parts.length === 2 && !isNaN(parts[1]) ? parts[1] : undefined;

    return { length, decimal };
}

export function parseDatabaseMetaData(rows: DataRow[], dialectConfig?: DialectConfig ): MetadataHeader | Record<string, MetadataHeader> | null {
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- exported via internals.ts; a plain-JS caller can pass null/undefined despite the TS type.
    if (!rows || rows.length === 0) return null;

    const hasTableName = rows.some(row => "table_name" in row || "TABLE_NAME" in row);
    const hasNoTableName = rows.some(row => !("table_name" in row) && !("TABLE_NAME" in row));

    if (hasTableName && hasNoTableName) {
        throw new Error("Inconsistent data: Some rows contain 'table_name' while others do not.");
    }

    const metadata: Record<string, MetadataHeader> = {};

    rows.forEach((row) => {
        const normalizedRow = Object.keys(row).reduce<DataRow>((acc, key) => {
            acc[key.toLowerCase()] = row[key] as unknown;
            return acc;
        }, {});

        if (!normalizedRow.column_name) return;

        const lengthInfo = parseDatabaseLength(String(normalizedRow["length"]));
        const serverType = (normalizedRow["data_type"] as string).toLowerCase();
        // MySQL has no native boolean: `tinyint(1)` is the convention, plain `tinyint` is a small
        // integer. DATA_TYPE is "tinyint" for both, so mapping on it made every tinyint boolean, a
        // spurious conversion that collapsed values to 0/1. Use COLUMN_TYPE's display width instead.
        const columnType = String(normalizedRow["column_type"] || "").toLowerCase();
        const isNonBooleanTinyint = serverType === "tinyint" && columnType !== "" && columnType !== "tinyint(1)";
        const dataType = isNonBooleanTinyint
            ? "tinyint"
            : (dialectConfig?.translate.serverToLocal[serverType] || serverType);
        const columnKey = ((normalizedRow["column_key"] || "") as string).toUpperCase();

        let normalizedLength: number | undefined = lengthInfo.length;
        if (dialectConfig?.noLength.includes(dataType)) {
            normalizedLength = undefined;
        } else if (dialectConfig?.optionalLength.includes(dataType) && lengthInfo.length === undefined) {
            normalizedLength = undefined;
        }

        const autoIncrement =
            String(normalizedRow["extra"] || "").includes("auto_increment") ||       // MySQL
            String(normalizedRow["column_default"] || "").includes("nextval") ||      // Postgres SERIAL/IDENTITY
            String(normalizedRow["is_identity"]) === "1" || normalizedRow["is_identity"] === true; // SQL Server IDENTITY

        const tableName = (normalizedRow.table_name || "noTableName") as string; // Default for single-table case

        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- lazy-init on first sight of this key; noUncheckedIndexedAccess isn't set so the type hides the missing-key case.
        if (!metadata[tableName]) {
            metadata[tableName] = {};
        }

        // Real DB name of a non-primary unique index the column belongs to (when supplied) — from the
        // same catalog view as getUniqueIndexesQuery so it matches getDropUniqueConstraintQuery. "" → absent.
        const uniqueIndexName = normalizedRow["unique_index_name"] as string | number | null | undefined;

        metadata[tableName][normalizedRow.column_name as string] = {
            type: dataType,
            length: normalizedLength,
            allowNull: normalizedRow["is_nullable"] === "YES",
            unique: columnKey === "UNIQUE",
            uniqueName: uniqueIndexName ? String(uniqueIndexName) : undefined,
            primary: columnKey === "PRIMARY",
            index: columnKey === "INDEX",
            autoIncrement: autoIncrement,
            decimal: lengthInfo.decimal ?? undefined,
            // Introspected DDL default expression → ddlDefault, NOT default. `default` feeds
            // getInsertValues' missing-value substitution; an expression string bound as a row value
            // corrupts stored data (A3). DDL builders read ddlDefault instead.
            ddlDefault: normalizedRow["column_default"] as ColumnDefinition["ddlDefault"],
        };
    });

    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- "noTableName" is only a real key when some row actually lacked table_name; a single-table-only result set never created it.
    return hasTableName ? metadata : metadata["noTableName"] || null;
}

export function generateCombinations<T>(array: T[], length: number): T[][] {
    if (length === 1) return array.map(el => [el]);
    const combinations: T[][] = [];

    for (let i = 0; i < array.length; i++) {
        const smallerCombinations = generateCombinations(array.slice(i + 1), length - 1);
        for (const smaller of smallerCombinations) {
            combinations.push([array[i], ...smaller]);
        }
    }

    return combinations;
}

export function isCombinationUnique(data: DataRow[], columns: string[]): boolean {
    const seenValues = new Set<string>();

    for (const row of data) {
        // JSON-encode the tuple (A24) so the composite key is unambiguous: a plain "|" join collides on
        // an embedded "|", conflates null with "", and reads 1 the same as "1".
        const key = JSON.stringify(columns.map((col): unknown => row[col] ?? null));
        if (seenValues.has(key)) return false;
        seenValues.add(key);
    }

    return true;
}

export function tableChangesExist(alterTableChanges: AlterTableChanges): boolean {
    if (
        Object.keys(alterTableChanges.addColumns).length > 0 ||
        Object.keys(alterTableChanges.modifyColumns).length > 0 ||
        alterTableChanges.dropColumns.length > 0 ||
        alterTableChanges.renameColumns.length > 0 ||
        alterTableChanges.nullableColumns.length > 0 ||
        alterTableChanges.noLongerUnique.length > 0 ||
        alterTableChanges.primaryKeyChanges.length > 0
    ) {
        return true
    } else {
        return false
    }
}

export function isMetadataHeader(input: unknown): input is MetadataHeader {
    if (typeof input !== "object" || input === null || Array.isArray(input)) {
        return false;
    }

    for (const key in input) {
        if (typeof key !== "string") return false;

        const column = (input as Record<string, unknown>)[key];

        if (
            typeof column !== "object" || column === null ||
            (!("type" in column) || typeof column.type !== "string")
        ) {
            return false;
        }

        if (
            ("length" in column && column.length != null && typeof column.length !== "number") ||
            ("allowNull" in column && column.allowNull != null && typeof column.allowNull !== "boolean") ||
            ("unique" in column && column.unique != null && typeof column.unique !== "boolean") ||
            ("index" in column && column.index != null && typeof column.index !== "boolean") ||
            ("pseudounique" in column && column.pseudounique != null && typeof column.pseudounique !== "boolean") ||
            ("primary" in column && column.primary != null && typeof column.primary !== "boolean") ||
            ("autoIncrement" in column && column.autoIncrement != null && typeof column.autoIncrement !== "boolean") ||
            ("decimal" in column && column.decimal != null && typeof column.decimal !== "number")
        ) {
            return false;
        }
    }

    return true;
}

export function estimateRowSize(mergedMetaData: MetadataHeader, dbType: supportedDialects): { rowSize: number; exceedsLimit: boolean, nearlyExceedsLimit: boolean } {
    let totalSize = 0;
    // Row-size limits are in BYTES but a varchar char can be multi-byte (utf8mb4 MySQL up to 4, SQL
    // Server NVARCHAR UTF-16 = 2). Scale declared CHAR length by max bytes/char, else autoSplit
    // under-triggers on multibyte-capable columns (A25).
    const varcharBytesPerChar = dbType === "mysql" ? 4 : dbType === "sqlserver" ? 2 : 1;

    for (const columnName in mergedMetaData) {
      const column = mergedMetaData[columnName];
      const type = column.type?.toLowerCase() || "varchar";
  
      let columnSize = 0;
  
      if (["boolean", "binary", "tinyint"].includes(type)) {
        columnSize = 1;
      } else if (["smallint"].includes(type)) {
        columnSize = 2;
      } else if (["int", "numeric"].includes(type)) {
        columnSize = 4;
      } else if (["bigint"].includes(type)) {
        columnSize = 8;
      } else if (["decimal", "double", "exponent"].includes(type)) {
        columnSize = column.decimal ? Math.ceil(column.decimal / 2) + 1 : DEFAULT_LENGTHS.decimal;
      } else if (["varchar"].includes(type)) {
        columnSize = (column.length ?? DEFAULT_LENGTHS.varchar) * varcharBytesPerChar;
      } else if (["text", "mediumtext", "longtext", "json"].includes(type)) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the `as` cast asserts a key that happens to always be valid for this branch's 4 types today; kept as a safety net against that drifting (e.g. a new type added to the list above without a matching DEFAULT_LENGTHS entry).
        columnSize = DEFAULT_LENGTHS[type as keyof typeof DEFAULT_LENGTHS] ?? 4; // Only store pointer size
      } else if (["date"].includes(type)) {
        columnSize = 3;
      } else if (["time"].includes(type)) {
        columnSize = 3;
      } else if (["datetime", "datetimetz"].includes(type)) {
        columnSize = 8;
      }
  
      if (column.allowNull) {
        columnSize += 1; // Add 1 byte for NULL flag
      }
  
      if (column.primary || column.unique || column.index) {
        columnSize += 8; // Approximate index storage
      }
  
      totalSize += columnSize;
    }
  
    // Add row overhead (~20 bytes for metadata, depends on storage engine)
    const rowOverhead = 20;
    totalSize += rowOverhead;
  
    let maxRowSize
    if(dbType === 'mysql') { maxRowSize = MYSQL_MAX_ROW_SIZE }
    else if (dbType === 'pgsql') { maxRowSize = POSTGRES_MAX_ROW_SIZE }
    else { maxRowSize = POSTGRES_MAX_ROW_SIZE }

    return { rowSize: totalSize, exceedsLimit: totalSize > maxRowSize, nearlyExceedsLimit: totalSize > maxRowSize * 0.8 };
}

export function isValidDataFormat(data: unknown): boolean {
    return Array.isArray(data) && data.length > 0 && typeof data[0] === "object" && data[0] !== null && !Array.isArray(data[0]);
}

export const normalizeKeysArray = (data: DataRow[]): DataRow[] => {
    return data.map(obj =>
        Object.keys(obj).reduce<DataRow>((acc, key) => {
            acc[key.toLowerCase()] = obj[key] as unknown;
            return acc;
        }, {})
    );
};

export function organizeSplitTable(table: string, newMetaData: MetadataHeader, currentMetaData: DataRow[] | MetadataHeader | Record<string, MetadataHeader>, dialectConfig: DialectConfig) : Record<string, MetadataHeader> {
    let normalizedMetaData: Record<string, MetadataHeader>;

    if (typeof currentMetaData === "object" && !Array.isArray(currentMetaData)) {
        if (Object.values(currentMetaData).some(value => typeof value === "object" && !Array.isArray(value))) {
            normalizedMetaData = currentMetaData as Record<string, MetadataHeader>;
        } else {
            normalizedMetaData = { [table]: currentMetaData as MetadataHeader };
        }
    } else {
        const parsedMetadata = parseDatabaseMetaData(currentMetaData, dialectConfig);
        if (!parsedMetadata) {
            normalizedMetaData = { [table]: {} };
        } else if (Object.values(parsedMetadata).some(value => typeof value === "object" && !Array.isArray(value))) {
            normalizedMetaData = parsedMetadata as Record<string, MetadataHeader>; // multiple tables
        } else {
            normalizedMetaData = { [table]: parsedMetadata as MetadataHeader }; // single table
        }
    }

    const primaryKeys: MetadataHeader = {};
    const newColumns: MetadataHeader = {};
    const allTablesEmpty = Object.values(normalizedMetaData).every(table => Object.keys(table).length === 0);
    const newGroupedByTable = Object.entries(newMetaData).reduce<Record<string, MetadataHeader>>((acc, [columnName, columnDef]) => {
        if (allTablesEmpty) {
            if (columnDef.primary) {
                primaryKeys[columnName] = columnDef;
            } else {
                newColumns[columnName] = columnDef;
            }
            return acc;
        }

        const matchingTables = Object.keys(normalizedMetaData).filter(table =>
            Object.prototype.hasOwnProperty.call(normalizedMetaData[table], columnName)
        );

        if (matchingTables.length > 0) {
            matchingTables.forEach(tableName => {
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- lazy-init on first sight of this key; noUncheckedIndexedAccess isn't set so the type hides the missing-key case.
            if (!acc[tableName]) acc[tableName] = {};
            acc[tableName][columnName] = columnDef;
            });

            if (columnDef.primary) {
                primaryKeys[columnName] = columnDef;
            }
        } else {
            newColumns[columnName] = columnDef;
        }

        return acc;
    }, {});

    let tableName = Object.keys(newGroupedByTable).pop() || getNextTableName(Object.keys(newGroupedByTable).pop() || table);
    const unallocatedColumns = { ...newColumns };

    while (Object.keys(unallocatedColumns).length > 0) {
        for (let i = 0; i < Object.keys(unallocatedColumns).length; i++) {
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a brand-new table name from getNextTableName() genuinely isn't a newGroupedByTable key yet (noUncheckedIndexedAccess isn't set).
            const currentTableData = newGroupedByTable[tableName] || { ...primaryKeys };
            const columnName = Object.keys(unallocatedColumns)[i]
            const columnDef = unallocatedColumns[columnName]
            const mergedMetaData = { ...currentTableData, [columnName]: columnDef }; // Simulate adding column
            const columnCount = Object.keys(mergedMetaData).length;
            const exceedsColumnLimit = columnCount >= MAX_COLUMN_COUNT

            const { nearlyExceedsLimit } = estimateRowSize(mergedMetaData, dialectConfig.dialect);
            if (!nearlyExceedsLimit && !exceedsColumnLimit) {
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- same new-table-name case as currentTableData above.
                if (!newGroupedByTable[tableName]) {
                    newGroupedByTable[tableName] = { ...primaryKeys }; // Ensure primary keys exist in new table
                }
                newGroupedByTable[tableName][columnName] = columnDef;
                Reflect.deleteProperty(unallocatedColumns, columnName);
                i--
            } else {
                tableName = getNextTableName(tableName);
                i--
            }
        }
    }

    return newGroupedByTable
}

export function organizeSplitData(data: DataRow[], splitMetaData: Record<string, MetadataHeader>): Record<string, DataRow[]> {
    const groupedData: Record<string, DataRow[]> = {};
    data.forEach((row) => {
        const rowDataByTable: Record<string, DataRow> = {};

        Object.entries(splitMetaData).forEach(([tableName, columns]) => {
            rowDataByTable[tableName] = {};

            Object.keys(columns).forEach((columnName) => {
                if (row.hasOwnProperty(columnName)) {
                    rowDataByTable[tableName][columnName] = row[columnName] as unknown;
                }
            });

            if (Object.keys(rowDataByTable[tableName]).length > 0) {
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- lazy-init on first sight of this key; noUncheckedIndexedAccess isn't set so the type hides the missing-key case.
                if (!groupedData[tableName]) {
                    groupedData[tableName] = [];
                }
                groupedData[tableName].push(rowDataByTable[tableName]);
            }
        });
    });

    return groupedData;
}

export function splitInsertData(data: DataRow[], config: DatabaseConfig): DataRow[][] {
    const {
      insertStack = 100
    } = config;

    const chunks: DataRow[][] = [];
    for (let i = 0; i < data.length; i += insertStack) {
      chunks.push(data.slice(i, i + insertStack));
    }
  
    return chunks;
}  

/**
 * Remove characters a SQL text column cannot store, so garbage-byte free text doesn't hard-fail the
 * insert: NUL (illegal in Postgres text) and unpaired UTF-16 surrogates (replaced with U+FFFD, since
 * they can't encode to valid UTF-8). Well-formed text including emoji is unchanged. Opt-in.
 */
export function sanitizeString(value: string): string {
    return value
        .replace(/\u0000/g, "")
        .replace(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g, "\uFFFD");
}

export function getInsertValues(metaData: MetadataHeader, row: DataRow, dialectConfig?: DialectConfig, databaseConfig?: DatabaseConfig, sqlizeValues: boolean = false): unknown[] {
    return createRowBinder(metaData, dialectConfig, databaseConfig, sqlizeValues)(row);
}

// Bounds the per-column date memo below, so a column of distinct timestamps can't grow it without limit.
const DATE_MEMO_LIMIT = 4096;

/** `getInsertValues` for many rows of one table: resolves the column plan once and returns a per-row function. */
export function createRowBinder(metaData: MetadataHeader, dialectConfig?: DialectConfig, databaseConfig?: DatabaseConfig, sqlizeValues: boolean = false): (row: DataRow) => unknown[] {
    const sanitize = databaseConfig?.sanitizeInvalidChars === true;
    // Surrogate key is DB-generated, so omit it (Postgres rejects NULL into a BIGSERIAL NOT NULL).
    // Gated on `surrogateKey`, not just autoIncrement — a genuine AUTO_INCREMENT PK is also
    // autoIncrement:true and callers legitimately upsert values for it. Insert builders gate the
    // column list the same way, keeping columns and params aligned.
    const excludeAutoIncrement = databaseConfig?.surrogateKey === true;
    const convert = (value: unknown, meta: ColumnDefinition): unknown => {
      const out = sqlizeValues && dialectConfig ? sqlize(value, meta.type, dialectConfig, databaseConfig) : value;
      // After value resolution so it covers both raw and sqlized paths. About storability, not
      // escaping — the driver still parameter-binds.
      return sanitize && typeof out === "string" ? sanitizeString(out) : out;
    };
    const plan = Object.entries(metaData)
      .filter(([, meta]) => !(excludeAutoIncrement && meta.autoIncrement === true))
      .map(([column, meta]) => ({
        column,
        meta,
        // Date conversion is the costliest per value and dates repeat heavily (incl. the dwh_* defaults).
        memo: sqlizeValues && meta.type !== null && GROUPINGS.dateGroup.includes(meta.type) ? new Map<string, unknown>() : null,
      }));
    return (row) => plan.map(({ column, meta, memo }) => {
      let value: unknown = row[column];

      if (value === null || value === undefined) {
        if (meta.calculatedDefault !== undefined) {
          value = meta.calculatedDefault;
        } else if(meta.default !== undefined) {
            value = meta.default;
        } else {
            value = null;
        }
      }
      if (memo === null || typeof value !== "string") return convert(value, meta);
      let out = memo.get(value);
      if (out === undefined) {
        out = convert(value, meta);
        if (memo.size >= DATE_MEMO_LIMIT) memo.clear();
        memo.set(value, out);
      }
      return out;
    });
}

// One Intl.DateTimeFormat per zone, cached module-level. Construction is ~100× a formatToParts call,
// so the per-value insert hot path pays it once per zone, not per value. Only runs when sourceTimeZone set.
const TZ_FORMATTER_CACHE = new Map<string, Intl.DateTimeFormat>();
function tzFormatter(timeZone: string): Intl.DateTimeFormat {
    let f = TZ_FORMATTER_CACHE.get(timeZone);
    if (!f) {
        f = new Intl.DateTimeFormat("en-US", {
            timeZone, hourCycle: "h23",
            year: "numeric", month: "2-digit", day: "2-digit",
            hour: "2-digit", minute: "2-digit", second: "2-digit",
        });
        TZ_FORMATTER_CACHE.set(timeZone, f);
    }
    return f;
}

// Minutes `timeZone` is ahead of UTC at the given absolute instant. Host-independent: it reads an
// EXPLICIT IANA zone via Intl, never the host's local Date methods (which would reintroduce A1).
function tzOffsetMinutes(utcMs: number, timeZone: string): number {
    const p: Record<string, string> = {};
    for (const part of tzFormatter(timeZone).formatToParts(new Date(utcMs))) p[part.type] = part.value;
    const asIfUtc = Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour, +p.minute, +p.second);
    return (asIfUtc - utcMs) / 60000;
}

// Interpret Y-Mo-D h:mi:se[.frac] as a WALL-CLOCK in `timeZone` and return the matching UTC instant
// as an ISO string. Two passes so a DST boundary (offset differs either side of the wall time)
// resolves to one deterministic instant. Uses Date.UTC + Intl only (host-independent). Precision on
// this converted path is milliseconds.
function zonedWallClockToUtcIso(Y: string, Mo: string, D: string, h: string, mi: string, se: string, frac: string | undefined, timeZone: string): string {
    const ms = frac ? Math.round(parseFloat(frac) * 1000) : 0;
    const naiveUtc = Date.UTC(+Y, +Mo - 1, +D, +h, +mi, +se, ms);
    const off1 = tzOffsetMinutes(naiveUtc, timeZone);
    let utc = naiveUtc - off1 * 60000;
    const off2 = tzOffsetMinutes(utc, timeZone);
    if (off2 !== off1) utc = naiveUtc - off2 * 60000;
    return new Date(utc).toISOString();
}

/**
 * Normalise a date/time string for `sqlize` into an ISO-ish form the per-dialect regex rules reduce to
 * the final literal (`T`→space, strip trailing `Z`).
 *
 * CRITICAL (A1): never route a ZONELESS value through `new Date()` — it parses in the process LOCAL
 * zone and toISOString() re-emits UTC, silently shifting the wall-clock by the host offset on non-UTC
 * machines (a corruption UTC-only CI can't see). Only a zone-qualified value (`Z`/`±HH:MM`) is an
 * absolute instant convertible to UTC. `date`/`time` columns keep the wall-clock regardless of zone —
 * converting a zoned value can shift the stored day (`2024-01-15T02:00:00+05:00` into `date` → 2024-01-14).
 */
function normalizeDateValue(strValue: string, columnType: string, sourceTimeZone?: string, dialect?: string): string {
    const s = strValue.trim();
    const dateOnly = columnType === "date";
    const timeOnly = columnType === "time";

    // ASP.NET "/Date(<epoch-ms>[±offset])/" — epoch ms is an absolute UTC instant.
    const aspNet = s.includes("/Date(") ? s.match(/\/Date\((\d+)(?:[+-]\d+)?\)\//) : null;
    if (aspNet) {
        const iso = new Date(parseInt(aspNet[1], 10)).toISOString(); // 2024-01-15T12:00:00.000Z
        if (dateOnly) return iso.slice(0, 10);
        if (timeOnly) return iso.slice(11, 19);
        return iso;
    }

    // Zone-qualified datetime → absolute instant, safe to convert to UTC (the zone is explicit, no
    // local guessing). Never for date/time columns — see the day-shift note above.
    const hasZone = /\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?\s*(?:Z|[+-]\d{2}:?\d{2})$/.test(s);
    if (hasZone && !dateOnly && !timeOnly) {
        // A genuine tz-aware column on a dialect whose type STORES the offset (SQL Server `datetimeoffset`,
        // Postgres `timestamptz`) keeps the original offset rather than normalising to UTC — otherwise the
        // zone the caller sent is silently lost. Plain `datetime`/`timestamp`, or MySQL (whose `timestamp`
        // literal rejects an offset), still get the UTC instant. The dialect rules turn `T`→space and, for
        // a `Z`, strip it (= UTC); an explicit `±HH:MM` survives to the literal.
        if (columnType === "datetimetz" && (dialect === "sqlserver" || dialect === "pgsql")) {
            return s;
        }
        const d = new Date(s);
        if (!isNaN(d.getTime())) return d.toISOString();
        // Unparseable despite a zone marker — fall through to textual handling.
    }

    // Otherwise keep the WALL-CLOCK exactly as written: parse the components textually, never via Date.
    const dt = s.match(/^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2})(\.\d+)?)?)?/);
    if (dt) {
        const [, y, mo, d, h, mi, se, frac] = dt;
        /* eslint-disable @typescript-eslint/no-unnecessary-condition -- h/mi/se/frac are optional regex capture groups; RegExpMatchArray types every element as `string`, not `string | undefined`, so they genuinely can be undefined at runtime when a group didn't match. */
        if (timeOnly) return h !== undefined ? `${h}:${mi}:${se ?? "00"}${frac ?? ""}` : s;
        if (dateOnly || h === undefined) return `${y}-${mo}-${d}`;
        // datetime/timestamp/datetimetz, zoneless. If the caller declared the source zone, interpret
        // this wall-clock in THAT zone and convert to a UTC instant; otherwise preserve the wall-clock
        // verbatim (no timezone assumed). Neither path involves the host zone.
        if (sourceTimeZone) {
            return zonedWallClockToUtcIso(y, mo, d, h, mi, se ?? "00", frac, sourceTimeZone);
        }
        // Canonical ISO (with Z) from the SAME digits; the dialect rules reduce it to
        // 'YYYY-MM-DD HH:MM:SS' with the wall-clock unchanged.
        return `${y}-${mo}-${d}T${h}:${mi}:${se ?? "00"}${frac ?? ""}Z`;
        /* eslint-enable @typescript-eslint/no-unnecessary-condition */
    }

    // A bare time value "HH:MM[:SS]" for a time column.
    if (timeOnly) {
        const tm = s.match(/^(\d{2}):(\d{2})(?::(\d{2})(\.\d+)?)?/);
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- tm[3]/tm[4] are optional regex capture groups (bracket-indexed into the match array); genuinely can be undefined.
        if (tm) return `${tm[1]}:${tm[2]}:${tm[3] ?? "00"}${tm[4] ?? ""}`;
    }

    // Unrecognised shape — do NOT risk a local-zone shift; hand the original to the driver/DB.
    return s;
}

// Kept as its own function, taking a bare `unknown` with no other narrowing in scope.
// no-base-to-string is correct, not a false positive, about the call site below: excluding
// "string" from `unknown` via a typeof check still leaves a type that could be a plain object, so
// stringifying it directly would risk `[object Object]`. This preserves that exact pre-existing
// behavior (an object reaching a non-JSON column still becomes `[object Object]`, same as before)
// rather than fixing it — fixing it for real would mean rejecting non-primitive values here the
// way escapeCopyValue/sqlServerBulkCoerce now do, which is a behavior change this pass didn't make.
function stringifyValue(value: unknown): string {
    return String(value);
}

interface CompiledRule { regex: RegExp; replace: string }
const COMPILED_RULES = new WeakMap<SqlizeRule[], Map<string, CompiledRule[]>>();

/** The dialect's sqlize rules that apply to `type`, compiled once instead of per value. */
function compiledRules(rules: SqlizeRule[], type: string): CompiledRule[] {
    let byType = COMPILED_RULES.get(rules);
    if (!byType) COMPILED_RULES.set(rules, byType = new Map<string, CompiledRule[]>());
    let compiled = byType.get(type);
    if (!compiled) {
        compiled = rules
            .filter(rule => rule.type === true || (Array.isArray(rule.type) && rule.type.includes(type)))
            .map(rule => ({ regex: new RegExp(rule.regex, "g"), replace: rule.replace }));
        byType.set(type, compiled);
    }
    return compiled;
}

export function sqlize(value: unknown, columnType: string | null, dialectConfig: DialectConfig, databaseConfig?: DatabaseConfig ): unknown {
    try {
        if (value === null) return null;
        if(!columnType) {return value};

        const type = columnType.toLowerCase();
        if (type === "json") {
            try {
                if (typeof value === "string") {
                    try {
                        // Parse first (in case it's a JSON string), store re-stringified
                        const parsed: unknown = JSON.parse(value);
                        return JSON.stringify(parsed);
                    } catch {
                        return value; // Not parseable: return original string
                    }
                } else if (typeof value === "object") {
                    return JSON.stringify(value);
                } else {
                    return JSON.stringify({ value });
                }
            } catch (err) {
                databaseConfig?.logger?.warn?.(`[sqlize] Failed to handle JSON value for column: ${JSON.stringify({ value, error: err instanceof Error ? err.message : String(err) })}`);
                return null;
            }
        }
        
        let strValue = typeof value === "string" ? value : stringifyValue(value);

        // Boolean columns store a canonical 0/1. Without this, a string flag ("true"/"false" as CSV/text
        // sources deliver) reaches the driver unchanged: MySQL rejects it against TINYINT(1) (`Incorrect
        // integer value: 'true'`) and distinct strings ("true"/"TRUE"/1) inflate sampled cardinality into
        // a spurious UNIQUE. Normalise to "1"/"0" — both dialects accept it (MySQL tinyint, PG boolean).
        if (columnType === "boolean") {
            const b = strValue.trim().toLowerCase();
            // Absence stays null (matches inference layer's ""/"null" nullish) — a missing flag must not become false.
            if (b === "" || b === "null") return null;
            if (b === "1" || b === "true" || b === "t" || b === "yes") return "1";
            if (b === "0" || b === "false" || b === "f" || b === "no") return "0";
            // Out of domain: leave unchanged so the DB surfaces it rather than coercing.
            return strValue;
        }

        const isDateLike = GROUPINGS.dateGroup.includes(columnType);
        if (isDateLike) {
            strValue = normalizeDateValue(strValue, columnType, databaseConfig?.sourceTimeZone, dialectConfig.dialect);
        }

        const isNumberLike = GROUPINGS.intGroup.includes(columnType) || GROUPINGS.specialIntGroup.includes(columnType);
        if (isNumberLike) {
            const normalised = normalizeNumber(value, databaseConfig?.thousandsSeparator, databaseConfig?.decimalSeparator) || strValue;
            // Round to the column's scale: configured cap, else dialect numeric limit (not an arbitrary low default).
            const precision = databaseConfig?.decimalMaxLength ?? dialectConfig.maxDecimalScale;
            strValue = roundStringDecimal(normalised, precision);
        }

        for (const rule of compiledRules(dialectConfig.sqlize, type)) {
            strValue = strValue.replace(rule.regex, rule.replace);
        }

        if(strValue === '' || strValue === 'null') {
            return null
        }

        return strValue
    } catch {
        return value
    }
}
  
export function getNextTableName(tableName: string): string {
    const match = tableName.match(/^(.*?)(__part_(\d+))?$/); // matches `table__part_001`
    if (match && match[3]) {
        const baseName = match[1];
        const num = parseInt(match[3], 10) + 1;
        return `${baseName}__part_${String(num).padStart(3, "0")}`;
    }
    return `${tableName}__part_001`;
};

export function getTempTableName(tableName: string, stagingPrefix = "temp_staging__"): string {
    return tableName.startsWith(stagingPrefix) ? tableName : `${stagingPrefix}${tableName}`;
}

export function getTrueTableName(tableName: string, stagingPrefix = "temp_staging__", historyTableSuffix = "__history"): string {
    let result = tableName;
    if (result.startsWith(stagingPrefix)) {
        result = result.slice(stagingPrefix.length);
    }
    if (result.endsWith(historyTableSuffix)) {
        result = result.slice(0, -historyTableSuffix.length);
    }
    return result;
}

export function getHistoryTableName(tableName: string, historyTableSuffix = "__history"): string {
    return tableName.endsWith(historyTableSuffix) ? tableName : `${tableName}${historyTableSuffix}`;
}

export async function wait_x_mseconds (x: number) {
    return new Promise (resolve => {
        setTimeout(() => {    
            resolve(null)
        }, x)
    })
}

// Round a numeric string to `precision` decimals, half-up (away from zero), using digit-string
// arithmetic only — never float (A4). The old float path (`Math.round(Number(...))`) always truncated
// downward (currency bias) and lost precision above ~15 significant digits. String carry is exact at
// any magnitude, so the former `precision > 15` truncation compromise (D-G) is gone. Half-away-from-zero
// matches MySQL/Postgres numeric rounding.
function roundStringDecimal(valueStr: string, precision: number): string {
    if (!valueStr.includes('.')) return valueStr;

    let sign = "";
    let body = valueStr;
    if (body.startsWith('-')) { sign = "-"; body = body.slice(1); }
    else if (body.startsWith('+')) { body = body.slice(1); }

    const [intPart, decimalPartRaw = ""] = body.split('.');

    // Already within the cap — nothing to trim or round.
    if (decimalPartRaw.length <= precision) return valueStr;

    const kept = decimalPartRaw.slice(0, precision);
    const roundUp = decimalPartRaw.charCodeAt(precision) - 48 >= 5;

    if (!roundUp) {
        return sign + (precision > 0 && kept.length > 0 ? `${intPart}.${kept}` : intPart);
    }

    // Half-up: add 1 in the last kept place by incrementing concatenated integer+kept digits, then
    // re-split. A carry can grow the integer part or ripple across the decimal point.
    const incremented = incrementDigits(intPart + kept);
    if (precision === 0) return sign + incremented;
    const splitAt = incremented.length - precision;
    return sign + `${incremented.slice(0, splitAt) || "0"}.${incremented.slice(splitAt)}`;
}

// Add 1 to a non-negative integer represented as a digit string (no float, arbitrary length).
function incrementDigits(digits: string): string {
    const arr = (digits || "0").split('');
    let i = arr.length - 1;
    while (i >= 0) {
        if (arr[i] === '9') { arr[i] = '0'; i--; }
        else { arr[i] = String(Number(arr[i]) + 1); break; }
    }
    if (i < 0) arr.unshift('1');
    return arr.join('');
}

export function generateSafeConstraintName(table: string, column: string, type: 'unique' | 'index' = 'unique'): string {
    const base = `${table}_${column}_${type}`;

    // Keep within the TIGHTEST dialect identifier limit (Postgres, 63 BYTES) so output always passes
    // escapeIdentifier for every dialect. Measure AND truncate by UTF-8 bytes: a char count can yield
    // ≤63 chars but >63 bytes for a multibyte (é/CJK) source column, which escapeIdentifier then rejects.
    if (Buffer.byteLength(base, "utf8") <= 63) return base;

    // Truncate on whole-character boundaries until the byte budget, then append a hash for uniqueness.
    const hash = crypto.createHash('md5').update(base).digest('hex').slice(0, 6);
    const budget = 63 - hash.length - 1; // room for the "_" separator + hash
    let truncated = "";
    let bytes = 0;
    for (const ch of base) {
        const chBytes = Buffer.byteLength(ch, "utf8");
        if (bytes + chBytes > budget) break;
        truncated += ch;
        bytes += chBytes;
    }

    return `${truncated}_${hash}`;
}

export function normalizeResultKeys(row: DataRow): DataRow {
    return Object.fromEntries(
        Object.entries(row).map(([key, value]) => [key.toLowerCase(), value])
    );
}

export function throwIfFailedResults(results: QueryResult[], action = "operation") {
    const failed = results.filter(r => !r.success);

    if (failed.length > 0) {
      const message = `One or more ${action} failed (${failed.length}):\n` +
        failed
          .map(r => `- ${r.table || "Unknown Table"}: ${r.error || "Unknown Error"}`)
          .join("\n");

      // Carry the first failed query's driver error code on the thrown Error so a top-level catch
      // (autoSQL / autoSQLChunked / stream end) can surface it as QueryResult.errorCode.
      const err = new Error(message) as Error & { code?: string };
      const withCode = failed.find(r => r.errorCode);
      if (withCode?.errorCode) err.code = withCode.errorCode;
      throw err;
    }
}

export function normalizeName(name: string): string {
    return name.toLowerCase().replace(/[^a-z0-9]/g, "");
}
  