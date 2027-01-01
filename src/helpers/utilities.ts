import { DEFAULTS, DEFAULT_LENGTHS, MYSQL_MAX_ROW_SIZE, POSTGRES_MAX_ROW_SIZE, MAX_COLUMN_COUNT } from "../config/defaults";
import type { DatabaseConfig, MetadataHeader, DialectConfig, AlterTableChanges, supportedDialects, SqlizeRule, QueryResult, DataRow, ColumnDefinition } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import crypto from 'crypto';
import { fitTableName } from './stagingNames';
import { toIsoDate } from './dateOrder';
import { isIP } from 'net';
import { COMMIT_UNKNOWN, errorMessage } from '../errors';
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
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- plain-JS callers can omit sqlDialect.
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
            insertType: DEFAULTS.insertType,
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
            absentFields: DEFAULTS.absentFields,
            stagingPrefix: DEFAULTS.stagingPrefix,
            historyTableSuffix: DEFAULTS.historyTableSuffix,
            sanitizeInvalidChars: DEFAULTS.sanitizeInvalidChars,
            redactErrors: DEFAULTS.redactErrors,
            onKeyCollision: DEFAULTS.onKeyCollision,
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
        // Otherwise an unset variable passed on would turn staging off.
        merged.useStagingInsert ??= DEFAULTS.useStagingInsert;

        if (merged.insertStack !== undefined && merged.insertStack <= 0) {
            throw new Error("insertStack must be greater than 0.");
        }
        if (merged.dialAddress !== undefined) {
            if (typeof merged.dialAddress !== "string" || isIP(merged.dialAddress) === 0) throw new Error("dialAddress must be an IP address.");
            if (merged.sshConfig || merged.sshStream) throw new Error("dialAddress can't be combined with an SSH tunnel, which has its own destination_address.");
            if (!merged.host || (isIP(merged.host) !== 0 && merged.host !== merged.dialAddress)) {
                throw new Error("dialAddress needs `host` to be the server's name, which its TLS certificate is checked against.");
            }
        }
        for (const order of [merged.dateOrder, ...Object.values(merged.columnDateOrders ?? {})] as unknown[]) {
            if (order !== undefined && order !== null && order !== "DMY" && order !== "MDY") throw new Error(`dateOrder and columnDateOrders take 'DMY' or 'MDY', not ${JSON.stringify(order)}.`);
        }
        if (merged.resumableStagingMaxAgeDays !== undefined && (!Number.isInteger(merged.resumableStagingMaxAgeDays) || merged.resumableStagingMaxAgeDays < 1)) {
            throw new Error("resumableStagingMaxAgeDays must be a whole number of days, 1 or more.");
        }
        if (merged.connectTimeoutMs !== undefined
            && (!Number.isInteger(merged.connectTimeoutMs) || merged.connectTimeoutMs < 1 || merged.connectTimeoutMs > 600000)) {
            throw new Error("connectTimeoutMs must be a whole number of milliseconds from 1 to 600000 (ten minutes).");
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
        if (merged.onKeyCollision === "error" && !merged.useStagingInsert) {
            throw new Error("onKeyCollision: 'error' requires useStagingInsert to be enabled.");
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
        // The mssql driver never gets the tunnel stream, so it would connect direct while the caller believes it is tunnelled.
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
            // IN shares US separators; normalizeNumber handles lakh/crore grouping.
            const numberFormats: Record<string, { thousands: string; decimal: string }> = {
                US: { thousands: ",", decimal: "." },
                IN: { thousands: ",", decimal: "." },
                EU: { thousands: ".", decimal: "," },
            };
            const preset = numberFormats[merged.numberFormat];
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- an unsupported numberFormat has no preset.
            if (!preset) {
                throw new Error(`Invalid numberFormat "${merged.numberFormat}": expected one of ${Object.keys(numberFormats).join(", ")}.`);
            }
            // Explicit separators win. Checking one is enough: they must be supplied together.
            if (merged.thousandsSeparator === undefined) {
                merged.thousandsSeparator = preset.thousands;
                merged.decimalSeparator = preset.decimal;
            }
        }
        if (merged.sourceTimeZone !== undefined) {
            // Fail here: sqlize's try/catch would swallow a bad zone per row and silently skip the conversion.
            try {
                new Intl.DateTimeFormat("en-US", { timeZone: merged.sourceTimeZone });
            } catch {
                throw new Error(`Invalid sourceTimeZone "${merged.sourceTimeZone}": must be a valid IANA time zone name (e.g. "America/New_York", "Australia/Sydney", "UTC").`);
            }
        }
        if (merged.surrogateKey) {
            // A surrogate differs on every insert, so history diffs have nothing to match on, and nested or split
            // tables have no stable parent key.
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
        // `length` is unset on a fresh column, and Math.max(undefined, n) is NaN.
        column.length = Math.max(column.length ?? 0, integerLen + column.decimal + 3);
    } else {
        column.length = Math.max(column.length ?? 0, dataPoint.length);
    }
}

const NOT_PLAIN = -2;

/** Index of the dot in a canonical number (-1 without one), so the common case skips normalizeNumber's separator analysis. */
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
            // Same A24c ambiguity signal as the general path below.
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

    // Swiss format groups thousands with apostrophes.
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

    // One separator repeats or interleaves with the other, so we can't tell which is the decimal point.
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
        thousandsIndicator = "";
        decimalIndicator = dotCount === 1 ? "." : ",";
        // A24c: exactly 3 trailing digits ("1,234") could also be a thousands group, Western or Indian.
        // We assume decimal and signal it so the caller can warn.
        if (onAmbiguousSeparator) {
            const [before, after] = inputStr.split(decimalIndicator);
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- `after` is undefined when there is no separator.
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
    
        // Nobody has to group: "1000" is a number in a load that also has "1,234.5".
        if (thousandsSplit.length > 1) {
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

/** Undefined at the dialect's default, which keeps the metadata of ordinary columns as it was. */
function declaredFractionDigits(reported: unknown, type: string, dialect?: supportedDialects): number | undefined {
    if (!dialect || reported === null || reported === undefined || !["datetime", "datetimetz"].includes(type)) return undefined;
    const digits = Number(reported);
    return digits === FRACTION_DIGITS[dialect] ? undefined : digits;
}

export function parseDatabaseMetaData(rows: DataRow[], dialectConfig?: DialectConfig ): MetadataHeader | Record<string, MetadataHeader> | null {
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- plain-JS callers can pass null/undefined.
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
        // MySQL reports DATA_TYPE "tinyint" for both booleans, `tinyint(1)`, and small integers, `tinyint`.
        // Only COLUMN_TYPE tells them apart; mapping every tinyint to boolean would collapse values to 0/1.
        const columnType = String(normalizedRow["column_type"] || "").toLowerCase();
        const isNonBooleanTinyint = serverType === "tinyint" && columnType !== "" && columnType !== "tinyint(1)";
        const localType = isNonBooleanTinyint ? "tinyint" : (dialectConfig?.translate.serverToLocal[serverType] || serverType);
        // nvarchar(MAX) has no length. Left as a varchar, a copy of the column would be nvarchar, which means nvarchar(1).
        const dataType = dialectConfig?.dialect === "sqlserver" && localType === "varchar" && lengthInfo.length === undefined ? "text" : localType;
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

        const tableName = (normalizedRow.table_name || "noTableName") as string;

        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the key is missing on first sight.
        if (!metadata[tableName]) {
            metadata[tableName] = {};
        }

        // Must be the real catalog name, as getUniqueIndexesQuery returns it, for getDropUniqueConstraintQuery to match.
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
            fractionDigits: declaredFractionDigits(normalizedRow["fraction_digits"], dataType, dialectConfig?.dialect),
            // Not `default`: getInsertValues would bind the DDL expression string as a row value and corrupt stored data (A3).
            ddlDefault: normalizedRow["column_default"] as ColumnDefinition["ddlDefault"],
        };
    });

    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- "noTableName" exists only if a row lacked table_name.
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
        // A plain "|" join would collide on an embedded "|" and conflate null with "" (A24).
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

/** Null when nothing in the table changes. A change held back by its opt-in flag isn't a migration. */
export function appliedChanges(changes: AlterTableChanges, previous: MetadataHeader | null, created: MetadataHeader, config: DatabaseConfig): AlterTableChanges | null {
    // Recorded so that drift can be detected from the first load on.
    if (!previous) return { ...changes, addColumns: created };
    const applied: AlterTableChanges = {
        ...changes,
        dropColumns: config.deleteColumns ? changes.dropColumns : [],
        noLongerUnique: config.dropUniqueConstraints ? changes.noLongerUnique : [],
        primaryKeyChanges: config.updatePrimaryKey ? changes.primaryKeyChanges : [],
    };
    return tableChangesExist(applied) ? applied : null;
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
    // Row limits are in bytes: up to 4 per character on MySQL utf8mb4, 2 on SQL Server NVARCHAR.
    // Counting characters would make autoSplit trigger too late (A25).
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
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- guards against a type missing from DEFAULT_LENGTHS.
        columnSize = DEFAULT_LENGTHS[type as keyof typeof DEFAULT_LENGTHS] ?? 4; // stored off-row, so only the pointer counts
      } else if (["date"].includes(type)) {
        columnSize = 3;
      } else if (["time"].includes(type)) {
        columnSize = 3;
      } else if (["datetime", "datetimetz"].includes(type)) {
        columnSize = 8;
      }
  
      if (column.allowNull) {
        columnSize += 1; // NULL flag
      }
  
      if (column.primary || column.unique || column.index) {
        columnSize += 8; // approximate index storage
      }
  
      totalSize += columnSize;
    }
  
    // Approximate per-row metadata in bytes; varies by storage engine.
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
            normalizedMetaData = parsedMetadata as Record<string, MetadataHeader>;
        } else {
            normalizedMetaData = { [table]: parsedMetadata as MetadataHeader };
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
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the key is missing on first sight.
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
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a new table name has no entry yet.
            const currentTableData = newGroupedByTable[tableName] || { ...primaryKeys };
            const columnName = Object.keys(unallocatedColumns)[i]
            const columnDef = unallocatedColumns[columnName]
            const mergedMetaData = { ...currentTableData, [columnName]: columnDef };
            const columnCount = Object.keys(mergedMetaData).length;
            const exceedsColumnLimit = columnCount >= MAX_COLUMN_COUNT

            const { nearlyExceedsLimit } = estimateRowSize(mergedMetaData, dialectConfig.dialect);
            if (!nearlyExceedsLimit && !exceedsColumnLimit) {
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a new table name has no entry yet.
                if (!newGroupedByTable[tableName]) {
                    newGroupedByTable[tableName] = { ...primaryKeys }; // every split table repeats the primary key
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
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the key is missing on first sight.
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

/** One bad byte would fail the insert: Postgres text rejects NUL, and unpaired surrogates have no valid UTF-8 encoding.
 * Well-formed text, including emoji, is unchanged. */
export function sanitizeString(value: string): string {
    return value
        .replace(/\u0000/g, "")
        .replace(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g, "\uFFFD");
}

export function getInsertValues(metaData: MetadataHeader, row: DataRow, dialectConfig?: DialectConfig, databaseConfig?: DatabaseConfig, sqlizeValues: boolean = false): unknown[] {
    return createRowBinder(metaData, dialectConfig, databaseConfig, sqlizeValues)(row);
}

// Stops a column of distinct timestamps growing its memo without limit.
const DATE_MEMO_LIMIT = 4096;

/** Build once per table and reuse for every row: resolving the column plan per row is wasteful. */
export function createRowBinder(metaData: MetadataHeader, dialectConfig?: DialectConfig, databaseConfig?: DatabaseConfig, sqlizeValues: boolean = false): (row: DataRow) => unknown[] {
    const sanitize = databaseConfig?.sanitizeInvalidChars === true;
    // Omit the generated surrogate: Postgres rejects NULL into a BIGSERIAL. Not gated on autoIncrement alone, as callers may
    // upsert a real AUTO_INCREMENT PK. Insert builders use the same gate, keeping columns and params aligned.
    const excludeAutoIncrement = databaseConfig?.surrogateKey === true;
    const convert = (value: unknown, meta: ColumnDefinition, column: string): unknown => {
      if (sqlizeValues && meta.type !== null && meta.type !== "time" && GROUPINGS.dateGroup.includes(meta.type)) value = toIsoDate(value, column, databaseConfig);
      const out = sqlizeValues && dialectConfig ? sqlize(value, meta.type, dialectConfig, databaseConfig, meta.fractionDigits) : value;
      // About what a column can store, not escaping: the driver still binds parameters.
      return sanitize && typeof out === "string" ? sanitizeString(out) : out;
    };
    const plan = Object.entries(metaData)
      .filter(([, meta]) => !(excludeAutoIncrement && meta.autoIncrement === true))
      .map(([column, meta]) => ({
        column,
        meta,
        // Date conversion is the costliest per value, and dates repeat heavily (including the dwh_* defaults).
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
      if (memo === null || typeof value !== "string") return convert(value, meta, column);
      let out = memo.get(value);
      if (out === undefined) {
        out = convert(value, meta, column);
        if (memo.size >= DATE_MEMO_LIMIT) memo.clear();
        memo.set(value, out);
      }
      return out;
    });
}

// Constructing a formatter costs about 100x a formatToParts call, so pay it once per zone rather than per value.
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

// Reads the named zone through Intl; the host's local Date methods would shift values by the host offset (A1).
function tzOffsetMinutes(utcMs: number, timeZone: string): number {
    const p: Record<string, string> = {};
    for (const part of tzFormatter(timeZone).formatToParts(new Date(utcMs))) p[part.type] = part.value;
    const asIfUtc = Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour, +p.minute, +p.second);
    return (asIfUtc - utcMs) / 60000;
}

// Two passes so a wall-clock near a DST change resolves to one deterministic instant. Precision is milliseconds.
function zonedWallClockToUtcIso(Y: string, Mo: string, D: string, h: string, mi: string, se: string, frac: string | undefined, timeZone: string): string {
    const naiveUtc = Date.UTC(+Y, +Mo - 1, +D, +h, +mi, +se);
    const off1 = tzOffsetMinutes(naiveUtc, timeZone);
    let utc = naiveUtc - off1 * 60000;
    const off2 = tzOffsetMinutes(utc, timeZone);
    if (off2 !== off1) utc = naiveUtc - off2 * 60000;
    return `${new Date(utc).toISOString().slice(0, 19)}${frac ?? ""}Z`;
}

/** A1: never pass a zoneless value to `new Date()`. It parses in the host zone and silently shifts the time, which UTC-only
 * CI can't see. date/time columns ignore the zone too, since converting to UTC can change the stored day. */
function normalizeDateValue(strValue: string, columnType: string, sourceTimeZone?: string, dialect?: string): string {
    const s = strValue.trim();
    const dateOnly = columnType === "date";
    const timeOnly = columnType === "time";

    // ASP.NET "/Date(<epoch-ms>)/": epoch ms is an absolute UTC instant.
    const aspNet = s.includes("/Date(") ? s.match(/\/Date\((\d+)(?:[+-]\d+)?\)\//) : null;
    if (aspNet) {
        const iso = new Date(parseInt(aspNet[1], 10)).toISOString();
        if (dateOnly) return iso.slice(0, 10);
        if (timeOnly) return iso.slice(11, 19);
        return iso;
    }

    // An explicit zone makes this an absolute instant, so UTC conversion is safe, except for date/time columns (day shift).
    const hasZone = /\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?\s*(?:Z|[+-]\d{2}:?\d{2})$/.test(s);
    if (hasZone && !dateOnly && !timeOnly) {
        // These types store the offset, so converting to UTC would lose the zone the caller sent.
        // MySQL rejects an offset in the literal, so it gets the UTC instant.
        if (columnType === "datetimetz" && (dialect === "sqlserver" || dialect === "pgsql")) {
            return s;
        }
        const d = new Date(s);
        // toISOString stops at milliseconds, and an offset never changes the fraction.
        const fraction = /:\d{2}(\.\d+)/.exec(s)?.[1] ?? "";
        if (!isNaN(d.getTime())) return `${d.toISOString().slice(0, 19)}${fraction}Z`;
        // Unparseable despite its zone marker: fall through to textual handling.
    }

    // Keep the wall-clock as written: read the parts as text, never through Date (A1).
    const dt = s.match(/^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2})(\.\d+)?)?)?/);
    if (dt) {
        const [, y, mo, d, h, mi, se, frac] = dt;
        /* eslint-disable @typescript-eslint/no-unnecessary-condition -- optional capture groups can be undefined. */
        if (timeOnly) return h !== undefined ? `${h}:${mi}:${se ?? "00"}${frac ?? ""}` : s;
        if (dateOnly || h === undefined) return `${y}-${mo}-${d}`;
        if (sourceTimeZone) {
            return zonedWallClockToUtcIso(y, mo, d, h, mi, se ?? "00", frac, sourceTimeZone);
        }
        // The Z is only for the dialect rules, which strip it; the wall-clock digits are unchanged.
        return `${y}-${mo}-${d}T${h}:${mi}:${se ?? "00"}${frac ?? ""}Z`;
        /* eslint-enable @typescript-eslint/no-unnecessary-condition */
    }

    if (timeOnly) {
        const tm = s.match(/^(\d{2}):(\d{2})(?::(\d{2})(\.\d+)?)?/);
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- optional capture groups can be undefined.
        if (tm) return `${tm[1]}:${tm[2]}:${tm[3] ?? "00"}${tm[4] ?? ""}`;
    }

    // Unknown shape: let the driver or DB decide rather than risk a local-zone shift.
    return s;
}

// A separate function because no-base-to-string rejects String() on an `unknown` narrowed in the same scope.
// SQL Server's JSON columns read back as text, so objects arrive here from the second load on.
function stringifyValue(value: unknown): string {
    const text = Array.isArray(value) ? "[object Array]" : String(value);
    return text.startsWith("[object ") && typeof value === "object" ? JSON.stringify(value) : text;
}

interface CompiledRule { regex: RegExp; replace: string }
const COMPILED_RULES = new WeakMap<SqlizeRule[], Map<string, CompiledRule[]>>();

/** Compiled once per type instead of per value. */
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

export const NULL_VALUES = ["", "null", "\\N"];

export function isNullValue(value: unknown, config?: DatabaseConfig): boolean {
    return value === null || value === undefined || (typeof value === "string" && (config?.nullValues ?? NULL_VALUES).includes(value));
}

/** What a column without a declared precision keeps. The rest is cut, because the server would round it up. */
const FRACTION_DIGITS = { mysql: 0, pgsql: 6, sqlserver: 7 };

export function sqlize(value: unknown, columnType: string | null, dialectConfig: DialectConfig, databaseConfig?: DatabaseConfig, fractionDigits?: number): unknown {
    try {
        if (value === null || isNullValue(value, databaseConfig)) return null;
        if(!columnType) {return value};

        const type = columnType.toLowerCase();
        // String(date) is local time in a format no database reads.
        if (value instanceof Date && type !== "json") value = value.toISOString();
        if (type === "json") {
            try {
                if (typeof value === "string") {
                    try {
                        const parsed: unknown = JSON.parse(value);
                        return JSON.stringify(parsed);
                    } catch {
                        return value;
                    }
                } else if (typeof value === "object") {
                    return JSON.stringify(value);
                } else {
                    return JSON.stringify({ value });
                }
            } catch (err) {
                databaseConfig?.logger?.warn?.(`[sqlize] Failed to handle JSON value for column: ${errorMessage(err)}`);
                return null;
            }
        }
        
        let strValue = typeof value === "string" ? value : stringifyValue(value);

        // MySQL rejects 'true' for TINYINT(1), and mixed forms ("true"/"TRUE"/1) inflate cardinality into a false UNIQUE.
        // "1"/"0" is accepted by every dialect.
        if (columnType === "boolean") {
            const b = strValue.trim().toLowerCase();
            // A missing flag must not become false.
            if (b === "" || b === "null") return null;
            if (b === "1" || b === "true" || b === "t" || b === "yes") return "1";
            if (b === "0" || b === "false" || b === "f" || b === "no") return "0";
            // Unchanged, so the DB reports the bad value instead of us coercing it.
            return strValue;
        }

        const isDateLike = GROUPINGS.dateGroup.includes(columnType);
        if (isDateLike) {
            strValue = normalizeDateValue(strValue, columnType, databaseConfig?.sourceTimeZone, dialectConfig.dialect);
        }

        const isNumberLike = GROUPINGS.intGroup.includes(columnType) || GROUPINGS.specialIntGroup.includes(columnType);
        // Alike what a boolean column's stored values become when the column turns into a number.
        if (isNumberLike && /^(true|false)$/i.test(strValue)) return /^t/i.test(strValue) ? "1" : "0";
        if (isNumberLike) {
            const normalised = normalizeNumber(value, databaseConfig?.thousandsSeparator, databaseConfig?.decimalSeparator) || strValue;
            const precision = databaseConfig?.decimalMaxLength ?? dialectConfig.maxDecimalScale;
            strValue = roundStringDecimal(normalised, precision);
        }

        for (const rule of compiledRules(dialectConfig.sqlize, type)) {
            strValue = strValue.replace(rule.regex, rule.replace);
        }
        if (isDateLike) {
            const digits = fractionDigits ?? FRACTION_DIGITS[dialectConfig.dialect];
            strValue = strValue.replace(/(:\d{2})\.(\d+)/, (_, seconds: string, fraction: string) => {
                const kept = fraction.slice(0, digits);
                return /[1-9]/.test(kept) ? `${seconds}.${kept}` : seconds;
            });
        }

        // Text can hold these exactly; no other type can.
        if (!GROUPINGS.textGroup.includes(type) && (strValue === '' || strValue === 'null')) {
            return null
        }

        return strValue
    } catch {
        return value
    }
}
  
export function getNextTableName(tableName: string): string {
    const match = tableName.match(/^(.*?)(__part_(\d+))?$/);
    if (match && match[3]) {
        const baseName = match[1];
        const num = parseInt(match[3], 10) + 1;
        return `${baseName}__part_${String(num).padStart(3, "0")}`;
    }
    return `${tableName}__part_001`;
};

export function getTempTableName(tableName: string, stagingPrefix = "temp_staging__"): string {
    return tableName.startsWith(stagingPrefix) ? tableName : `${stagingPrefix}${fitTableName(tableName, stagingPrefix.length)}`;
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

// Works on digit strings, never floats, which lose precision above about 15 significant digits (A4).
// Half away from zero, matching MySQL and Postgres.
function roundStringDecimal(valueStr: string, precision: number): string {
    if (!valueStr.includes('.')) return valueStr;

    let sign = "";
    let body = valueStr;
    if (body.startsWith('-')) { sign = "-"; body = body.slice(1); }
    else if (body.startsWith('+')) { body = body.slice(1); }

    const [intPart, decimalPartRaw = ""] = body.split('.');

    if (decimalPartRaw.length <= precision) return valueStr;

    const kept = decimalPartRaw.slice(0, precision);
    const roundUp = decimalPartRaw.charCodeAt(precision) - 48 >= 5;

    if (!roundUp) {
        return sign + (precision > 0 && kept.length > 0 ? `${intPart}.${kept}` : intPart);
    }

    // Integer and kept digits are incremented as one number, so a carry can cross the decimal point.
    const incremented = incrementDigits(intPart + kept);
    if (precision === 0) return sign + incremented;
    const splitAt = incremented.length - precision;
    return sign + `${incremented.slice(0, splitAt) || "0"}.${incremented.slice(splitAt)}`;
}

// String arithmetic, so any length stays exact.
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

    // 63 bytes is the tightest identifier limit (Postgres), so the name is valid on every dialect.
    // Count bytes, not characters: escapeIdentifier rejects a multibyte (é/CJK) name that is over in bytes only.
    if (Buffer.byteLength(base, "utf8") <= 63) return base;

    // Cut on whole characters so none is split; the hash keeps truncated names unique.
    const hash = crypto.createHash('md5').update(base).digest('hex').slice(0, 6);
    const budget = 63 - hash.length - 1; // 1 for the "_" separator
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

/** `stored`: each result is a target table of its own, so those that succeeded are saved although this throws. */
export function throwIfFailedResults(results: QueryResult[], action = "operation", stored = false) {
    const failed = results.filter(r => !r.success);

    if (failed.length > 0) {
      const message = `One or more ${action} failed (${failed.length}):\n` +
        failed
          .map(r => `- ${r.table || "Unknown Table"}: ${r.error || "Unknown Error"}`)
          .join("\n");

      // Lets a top-level catch report the driver error code as QueryResult.errorCode.
      const affectedRows = stored ? results.reduce((sum, r) => sum + (r.success ? r.affectedRows ?? 0 : 0), 0) : 0;
      const err = Object.assign(new Error(message) as Error & { code?: string }, { affectedRows });
      const withCode = failed.find(r => r.errorCode === COMMIT_UNKNOWN) ?? failed.find(r => r.errorCode);
      if (withCode?.errorCode) err.code = withCode.errorCode;
      throw err;
    }
}

export function normalizeName(name: string): string {
    return name.toLowerCase().replace(/[^a-z0-9]/g, "");
}
  