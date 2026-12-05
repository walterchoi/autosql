import type { DatabaseConfig, DataRow } from '../config/types';
import { normalizeNumber, validateConfig, shuffleArray, sqlize } from './utilities';
import { GROUPINGS, isNumeric } from '../config/groupings';
import { collateTypes } from './columnTypes';
import { predictType } from './columnTypes';
import { DEFAULTS, NON_CATEGORICAL_TYPES, DEFAULT_LENGTHS } from '../config/defaults';
import { predictIndexes } from './keys';
import { Database } from '../db/database';
import type { DialectConfig, ColumnDefinition, MetadataHeader, metaDataInterim, AlterTableChanges } from '../config/types';
import { MYSQL_CONFIG } from "../db/config/mysqlConfig";
import { PGSQL_CONFIG } from "../db/config/pgsqlConfig";
import { SQL_SERVER_CONFIG } from "../db/config/sqlServerConfig";

// Verified (by a minimal repro before relying on this): excluding a case from `unknown` and then
// calling String() in that SAME function scope trips no-base-to-string; calling String() inside a
// SEPARATE function that takes a fresh `unknown` parameter, as here, does not.
function stringifyUnknown(v: unknown): string {
    return String(v);
}

export function initializeMetaData(headers: string[]): DataRow[] {
    try {
        return headers.map(header => ({
            [header]: {
                type: null,
                length: 0,
                allowNull: false,
                unique: false,
                index: false,
                pseudounique: false,
                primary: false,
                autoIncrement: false,
                default: undefined,
                decimal: 0
            }
        }));
    } catch (error) {
        throw new Error(`Error in initializeMetaData: ${error instanceof Error ? error.message : String(error)}`);
    }
}

/**
 * Provided-schema ("assumeSchema", A-4) helpers. A caller that already knows the schema hands it in
 * so autosql skips per-value inference and its footguns (e.g. small ints mis-typed as boolean).
 */

/** Every distinct column key present across the data rows. Cheap — key iteration, no per-value regex. */
export function collectDataColumns(data: DataRow[]): Set<string> {
    const cols = new Set<string>();
    for (const row of data) {
        for (const key in row) cols.add(key);
    }
    return cols;
}

/** True when the provided schema declares every column present in the data (inference can be skipped). */
export function schemaCoversColumns(schema: MetadataHeader, columns: Set<string>): boolean {
    for (const col of columns) {
        if (!(col in schema)) return false;
    }
    return true;
}

/** Overlay provided column definitions onto an inferred header — provided wins per declared column. */
export function overlaySchema(inferred: MetadataHeader, provided: MetadataHeader): MetadataHeader {
    return { ...inferred, ...provided };
}

/**
 * Fill a provided (possibly sparse) schema with `ColumnDefinition` defaults so DDL builders get
 * complete definitions. Provided values win; only `type` is required, and a length-requiring type
 * with no length gets a default so the DDL stays valid.
 */
export function fillColumnDefaults(schema: MetadataHeader): MetadataHeader {
    const result: MetadataHeader = {};
    for (const [col, def] of Object.entries(schema)) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- assumeSchema is user-provided and "possibly sparse" per this function's own contract; a caller can set a column to an explicit `undefined`.
        if (!def || !def.type) {
            throw new Error(`assumeSchema: column "${col}" is missing a required "type".`);
        }
        const filled: ColumnDefinition = {
            length: 0,
            allowNull: false,
            unique: false,
            index: false,
            pseudounique: false,
            primary: false,
            autoIncrement: false,
            decimal: 0,
            ...def,
        };
        const defaultLen = DEFAULT_LENGTHS[filled.type as keyof typeof DEFAULT_LENGTHS];
        if ((filled.length ?? 0) === 0 && defaultLen) {
            filled.length = defaultLen;
        }
        result[col] = filled;
    }
    return result;
}

// Entirely synchronous (type inference over an in-memory array), but callers rely on the
// exported getDataHeaders() rejecting rather than throwing — so it's wrapped below instead of
// exported directly.
function getDataHeadersSync(data: DataRow[], databaseConfig: DatabaseConfig): MetadataHeader {
    const sampling = databaseConfig.sampling;
    const samplingMinimum = databaseConfig.samplingMinimum;
    const metaData : MetadataHeader = {};
    const allColumns = new Set<string>();
    const metaDataInterim : metaDataInterim = {};

    if ((sampling !== undefined || samplingMinimum !== undefined) && (sampling === undefined || samplingMinimum === undefined)) {
        throw new Error("Both sampling percentage and sampling minimum must be provided together.");
    }

    const dialect = databaseConfig.sqlDialect;
    const dialectConfig: DialectConfig = dialect === 'mysql' ? MYSQL_CONFIG : dialect === 'sqlserver' ? SQL_SERVER_CONFIG : PGSQL_CONFIG;
    // Decimal scale ceiling: configured cap if set, else the dialect's numeric limit (keep full
    // precision up to what the DB can hold). Deeper values are rounded (with a warning), or with
    // `decimalToVarchar` stored as text to preserve them exactly.
    const decimalScaleCap = databaseConfig.decimalMaxLength ?? dialectConfig.maxDecimalScale;

    let sampleData = data;
    let remainingData: DataRow[] = [];

    if (sampling !== undefined && sampling > 0 && samplingMinimum !== undefined && data.length > samplingMinimum) {
        let sampleSize = Math.round(data.length * sampling);
        sampleSize = Math.max(sampleSize, samplingMinimum);

        const shuffledData = shuffleArray(data);
        sampleData = shuffledData.slice(0, sampleSize);
        remainingData = shuffledData.slice(sampleSize);
    }

    // Cap uniqueSet per column at sampled rows + 1: enough to observe every distinct sample value
    // and confirm 100% uniqueness. A cap tied to the pseudounique ratio saturated a truly-unique
    // column at ~0.9N rows, so `unique` was never confirmable past ~10 rows.
    const uniqueSetCap = sampleData.length + 1;
    const forceStringSet = new Set<string>(databaseConfig.forceStringColumns ?? []);
    const booleanSet = new Set<string>(databaseConfig.booleanColumns ?? []);
    // A `booleanColumns`-hinted value must be a real boolean: true/false, 0/1 (case-insensitive),
    // or null/blank. Anything else is rejected rather than silently coerced (forcing to boolean is
    // lossy). Nullish is allowed and handled by the normal null path.
    const isBooleanDomainValue = (v: unknown): boolean => {
        if (v === '' || v === null || v === undefined || v === '\\N' || v === 'null') return true;
        // stringifyUnknown (defined above) — a non-string/number/boolean `v` reaching here (e.g. an
        // object) stringifies to something that never matches the list below anyway, correctly
        // falling through to "not a boolean domain value"; preserved as-is, not a new behavior.
        return ["0", "1", "true", "false"].includes(stringifyUnknown(v).trim().toLowerCase());
    };
    const assertBooleanColumn = (column: string, value: unknown) => {
        if (booleanSet.has(column) && !isBooleanDomainValue(value)) {
            throw new Error(`Column "${column}" is declared in booleanColumns but received a non-boolean value: ${JSON.stringify(value)}. Allowed: true/false, 0/1, or null.`);
        }
    };

    // A24c: track columns with a lone-separator number ambiguous between thousands-grouping and a
    // decimal ("1,234"). We assume decimal but warn once per run so the caller can disambiguate.
    // One hoisted closure (no per-value alloc) records the current column before each predictType().
    const ambiguousSeparatorColumns = new Set<string>();
    let ambiguitySeparatorColumn: string | null = null;
    const noteAmbiguousSeparator = () => {
        if (ambiguitySeparatorColumn !== null) ambiguousSeparatorColumns.add(ambiguitySeparatorColumn);
    };

    for (const row of sampleData) {
        const rowColumns = Object.keys(row);
        rowColumns.forEach(column => allColumns.add(column))
        for (const column of allColumns) {
            const value = row[column]

            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- lazy-init on first sight of this key (column may be new to metaData/metaDataInterim); noUncheckedIndexedAccess isn't set so the type hides the missing-key case.
            if(metaData[column] == undefined) {
                metaData[column] = {
                    type: null,
                    length: 0,
                    allowNull: false,
                    unique: false,
                    index: false,
                    pseudounique: false,
                    primary: false,
                    autoIncrement: false,
                    default: undefined,
                    decimal: 0
                }
            }
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- same lazy-init case as metaData above.
            if(metaDataInterim[column] == undefined) {
                metaDataInterim[column] = {
                    uniqueSet: new Set(),
                    uniqueSaturated: false,
                    valueCount: 0,
                    nullCount: 0,
                    types: new Set(),
                    length: 0,
                    byteLength: 0,
                    decimal: 0,
                    trueMaxDecimal: 0,
                    intLen: 0
                }
            }

            if (value === '' || value === null || value === undefined || value === '\\N' || value === 'null') {
                metaData[column].allowNull = true;
                metaDataInterim[column].nullCount++;
                continue;
            }

            // booleanColumns: reject out-of-domain values early (type forced to boolean at collation below).
            assertBooleanColumn(column, value);

            // forceStringColumns: skip type inference, track only raw string length
            if (forceStringSet.has(column)) {
                const strValue = String(value);
                metaDataInterim[column].valueCount++;
                if (!metaDataInterim[column].uniqueSaturated) {
                    metaDataInterim[column].uniqueSet.add(strValue);
                    if (metaDataInterim[column].uniqueSet.size >= uniqueSetCap) {
                        metaDataInterim[column].uniqueSaturated = true;
                    }
                }
                metaDataInterim[column].length = Math.max(metaDataInterim[column].length, strValue.length);
                metaDataInterim[column].byteLength = Math.max(metaDataInterim[column].byteLength, Buffer.byteLength(strValue, "utf8"));
                continue;
            }

            ambiguitySeparatorColumn = column;
            const type = predictType(value, databaseConfig.thousandsSeparator, databaseConfig.decimalSeparator, noteAmbiguousSeparator)
            if(!type) continue;
            const sqlizedValue = sqlize(value, type, dialectConfig, databaseConfig)
            metaDataInterim[column].valueCount++;
            if (!metaDataInterim[column].uniqueSaturated) {
                metaDataInterim[column].uniqueSet.add(sqlizedValue);
                if (metaDataInterim[column].uniqueSet.size >= uniqueSetCap) {
                    metaDataInterim[column].uniqueSaturated = true;
                }
            }
            metaDataInterim[column].types.add(type);
            // `exponent` is a specialInt but normalizeNumber() returns null for "1.23e10", so the
            // numeric length branch would compute a bogus decimal length. It maps to a no-length
            // DOUBLE anyway, so route it to the plain string-length branch.
            if ((GROUPINGS.intGroup.includes(type) || GROUPINGS.specialIntGroup.includes(type)) && type !== "exponent") {
                let valueStr = normalizeNumber(value, databaseConfig.thousandsSeparator, databaseConfig.decimalSeparator);
                if(!valueStr) {
                    valueStr = String(value).trim();
                }
                const decimalLen = valueStr.includes(".") ? valueStr.split(".")[1].length : 0;
                const integerLen = valueStr.split(".")[0].length;
                metaDataInterim[column].intLen = Math.max(metaDataInterim[column].intLen ?? 0, integerLen);
                metaDataInterim[column].decimal = Math.max(metaDataInterim[column].decimal, decimalLen);
                metaDataInterim[column].trueMaxDecimal = Math.max(metaDataInterim[column].trueMaxDecimal, metaDataInterim[column].decimal, decimalLen);
                metaDataInterim[column].decimal = Math.min(metaDataInterim[column].decimal, decimalScaleCap);

                // Precision = max integer digits + max scale, tracked as independent running maxes
                // (summing this row's integer length with the running scale under-counts when the
                // widest-integer and widest-scale values are different rows, e.g. decimal(3,2)
                // overflowing on 10.5).
                metaDataInterim[column].length = Math.max(metaDataInterim[column].length, (metaDataInterim[column].intLen ?? 0) + metaDataInterim[column].decimal);
            } else {
                metaDataInterim[column].length = Math.max(metaDataInterim[column].length, String(value).length);
                metaDataInterim[column].byteLength = Math.max(metaDataInterim[column].byteLength, Buffer.byteLength(String(value), "utf8"));
            }
        }
    }

    // A17: a column first appearing partway through the sample never had EARLIER rows counted as nulls
    // (it wasn't in `allColumns` yet), so a sparse column looks NOT-NULL and fully-unique — a spurious
    // PRIMARY-KEY candidate the same batch then fails to insert. Reconcile: count every row scanned
    // before a column's first value as a null, so it's correctly inferred nullable (and not a PK).
    const totalSampledRows = sampleData.length;
    for (const column in metaDataInterim) {
        const interim = metaDataInterim[column];
        const seen = interim.valueCount + interim.nullCount;
        if (seen < totalSampledRows) interim.nullCount += totalSampledRows - seen;
    }

    for (const column in metaDataInterim) {
        // forceStringColumns always resolve to varchar, booleanColumns always to boolean,
        // regardless of observed types (0/1 would otherwise infer as int).
        const type = forceStringSet.has(column)
            ? "varchar"
            : booleanSet.has(column)
                ? "boolean"
                : collateTypes(metaDataInterim[column].types);
        metaDataInterim[column].collated_type = type;
        metaData[column].type = type;
        metaData[column].length = metaDataInterim[column].length || 0;
        metaData[column].decimal = metaDataInterim[column].decimal || 0;

        // A decimal whose true scale exceeds the cap (`decimalMaxLength`, else the dialect's numeric
        // limit) can't be stored at full precision as a number. Either store as exact text (opt-in
        // `decimalToVarchar`) or round + warn so it's visible. See decisions.md D-G.
        if (type === "decimal" && metaDataInterim[column].trueMaxDecimal > decimalScaleCap) {
            const trueScale = metaDataInterim[column].trueMaxDecimal;
            const intLen = metaDataInterim[column].intLen ?? 0;
            if (databaseConfig.decimalToVarchar) {
                metaData[column].type = "varchar";
                metaData[column].length = intLen + trueScale + 2;
                metaData[column].decimal = 0;
                databaseConfig.logger?.warn?.(`Column "${column}": decimal values carry up to ${trueScale} fractional digit(s), beyond the ${decimalScaleCap}-digit scale ceiling — storing as text (varchar) to preserve exact precision (decimalToVarchar).`);
            } else {
                databaseConfig.logger?.warn?.(`Column "${column}": decimal values carry up to ${trueScale} fractional digit(s) but the column scale is capped at ${metaData[column].decimal} — stored values will be ROUNDED. Raise decimalMaxLength, or set decimalToVarchar to store the exact value as text.`);
            }
        }

        const uniqueSize = metaDataInterim[column].uniqueSet.size;
        const valueCount = metaDataInterim[column].valueCount;
        const saturated = metaDataInterim[column].uniqueSaturated;
        // When saturated, uniqueSize/valueCount is a lower bound on the true unique percentage.
        const uniquePercentage = uniqueSize / valueCount;
        if (!saturated && uniquePercentage == 1 && uniqueSize > 0) {
            metaData[column].unique = true;
        } else if (uniquePercentage >= (databaseConfig.pseudoUnique || DEFAULTS.pseudoUnique) && uniqueSize > 0) {
            metaData[column].pseudounique = true;
        } else if (!saturated && uniquePercentage <= (databaseConfig.categorical || DEFAULTS.categorical) && uniqueSize > 0 && !NON_CATEGORICAL_TYPES.includes(type)) {
            metaData[column].categorical = true;
        } else if (!saturated && uniqueSize == 1 && metaDataInterim[column].nullCount == 0 && valueCount > 0) {
            metaData[column].singleValue = true;
        }
        if(metaDataInterim[column].nullCount !== 0) {
            metaData[column].allowNull = true;
        }
        // Key length limits are enforced in bytes, so use the max byte length for multibyte
        // (e.g. CJK/emoji) data — a 200-char value can still exceed the byte key limit.
        const keyByteLen = Math.max(metaData[column].length, metaDataInterim[column].byteLength);
        if(keyByteLen > (databaseConfig.maxKeyLength || DEFAULTS.maxKeyLength) && metaData[column].unique) {
            metaData[column].unique = false
        }
        if(metaData[column].type === 'varchar' && metaData[column].length > (databaseConfig.maxVarcharLength || DEFAULTS.maxVarcharLength)) {
            metaData[column].type = 'text'
        }
    }

    // The unique/pseudounique flags above are sample-only. A column 100% unique in the sample but
    // duplicated in the remainder would get a UNIQUE constraint (and maybe a PK) at CREATE TABLE,
    // then fail on insert. Re-validate the still-`unique` columns against the full dataset and
    // demote. Only runs when sampling split the data. A truly-unique column is never saturated, so
    // its uniqueSet holds every sampled value and this continuation is exact.
    if (remainingData.length > 0) {
        const isNullish = (v: unknown) => v === '' || v === null || v === undefined || v === '\\N' || v === 'null';
        for (const column in metaData) {
            if (!metaData[column].unique) continue;
            const seen = new Set(metaDataInterim[column].uniqueSet);
            let valueCount = metaDataInterim[column].valueCount;
            let duplicate = false;
            for (const row of remainingData) {
                const value = row[column];
                if (isNullish(value)) continue;
                let normalized: unknown;
                if (forceStringSet.has(column)) {
                    normalized = String(value);
                } else {
                    const t = predictType(value, databaseConfig.thousandsSeparator, databaseConfig.decimalSeparator);
                    normalized = t ? sqlize(value, t, dialectConfig, databaseConfig) : String(value);
                }
                valueCount++;
                if (seen.has(normalized)) {
                    duplicate = true;
                } else {
                    seen.add(normalized);
                }
            }
            if (duplicate) {
                metaData[column].unique = false;
                // Demote to pseudounique if still highly distinct across the full data, so it can
                // still serve as an index / composite-key candidate downstream.
                const ratio = valueCount > 0 ? seen.size / valueCount : 0;
                if (ratio >= (databaseConfig.pseudoUnique || DEFAULTS.pseudoUnique)) {
                    metaData[column].pseudounique = true;
                }
            }
        }
    }

    for (const row of remainingData) {
        for (const column of allColumns) {
            const value = row[column]
            if (value === null || value === undefined) continue;
            // booleanColumns: validate non-sampled values too (type forced to boolean at recollation below).
            assertBooleanColumn(column, value);
            // Re-evaluate type on non-sampled rows too (not just length): a wider value (int needing
            // int/bigint, or decimal/float on an int column) must upgrade the inferred type set, else
            // it overflows/truncates on insert. Re-collated from this set below.
            const valueType = predictType(value, databaseConfig.thousandsSeparator, databaseConfig.decimalSeparator);
            if(!valueType) continue;
            metaDataInterim[column].types.add(valueType);
            if ((GROUPINGS.intGroup.includes(valueType) || GROUPINGS.specialIntGroup.includes(valueType)) && valueType !== "exponent") {
                let valueStr = normalizeNumber(value, databaseConfig.thousandsSeparator, databaseConfig.decimalSeparator);
                if(!valueStr) {
                    valueStr = String(value).trim();
                }
                const decimalLen = valueStr.includes(".") ? valueStr.split(".")[1].length : 0;
                const integerLen = valueStr.split(".")[0].length;

                metaDataInterim[column].intLen = Math.max(metaDataInterim[column].intLen ?? 0, integerLen);
                metaDataInterim[column].decimal = Math.max(metaDataInterim[column].decimal, decimalLen);
                metaDataInterim[column].trueMaxDecimal = Math.max(metaDataInterim[column].trueMaxDecimal, metaDataInterim[column].decimal, decimalLen);
                metaDataInterim[column].decimal = Math.min(metaDataInterim[column].decimal, decimalScaleCap);

                // Precision = max integer digits + max scale (independent running maxes); see sample-loop comment above.
                metaDataInterim[column].length = Math.max(metaDataInterim[column].length, (metaDataInterim[column].intLen ?? 0) + metaDataInterim[column].decimal);
            } else {
                metaDataInterim[column].length = Math.max(metaDataInterim[column].length, String(value).length);
                metaDataInterim[column].byteLength = Math.max(metaDataInterim[column].byteLength, Buffer.byteLength(String(value), "utf8"));
            }
        }
    }

    for (const column in metaDataInterim) {
        // When sampling was used, re-collate from the full type set (sample + remaining) so non-sampled
        // values can widen the inferred type. Guarded on remainingData so the no-sampling path is
        // untouched. Text promotion is re-applied below off the final length.
        if (remainingData.length > 0) {
            const recollated = forceStringSet.has(column)
                ? "varchar"
                : booleanSet.has(column)
                    ? "boolean"
                    : collateTypes(metaDataInterim[column].types);
            metaDataInterim[column].collated_type = recollated;
            metaData[column].type = recollated;
        }

        // Non-decimal type but decimal set: fold decimal into length (+1 for the dot) and zero decimal,
        // on metaDataInterim[column] for later use. Use trueMaxDecimal (not the capped decimal) so a
        // scale rounded down by the cap is still fully accounted for when converting to a non-decimal type.
        if (!dialectConfig.decimals.includes(metaDataInterim[column].collated_type || 'varchar')) {
            metaDataInterim[column].length = metaDataInterim[column].length + (metaDataInterim[column].decimal > 0 ? 1 : 0) - metaDataInterim[column].decimal + metaDataInterim[column].trueMaxDecimal;
            metaDataInterim[column].decimal = 0;
        }
        metaData[column].length = metaDataInterim[column].length || 0;
        metaData[column].decimal = metaDataInterim[column].decimal || 0;

        // Re-apply length-based text promotion: remainingData may hold longer values than the sample,
        // so varchar→text (and wider) thresholds must be re-checked once the final length is known.
        const finalLen = metaData[column].length || 0;
        // TEXT/MEDIUMTEXT/LONGTEXT caps are byte limits, so promote on byte length — else a multibyte
        // value under the char threshold overflows and the DB silently truncates on insert.
        const finalByteLen = Math.max(finalLen, metaDataInterim[column].byteLength);
        if (metaData[column].type === 'varchar' && finalLen > (databaseConfig.maxVarcharLength || DEFAULTS.maxVarcharLength)) {
            metaData[column].type = 'text';
        }
        if (metaData[column].type === 'text' && finalByteLen >= 65535) {
            metaData[column].type = 'mediumtext';
        }
        if (metaData[column].type === 'mediumtext' && finalByteLen >= 16777215) {
            metaData[column].type = 'longtext';
        }
    }

    // An all-null column has no data to infer from, so it is DEFERRED rather than guessed: not added
    // now, created correctly typed when a later batch carries data. A `varchar` guess would lock the
    // column so later int/date data collates back to varchar, and a bare `varchar` is invalid DDL on
    // MySQL. A column already in the table is unaffected. Unconditional now; gating it on
    // `excludeBlankColumns` was a footgun that could re-enable the guess. See D-C.
    const emptyOrNullKeys = Object.entries(metaDataInterim)
        .filter(([_, meta]) => meta.uniqueSet.size === 0 && meta.valueCount === 0 && meta.nullCount > 0)
        .map(([key]) => key);
    for (const key of emptyOrNullKeys) {
        Reflect.deleteProperty(metaData, key);
    }

    // A24c: warn once per run for columns that resolved to numeric AND carried an ambiguous
    // lone-separator value. Suppressed when the caller gave explicit separators, and limited to
    // numeric columns so a text column that merely contained "1,234" stays silent.
    if (ambiguousSeparatorColumns.size > 0
        && databaseConfig.thousandsSeparator === undefined
        && databaseConfig.decimalSeparator === undefined) {
        const numericAmbiguous = [...ambiguousSeparatorColumns]
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- col comes from the ambiguousSeparatorColumns Set, not metaData's own keys; not provably always present (noUncheckedIndexedAccess isn't set).
            .filter(col => metaData[col] && isNumeric(metaData[col].type ?? ""));
        if (numericAmbiguous.length > 0) {
            const warn = databaseConfig.logger?.warn ?? databaseConfig.logger?.log;
            warn?.(`autosql: column(s) ${numericAmbiguous.map(c => `"${c}"`).join(", ")} contain values with a single ',' or '.' followed by exactly three digits (e.g. "1,234"), which is ambiguous between thousands grouping (1234) and a decimal (1.234). Assuming decimal — if these are grouped integers, pass thousandsSeparator + decimalSeparator to disambiguate.`);
        }
    }

    return metaData
}

export function getDataHeaders(data: DataRow[], databaseConfig: DatabaseConfig): Promise<MetadataHeader> {
    try {
        return Promise.resolve(getDataHeadersSync(data, databaseConfig));
    } catch (error) {
        return Promise.reject(error instanceof Error ? error : new Error(String(error)));
    }
}

export async function getMetaData(databaseOrConfig: Database | DatabaseConfig, data: DataRow[], primaryKey?: string[]) : Promise<MetadataHeader> {
    try {
        let validatedConfig: DatabaseConfig;
        let dbInstance: Database | undefined;
        // Unused below; kept only so the else branch still throws on an unsupported dialect.
        let _dialectConfig: DialectConfig;

        if (databaseOrConfig instanceof Database) {
            dbInstance = databaseOrConfig;
            validatedConfig = validateConfig(dbInstance.getConfig());
            _dialectConfig = dbInstance.getDialectConfig();
        } else {
            validatedConfig = validateConfig(databaseOrConfig);
            if(validatedConfig.sqlDialect == 'mysql') {
                _dialectConfig = MYSQL_CONFIG;
            } else if(validatedConfig.sqlDialect == 'pgsql') {
                _dialectConfig = PGSQL_CONFIG;
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- validateConfig's return type only has 3 literal dialects, but a plain-JS caller can still reach here with an unsupported one; this check (and the throw below) is the real validation for that.
            } else if(validatedConfig.sqlDialect == 'sqlserver') {
                _dialectConfig = SQL_SERVER_CONFIG;
            } else {
                throw new Error(`Unsupported SQL dialect: ${String(validatedConfig.sqlDialect)}`);
            }
        }
        
        const headers = await getDataHeaders(data, validatedConfig)
        const effectivePrimaryKey = primaryKey || validatedConfig.primaryKey;
        let metaData : MetadataHeader
        if(validatedConfig.autoIndexing) {
            metaData = predictIndexes(headers, validatedConfig.maxKeyLength, effectivePrimaryKey, data, validatedConfig.maxCompositeKeyColumns, validatedConfig.preferCompositeKeys, {
                extendHintWithUniqueId: validatedConfig.extendHintWithUniqueId,
                excludeKeyCandidates: validatedConfig.excludeKeyCandidates,
                minRowsForKeyInference: validatedConfig.minRowsForKeyInference,
            })
        } else {
            metaData = headers
        }

        // Drop inferred uniques AFTER predictIndexes, which reads `unique` to pick (or confirm) the
        // primary key: stripping earlier would change PK selection, and with an explicit composite
        // key could widen it with an extra column. Only the UNIQUE constraint goes; index,
        // pseudounique and primary flags stay as predicted.
        const explicitKey = (effectivePrimaryKey?.length ?? 0) > 0;
        if (validatedConfig.inferUnique === false || (validatedConfig.inferAdditionalUniques === false && explicitKey)) {
            for (const column in metaData) metaData[column].unique = false;
        }

        return metaData;
        
    } catch (error) {
        throw new Error(`Error in getMetaData: ${error instanceof Error ? error.message : String(error)}`);
    }
}

/**
 * `inferAdditionalUniques: false` on an existing table: an inferred `unique` survives only where the
 * live column is already unique, which stops compareMetaData reading it as `noLongerUnique`.
 * Everything else loses the flag. Applies to INFERRED metadata only, never a caller's assumeSchema,
 * and never mutates the input.
 */
export function restrictInferredUniques(inferred: MetadataHeader, current: MetadataHeader | null | undefined, config: DatabaseConfig): MetadataHeader {
    if (config.inferAdditionalUniques !== false) return inferred;
    if (!current || Object.keys(current).length === 0) return inferred;
    let result: MetadataHeader | null = null;
    for (const [column, def] of Object.entries(inferred)) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- current[column] is a cross-object lookup (column comes from `inferred`'s keys, not `current`'s); not provably present (noUncheckedIndexedAccess isn't set).
        if (!def.unique || current[column]?.unique) continue;
        result ??= { ...inferred };
        result[column] = { ...def, unique: false };
    }
    return result ?? inferred;
}

export function compareMetaData(oldHeadersOriginal: MetadataHeader | null, newHeadersOriginal: MetadataHeader, dialectConfig?: DialectConfig, logger?: { warn?: (msg: string) => void }): { changes: AlterTableChanges; updatedMetaData: MetadataHeader } {
    if(!oldHeadersOriginal) {
        return { 
            changes: {
                addColumns: {},
                modifyColumns: {},
                dropColumns: [],
                renameColumns: [],
                nullableColumns: [],
                noLongerUnique: [],
                primaryKeyChanges: [],
            },
            updatedMetaData: newHeadersOriginal
        }
    }
    const newHeaders : MetadataHeader = JSON.parse(JSON.stringify(newHeadersOriginal));
    const oldHeaders : MetadataHeader = JSON.parse(JSON.stringify(oldHeadersOriginal));
    const addColumns: MetadataHeader = {};
    const modifyColumns: MetadataHeader = {};
    const dropColumns: string[] = [];
    const renameColumns: { oldName: string; newName: string }[] = [];
    const nullableColumns: string[] = [];
    const noLongerUnique: string[] = [];
    const oldPrimaryKeys: string[] = [];
    const newPrimaryKeys: string[] = [];
    let primaryKeyChanges: string[] = [];
    const renamedPrimaryKeys: { oldName: string; newName: string }[] = [];

    for (const oldColumnName of Object.keys(oldHeaders)) {
        if (!newHeaders.hasOwnProperty(oldColumnName)) {
            dropColumns.push(oldColumnName);
        }
    }

    // A rename is inferred only when exactly one removed column matches exactly one added column
    // by full definition fingerprint; ambiguous cases stay drop+add. Deliberately conservative —
    // a rename can't be known from metadata alone, and loosening the match to type-only would
    // risk associating data with the wrong column.
    const fingerprint = (col: ColumnDefinition): string =>
        JSON.stringify(Object.fromEntries(Object.entries(col).sort()));

    const removedOldCols = dropColumns.slice();
    const addedNewColNames = Object.keys(newHeaders).filter(col => !(col in oldHeaders));

    const addedByFp = new Map<string, string[]>();
    for (const col of addedNewColNames) {
        const fp = fingerprint(newHeaders[col]);
        const bucket = addedByFp.get(fp) ?? [];
        bucket.push(col);
        addedByFp.set(fp, bucket);
    }

    const removedByFp = new Map<string, string[]>();
    for (const col of removedOldCols) {
        const fp = fingerprint(oldHeaders[col]);
        const bucket = removedByFp.get(fp) ?? [];
        bucket.push(col);
        removedByFp.set(fp, bucket);
    }

    for (const [fp, oldCols] of removedByFp) {
        const newCols = addedByFp.get(fp) ?? [];
        if (oldCols.length !== 1 || newCols.length !== 1) continue;
        const oldColumnName = oldCols[0];
        const newColumnName = newCols[0];
        renameColumns.push({ oldName: oldColumnName, newName: newColumnName });
        if (oldHeaders[oldColumnName].primary && newHeaders[newColumnName].primary) {
            renamedPrimaryKeys.push({ oldName: oldColumnName, newName: newColumnName });
        }
        dropColumns.splice(dropColumns.indexOf(oldColumnName), 1);
        Reflect.deleteProperty(newHeaders, newColumnName);
    }

    for (const [columnName, newColumn] of Object.entries(newHeaders)) {
        if (!oldHeaders.hasOwnProperty(columnName)) {
            // Pre-existing rows have no value for a column added to an EXISTING table, so it must be
            // nullable: a NOT NULL add fails on Postgres and silently back-fills 0/'' on MySQL. A
            // back-fillable column (calculated timestamp, or an explicit default) keeps its NOT NULL.
            // (R11 / D-A.)
            const canBackfill = newColumn.calculated === true || newColumn.default !== undefined;
            addColumns[columnName] = canBackfill ? newColumn : { ...newColumn, allowNull: true };
        } else {
            const oldColumn = oldHeaders[columnName];
            let modified = false;
            const modifiedColumn: ColumnDefinition = { ...oldColumn };

            const oldType = oldColumn.type ?? "varchar";
            const newType = newColumn.type ?? "varchar";

            const recommendedType = collateTypes([oldType, newType]);

            if (recommendedType !== oldType) {
                logger?.warn?.(`Converting ${columnName}: ${oldType} → ${recommendedType}`);
                modifiedColumn.type = recommendedType;
                modifiedColumn.previousType = oldType;
                modified = true;
            } else {
                modifiedColumn.type = recommendedType;
                modifiedColumn.previousType = oldType;
            }

            const oldLength = oldColumn.length ?? 0;
            const newLength = newColumn.length ?? 0;
            const oldDecimal = oldColumn.decimal ?? 0;
            const newDecimal = newColumn.decimal ?? 0;
            
            if (dialectConfig?.noLength.includes(modifiedColumn.type || newColumn.type || oldColumn.type || "varchar")) {
                delete modifiedColumn.length;
                delete modifiedColumn.decimal;
            } else {

                if (dialectConfig?.decimals.includes(modifiedColumn.type || newColumn.type || oldColumn.type || "varchar")) {
                    const oldPreDecimal = oldLength - oldDecimal;
                    const newPreDecimal = newLength - newDecimal;

                    const maxPreDecimal = Math.max(oldPreDecimal, newPreDecimal);
                    const maxDecimal = Math.max(oldDecimal, newDecimal);

                    modifiedColumn.length = maxPreDecimal + maxDecimal;
                    modifiedColumn.decimal = maxDecimal;
                } else {
                    modifiedColumn.length = Math.max(oldLength, newLength);
                    delete modifiedColumn.decimal;
                }                
            }

            // Allow `NOT NULL` to `NULL`, but not vice versa
            if (newColumn.allowNull && !oldColumn.allowNull) {
                modifiedColumn.allowNull = true;
                nullableColumns.push(columnName);
                modified = true;
            }

            if (oldColumn.unique && !newColumn.unique) {
                noLongerUnique.push(columnName);
            }

            if(!modifiedColumn.type) {
                throw new Error(`Missing type for column ${columnName}`);
            }

            if (modifiedColumn.length === 0) {
                delete modifiedColumn.length;
            }

            if (!dialectConfig?.decimals.includes(modifiedColumn.type)) {
                delete modifiedColumn.decimal;
            }

            if(modifiedColumn.length && oldColumn.length && modifiedColumn.length > oldColumn.length) {
                modified = true;
            }

            if (modified) {
                modifyColumns[columnName] = modifiedColumn;
            }
        }
    }

    for (const columnName of Object.keys(oldHeaders)) {
        if (oldHeaders[columnName].primary) {
            oldPrimaryKeys.push(columnName);
        }
    }
    for (const columnName of Object.keys(newHeaders)) {
        if (newHeaders[columnName].primary) {
            newPrimaryKeys.push(columnName);
        }
    }

    // A widen candidate must already exist on the live table and be NOT NULL: a column added THIS run
    // is forced nullable (R11, existing rows have no value for it) and a column inferred nullable for
    // any other reason can't satisfy `ADD PRIMARY KEY` (every dialect requires NOT NULL, and existing
    // NULLs would fail the constraint outright). Excluding both here just defers them to a later run,
    // once the column is established and non-null, rather than failing the whole ALTER.
    const structuralPrimaryKeyChanges = newPrimaryKeys.filter(
        pk => !oldPrimaryKeys.includes(pk) && oldHeaders.hasOwnProperty(pk) && !newHeaders[pk].allowNull
    );

    if (structuralPrimaryKeyChanges.length > 0 || renamedPrimaryKeys.length > 0) {
    primaryKeyChanges = [...new Set([...oldPrimaryKeys, ...newPrimaryKeys])];

        for (const { oldName, newName } of renamedPrimaryKeys) {
            if (primaryKeyChanges.includes(oldName)) {
                primaryKeyChanges.push(newName);
            }
        }

        for (const { oldName } of renamedPrimaryKeys) {
            primaryKeyChanges = primaryKeyChanges.filter(pk => pk !== oldName);
        }
    }

    const updatedMetaData: MetadataHeader = {
        ...oldHeaders,
        ...addColumns
    };

    for (const col in modifyColumns) {
        updatedMetaData[col] = modifyColumns[col];
    }

    for (const col of dropColumns) {
        Reflect.deleteProperty(updatedMetaData, col);
    }

    for (const { oldName, newName } of renameColumns) {
        updatedMetaData[newName] = updatedMetaData[oldName];
        Reflect.deleteProperty(updatedMetaData, oldName);
    }

    // NOTE: `updatedMetaData` deliberately does NOT get `primaryKeyChanges`' columns flipped to
    // `primary: true` here. Whether that's safe to cache depends on whether the caller is actually
    // GOING to apply the ALTER (`updatePrimaryKey: true`, which this function has no visibility into)
    // — caching it unconditionally would mark a column primary in-memory for a change that
    // `updatePrimaryKey: false` just blocked, so the next INSERT's ON CONFLICT/MERGE would target a
    // constraint the live table doesn't have. See `applyPendingPrimaryKeyFlags`, called by the
    // dialect layer only when the ALTER actually runs.

    return {
        changes: {
            addColumns,
            modifyColumns,
            dropColumns,
            renameColumns,
            nullableColumns,
            noLongerUnique,
            primaryKeyChanges,
            primaryKeyExistedBefore: oldPrimaryKeys.length > 0,
        },
        updatedMetaData
    };
}

/**
 * Flip `primary: true` onto `primaryKeyChanges`' columns in the metadata a dialect is about to cache
 * — call ONLY when the PK ALTER is actually being applied (`updatePrimaryKey: true`, not a staging
 * table). Mutates and returns the same object for convenience; cheap no-op when `primaryKeyChanges`
 * is empty. See the note in `compareMetaData` for why this can't happen unconditionally in there.
 */
export function applyPendingPrimaryKeyFlags(metaData: MetadataHeader, primaryKeyChanges: string[]): MetadataHeader {
    for (const col of primaryKeyChanges) {
        if (metaData.hasOwnProperty(col)) {
            metaData[col] = { ...metaData[col], primary: true };
        }
    }
    return metaData;
}