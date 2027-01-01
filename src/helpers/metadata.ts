import { errorMessage } from "../errors";
import type { DatabaseConfig, DataRow } from '../config/types';
import { isNullValue, normalizeNumber, validateConfig, shuffleArray, sqlize } from './utilities';
import { GROUPINGS, isNumeric, isText } from '../config/groupings';
import { collateTypes } from './columnTypes';
import { predictType } from './columnTypes';
import { DEFAULTS, NON_CATEGORICAL_TYPES, DEFAULT_LENGTHS } from '../config/defaults';
import { guessedKey, predictIndexes, withLaterGuess } from './keys';
import { MANAGED_COLUMNS } from './timestamps';
import { keepImpossibleDatesAsText, keepUnsettledDatesAsText, withReadableDates } from './dateOrder';
import type { Database } from '../db/database';
import type { DialectConfig, ColumnDefinition, MetadataHeader, metaDataInterim, AlterTableChanges } from '../config/types';
import { MYSQL_CONFIG } from "../db/config/mysqlConfig";
import { PGSQL_CONFIG } from "../db/config/pgsqlConfig";
import { SQL_SERVER_CONFIG } from "../db/config/sqlServerConfig";

// A separate function because no-base-to-string rejects String() on an `unknown` narrowed in the same scope.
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
        throw new Error(`Error in initializeMetaData: ${errorMessage(error)}`);
    }
}

export function collectDataColumns(data: DataRow[]): Set<string> {
    const cols = new Set<string>();
    for (const row of data) {
        for (const key in row) cols.add(key);
    }
    return cols;
}

export function schemaCoversColumns(schema: MetadataHeader, columns: Set<string>): boolean {
    for (const col of columns) {
        if (!(col in schema)) return false;
    }
    return true;
}

export function overlaySchema(inferred: MetadataHeader, provided: MetadataHeader): MetadataHeader {
    return { ...inferred, ...provided };
}

/** DDL builders need complete definitions, and a length-requiring type with no length would be invalid DDL. */
export function fillColumnDefaults(schema: MetadataHeader): MetadataHeader {
    const result: MetadataHeader = {};
    for (const [col, def] of Object.entries(schema)) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- user-provided schema; a column can be explicitly undefined.
        if (!def || !def.type) {
            throw new Error(`assumeSchema: column "${col}" is missing a required "type".`);
        }
        const filled: ColumnDefinition = {
            length: 0,
            allowNull: false,
            unique: undefined,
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

interface ColumnState {
    column: string;
    meta: ColumnDefinition;
    interim: metaDataInterim[string];
    forceString: boolean;
    /** Null once the column proves mostly distinct, when remembering values costs more than it saves. */
    seen: Set<unknown> | null;
    repeats: number;
}

const SEEN_TRIAL = 512;

function rememberValue(state: ColumnState, value: unknown): void {
    if (state.seen === null || typeof value === "object") return;
    state.seen.add(value);
    if (state.seen.size >= SEEN_TRIAL && state.repeats < state.seen.size) state.seen = null;
}

function trackTextLength(interim: metaDataInterim[string], text: string): void {
    if (text.length > interim.length) interim.length = text.length;
    // UTF-8 needs at most 3 bytes per UTF-16 unit, so most values can't raise the max: skip measuring.
    if (text.length * 3 > interim.byteLength) {
        interim.byteLength = Math.max(interim.byteLength, Buffer.byteLength(text, "utf8"));
    }
}

function trackLengths(interim: metaDataInterim[string], value: unknown, type: string, config: DatabaseConfig, decimalScaleCap: number): void {
    // `exponent` is left out of the numeric types: normalizeNumber() rejects "1.23e10", which would give a bogus length.
    if (!NUMERIC_LENGTH_TYPES.has(type)) {
        trackTextLength(interim, stringifyUnknown(value));
        return;
    }
    const valueStr = normalizeNumber(value, config.thousandsSeparator, config.decimalSeparator) || stringifyUnknown(value).trim();
    // Stops at a second dot to match split(".")[1] on non-canonical text.
    const dot = valueStr.indexOf(".");
    const nextDot = dot === -1 ? -1 : valueStr.indexOf(".", dot + 1);
    const decimalLen = dot === -1 ? 0 : (nextDot === -1 ? valueStr.length : nextDot) - dot - 1;
    const integerLen = dot === -1 ? valueStr.length : dot;
    interim.intLen = Math.max(interim.intLen ?? 0, integerLen);
    interim.decimal = Math.max(interim.decimal, decimalLen);
    interim.trueMaxDecimal = Math.max(interim.trueMaxDecimal, interim.decimal);
    interim.decimal = Math.min(interim.decimal, decimalScaleCap);

    // Independent maxes, because the widest integer and widest scale can be in different rows:
    // a per-row sum gives decimal(3,2), which overflows on 10.5.
    interim.length = Math.max(interim.length, interim.intLen + interim.decimal);
}

const NUMERIC_LENGTH_TYPES = new Set([...GROUPINGS.intGroup, ...GROUPINGS.specialIntGroup].filter(t => t !== "exponent"));

// Kept synchronous and wrapped below: callers rely on getDataHeaders() rejecting, not throwing.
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
    const decimalScaleCap = databaseConfig.decimalMaxLength ?? dialectConfig.maxDecimalScale;

    let sampleData = data;
    let remainingData: DataRow[] = [];

    if (sampling !== undefined && sampling > 0 && samplingMinimum !== undefined && data.length > samplingMinimum) {
        let sampleSize = Math.round(data.length * sampling);
        sampleSize = Math.max(sampleSize, samplingMinimum);

        const shuffledData = shuffleArray([...data]);
        sampleData = shuffledData.slice(0, sampleSize);
        remainingData = shuffledData.slice(sampleSize);
    }

    // Must exceed the sampled row count, or a truly unique column saturates and can never be confirmed `unique`.
    const uniqueSetCap = sampleData.length + 1;
    const forceStringSet = new Set<string>(databaseConfig.forceStringColumns ?? []);
    const booleanSet = new Set<string>(databaseConfig.booleanColumns ?? []);
    // Values outside true/false, 0/1 and null are rejected, because forcing them to boolean loses data.
    const isBooleanDomainValue = (v: unknown): boolean => {
        if (isNullValue(v, databaseConfig)) return true;
        return ["0", "1", "true", "false"].includes(stringifyUnknown(v).trim().toLowerCase());
    };
    const assertBooleanColumn = (column: string, value: unknown) => {
        if (booleanSet.has(column) && !isBooleanDomainValue(value)) {
            throw new Error(`Column "${column}" is declared in booleanColumns but row ${data.findIndex(row => row[column] === value) + 1} has a non-boolean value. Allowed: true/false, 0/1, or null.`);
        }
    };

    // A24c: "1,234" could be 1234 or 1.234. We assume decimal, and record the column to warn once per run.
    const ambiguousSeparatorColumns = new Set<string>();
    let ambiguitySeparatorColumn: string | null = null;
    const noteAmbiguousSeparator = () => {
        if (ambiguitySeparatorColumn !== null) ambiguousSeparatorColumns.add(ambiguitySeparatorColumn);
    };

    // `interim` and `meta` alias metaDataInterim[column] and metaData[column], sparing the per-value loop keyed lookups.
    const columnStates: ColumnState[] = [];
    const trackColumns = (rowColumns: string[]) => {
        for (const column of rowColumns) {
            if (allColumns.has(column)) continue;
            if (column === "__proto__") throw new Error('A field named "__proto__" can\'t be stored. Rename it before loading.');
            allColumns.add(column);
            const meta: ColumnDefinition = {
                type: null, length: 0, allowNull: false, unique: false, index: false,
                pseudounique: false, primary: false, autoIncrement: false, default: undefined, decimal: 0
            };
            const interim: metaDataInterim[string] = {
                uniqueSet: new Set(), uniqueSaturated: false, valueCount: 0, nullCount: 0, types: new Set(),
                length: 0, byteLength: 0, decimal: 0, trueMaxDecimal: 0, intLen: 0
            };
            metaData[column] = meta;
            metaDataInterim[column] = interim;
            columnStates.push({ column, meta, interim, forceString: forceStringSet.has(column), seen: new Set(), repeats: 0 });
        }
    };

    for (const row of sampleData) {
        trackColumns(Object.keys(row));
        for (const state of columnStates) {
            const { column, interim } = state;
            const value: unknown = row[column];

            if (isNullValue(value, databaseConfig)) {
                state.meta.allowNull = true;
                interim.nullCount++;
                continue;
            }

            // Only this count changes when a primitive value repeats, so skip the rest.
            if (state.seen?.has(value)) {
                interim.valueCount++;
                state.repeats++;
                continue;
            }

            assertBooleanColumn(column, value);

            if (state.forceString) {
                const strValue = stringifyUnknown(value);
                interim.valueCount++;
                if (!interim.uniqueSaturated) {
                    interim.uniqueSet.add(strValue);
                    if (interim.uniqueSet.size >= uniqueSetCap) interim.uniqueSaturated = true;
                }
                trackTextLength(interim, strValue);
                rememberValue(state, value);
                continue;
            }

            ambiguitySeparatorColumn = column;
            const type = predictType(value, databaseConfig.thousandsSeparator, databaseConfig.decimalSeparator, noteAmbiguousSeparator)
            if(!type) continue;
            interim.valueCount++;
            if (!interim.uniqueSaturated) {
                interim.uniqueSet.add(sqlize(value, type, dialectConfig, databaseConfig));
                if (interim.uniqueSet.size >= uniqueSetCap) interim.uniqueSaturated = true;
            }
            interim.types.add(type);
            trackLengths(interim, value, type, databaseConfig, decimalScaleCap);
            rememberValue(state, value);
        }
    }

    // A17: rows before a column first appears must count as nulls, or a sparse column looks NOT NULL and unique:
    // a false PRIMARY KEY candidate that this same batch then fails to insert.
    const totalSampledRows = sampleData.length;
    for (const column in metaDataInterim) {
        const interim = metaDataInterim[column];
        const seen = interim.valueCount + interim.nullCount;
        if (seen < totalSampledRows) interim.nullCount += totalSampledRows - seen;
    }

    for (const column in metaDataInterim) {
        const type = forceStringSet.has(column)
            ? "varchar"
            : booleanSet.has(column)
                ? "boolean"
                : collateTypes(metaDataInterim[column].types);
        metaDataInterim[column].collated_type = type;
        metaData[column].type = type;
        metaData[column].length = metaDataInterim[column].length || 0;
        metaData[column].decimal = metaDataInterim[column].decimal || 0;

        const uniqueSize = metaDataInterim[column].uniqueSet.size;
        const valueCount = metaDataInterim[column].valueCount;
        const saturated = metaDataInterim[column].uniqueSaturated;
        // When saturated, this is a lower bound on the true unique percentage.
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
        // Key limits are in bytes, so a 200-character multibyte (CJK/emoji) value can still exceed one.
        const keyByteLen = Math.max(metaData[column].length, metaDataInterim[column].byteLength);
        if(keyByteLen > (databaseConfig.maxKeyLength || DEFAULTS.maxKeyLength) && metaData[column].unique) {
            metaData[column].unique = undefined;
        }
        if(metaData[column].type === 'varchar' && metaData[column].length > (databaseConfig.maxVarcharLength || DEFAULTS.maxVarcharLength)) {
            metaData[column].type = 'text'
        }
    }

    // A column unique in the sample but duplicated in the rest would get a UNIQUE constraint (maybe a PK)
    // at CREATE TABLE and then fail on insert.
    if (remainingData.length > 0) {
        for (const column in metaData) {
            if (!metaData[column].unique) continue;
            const seen = new Set(metaDataInterim[column].uniqueSet);
            let valueCount = metaDataInterim[column].valueCount;
            let duplicate = false;
            for (const row of remainingData) {
                const value: unknown = row[column];
                if (isNullValue(value, databaseConfig)) continue;
                let normalized: unknown;
                if (forceStringSet.has(column)) {
                    normalized = stringifyUnknown(value);
                } else {
                    const t = predictType(value, databaseConfig.thousandsSeparator, databaseConfig.decimalSeparator);
                    normalized = t ? sqlize(value, t, dialectConfig, databaseConfig) : stringifyUnknown(value);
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
                // Still distinct enough to serve as an index or composite-key candidate.
                const ratio = valueCount > 0 ? seen.size / valueCount : 0;
                if (ratio >= (databaseConfig.pseudoUnique || DEFAULTS.pseudoUnique)) {
                    metaData[column].pseudounique = true;
                }
            }
        }
    }

    for (const row of remainingData) {
        // A column can appear only outside the sample; missing it would drop its data.
        trackColumns(Object.keys(row));
        for (const { column, meta, interim } of columnStates) {
            const value: unknown = row[column]
            if (isNullValue(value, databaseConfig)) {
                meta.allowNull = true;
                interim.nullCount++;
                continue;
            }
            assertBooleanColumn(column, value);
            interim.valueCount++;
            // A wider value outside the sample must widen the type, or it overflows or truncates on insert.
            const valueType = predictType(value, databaseConfig.thousandsSeparator, databaseConfig.decimalSeparator);
            if(!valueType) continue;
            interim.types.add(valueType);
            trackLengths(interim, value, valueType, databaseConfig, decimalScaleCap);
        }
    }

    const totalRows = data.length;
    for (const column in metaDataInterim) {
        // A17 again, for a column first seen outside the sample: the sampled rows had no value for it.
        if (metaDataInterim[column].valueCount + metaDataInterim[column].nullCount < totalRows) metaData[column].allowNull = true;
        if (remainingData.length > 0) {
            const recollated = forceStringSet.has(column)
                ? "varchar"
                : booleanSet.has(column)
                    ? "boolean"
                    : collateTypes(metaDataInterim[column].types);
            metaDataInterim[column].collated_type = recollated;
            metaData[column].type = recollated;
        }

        // Use trueMaxDecimal, not the capped decimal: as text the column must fit the digits the cap would have rounded off.
        if (!dialectConfig.decimals.includes(metaDataInterim[column].collated_type || 'varchar')) {
            metaDataInterim[column].length = metaDataInterim[column].length + (metaDataInterim[column].decimal > 0 ? 1 : 0) - metaDataInterim[column].decimal + metaDataInterim[column].trueMaxDecimal;
            metaDataInterim[column].decimal = 0;
        }
        metaData[column].length = metaDataInterim[column].length || 0;
        metaData[column].decimal = metaDataInterim[column].decimal || 0;

        // D-G: past the cap a number cannot keep full precision, so store exact text (opt-in) or round with a warning.
        if (metaData[column].type === "decimal" && metaDataInterim[column].trueMaxDecimal > decimalScaleCap) {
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

        // Rows outside the sample may be longer, so text promotion is checked again on the final length.
        const finalLen = metaData[column].length || 0;
        // TEXT/MEDIUMTEXT/LONGTEXT caps are in bytes: promoting on characters would let the DB silently truncate multibyte text.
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

    // D-C: defer an all-null column until a batch has data. Guessing `varchar` would lock it, since later ints or dates
    // collate back to varchar, and a bare `varchar` is invalid DDL on MySQL.
    const emptyOrNullKeys = Object.entries(metaDataInterim)
        .filter(([_, meta]) => meta.uniqueSet.size === 0 && meta.valueCount === 0 && meta.nullCount > 0)
        .map(([key]) => key);
    for (const key of emptyOrNullKeys) {
        Reflect.deleteProperty(metaData, key);
    }

    // A24c: only numeric columns, so a text column that merely contains "1,234" stays silent.
    if (ambiguousSeparatorColumns.size > 0
        && databaseConfig.thousandsSeparator === undefined
        && databaseConfig.decimalSeparator === undefined) {
        const numericAmbiguous = [...ambiguousSeparatorColumns]
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- col may have been removed from metaData.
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

export function hasFraction(value: unknown): boolean {
    return value instanceof Date ? value.getTime() % 1000 !== 0 : typeof value === "string" && /:\d{2}\.\d*[1-9]/.test(value);
}

/** For a load, which takes its key from the caller, the table or a column's name. Searching for one can take longer than the load,
 * so that waits until something asks for it. */
export async function inferForLoad(config: DatabaseConfig, data: DataRow[], primaryKey?: string[], table?: string, isParentKey = false): Promise<MetadataHeader> {
    const usesGuess = (primaryKey ?? config.primaryKey ?? []).length > 0 || config.preferCompositeKeys === true || config.autoIndexing === false;
    return getMetaData(config, data, primaryKey, table, isParentKey, !usesGuess);
}

export async function getMetaData(databaseOrConfig: Database | DatabaseConfig, data: DataRow[], primaryKey?: string[], table?: string, isParentKey = false, guessLater = false) : Promise<MetadataHeader> {
    try {
        let validatedConfig: DatabaseConfig;
        let dbInstance: Database | undefined;
        // Unused; assigned only so the else branch rejects an unsupported dialect.
        let _dialectConfig: DialectConfig;

        // Not instanceof: that would load every dialect, which `autosql/infer` is there to avoid.
        if ('getDialectConfig' in databaseOrConfig) {
            dbInstance = databaseOrConfig;
            validatedConfig = validateConfig(dbInstance.getConfig());
            _dialectConfig = dbInstance.getDialectConfig();
        } else {
            validatedConfig = validateConfig(databaseOrConfig);
            if(validatedConfig.sqlDialect == 'mysql') {
                _dialectConfig = MYSQL_CONFIG;
            } else if(validatedConfig.sqlDialect == 'pgsql') {
                _dialectConfig = PGSQL_CONFIG;
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- plain-JS callers can pass an unsupported dialect.
            } else if(validatedConfig.sqlDialect == 'sqlserver') {
                _dialectConfig = SQL_SERVER_CONFIG;
            } else {
                throw new Error(`Unsupported SQL dialect: ${String(validatedConfig.sqlDialect)}`);
            }
        }
        
        const sent = data;
        data = withReadableDates(data, validatedConfig);
        const headers = await getDataHeaders(data, validatedConfig)
        keepUnsettledDatesAsText(headers, validatedConfig);
        keepImpossibleDatesAsText(headers, sent);
        for (const [column, header] of Object.entries(headers)) {
            // Only MySQL needs a wider type for fractions; toISOString's ".000Z" isn't one.
            if (validatedConfig.sqlDialect === "mysql" && ["datetime", "datetimetz"].includes(header.type ?? "") && data.some(row => hasFraction(row[column]))) header.fractionDigits = 6;
            // No database can index or compare JSON as a key.
            if (header.type === "json") header.unique = undefined;
        }
        const effectivePrimaryKey = primaryKey || validatedConfig.primaryKey;
        let metaData : MetadataHeader
        if(validatedConfig.autoIndexing) {
            const predict = (skipKey: boolean) => predictIndexes(headers, validatedConfig.maxKeyLength, effectivePrimaryKey, data, validatedConfig.maxCompositeKeyColumns, validatedConfig.preferCompositeKeys, {
                extendHintWithUniqueId: validatedConfig.extendHintWithUniqueId,
                excludeKeyCandidates: validatedConfig.excludeKeyCandidates,
                minRowsForKeyInference: validatedConfig.minRowsForKeyInference,
                table,
                isParentKey,
                skipKey,
            });
            metaData = predict(guessLater);
            if (guessLater) metaData = withLaterGuess(metaData, () => guessedKey(predict(false)));
        } else {
            metaData = headers
        }

        // Must run after predictIndexes, which reads `unique` to pick the primary key: stripping it earlier would change
        // the key, or widen an explicit composite one.
        const explicitKey = (effectivePrimaryKey?.length ?? 0) > 0;
        if (validatedConfig.inferUnique === false || (validatedConfig.inferAdditionalUniques === false && explicitKey)) {
            for (const column in metaData) if (metaData[column].unique) metaData[column].unique = undefined;
        }

        return metaData;
        
    } catch (error) {
        throw new Error(`Error in getMetaData: ${errorMessage(error)}`);
    }
}

/** Keeps `unique` where the live column already has it, so compareMetaData does not report `noLongerUnique`.
 * For inferred metadata only, never a caller's assumeSchema. */
export function restrictInferredUniques(inferred: MetadataHeader, current: MetadataHeader | null | undefined, config: DatabaseConfig): MetadataHeader {
    if (config.inferAdditionalUniques !== false) return inferred;
    if (!current || Object.keys(current).length === 0) return inferred;
    let result: MetadataHeader | null = null;
    for (const [column, def] of Object.entries(inferred)) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- column may not exist in current.
        if (!def.unique || current[column]?.unique) continue;
        result ??= { ...inferred };
        result[column] = { ...def, unique: false };
    }
    return result ?? inferred;
}

/** Inference skips a column with no values. One the table already has is put back, so its nulls are written. */
export function keepBlankColumns(inferred: MetadataHeader, data: DataRow[], existing: MetadataHeader | null | undefined, config: DatabaseConfig): MetadataHeader {
    if (!existing || config.excludeBlankColumns) return inferred;
    const blank = Object.keys(existing).filter(column => !(column in inferred) && !existing[column].primary
        && !existing[column].autoIncrement && data.some(row => row[column] !== undefined));
    if (blank.length === 0) return inferred;
    return { ...inferred, ...Object.fromEntries(blank.map(column => [column, { ...existing[column], allowNull: true, unique: undefined }])) };
}

const INTEGER_DIGITS: Record<string, number> = { boolean: 1, tinyint: 3, smallint: 5, int: 10, bigint: 19 };

/** Enough for any number, date, time or boolean once it is text. */
const STORED_TEXT_WIDTH = 40;

/** `untouched`: columns of the table that this load doesn't supply. They stay in the table, but aren't written. */
export function compareMetaData(oldHeadersOriginal: MetadataHeader | null, newHeadersOriginal: MetadataHeader, dialectConfig?: DialectConfig, logger?: { warn?: (msg: string) => void }): { changes: AlterTableChanges; updatedMetaData: MetadataHeader; untouched: MetadataHeader } {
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
            updatedMetaData: newHeadersOriginal,
            untouched: {}
        }
    }
    const newHeaders : MetadataHeader = JSON.parse(JSON.stringify(newHeadersOriginal)) as MetadataHeader;
    const oldHeaders : MetadataHeader = JSON.parse(JSON.stringify(oldHeadersOriginal)) as MetadataHeader;
    const addColumns: MetadataHeader = {};
    const modifyColumns: MetadataHeader = {};
    const dropColumns: string[] = [];
    const nullableColumns: string[] = [];
    const noLongerUnique: string[] = [];
    const oldPrimaryKeys: string[] = [];
    const newPrimaryKeys: string[] = [];
    let primaryKeyChanges: string[] = [];

    // A repeat in one column of a composite unique proves nothing about the combination.
    const inCompositeUnique = (column: string): boolean => {
        const name = oldHeaders[column].uniqueName;
        return !!name && Object.keys(oldHeaders).some(other => other !== column && oldHeaders[other].uniqueName === name);
    };

    const untouched: MetadataHeader = {};
    for (const [column, definition] of Object.entries(oldHeaders)) {
        if (newHeaders.hasOwnProperty(column) || MANAGED_COLUMNS.includes(column)) continue;
        dropColumns.push(column);
        untouched[column] = definition;
        // Otherwise the load fails, because its rows have no value for a required column.
        const hasDefault = definition.default !== undefined || (definition.ddlDefault ?? null) !== null;
        if (!definition.allowNull && !definition.primary && !definition.autoIncrement && !hasDefault) {
            nullableColumns.push(column);
            untouched[column] = { ...definition, allowNull: true };
        }
    }

    for (const [columnName, newColumn] of Object.entries(newHeaders)) {
        if (!oldHeaders.hasOwnProperty(columnName)) {
            // Existing rows have no value here: a NOT NULL add fails on Postgres and silently back-fills 0/'' on MySQL,
            // unless the column is calculated or has a default (R11 / D-A).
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
                modifiedColumn.fractionDigits = GROUPINGS.dateGroup.includes(recommendedType) ? newColumn.fractionDigits : undefined;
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
                    // An integer column's length is only the longest value seen, or missing.
                    const oldPreDecimal = Math.max(oldLength - oldDecimal, INTEGER_DIGITS[oldType] ?? 0);
                    const newPreDecimal = newLength - newDecimal;

                    const maxPreDecimal = Math.max(oldPreDecimal, newPreDecimal);
                    const maxDecimal = Math.max(oldDecimal, newDecimal);

                    modifiedColumn.length = maxPreDecimal + maxDecimal;
                    modifiedColumn.decimal = maxDecimal;
                } else {
                    // A decimal's length counts digits only; as text it also needs its sign and dot.
                    const width = (length: number, decimal: number) => decimal > 0 ? length + 2 : length;
                    // Room for the values already stored: SQL Server would cut a date short without an error, and the others fail.
                    const stored = isText(recommendedType) && !isText(oldType) ? STORED_TEXT_WIDTH : 0;
                    modifiedColumn.length = Math.max(width(oldLength, oldDecimal), width(newLength, newDecimal), stored);
                    delete modifiedColumn.decimal;
                }                
            }

            // `NOT NULL` may relax to `NULL`, never the reverse.
            // Nor for a key, which can't be empty: asking for it fails the whole load, instead of only the rows without a value.
            if (oldColumn.primary && newColumn.primary && !oldColumn.allowNull) {
                modifiedColumn.allowNull = false;
            } else if (newColumn.allowNull && !oldColumn.allowNull) {
                modifiedColumn.allowNull = true;
                nullableColumns.push(columnName);
            }

            if (oldColumn.unique && newColumn.unique === false && !inCompositeUnique(columnName)) {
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
            } else {
                // Nullability alone isn't a type change: the ALTER then keeps the column's exact type.
                oldHeaders[columnName] = { ...oldColumn, allowNull: modifiedColumn.allowNull };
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

    // ADD PRIMARY KEY needs NOT NULL, and a column added this run is forced nullable (R11).
    // Leaving those out defers them to a later run instead of failing the whole ALTER.
    const structuralPrimaryKeyChanges = newPrimaryKeys.filter(
        pk => !oldPrimaryKeys.includes(pk) && oldHeaders.hasOwnProperty(pk) && !newHeaders[pk].allowNull
    );

    if (structuralPrimaryKeyChanges.length > 0) {
        primaryKeyChanges = [...new Set([...oldPrimaryKeys, ...newPrimaryKeys])];
    }

    const updatedMetaData: MetadataHeader = {
        ...oldHeaders,
        ...addColumns
    };

    for (const col in modifyColumns) {
        updatedMetaData[col] = modifyColumns[col];
    }

    for (const col of [...dropColumns, ...MANAGED_COLUMNS.filter(name => !(name in newHeaders))]) {
        Reflect.deleteProperty(updatedMetaData, col);
    }

    // `primaryKeyChanges` are not flagged primary here: if `updatePrimaryKey: false` blocks the ALTER, the next upsert
    // would target a constraint the table lacks. See `applyPendingPrimaryKeyFlags`.

    return {
        changes: {
            addColumns,
            modifyColumns,
            dropColumns,
            // Never guessed: a new column that only looks like a missing one would take over its data.
            renameColumns: [],
            nullableColumns,
            noLongerUnique,
            primaryKeyChanges,
            primaryKeyExistedBefore: oldPrimaryKeys.length > 0,
        },
        updatedMetaData,
        untouched
    };
}

/** For the load that makes the change: it must merge on the key the table is about to have. */
export function applyKeyChange(compared: { changes: AlterTableChanges; updatedMetaData: MetadataHeader }, config: DatabaseConfig): void {
    if (config.updatePrimaryKey && !config.safeMode) applyPendingPrimaryKeyFlags(compared.updatedMetaData, compared.changes.primaryKeyChanges);
}

/** Mutates its input. Call ONLY when the PK ALTER is really being applied; `compareMetaData` explains why. */
export function applyPendingPrimaryKeyFlags(metaData: MetadataHeader, primaryKeyChanges: string[]): MetadataHeader {
    for (const col of primaryKeyChanges) {
        if (metaData.hasOwnProperty(col)) {
            metaData[col] = { ...metaData[col], primary: true };
        }
    }
    return metaData;
}