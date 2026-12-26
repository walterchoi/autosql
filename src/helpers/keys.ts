import { DEFAULTS } from "../config/defaults";
import type { MetadataHeader, ColumnDefinition, DatabaseConfig, DataRow } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import { isIdName, isLineNumber, isMeasure, isStrongKey } from "./keyNames";
import { generateCombinations, isCombinationUnique } from "../helpers/utilities";

function surrogateColumnDefinition(): ColumnDefinition {
    return {
        type: "bigint",
        length: 0,
        allowNull: false,
        // A PRIMARY KEY is already unique; true would add a redundant UNIQUE constraint.
        unique: false,
        index: false,
        pseudounique: false,
        primary: true,
        autoIncrement: true,
        decimal: 0,
        default: undefined,
    };
}

/** Keeps an existing table's surrogate and never adds one to a table without it: any key change seen by
 * compareMetaData on a re-ingest would drop the surrogate and rebuild the PK. */
export function applySurrogateKey(
    metaData: MetadataHeader,
    existingMetaData: MetadataHeader | null | undefined,
    config: DatabaseConfig
): MetadataHeader {
    if (!config.surrogateKey) return metaData;

    if (existingMetaData) {
        const existingSurrogate = Object.entries(existingMetaData).find(
            ([, col]) => col.autoIncrement === true && col.primary === true
        )?.[0];
        if (!existingSurrogate) return metaData;

        const result: MetadataHeader = JSON.parse(JSON.stringify(metaData)) as MetadataHeader;
        for (const col in result) {
            if (result[col].primary) result[col].primary = false;
        }
        result[existingSurrogate] = surrogateColumnDefinition();
        return result;
    }

    // A surrogate is only a fallback: a natural key always wins.
    const hasPrimary = Object.values(metaData).some(col => col.primary === true);
    if (hasPrimary) return metaData;

    const name = config.surrogateKeyColumn || DEFAULTS.surrogateKeyColumn;
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- name comes from config and may not be a column.
    if (metaData[name]) {
        throw new Error(
            `surrogateKey: cannot add surrogate column "${name}" because a column with that name ` +
            `already exists in the data. Set \`surrogateKeyColumn\` to a non-colliding name.`
        );
    }
    // Prepended so the id column comes first in the created table.
    return { [name]: surrogateColumnDefinition(), ...metaData };
}

interface EncodedColumn { ids: Uint32Array; distinct: number }

/** Two cells share an id exactly when their JSON is equal (A24). */
function encodeColumn(data: DataRow[], column: string): EncodedColumn {
    const ids = new Uint32Array(data.length);
    const primitives = new Map<unknown, number>();
    const objects = new Map<string, number>();
    let distinct = 0;
    for (let i = 0; i < data.length; i++) {
        let cell: unknown = data[i][column] ?? null;
        let map: Map<unknown, number> = primitives;
        if (typeof cell === "number") {
            if (!Number.isFinite(cell)) cell = null;
        } else if (cell !== null && typeof cell !== "string" && typeof cell !== "boolean") {
            const json = JSON.stringify([cell]);
            cell = (JSON.parse(json) as unknown[])[0];
            if (typeof cell === "object" && cell !== null) { cell = json; map = objects; }
        }
        let id = map.get(cell);
        if (id === undefined) map.set(cell, id = distinct++);
        ids[i] = id;
    }
    return { ids, distinct };
}

/** Matches `isCombinationUnique`, but encodes each column once so checking many column sets avoids a JSON tuple per row. */
export function createUniquenessChecker(data: DataRow[]): (columns: string[]) => boolean {
    const encoded = new Map<string, EncodedColumn | null>();
    const results = new Map<string, boolean>();
    const encode = (column: string): EncodedColumn | null => {
        let entry = encoded.get(column);
        if (entry === undefined) {
            // Unserialisable cell (e.g. a BigInt): defer to isCombinationUnique, which throws only if it reaches it.
            try { entry = encodeColumn(data, column); } catch { entry = null; }
            encoded.set(column, entry);
        }
        return entry;
    };
    const check = (columns: string[]): boolean => {
        const cols: EncodedColumn[] = [];
        let tuples = 1;
        for (const column of columns) {
            const entry = encode(column);
            if (entry === null) return isCombinationUnique(data, columns);
            cols.push(entry);
            tuples *= entry.distinct;
        }
        if (tuples < data.length) return false;
        if (tuples > Number.MAX_SAFE_INTEGER) return isCombinationUnique(data, columns);
        const seen = new Set<number>();
        for (let i = 0; i < data.length; i++) {
            let key = 0;
            for (const { ids, distinct } of cols) key = key * distinct + ids[i];
            if (seen.has(key)) return false;
            seen.add(key);
        }
        return true;
    };
    return (columns) => {
        const id = JSON.stringify(columns);
        let result = results.get(id);
        if (result === undefined) results.set(id, result = check(columns));
        return result;
    };
}

export interface KeyInferenceOptions {
    extendHintWithUniqueId?: boolean;
    excludeKeyCandidates?: string[];
    minRowsForKeyInference?: number;
    /** Tells an id of the table's own rows from an id that points elsewhere. */
    table?: string;
    /** The hint is a nested row's link to its parent, which can have more rows later. */
    isParentKey?: boolean;
}

export function predictIndexes(meta_data: MetadataHeader, maxKeyLengthInput?: number, primaryKey?: string[], data?: DataRow[], maxCompositeKeyColumns?: number, preferCompositeKeys?: boolean, inferenceOptions?: KeyInferenceOptions): MetadataHeader {
    // P4: uncapped, the search tries every column subset (O(2^N)) over all rows and hangs on a wide, key-less table.
    const maxComposite = Math.max(1, maxCompositeKeyColumns ?? 4);
    try {
        const headers: MetadataHeader = JSON.parse(JSON.stringify(meta_data)) as MetadataHeader;
        const maxKeyLength = maxKeyLengthInput || DEFAULTS.maxKeyLength;
        let primaryKeyFound = false;
        const excludedFromKey = new Set(inferenceOptions?.excludeKeyCandidates ?? []);
        // Too few rows prove nothing about uniqueness, so leave the key to the hint.
        const minRows = inferenceOptions?.minRowsForKeyInference ?? 0;
        const inferenceSuppressed = minRows > 0 && (data?.length ?? 0) < minRows;

        const requiredPrimaryKeys: string[] = [];
        const potentialPrimaryKeys: string[] = [];
        const potentialCompositeKeys: string[] = [];
        const nullablePseudoUniqueColumns: string[] = [];

        // Key limits are in bytes, so a multibyte (CJK/emoji) value can exceed one even when its character length fits.
        const maxByteLenByColumn: Record<string, number> = {};
        if (data && data.length) {
            for (const row of data) {
                for (const col in row) {
                    const v = row[col] as string | number | null | undefined;
                    if (v === null || v === undefined) continue;
                    const text = typeof v === "string" ? v : String(v);
                    const max = maxByteLenByColumn[col] ?? 0;
                    if (text.length * 3 <= max) continue; // UTF-8 needs at most 3 bytes per UTF-16 unit
                    const b = Buffer.byteLength(text, "utf8");
                    if (b > max) maxByteLenByColumn[col] = b;
                }
            }
        }

        for (const [columnName, column] of Object.entries(headers)) {
            const columnType = column.type ?? "varchar";
            const columnLength = Math.max(column.length ?? 0, maxByteLenByColumn[columnName] ?? 0) || 255
            const isDecimal = (column.decimal !== 0 && column.decimal !== undefined) || column.type == 'decimal' || GROUPINGS.specialIntGroup.includes(columnType);
            const isText = GROUPINGS.textGroup.includes(columnType) && columnType !== "varchar";
            const isDate = GROUPINGS.dateGroup.includes(columnType);

            // Honour an explicit key even if long, text or decimal; skipping it would silently pick a different key or none.
            const isExplicitPrimaryKey = !!(primaryKey && primaryKey.includes(columnName));

            if (!isExplicitPrimaryKey && (isText || columnType === "json")) continue;
            if (!isExplicitPrimaryKey && columnLength >= maxKeyLength) continue;
            if (!isExplicitPrimaryKey && isDecimal) continue;

            if (isDate || column.unique || column.pseudounique) {
                column.index = true;
            }

            if (primaryKey && primaryKey.includes(columnName)) {
                column.primary = true;
                headers[columnName].primary = true;
                if (column.unique && !column.allowNull) {
                    potentialPrimaryKeys.push(columnName);
                    primaryKeyFound = true;
                } else {
                    requiredPrimaryKeys.push(columnName);
                }
            } else if (excludedFromKey.has(columnName)) {
                // Still indexed above, but never a key candidate: random-IV ciphertext, for example, is perfectly unique.
                continue;
            } else if (column.unique && !column.allowNull) {
                potentialPrimaryKeys.push(columnName);
            } else if ((column.pseudounique || column.categorical) && !column.allowNull) {
                potentialCompositeKeys.push(columnName)
            } else if (column.pseudounique) {
                nullablePseudoUniqueColumns.push(columnName)
            }
        }
        
        if (!primaryKeyFound && !inferenceSuppressed) {
            // Ignores `requiredPrimaryKeys`, so never use it when there is a hint: it would pick an unrelated column that
            // merely looks unique in this batch (a metric, a row-level id).
            const singleKeyFallback = (): string[] | null => {
                if (potentialPrimaryKeys.length === 0) return null;
                const candidates = potentialPrimaryKeys.filter(key => !isMeasure(key, headers[key]) && !isLineNumber(key));
                const key = candidates.find(name => isStrongKey(name, inferenceOptions?.table))
                    ?? candidates.find(isIdName)
                    ?? candidates.reduce<string | undefined>((best, name) => best === undefined || name.length < best.length ? name : best, undefined);
                return key === undefined ? null : [key];
            };

            const hasRequiredHint = requiredPrimaryKeys.length > 0;
            const trySingleKeyFirst = !hasRequiredHint && preferCompositeKeys !== true;

            let selectedPrimaryKey: string[] | null = trySingleKeyFirst ? singleKeyFallback() : null;

            // Name-gated on purpose: a metric that happens to be unique must never join a hint.
            if (!selectedPrimaryKey && hasRequiredHint && inferenceOptions?.extendHintWithUniqueId === true) {
                const idKey = potentialPrimaryKeys.find(isIdName);
                if (idKey) selectedPrimaryKey = [...requiredPrimaryKeys, idKey];
            }

            let foundUniqueCombination = false;
            const dateColumns = Object.keys(headers).filter(
                col => GROUPINGS.dateGroup.includes(headers[col].type ?? "") && headers[col].allowNull !== true && !excludedFromKey.has(col)
            );

            const isUnique = createUniquenessChecker(data ?? []);
            // A caller's key that already works needs nothing added: an extra column would turn corrections into new rows.
            if (!selectedPrimaryKey && hasRequiredHint && !inferenceOptions?.isParentKey && data && data.length > 0 && isUnique(requiredPrimaryKeys)) {
                selectedPrimaryKey = [...requiredPrimaryKeys];
            }
            if (!selectedPrimaryKey && data && data.length > 0) {
                const cap1 = Math.min(potentialCompositeKeys.length, maxComposite);
                for (let i = 1; i <= cap1; i++) {
                    const combinations = generateCombinations(potentialCompositeKeys, i);
        
                    for (const combo of combinations) {
                        const fullCombo = Array.from(new Set([...requiredPrimaryKeys, ...combo]));
                        if (fullCombo.length === 1 && !hasRequiredHint && isMeasure(fullCombo[0], headers[fullCombo[0]])) continue;
                        if (isUnique(fullCombo)) {
                            selectedPrimaryKey = fullCombo;
                            foundUniqueCombination = true;
                            break;
                        }
                    }
                    if (foundUniqueCombination) break;
                }
            }

            if (!selectedPrimaryKey && !foundUniqueCombination && data && data.length > 0) {
                const extendedColumns = [...potentialCompositeKeys, ...dateColumns];

                const cap2 = Math.min(extendedColumns.length, maxComposite);
                for (let i = 1; i <= cap2; i++) {
                    const combinations = generateCombinations(extendedColumns, i);
    
                    for (const combo of combinations) {
                        const fullCombo = Array.from(new Set([...requiredPrimaryKeys, ...combo]));
                        if (fullCombo.length === 1 && !hasRequiredHint && isMeasure(fullCombo[0], headers[fullCombo[0]])) continue;
                        if (isUnique(fullCombo)) {
                            selectedPrimaryKey = fullCombo;
                            foundUniqueCombination = true;
                            break;
                        }
                    }
                    if (foundUniqueCombination) break;
                }
            }

            // Without this, `preferCompositeKeys` could leave a table with no key where the default order finds one.
            if (!selectedPrimaryKey && !trySingleKeyFirst && !hasRequiredHint) {
                selectedPrimaryKey = singleKeyFallback();
            }

            if (selectedPrimaryKey) {
                for (const key of selectedPrimaryKey) {
                    headers[key].primary = true;
                }
            }
        }
        return headers;
    } catch (error) {
        throw new Error(`Error in predictIndexes: ${(error as Error).message}`);
    }
}