import { DEFAULTS } from "../config/defaults";
import type { MetadataHeader, ColumnDefinition, DatabaseConfig, DataRow } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import { generateCombinations, isCombinationUnique } from "../helpers/utilities";

/** Column definition for an auto-generated surrogate primary key (BIGINT AUTO_INCREMENT / BIGSERIAL). */
function surrogateColumnDefinition(): ColumnDefinition {
    return {
        type: "bigint",
        length: 0,
        allowNull: false,
        // A PRIMARY KEY is implicitly unique; `unique` false avoids a redundant UNIQUE constraint.
        unique: false,
        index: false,
        pseudounique: false,
        primary: true,
        autoIncrement: true,
        decimal: 0,
        default: undefined,
    };
}

/**
 * Apply the opt-in surrogate primary key: an auto-increment column added when a dataset has no
 * natural key. Deliberately STICKY to the existing table — compareMetaData must see no key change
 * on a re-ingest, or it drops the surrogate and thrashes the PK.
 *
 *  - Existing table WITH a surrogate: keep it as sole PK, ignoring whatever this batch inferred.
 *  - Existing table WITHOUT one: never introduce it.
 *  - New table: inject one only when predictIndexes found no natural PK.
 */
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
        // Respect the existing schema's key strategy; only stay sticky to an existing surrogate.
        if (!existingSurrogate) return metaData;

        const result: MetadataHeader = JSON.parse(JSON.stringify(metaData)) as MetadataHeader;
        for (const col in result) {
            if (result[col].primary) result[col].primary = false;
        }
        result[existingSurrogate] = surrogateColumnDefinition();
        return result;
    }

    // New table: a surrogate is only a *fallback* — a natural key always wins.
    const hasPrimary = Object.values(metaData).some(col => col.primary === true);
    if (hasPrimary) return metaData;

    const name = config.surrogateKeyColumn || DEFAULTS.surrogateKeyColumn;
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- name comes from config, not metaData's own keys; it genuinely may not be a column yet (noUncheckedIndexedAccess isn't set).
    if (metaData[name]) {
        throw new Error(
            `surrogateKey: cannot add surrogate column "${name}" because a column with that name ` +
            `already exists in the data. Set \`surrogateKeyColumn\` to a non-colliding name.`
        );
    }
    // Prepend so the id column reads first in the created table.
    return { [name]: surrogateColumnDefinition(), ...metaData };
}

interface EncodedColumn { ids: Uint32Array; distinct: number }

/** Map each row's cell to a small integer such that two cells share one exactly when their JSON is equal (A24). */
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

/**
 * `isCombinationUnique` for many column sets over one dataset. Columns are encoded once, so a set is
 * rejected by counting alone when it has fewer possible tuples than rows, and otherwise needs one
 * integer lookup per row instead of a JSON tuple.
 */
function createUniquenessChecker(data: DataRow[]): (columns: string[]) => boolean {
    const encoded = new Map<string, EncodedColumn | null>();
    const results = new Map<string, boolean>();
    const encode = (column: string): EncodedColumn | null => {
        let entry = encoded.get(column);
        if (entry === undefined) {
            // Unserialisable cell (e.g. a BigInt): defer to the reference check, which throws only if it reaches it.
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

/** Inference-only knobs for `predictIndexes` (none of them touch an explicit `primaryKey` hint). */
export interface KeyInferenceOptions {
    /** See `DatabaseConfig.extendHintWithUniqueId`. */
    extendHintWithUniqueId?: boolean;
    /** See `DatabaseConfig.excludeKeyCandidates`. */
    excludeKeyCandidates?: string[];
    /** See `DatabaseConfig.minRowsForKeyInference`. */
    minRowsForKeyInference?: number;
}

/** A column named exactly "id" or ending in "_id". Anchored so words ending in "id" (paid, void, grid) don't match. */
const ID_LIKE_NAME = /(^id$|_id$)/i;

export function predictIndexes(meta_data: MetadataHeader, maxKeyLengthInput?: number, primaryKey?: string[], data?: DataRow[], maxCompositeKeyColumns?: number, preferCompositeKeys?: boolean, inferenceOptions?: KeyInferenceOptions): MetadataHeader {
    // P4: bound the composite-key search. Without a cap it tries every subset of pseudo-unique
    // columns (O(2^N)), each scanned over all rows — a real hang on a wide, key-less table.
    const maxComposite = Math.max(1, maxCompositeKeyColumns ?? 4);
    try {
        const headers: MetadataHeader = JSON.parse(JSON.stringify(meta_data)) as MetadataHeader;
        const maxKeyLength = maxKeyLengthInput || DEFAULTS.maxKeyLength;
        let primaryKeyFound = false;
        const excludedFromKey = new Set(inferenceOptions?.excludeKeyCandidates ?? []);
        // Too few rows to say anything about uniqueness: leave the key to the hint (or to nothing).
        const minRows = inferenceOptions?.minRowsForKeyInference ?? 0;
        const inferenceSuppressed = minRows > 0 && (data?.length ?? 0) < minRows;

        const requiredPrimaryKeys: string[] = [];
        const potentialPrimaryKeys: string[] = [];
        const potentialCompositeKeys: string[] = [];
        const nullablePseudoUniqueColumns: string[] = [];

        // Key limits are in bytes, so a multibyte (CJK/emoji) value can exceed the limit even when its
        // char length looks fine. When sample data is available, capture each column's max byte length
        // in one pass so the index/key checks below gate on it (falls back to char length otherwise).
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

            // An explicitly requested primary key must be honored even if long/text/decimal — else it
            // is silently dropped and a different key (or none) chosen. Auto-index exclusions below
            // apply only to non-explicit columns.
            const isExplicitPrimaryKey = !!(primaryKey && primaryKey.includes(columnName));

            if (!isExplicitPrimaryKey && isText) continue;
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
                // Never a key candidate (still indexed above): e.g. random-IV ciphertext is perfectly unique.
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
            // Pick the one best-guess unique column by the old heuristic (exactly "id"/"_id", else
            // numeric, else shortest name). This alone has no notion of `requiredPrimaryKeys` — a
            // caller's partial key hint — so it must never be allowed to run BEFORE the composite
            // search when a hint exists: it would happily pick some unrelated column that merely
            // looks unique in this batch (a metric, a row-level id) instead of the real composite the
            // search below would find alongside the hint.
            const singleKeyFallback = (): string[] | null => {
                if (potentialPrimaryKeys.length === 0) return null;
                let idLikeKey: string | null = null;
                let numericKey: string | null = null;
                let shortestKey: string = potentialPrimaryKeys[0];

                for (const key of potentialPrimaryKeys) {
                  const type = headers[key].type ?? "";

                  // Prefer a key exactly "id" or ending in "_id". Anchored so words ending in "id"
                  // (paid, void, valid, grid, rapid) aren't mistaken for identifier columns.
                  if (!idLikeKey && ID_LIKE_NAME.test(key)) {
                    idLikeKey = key;
                  }

                  if (!numericKey && GROUPINGS.intGroup.includes(type)) {
                    numericKey = key;
                  }

                  if (key.length < shortestKey.length) {
                    shortestKey = key;
                  }
                }

                return idLikeKey
                  ? [idLikeKey]
                  : numericKey
                  ? [numericKey]
                  : shortestKey
                  ? [shortestKey]
                  : null;
            };

            const hasRequiredHint = requiredPrimaryKeys.length > 0;
            // A hint always goes composite-first (never diluted by the fallback); an unhinted caller
            // only does, opt-in, via `preferCompositeKeys` (today's exact default order otherwise).
            const trySingleKeyFirst = !hasRequiredHint && preferCompositeKeys !== true;

            let selectedPrimaryKey: string[] | null = trySingleKeyFirst ? singleKeyFallback() : null;

            // Opt-in: a hint that isn't unique alone (a constant tenant column) plus a lone unique
            // id-named column. Name-gated on purpose: a unique metric must never join a hint (3.1.0).
            if (!selectedPrimaryKey && hasRequiredHint && inferenceOptions?.extendHintWithUniqueId === true) {
                const idKey = potentialPrimaryKeys.find(key => ID_LIKE_NAME.test(key));
                if (idKey) selectedPrimaryKey = [...requiredPrimaryKeys, idKey];
            }

            // If no unique column exists, try pseudo-unique combinations using data
            let foundUniqueCombination = false;
            const dateColumns = Object.keys(headers).filter(
                col => GROUPINGS.dateGroup.includes(headers[col].type ?? "") && headers[col].allowNull !== true && !excludedFromKey.has(col)
            );

            const isUnique = createUniquenessChecker(data ?? []);
            if (!selectedPrimaryKey && data && data.length > 0) {
                // Find the smallest set of pseudo-unique columns that together are unique
                const cap1 = Math.min(potentialCompositeKeys.length, maxComposite);
                for (let i = 1; i <= cap1; i++) {
                    const combinations = generateCombinations(potentialCompositeKeys, i);
        
                    for (const combo of combinations) {
                        const fullCombo = Array.from(new Set([...requiredPrimaryKeys, ...combo]));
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
                        if (isUnique(fullCombo)) {
                            selectedPrimaryKey = fullCombo;
                            foundUniqueCombination = true;
                            break;
                        }
                    }
                    if (foundUniqueCombination) break;
                }
            }

            // Composite-first (via preferCompositeKeys, no hint involved) found nothing — fall back to
            // the single-key heuristic now, so a table doesn't end up with NO key where today's default
            // order would have found one. A hinted call never reaches here with nothing selected: its
            // hint columns were already marked primary unconditionally above, so "nothing more found"
            // correctly means "just the hint," not "pick an unrelated column."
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