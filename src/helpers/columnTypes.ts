import { errorMessage } from "../errors";
import { REGEX_PATTERNS } from "../config/regex";
import { GROUPINGS } from "../config/groupings";
import { normalizeNumber, setToArray } from "./utilities";
import type { ColumnDefinition } from "../config/types";

// A separate function because no-base-to-string rejects String() on an `unknown` narrowed in the same scope.
function stringifyUnknown(v: unknown): string {
    return String(v);
}

function textTypeForLength(length: number): string {
    if (length < 6553) return "varchar";
    if (length < 65535) return "text";
    if (length < 16777215) return "mediumtext";
    if (length < 4294967295) return "longtext";
    throw new Error("data_too_long: Data is too long for longtext field");
}

/** A filter to skip the slow regex chain: false means "run the chain", never "not text". */
function isPlainText(s: string): boolean {
    if (s.length === 0) return false;
    const c = s.charCodeAt(0) | 32;
    if (c < 97 || c > 122 || s.charCodeAt(0) < 65) return false;
    // These could still be a boolean or a date: true/false, "Mon Jan 01 2024 ..." and "Jan 01, 2024 ..." (space at index 3).
    if (s.charCodeAt(3) === 32) return false;
    return !((c === 116 && s.length === 4) || (c === 102 && s.length === 5));
}

// Pass both separators to settle a value like "1.000" (1 or 1000); omit both to use the heuristic in normalizeNumber.
export function predictType(data: unknown, thousandsSeparator?: string, decimalSeparator?: string, onAmbiguousSeparator?: () => void): string | null {
    try {
        if(data === undefined || data === null) {
            return null
        }
        let currentType: string | null = null;
        let strData : string | null = null;
        let json : boolean = false;

        // Native scalars are unambiguous, so skip the string path: it dominates per-value inference cost.
        if (typeof data === "boolean") {
            return "boolean";
        }
        if (typeof data === "number" && Number.isFinite(data)) {
            strData = String(data);
            // A huge integer can stringify as "1e+21", so exponential form is checked first.
            if (/[eE]/.test(strData)) {
                currentType = "exponent";
            } else if (Number.isInteger(data)) {
                currentType = "int";
            } else {
                currentType = "decimal";
            }
        } else {
        if (typeof data === "object") {
            strData = JSON.stringify(data);
            // Serialised objects and arrays are always valid JSON. A Date serialises to a quoted string, so it takes the full path.
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- JSON.stringify returns undefined when toJSON() does.
            if ((strData?.[0] === "{" || strData?.[0] === "[") && strData.length <= 4294967295) return "json";
        } else if (typeof data === "string") {
            strData = data
        } else {
            strData = stringifyUnknown(data);
        }
        if (isPlainText(strData)) return textTypeForLength(strData.length);
        // Only parse what could be JSON: a throw for every ordinary string is slow in V8.
        if (/^\s*[[{"]/.test(strData)) {
            try {
                JSON.parse(strData);
                json = true
            } catch {}
        }

        // A leading zero ("007", "07030", phone numbers) means an identifier; an int would drop the zeros.
        if (/^-?0[0-9]+$/.test(strData)) {
            return "varchar";
        }

        if (REGEX_PATTERNS.number.test(strData) || REGEX_PATTERNS.decimal.test(strData)) {
            strData = normalizeNumber(strData, thousandsSeparator, decimalSeparator, onAmbiguousSeparator);

            if (!strData) {
                return "varchar";
            }
        }

        if (REGEX_PATTERNS.boolean.test(strData)) {
            currentType = "boolean";
        } else if (REGEX_PATTERNS.number.test(strData)) {
            currentType = "int";
        } else if (REGEX_PATTERNS.decimal.test(strData)) {
            currentType = "decimal";
        } else if (REGEX_PATTERNS.exponential.test(strData)) {
            currentType = "exponent";
        } else if (REGEX_PATTERNS.datetimetz.test(strData)) {
            currentType = "datetimetz";
        } else if (REGEX_PATTERNS.datetime.test(strData)) {
            currentType = "datetime";
        } else if (REGEX_PATTERNS.date.test(strData)) {
            currentType = "date";
        } else if (REGEX_PATTERNS.time.test(strData)) {
            currentType = "time";
        } else if (json) {
            currentType = "json";
        } else {
            currentType = "varchar";
        }
        }

        if (currentType === "int") {
            const numValue = Number(strData);

            if(strData.split('.').length > 1) {
                currentType = "decimal"
            } else if (!isNaN(numValue) && Number.isSafeInteger(numValue)) {
                if (numValue <= 127 && numValue >= -128) {
                    currentType = "tinyint";
                } else if (numValue <= 32767 && numValue >= -32768) {
                    currentType = "smallint";
                } else if (numValue <= 2147483647 && numValue >= -2147483648) {
                    currentType = "int";
                } else if (numValue <= Number.MAX_SAFE_INTEGER && numValue >= -Number.MAX_SAFE_INTEGER) {
                    currentType = "bigint";
                }
            } else {
                try {
                    const bigIntValue = BigInt(strData);
                    if (bigIntValue <= 9223372036854775807n && bigIntValue >= -9223372036854775808n) {
                        currentType = "bigint";
                    } else {
                        currentType = "varchar";
                    }
                } catch {
                    currentType = "varchar";
                }
            }
        }

        if (currentType === "json") {
            if (strData.length > 4294967295) {
                throw new Error("data_too_long: Data is too long for JSON field");
            }
            return "json";
        }
        if (currentType === "varchar") {
            return textTypeForLength(strData.length);
        }

        if (["datetime", "date", "time"].includes(currentType) && strData === "Invalid Date") {
            return null;
        }

        return currentType;
    } catch (error) {
        throw new Error(`Error in predictType: ${errorMessage(error)}`);
    }
}

export function collateTypes(typeSetOrArray: Set<string | null> | (string | null)[]): string {
    try {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- plain-JS callers can pass null/undefined.
        if (!typeSetOrArray || (typeSetOrArray instanceof Set ? typeSetOrArray.size === 0 : typeSetOrArray.length === 0)) {
            return 'varchar'
        }
        let types: string[]
        if (typeSetOrArray instanceof Set) {
            types = setToArray(typeSetOrArray).filter((t): t is string => t !== null);
        } else {
            types = typeSetOrArray.filter((t): t is string => t !== null);
        }

        if (types.length === 0) {
            return "varchar";
        }

        const uniqueTypes = [...new Set(types)];
        if (uniqueTypes.length === 1) {
            return uniqueTypes[0];
        }

        let overallType: string | null = null;

        for (const currentType of uniqueTypes) {
            if (!overallType) {
                overallType = currentType;
                continue;
            }

            if (currentType === overallType) {
                continue;
            }

            let currentTypeGroup: string | null = null;
            let overallTypeGroup: string | null = null;

            if (currentType) {
                if (GROUPINGS.intGroup.includes(currentType)) currentTypeGroup = "int";
                else if (GROUPINGS.specialIntGroup.includes(currentType)) currentTypeGroup = "specialInt";
                else if (GROUPINGS.textGroup.includes(currentType)) currentTypeGroup = "text";
                else if (GROUPINGS.specialTextGroup.includes(currentType)) currentTypeGroup = "specialText";
                else if (GROUPINGS.dateGroup.includes(currentType)) currentTypeGroup = "date";
            }

            if (overallType) {
                if (GROUPINGS.intGroup.includes(overallType)) overallTypeGroup = "int";
                else if (GROUPINGS.specialIntGroup.includes(overallType)) overallTypeGroup = "specialInt";
                else if (GROUPINGS.textGroup.includes(overallType)) overallTypeGroup = "text";
                else if (GROUPINGS.specialTextGroup.includes(overallType)) overallTypeGroup = "specialText";
                else if (GROUPINGS.dateGroup.includes(overallType)) overallTypeGroup = "date";
            }

            let collatedType: string | null = null;

            if ((currentType === "boolean" && overallType === "binary") || (currentType === "binary" && overallType === "boolean")) {
                overallType = "binary";
                continue;
            }

            if ((currentType === "decimal" && overallType === "exponent") || (overallType === "decimal" && currentType === "exponent")) {
                overallType = "exponent";
                continue;
            }

            if ((currentType === "datetimetz" && overallType === "datetime") || (overallType === "datetimetz" && currentType === "datetime")) {
                overallType = "datetimetz";
                continue;
            }

            // Text next to an object needs room for any object, and a varchar is only as long as the text seen.
            if (currentType === "json" || overallType === "json") {
                const other: string = currentType === "json" ? overallType : currentType;
                overallType = GROUPINGS.textGroup.includes(other) && other !== "varchar" ? other : "text";
                continue;
            }

            // A time has no day, so as a datetime the database would make one up.
            if (currentTypeGroup === "date" && overallTypeGroup === "date" && (currentType === "time" || overallType === "time")) {
                overallType = "varchar";
                continue;
            }

            if (currentTypeGroup !== overallTypeGroup) {
                if ((currentType === "exponent" && overallTypeGroup === "int") || (overallType === "exponent" && currentTypeGroup === "int")) {
                    collatedType = "exponent";
                } else if ((currentType === "double" && overallTypeGroup === "int") || (overallType === "double" && currentTypeGroup === "int")) {
                    collatedType = "double";
                } else if ((currentType === "decimal" && overallTypeGroup === "int") || (overallType === "decimal" && currentTypeGroup === "int")) {
                    collatedType = "decimal";
                } else if (overallTypeGroup === "text" || currentTypeGroup === "text") {
                    for (let i = GROUPINGS.textGroup.length - 1; i >= 0; i--) {
                        if (GROUPINGS.textGroup[i] === currentType || GROUPINGS.textGroup[i] === overallType) {
                            collatedType = GROUPINGS.textGroup[i];
                            break;
                        }
                    }
                }

                overallType = collatedType || "varchar";
                continue;
            }

            if (overallTypeGroup === currentTypeGroup) {
                if (overallTypeGroup === "specialInt") {
                    // decimal + double must give double: "double" only comes from an existing DOUBLE column,
                    // and narrowing it to decimal would be a lossy or failing ALTER.
                    for (let i = GROUPINGS.specialIntGroup.length - 1; i >= 0; i--) {
                        if (GROUPINGS.specialIntGroup[i] === currentType || GROUPINGS.specialIntGroup[i] === overallType) {
                            overallType = GROUPINGS.specialIntGroup[i];
                            break;
                        }
                    }
                } else if (overallTypeGroup === "int") {
                    for (let i = GROUPINGS.intGroup.length - 1; i >= 0; i--) {
                        if (GROUPINGS.intGroup[i] === currentType || GROUPINGS.intGroup[i] === overallType) {
                            overallType = GROUPINGS.intGroup[i];
                            break;
                        }
                    }
                } else if (overallTypeGroup === "text") {
                    for (let i = GROUPINGS.textGroup.length - 1; i >= 0; i--) {
                        if (GROUPINGS.textGroup[i] === currentType || GROUPINGS.textGroup[i] === overallType) {
                            overallType = GROUPINGS.textGroup[i];
                            break;
                        }
                    }
                } else if (overallTypeGroup === "date") {
                    // Any tz-aware member keeps the mix tz-aware, so the offset is not lost.
                    overallType = (currentType === "datetimetz" || overallType === "datetimetz") ? "datetimetz" : "datetime";
                }
            }
        }

        return overallType || "varchar";
    } catch (error) {
        throw error
    }
}

export function updateColumnType(column: ColumnDefinition, dataPoint: string) {
    const detectedType = predictType(dataPoint);
    if (!detectedType) {
        column.allowNull = true;
        return;
    }

    if (detectedType !== column.type) {
        column.type = collateTypes([detectedType, column.type]);
    }
}