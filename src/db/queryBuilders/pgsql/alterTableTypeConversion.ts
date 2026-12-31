import { isNumeric, isInteger, isFloating, isText, isBoolean, isDate } from "../../../config/groupings";
import { escapeIdentifier, assertSafeTypeToken } from "../../utils/escape";
import { PGSQL_CONFIG } from "../../config/pgsqlConfig";

const q = (name: string) => escapeIdentifier(name, "pgsql");

// Local types such as `double`, `datetime` and `tinyint` aren't Postgres types, so a `::cast` to one fails (A12).
const toServer = (t: string): string => PGSQL_CONFIG.translate.localToServer[t] ?? t;

export function getUsingClause(columnName: string, oldType: string, newType: string): string {
    if (oldType === newType) return q(columnName);
    assertSafeTypeToken(newType);

    if (isBoolean(oldType) && isNumeric(newType)) {
        return `CASE WHEN ${q(columnName)} IS NULL THEN NULL WHEN ${q(columnName)} THEN 1 ELSE 0 END`;
    }

    if (isNumeric(oldType) && isBoolean(newType)) {
        return `CASE WHEN ${q(columnName)} IS NULL THEN NULL WHEN ${q(columnName)} = 1 THEN TRUE ELSE FALSE END`;
    }

    if (isBoolean(oldType) && isText(newType)) {
        return `CASE WHEN ${q(columnName)} IS NULL THEN NULL WHEN ${q(columnName)} THEN 'true' ELSE 'false' END`;
    }

    if (isText(oldType) && isBoolean(newType)) {
        return `CASE 
                    WHEN ${q(columnName)} IS NULL THEN NULL 
                    WHEN LOWER(TRIM(${q(columnName)})) IN ('true', 't', 'yes', 'y', '1', 'on') THEN TRUE 
                    WHEN LOWER(TRIM(${q(columnName)})) IN ('false', 'f', 'no', 'n', '0', 'off') THEN FALSE 
                    ELSE NULL 
                END`;
    }

    if (isInteger(oldType) && isFloating(newType)) {
        return `${q(columnName)}::DECIMAL`;
    }

    if (isFloating(oldType) && isInteger(newType)) {
        return `ROUND(${q(columnName)})::${toServer(newType)}`;
    }

    // The NULLIF(col, '') form below only works on a text source; on a numeric one Postgres rejects the ''.
    if (isNumeric(oldType) && isNumeric(newType)) {
        return `${q(columnName)}::${toServer(newType)}`;
    }

    if (isText(oldType) && isNumeric(newType)) {
        return `NULLIF(${q(columnName)}, '')::${toServer(newType)}`;
    }

    if (oldType === "json" && isText(newType)) {
        return `${q(columnName)}::TEXT`;
    }

    if (isText(oldType) && newType === "json") {
        return `${q(columnName)}::JSONB`;
    }

    if (isText(oldType) && newType === "datetime") {
        return `TO_TIMESTAMP(NULLIF(${q(columnName)}, ''), 'YYYY-MM-DD HH24:MI:SS')`;
    }
    if (isText(oldType) && newType === "datetimetz") {
        return `TO_TIMESTAMP(NULLIF(${q(columnName)}, ''), 'YYYY-MM-DD HH24:MI:SS TZ')`;
    }
    if (isText(oldType) && newType === "date") {
        return `TO_DATE(NULLIF(${q(columnName)}, ''), 'YYYY-MM-DD')`;
    }
    if (isText(oldType) && newType === "time") {
        return `TO_TIME(NULLIF(${q(columnName)}, ''), 'HH24:MI:SS')`;
    }

    // Every other type has no '' for the NULLIF below to compare with. TO_CHAR would drop fractions of a second.
    if (isText(newType) && !isText(oldType)) {
        return newType === "json" ? `TO_JSONB(${q(columnName)})` : `${q(columnName)}::TEXT`;
    }

    if (isDate(oldType) && newType === "datetimetz") {
        // Without a zone these are UTC. A plain cast would read them in the session's zone.
        return `${q(columnName)}::timestamp AT TIME ZONE 'UTC'`;
    }

    return isText(oldType) ? `NULLIF(${q(columnName)}, '')::${toServer(newType)}` : `${q(columnName)}::${toServer(newType)}`;
}