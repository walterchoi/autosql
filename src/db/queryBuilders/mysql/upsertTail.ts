import type { MetadataHeader } from "../../../config/types";
import { escapeIdentifier } from "../../utils/escape";
import { primaryKeysOf, updatableColumns } from "../shared/insertBuilderShared";

const q = (name: string) => escapeIdentifier(name, "mysql");

// Fails in every SQL mode, and MySQL only evaluates it when the keys differ.
const REFUSE = "(SELECT 1 UNION ALL SELECT 2)";

/** ON DUPLICATE KEY also fires on other unique indexes, so without this check it would overwrite an unrelated row. */
export function upsertTail(table: string, columns: string[], header: MetadataHeader): string {
    const keys = primaryKeysOf(header);
    const own = (column: string) => `${q(table)}.${q(column)}`;
    const sameKey = keys.map(key => `${own(key)} <=> VALUES(${q(key)})`).join(" AND ");
    const updates = updatableColumns(columns, header, keys).map(col => `${q(col)} = VALUES(${q(col)})`);
    return ` ON DUPLICATE KEY UPDATE ${[`${q(keys[0])} = IF(${sameKey}, ${own(keys[0])}, ${REFUSE})`, ...updates].join(", ")}`;
}

/** Null unless the check above refused the row: MySQL's own message, "Subquery returns more than 1 row", explains nothing. */
export function explainRefusedUpsert(error: unknown, query: string): Error | null {
    if ((error as { code?: string }).code !== "ER_SUBQUERY_NO_1_ROW" || !query.includes(REFUSE)) return null;
    const message = "Duplicate entry: a row with a new primary key shares a value with a stored row under another UNIQUE index. MySQL would have overwritten the stored row, so nothing was written.";
    return Object.assign(new Error(message), { code: "ER_DUP_ENTRY", sqlState: "23000" });
}
