import type { MetadataHeader } from "../../../config/types";
import { escapeIdentifier } from "../../utils/escape";
import { insertBuilderWithTail, primaryKeysOf, updatableColumns } from "../shared/insertBuilderShared";

const q = (name: string) => escapeIdentifier(name, "pgsql");

// Names the key columns, so a clash on another unique index still fails instead of dropping the row.
export function upsertTail(_table: string, columns: string[], header: MetadataHeader): string {
    const keys = primaryKeysOf(header);
    const updates = updatableColumns(columns, header, keys).map(col => `${q(col)} = EXCLUDED.${q(col)}`);
    return ` ON CONFLICT (${keys.map(q).join(", ")}) ${updates.length > 0 ? `DO UPDATE SET ${updates.join(", ")}` : "DO NOTHING"}`;
}

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const PostgresInsertQueryBuilder = insertBuilderWithTail("pgsql", upsertTail, {
    colDiff: (a, b) => `${a} IS DISTINCT FROM ${b}`,
    comparableJson: (column) => `${column}::jsonb`,
    now: (_digits, last) => `GREATEST(CURRENT_TIMESTAMP, ${last} + INTERVAL '1 microsecond')`,
});
