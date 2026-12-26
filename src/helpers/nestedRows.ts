import type { DataRow, MetadataHeader } from "../config/types";
import { isGenericId, singular } from "./keyNames";

export interface NestedRows { item: DataRow; parent: DataRow }

const valueOf = (item: DataRow, column: string): unknown => {
    // MySQL and SQL Server take `ID` and `id` for the same column.
    const name = Object.keys(item).find(key => key.toLowerCase() === column.toLowerCase());
    return name === undefined ? undefined : item[name];
};

/** The column that links nested rows to their parent, for each column of the parent's key. An item's own field is never
 * overwritten: an order's `id` becomes `order_id`, whether or not the first load's items have an `id`. */
export function linkColumns(parentTable: string, parentKey: string[], nestedTable: string, rows: NestedRows[], existing: MetadataHeader | null): Record<string, string> {
    const subject = /(us|is)$/i.test(parentTable) ? parentTable : singular(parentTable);
    return Object.fromEntries(parentKey.map(key => {
        const clashes = (name: string) => rows.some(({ item, parent }) => {
            const own = valueOf(item, name) ?? null;
            // As text, because one side can be 5 and the other '5'.
            return own !== null && (typeof own === "object" || `${own as string | number}` !== `${parent[key] as string | number}`);
        });
        const names = [`${subject}_${key}`, `parent_${subject}_${key}`];
        if (existing) {
            const hasKey = Object.values(existing).some(column => column.primary);
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the table may lack the column
            const link = names.find(name => existing[name] && (existing[name].primary || !hasKey));
            if (link !== undefined) return [key, link];
            if (key in existing) {
                if (!clashes(key)) return [key, key];
                throw new Error(`'${nestedTable}' can't be loaded: its "${key}" column holds the ${key} of its parent in '${parentTable}', but these rows have a "${key}" of their own. Nothing was written. An older version wrote the parent's over it, so drop '${nestedTable}' and load it again.`);
            }
        }
        if (!isGenericId(key) && !clashes(key)) return [key, key];
        const name = names.find(candidate => !clashes(candidate));
        if (name === undefined) throw new Error(`'${nestedTable}' can't be linked to '${parentTable}': its rows already use ${names.map(n => `"${n}"`).join(" and ")} for something else. Nothing was written.`);
        return [key, name];
    }));
}

export function linkRows(rows: NestedRows[], links: Record<string, string>): DataRow[] {
    const names = new Set(Object.values(links).map(name => name.toLowerCase()));
    return rows.map(({ item, parent }) => ({
        ...Object.fromEntries(Object.entries(item).filter(([column]) => !names.has(column.toLowerCase()))),
        ...Object.fromEntries(Object.entries(links).map(([key, name]) => [name, parent[key]])),
    }));
}
