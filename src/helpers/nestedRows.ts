import type { DatabaseConfig, DataRow, InsertInput, MetadataHeader, QueryInput, QueryWithParams } from "../config/types";
import { escapeIdentifier, placeholder, qualify } from "../db/utils/escape";
import { LIST_POSITION, isGenericId, singular } from "./keyNames";
import { createRowBinder, getHistoryTableName } from "./utilities";

/** `position` counts from 1 within the parent's list. */
export interface NestedRows { item: DataRow; parent: DataRow; position: number }

/** How long each parent's list is now, so that rows past its end can go. */
export interface ListLengths { input: InsertInput; links: string[]; lists: { row: DataRow; length: number }[] }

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

export function linkRows(rows: NestedRows[], links: Record<string, string>, positioned = false): DataRow[] {
    const names = new Set(Object.values(links).map(name => name.toLowerCase()));
    return rows.map(({ item, parent, position }) => ({
        ...Object.fromEntries(Object.entries(item).filter(([column]) => !names.has(column.toLowerCase()))),
        ...Object.fromEntries(Object.entries(links).map(([key, name]) => [name, parent[key]])),
        ...(positioned ? { [LIST_POSITION]: position } : {}),
    }));
}

// SQL Server takes 2,100 parameters.
const MAX_PARAMETERS = 2000;

/** Deletes the rows past the end of each list, or a list that lost its first item would show its last one twice.
 * Each group is one transaction, and copies the rows to history first if the table has one. */
export function buildTrimQueries({ input, links, lists }: ListLengths, config: DatabaseConfig, dialectConfig: Parameters<typeof createRowBinder>[1], withHistory: boolean): QueryInput[][] {
    const dialect = config.sqlDialect;
    const q = (name: string) => escapeIdentifier(name, dialect);
    const header = input.comparedMetaData?.updatedMetaData ?? input.metaData;
    const bind = createRowBinder(Object.fromEntries(links.map(link => [link, header[link]])), dialectConfig, config, true);
    const target = qualify(input.table, dialect, config.schema);
    const perGroup = Math.floor(MAX_PARAMETERS / (links.length + 1));
    const groups: QueryInput[][] = [];
    for (let from = 0; from < lists.length; from += perGroup) {
        const params: unknown[] = [];
        const add = (value: unknown) => { params.push(value); return placeholder(dialect, params.length); };
        const where = lists.slice(from, from + perGroup).map(({ row, length }) => {
            const values = bind(row);
            return `(${links.map((link, i) => `${q(link)} = ${add(values[i])}`).join(" AND ")} AND ${q(LIST_POSITION)} > ${add(length)})`;
        }).join(" OR ");
        const step = (query: string): QueryWithParams => ({ query, params: [...params], replaySafe: true, uncounted: true });
        const columns = Object.keys(header).filter(column => column !== "dwh_as_at").map(q).join(", ");
        const now = dialect === "mysql" ? "NOW(6)" : "CURRENT_TIMESTAMP";
        groups.push([
            ...(withHistory ? [step(`INSERT INTO ${qualify(getHistoryTableName(input.table, input.historyTableSuffix), dialect, config.schema)} (${columns}, ${q("dwh_as_at")}) SELECT ${columns}, ${now} FROM ${target} WHERE ${where}`)] : []),
            step(`DELETE FROM ${target} WHERE ${where}`),
        ]);
    }
    return groups;
}
