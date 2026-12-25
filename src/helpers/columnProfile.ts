import type { MetadataHeader, ColumnDefinition } from "../config/types";
import { isNumeric, isDate, isBoolean } from "../config/groupings";

/** Describes the data only, for a semantic-layer generator to suggest from; business meaning is the platform's job. */

export type ColumnRole = "primary" | "unique" | "index" | "none";
export type Cardinality = "single" | "unique" | "pseudounique" | "categorical" | "normal";
/** A hint, not a decision: the platform's semantic generator makes the real call. */
export type SemanticHint = "identifier" | "flag" | "time" | "dimension" | "measure" | "attribute";

export interface ColumnProfile {
    column: string;
    type: string | null;
    role: ColumnRole;
    nullable: boolean;
    cardinality: Cardinality;
    semanticHint: SemanticHint;
    /** Set for `<entity>_id` names; `matchedTable` only when a table in `otherTables` matches the entity name. */
    foreignKey?: { referencesEntity: string; matchedTable?: string };
}

const idLike = (name: string) => /(^id$|_id$)/i.test(name);

function roleOf(col: ColumnDefinition): ColumnRole {
    if (col.primary) return "primary";
    if (col.unique) return "unique";
    if (col.index) return "index";
    return "none";
}

function cardinalityOf(col: ColumnDefinition): Cardinality {
    if (col.singleValue) return "single";
    if (col.unique) return "unique";
    if (col.pseudounique) return "pseudounique";
    if (col.categorical) return "categorical";
    return "normal";
}

function semanticHintOf(name: string, col: ColumnDefinition, role: ColumnRole, cardinality: Cardinality): SemanticHint {
    const type = col.type ?? "";
    // Checked before the numeric test: an integer key or `*_id` must never be suggested as a measure.
    if (role === "primary" || role === "unique" || idLike(name)) return "identifier";
    if (isBoolean(type)) return "flag";
    if (isDate(type)) return "time";
    if (cardinality === "categorical" || cardinality === "single") return "dimension";
    if (isNumeric(type)) return "measure";
    return "attribute";
}

/** Foreign keys are matched by name only (`<entity>_id` to a table named like `<entity>`), never by value. */
export function buildColumnProfile(
    metaData: MetadataHeader,
    otherTables?: Record<string, MetadataHeader>
): ColumnProfile[] {
    const tableNames = otherTables ? Object.keys(otherTables) : [];
    return Object.entries(metaData).map(([column, col]) => {
        const role = roleOf(col);
        const cardinality = cardinalityOf(col);
        const profile: ColumnProfile = {
            column,
            type: col.type ?? null,
            role,
            nullable: col.allowNull === true,
            cardinality,
            semanticHint: semanticHintOf(column, col, role, cardinality),
        };
        const m = /^(.*)_id$/i.exec(column);
        if (m && m[1]) {
            const entity = m[1];
            const el = entity.toLowerCase();
            const matchedTable = tableNames.find(t => {
                const tl = t.toLowerCase();
                return tl === el || tl === el + "s" || tl === el + "es";
            });
            profile.foreignKey = matchedTable ? { referencesEntity: entity, matchedTable } : { referencesEntity: entity };
        }
        return profile;
    });
}
