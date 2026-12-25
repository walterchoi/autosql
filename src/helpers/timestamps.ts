import type { ColumnDefinition, DatabaseConfig, MetadataHeader } from "../config/types";
import { normalizeName } from "../helpers/utilities";
import { CREATED_TIMESTAMP_NAMES, MODIFIED_TIMESTAMP_NAMES, DWH_LOADED_TIMESTAMP_NAMES } from "../config/defaults";

/** autosql supplies these itself, so a load that lacks them isn't missing anything. */
export const MANAGED_COLUMNS = ["dwh_created_at", "dwh_modified_at", "dwh_loaded_at", "dwh_as_at"];

function managedColumn(name: string, startDate: Date): ColumnDefinition {
    const created = name === "dwh_created_at";
    return { type: "datetime", allowNull: !created, calculated: true, updatedCalculated: !created, calculatedDefault: startDate.toISOString() };
}

export function ensureTimestamps(dbConfig: DatabaseConfig, metaData: MetadataHeader, startDate: Date = new Date()): MetadataHeader {
    if (!dbConfig.addTimestamps) return metaData;

    const columns = Object.keys(metaData).map(normalizeName);
    const has = (names: string[]) => names.map(normalizeName).some(name => columns.includes(name));
    if (!has(CREATED_TIMESTAMP_NAMES)) metaData["dwh_created_at"] = managedColumn("dwh_created_at", startDate);
    if (!has(MODIFIED_TIMESTAMP_NAMES)) metaData["dwh_modified_at"] = managedColumn("dwh_modified_at", startDate);
    if (!has(DWH_LOADED_TIMESTAMP_NAMES)) metaData["dwh_loaded_at"] = managedColumn("dwh_loaded_at", startDate);
    return metaData;
}

/** Whatever `addTimestamps` says: the table requires dwh_created_at, so leaving it out would fail the load. */
export function keepManagedColumns(metaData: MetadataHeader, existing: MetadataHeader | null | undefined, startDate: Date = new Date()): MetadataHeader {
    for (const name of ["dwh_created_at", "dwh_modified_at", "dwh_loaded_at"]) {
        if (existing && name in existing && !(name in metaData)) metaData[name] = managedColumn(name, startDate);
    }
    return metaData;
}
