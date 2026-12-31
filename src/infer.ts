/** `autosql/infer`: type and key inference alone. Loads no database driver, connection code or worker. */
export { getDataHeaders, compareMetaData, getMetaData } from "./helpers/metadata";
export { buildColumnProfile } from "./helpers/columnProfile";
export type { ColumnProfile, ColumnRole, Cardinality, SemanticHint } from "./helpers/columnProfile";
export type { DatabaseConfig, ColumnDefinition, DataRow, MetadataHeader, AlterTableChanges } from "./config/types";
