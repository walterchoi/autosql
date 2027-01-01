export { Database } from "./db/database";
export { SchemaLockTimeoutError, DuplicateKeyError, NullKeyError, SSL_UNSUPPORTED } from "./errors";

export { validateConfig } from "./helpers/utilities";

export { getDataHeaders, compareMetaData, getMetaData, initializeMetaData } from "./helpers/metadata";
export { buildColumnProfile } from "./helpers/columnProfile";
export type { ColumnProfile, ColumnRole, Cardinality, SemanticHint } from "./helpers/columnProfile";

export type {
    DatabaseConfig,
    DialectConfig,
    ColumnDefinition,
    DataRow,
    MetadataHeader,
    AlterTableChanges,
    InsertInput,
    QueryInput,
    QueryWithParams,
    QueryResult,
    InsertResult,
    SSHKeys,
    AutoSQLOptions,
    OpenStreamOptions,
    AbortResult,
    AutoSQLPreview,
    TablePreview,
    KeySource,
    DateOrder
} from "./config/types";

export { getSchemaAt, detectSchemaDrift, computeChecksum } from "./helpers/schemaHistory";
export { SchemaDriftError, MissingKeyError, DateOrderError, RowsRefusedError, LoadAbortedError, KeyCollisionError, ConnectTimeoutError, QueryAbortedError } from "./errors";
export type { AutoSQLStreamHandle } from "./db/autosql";
export type { QueryStream, QueryStreamOptions, PgReadSettings } from "./helpers/queryStream";
