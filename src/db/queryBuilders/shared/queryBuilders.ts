import type { AlterTableChanges, DatabaseConfig, DataRow, InsertInput, MetadataHeader, QueryInput } from "../../../config/types";

type InsertType = "UPDATE" | "INSERT";

/** What each dialect provides. `Database` passes its config in, so a dialect's class holds only what truly differs. */
export interface QueryBuilders {
    table: {
        getCreateTableQuery(table: string, headers: MetadataHeader, config?: DatabaseConfig): QueryInput[];
        getAlterTableQuery(table: string, changes: AlterTableChanges, schema?: string, config?: DatabaseConfig): QueryInput[];
        getDropTableQuery(table: string, schema?: string): QueryInput;
        getCreateTempTableQuery(table: string, schema?: string, stagingPrefix?: string): QueryInput;
        getTableExistsQuery(schema: string, table: string): QueryInput;
        getTableMetaDataQuery(schema: string, table: string): QueryInput;
        getSplitTablesQuery(table: string, schema?: string): QueryInput;
    };
    index: {
        getPrimaryKeysQuery(table: string, schema?: string): QueryInput;
        getForeignKeyConstraintsQuery(table: string, schema?: string): QueryInput;
        getViewDependenciesQuery(table: string, schema?: string): QueryInput;
        getDropPrimaryKeyQuery(table: string, schema?: string): QueryInput;
        getDropUniqueConstraintQuery(table: string, indexName: string, schema?: string): QueryInput;
        getAddPrimaryKeyQuery(table: string, primaryKeys: string[], schema?: string): QueryInput;
        /** `unique: false` lists the plain indexes instead. */
        getUniqueIndexesQuery(table: string, columnName?: string, schema?: string, unique?: boolean): QueryInput;
        generateConstraintConflictBreakdownQuery(table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, schema?: string, stagingPrefix?: string): QueryInput;
    };
    insert: {
        getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, config?: DatabaseConfig, insertType?: InsertType): QueryInput;
        getInsertFromStagingQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, config?: DatabaseConfig, insertType?: InsertType, pkFilter?: DataRow): QueryInput;
        getInsertChangedRowsToHistoryQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, config?: DatabaseConfig, pkFilter?: DataRow): QueryInput;
    };
}
