import type { AlterTableChanges, MetadataHeader, QueryInput } from '../config/types';
import type { DialectConfig } from '../config/types';
import { escapeIdentifier, assertSafeTypeToken, assertSafeLength } from '../db/utils/escape';

/** Safety net for a failed MySQL ALTER; Postgres DDL is transactional, so it only gets the warnings. */
export function buildCompensatingDDL(
    table: string,
    changes: AlterTableChanges,
    updatedMetaData: MetadataHeader,
    dialectConfig: DialectConfig,
    schema?: string
): { queries: QueryInput[]; warnings: string[] } {
    const warnings: string[] = [];

    if (changes.dropColumns.length > 0) {
        warnings.push(
            `DDL rollback (${table}): cannot recover dropped column(s) ` +
            `[${changes.dropColumns.join(', ')}] — data in these columns is permanently lost.`
        );
    }

    // Not compensated: nulls may already have been written.
    if (changes.nullableColumns.length > 0) {
        warnings.push(
            `DDL rollback (${table}): NOT NULL constraints on ` +
            `[${changes.nullableColumns.join(', ')}] were not restored — nulls may have been introduced.`
        );
    }

    // Postgres already rolled back; reversing again could error, e.g. ALTER COLUMN TYPE to the type it already has.
    if (dialectConfig.dialect === 'pgsql') {
        return { queries: [], warnings };
    }

    // Column names are arbitrary caller JSON keys, so escape every identifier and validate every type and length.
    const queries: QueryInput[] = [];
    const qi = (name: string) => escapeIdentifier(name, 'mysql');
    const schemaPrefix = schema ? `${qi(schema)}.` : '';
    const tbl = `${schemaPrefix}${qi(table)}`;

    const buildTypeDef = (colType: string, length?: number, decimal?: number): string => {
        assertSafeTypeToken(colType);
        let typeDef = colType;
        if (length && !dialectConfig.noLength.includes(colType)) {
            typeDef += `(${assertSafeLength(length)}${
                decimal && dialectConfig.decimals.includes(colType) ? `,${assertSafeLength(decimal)}` : ''
            })`;
        }
        return typeDef;
    };

    // Reverse renames before the other steps.
    for (const { oldName, newName } of changes.renameColumns) {
        const col = updatedMetaData[newName] ?? updatedMetaData[oldName];
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- neither name is guaranteed to be in updatedMetaData.
        if (!col?.type) continue;
        let colType = col.type.toLowerCase();
        if (dialectConfig.translate.localToServer[colType]) {
            colType = dialectConfig.translate.localToServer[colType];
        }
        const typeDef = buildTypeDef(colType, col.length, col.decimal);
        const nullability = col.allowNull ? 'NULL' : 'NOT NULL';
        queries.push({
            query: `ALTER TABLE ${tbl} CHANGE COLUMN ${qi(newName)} ${qi(oldName)} ${typeDef} ${nullability};`,
            params: []
        });
    }

    for (const [columnName, column] of Object.entries(changes.modifyColumns)) {
        const prevType = column.previousType;
        if (!prevType || prevType === column.type) continue;
        let colType = prevType.toLowerCase();
        if (dialectConfig.translate.localToServer[colType]) {
            colType = dialectConfig.translate.localToServer[colType];
        }
        // Merged length (>= the original) so the restored old type still holds pre-migration values.
        const typeDef = buildTypeDef(colType, column.length, column.decimal);
        const nullability = column.allowNull ? 'NULL' : 'NOT NULL';
        queries.push({
            query: `ALTER TABLE ${tbl} MODIFY COLUMN ${qi(columnName)} ${typeDef} ${nullability};`,
            params: []
        });
    }

    // IF EXISTS: the failed ALTER may never have added them.
    const addedCols = Object.keys(changes.addColumns);
    if (addedCols.length > 0) {
        const dropClauses = addedCols
            .map(col => `DROP COLUMN IF EXISTS ${qi(col)}`)
            .join(', ');
        queries.push({ query: `ALTER TABLE ${tbl} ${dropClauses};`, params: [] });
    }

    return { queries, warnings };
}
