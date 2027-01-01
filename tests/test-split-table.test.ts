import { DB_CONFIG, Database } from "./utils/testConfig";
import { organizeSplitTable, organizeSplitData } from "../src/helpers/utilities";
import type { MetadataHeader } from "../src/config/types";

const TEST_TABLE_NAME = "test_split_table";

const newMetaData : MetadataHeader = {
    id: {
        type: "int",
        primary: true,
        allowNull: false
    },
    name: {
        type: "varchar",
        allowNull: false,
        length: 255
    },
    email: {
        type: "varchar",
        length: 255
    },
    phone: {
        type: "varchar",
        length: 20
    },
    address: {
        type: "varchar",
        length: 255
    },
    leads: {
        type: "smallint",
        allowNull: true
    },
    status: {
        type: "varchar",
        allowNull: true
    },
    opportunityId: {
        type: "varchar",
        allowNull: true
    }
}

const newData: Record<string, any>[] = [
    {
        id: 1,
        name: "Alice Johnson",
        email: "alice.johnson@example.com",
        phone: "123-456-7890",
        address: "123 Elm Street, Springfield",
        leads: 5,
        status: "Active",
        opportunityId: "OPP-001"
    },
    {
        id: 2,
        name: "Bob Smith",
        email: "bob.smith@example.com",
        phone: "987-654-3210",
        address: "456 Maple Avenue, Shelbyville",
        leads: null,
        status: "Pending",
        opportunityId: "OPP-002"
    },
    {
        id: 3,
        name: "Charlie Davis",
        email: "charlie.davis@example.com",
        phone: "555-123-4567",
        address: "789 Oak Lane, Capital City",
        leads: 2,
        status: null,
        opportunityId: null
    }
];

Object.values(DB_CONFIG).forEach((config) => {
    describe(`getSplitTablesQuery Tests for ${config.sqlDialect.toUpperCase()}`, () => {
        let db: Database;

        beforeAll(async () => {
            db = Database.create(config);
            await db.establishConnection();
        });

        afterAll(async () => {
            await db.closeConnection();
        });

        test("Detects split tables correctly", async () => {
            const dropQuery = db.dropTableQuery(TEST_TABLE_NAME);
            await db.runQuery(dropQuery);
            const dropQuery1 = db.dropTableQuery(`${TEST_TABLE_NAME}__part_001`);
            await db.runQuery(dropQuery1);
            const dropQuery2 = db.dropTableQuery(`${TEST_TABLE_NAME}__part_002`);
            await db.runQuery(dropQuery2);

            await db.runQuery(`
                CREATE TABLE ${config.schema}.${TEST_TABLE_NAME} (
                    id INT PRIMARY KEY,
                    name VARCHAR(255) NOT NULL
                );
            `);

            await db.runQuery(`
                CREATE TABLE ${config.schema}.${TEST_TABLE_NAME}__part_001 (
                    id INT PRIMARY KEY,
                    name VARCHAR(255) NOT NULL,
                    email VARCHAR(255)
                );
            `);
            await db.runQuery(`
                CREATE TABLE ${config.schema}.${TEST_TABLE_NAME}__part_002 (
                    id INT PRIMARY KEY,
                    name VARCHAR(255) NOT NULL,
                    phone VARCHAR(20)
                );
            `);

            const splitQuery = db.getSplitTablesQuery(TEST_TABLE_NAME);
            const currentSplitResults = await db.runQuery(splitQuery);

            expect(currentSplitResults.success).toBe(true);
            expect(currentSplitResults.results).toBeDefined();
            expect(currentSplitResults.results!.length).toBe(6);

            const normalizeKeys = (obj: Record<string, any>) =>
                Object.keys(obj).reduce((acc, key) => {
                    acc[key.toLowerCase()] = obj[key];
                    return acc;
                }, {} as Record<string, any>);
            
            expect(currentSplitResults!.results!.map(normalizeKeys)).toEqual(
                expect.arrayContaining([
                    expect.objectContaining({ table_name: `${TEST_TABLE_NAME}__part_001` }),
                    expect.objectContaining({ table_name: `${TEST_TABLE_NAME}__part_002` }),
                ])
            );

            const newGroupedByTable = organizeSplitTable(TEST_TABLE_NAME, newMetaData, currentSplitResults!.results || [], db.getDialectConfig())
            const newGroupedData = organizeSplitData(newData, newGroupedByTable)
            console.log(newGroupedByTable)
            console.log(newGroupedData)

            const groupedInfo = await db.splitTableData(TEST_TABLE_NAME, newData, newMetaData)
            console.log(groupedInfo)
        });

        test("tells the keys of each part apart, and leaves out tables that only look like one", async () => {
            const table = "split_keys", schema = config.schema as string;
            const tables = ["__part_001", "__part_002", "__part_x", "__part_1_old"].map(suffix => `${table}${suffix}`);
            const drop = async () => { for (const name of tables) await db.runQuery(db.dropTableQuery(name)); };
            await drop();
            await db.runQuery(`CREATE TABLE ${schema}.${tables[0]} (id INT NOT NULL, region VARCHAR(20) NOT NULL, code VARCHAR(20), both_keys INT, plain INT, PRIMARY KEY (id, region), UNIQUE (code), UNIQUE (both_keys))`);
            await db.runQuery(`CREATE INDEX split_keys_a ON ${schema}.${tables[0]} (both_keys, id)`);
            await db.runQuery(`CREATE TABLE ${schema}.${tables[1]} (id INT NOT NULL, code VARCHAR(20), plain INT, PRIMARY KEY (id))`);
            await db.runQuery(`CREATE INDEX split_keys_b ON ${schema}.${tables[1]} (code)`);
            for (const name of tables.slice(2)) await db.runQuery(`CREATE TABLE ${schema}.${name} (id INT PRIMARY KEY)`);

            const { results, error } = await db.runQuery(db.getSplitTablesQuery(table));
            await drop();

            expect(error).toBeUndefined();
            const found = (results ?? []).map(row => Object.fromEntries(Object.entries(row).map(([name, value]) => [name.toLowerCase(), value])));
            expect(Object.fromEntries(found.map(row => [`${String(row.table_name).slice(-3)}.${String(row.column_name)}`, row.column_key]))).toEqual({
                "001.id": "PRIMARY", "001.region": "PRIMARY", "001.code": "UNIQUE", "001.both_keys": "UNIQUE", "001.plain": null,
                "002.id": "PRIMARY", "002.code": "INDEX", "002.plain": null,
            });
        });

        test("Returns no results when no split tables exist", async () => {
            const dropQuery = db.dropTableQuery(TEST_TABLE_NAME);
            await db.runQuery(dropQuery);
            const dropQuery1 = db.dropTableQuery(`${TEST_TABLE_NAME}__part_001`);
            await db.runQuery(dropQuery1);
            const dropQuery2 = db.dropTableQuery(`${TEST_TABLE_NAME}__part_002`);
            await db.runQuery(dropQuery2);

            await db.runQuery(`
                CREATE TABLE ${config.schema}.${TEST_TABLE_NAME} (
                    id INT PRIMARY KEY,
                    name VARCHAR(255) NOT NULL
                );
            `);

            const splitQuery = db.getSplitTablesQuery(TEST_TABLE_NAME);
            const currentSplitResults = await db.runQuery(splitQuery);

            expect(currentSplitResults.success).toBe(true);
            expect(currentSplitResults.results).toBeDefined();
            expect(currentSplitResults.results!.length).toBe(0);
        });
    });
});
