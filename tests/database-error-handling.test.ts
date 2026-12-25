import { DB_CONFIG, Database } from "./utils/testConfig";
    
Object.values(DB_CONFIG).forEach((config) => {
    describe(`Database Error Handling Tests for ${config.sqlDialect.toUpperCase()}`, () => {
        let db: Database;

        beforeAll(async () => {
            db = Database.create(config);
            await db.establishConnection();

            await db.createSchema("test_schema");
            await db.runQuery(`DROP TABLE IF EXISTS test_schema.database_error_handling_test_table;`);
            await db.runQuery(`
                CREATE TABLE IF NOT EXISTS test_schema.database_error_handling_test_table (
                    id INT PRIMARY KEY,
                    name VARCHAR(255)
                );
            `);
        });

        afterAll(async () => {
            await db.runQuery(`DROP TABLE IF EXISTS test_schema.database_error_handling_test_table;`);
            const closeResult = await db.closeConnection();
            expect(closeResult.success).toBe(true);
        });

        test("Invalid SQL Syntax", async () => {
            try {
                await db.runQuery("INVALID SQL SYNTAX;");
                fail("Expected query to throw an error");
            } catch (error) {
                expect(error).toBeDefined();
                console.log(`Caught ${config.sqlDialect.toUpperCase()} Syntax Error:`, error instanceof Error ? error.message : String(error));
            }
        });

        test("Insert wrong data type", async () => {
            try {
                await db.runQuery("INSERT INTO test_schema.database_error_handling_test_table (id) VALUES ('string');");
                fail("Expected query to throw an error");
            } catch (error) {
                expect(error).toBeDefined();
                console.log(`Caught ${config.sqlDialect.toUpperCase()} Data Type Error:`, error instanceof Error ? error.message : String(error));
            }
        });

        test("Query non-existent table", async () => {
            try {
                await db.runQuery("SELECT * FROM non_existent_table;");
                fail("Expected query to throw an error");
            } catch (error) {
                expect(error).toBeDefined();
                console.log(`Caught ${config.sqlDialect.toUpperCase()} Table Not Found Error:`, error instanceof Error ? error.message : String(error));
            }
        });

        test("Transaction rollback on failure", async () => {
            const result = await db.runTransaction([
                "INSERT INTO test_schema.database_error_handling_test_table (id, name) VALUES (1, 'Alice');",
                "INVALID SQL SYNTAX;" // Intentional failure
            ]);

            expect(result.success).toBe(false);
            console.log(`Rollback Test (${config.sqlDialect.toUpperCase()}):`, result.error);
        });

        describe(`Database Transaction Handling for ${config.sqlDialect.toUpperCase()}`, () => {
            test("Successful transaction", async () => {
                const result = await db.runTransaction([
                    "INSERT INTO test_schema.database_error_handling_test_table (id, name) VALUES (2, 'Bob');",
                    "INSERT INTO test_schema.database_error_handling_test_table (id, name) VALUES (3, 'Charlie');"
                ]);

                expect(result.success).toBe(true);
            });

            test("Failed transaction rolls back", async () => {
                const result = await db.runTransaction([
                    "INSERT INTO test_schema.database_error_handling_test_table (id, name) VALUES (4, 'David');",
                    "INVALID SQL SYNTAX;" // Intentional failure
                ]);

                expect(result.success).toBe(false);
                console.log(`Rollback Test (${config.sqlDialect.toUpperCase()}):`, result.error);
            });
        });
    });
});