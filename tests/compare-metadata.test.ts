import { compareMetaData } from "../src/helpers/metadata";
import type { DialectConfig, MetadataHeader } from "../src/config/types";
import { DB_CONFIG, Database } from "./utils/testConfig";

describe("compareMetaData", () => {
    test("Detects new columns correctly", () => {
        const oldMetaData: MetadataHeader = {
            id: { type: "int", length: 11, primary: true, allowNull: false }
        };

        const newMetaData: MetadataHeader = {
            id: { type: "int", length: 11, primary: true, allowNull: false },
            new_col: { type: "varchar", length: 100, allowNull: true }
        };

        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.addColumns).toEqual({ new_col: { type: "varchar", length: 100, allowNull: true } });
        expect(result.modifyColumns).toEqual({});
    });

    test("Detects removed columns correctly", () => {
        const oldMetaData: MetadataHeader = {
            old_col: { type: "varchar", length: 100, allowNull: true }
        };

        const newMetaData: MetadataHeader = {};

        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.dropColumns).toEqual(["old_col"]);
    });

    test("A lookalike column is added, never taken for a rename", () => {
        const oldMetaData: MetadataHeader = {
            old_name: { type: "varchar", length: 100, allowNull: true }
        };

        const newMetaData: MetadataHeader = {
            new_name: { type: "varchar", length: 100, allowNull: true }
        };

        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.renameColumns).toEqual([]);
        expect(result.dropColumns).toEqual(["old_name"]);
        expect(Object.keys(result.addColumns)).toEqual(["new_name"]);
    });

    test("Several lookalike columns are drop+add", () => {
        const oldMetaData: MetadataHeader = {
            col_a: { type: "varchar", length: 50, allowNull: false },
            col_b: { type: "varchar", length: 50, allowNull: false }
        };
        const newMetaData: MetadataHeader = {
            new_x: { type: "varchar", length: 50, allowNull: false },
            new_y: { type: "varchar", length: 50, allowNull: false }
        };
        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.renameColumns).toEqual([]);
        expect(result.dropColumns).toEqual(expect.arrayContaining(["col_a", "col_b"]));
        expect(result.addColumns).toHaveProperty("new_x");
        expect(result.addColumns).toHaveProperty("new_y");
    });


    test("Detects safe type changes (smallint → int)", () => {
        const oldMetaData: MetadataHeader = {
            age: { type: "smallint", allowNull: false }
        };

        const newMetaData: MetadataHeader = {
            age: { type: "int", allowNull: false }
        };

        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.modifyColumns).toEqual({ age: { type: "int", allowNull: false, previousType: "smallint" } });
    });

    test("Handles increasing column length", () => {
        const oldMetaData: MetadataHeader = {
            name: { type: "varchar", length: 50, allowNull: false }
        };

        const newMetaData: MetadataHeader = {
            name: { type: "varchar", length: 100, allowNull: false }
        };

        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.modifyColumns).toEqual({ name: { type: "varchar", length: 100, allowNull: false, previousType: "varchar" } });
    });

    test("Handles NOT NULL to NULL conversion", () => {
        const oldMetaData: MetadataHeader = {
            email: { type: "varchar", length: 255, allowNull: false }
        };

        const newMetaData: MetadataHeader = {
            email: { type: "varchar", length: 255, allowNull: true }
        };

        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.nullableColumns).toEqual(["email"]);
    });

    test("Handles unique constraint removal", () => {
        const oldMetaData: MetadataHeader = {
            username: { type: "varchar", length: 100, unique: true, allowNull: false }
        };

        const newMetaData: MetadataHeader = {
            username: { type: "varchar", length: 100, unique: false, allowNull: false }
        };

        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.noLongerUnique).toEqual(["username"]);
    });

    test("Handles safe type conversion and length merging", () => {
        const oldMetaData: MetadataHeader = {
            price: { type: "smallint", length: 5 }
        };

        const newMetaData: MetadataHeader = {
            price: { type: "int", length: 10 }
        };

        const { changes: result } = compareMetaData(oldMetaData, newMetaData);
        expect(result.modifyColumns).toEqual({ price: { type: "int", length: 10, previousType: "smallint" } });
    });
});

Object.values(DB_CONFIG).forEach((config) => {
    describe(`Complex Compare MetaData Tests for ${config.sqlDialect.toUpperCase()}`, () => {
        let db: Database;
        let dialectConfig: DialectConfig;

        beforeAll(() => {
            db = Database.create(config);
            dialectConfig = db.getDialectConfig();
        });

        test("Handles merging decimal lengths correctly", () => {
            const oldMetaData: MetadataHeader = {
                amount: { type: "decimal", length: 8, decimal: 4 }
            };

            const newMetaData: MetadataHeader = {
                amount: { type: "decimal", length: 15, decimal: 2 }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.modifyColumns).toEqual({ amount: { type: "decimal", length: 17, decimal: 4, previousType: "decimal" } });
        });

        test("Removes length for no_length types (e.g., JSON, TEXT)", () => {
            const oldMetaData: MetadataHeader = {
                description: { type: "varchar", length: 255 }
            };

            const newMetaData: MetadataHeader = {
                description: { type: "text" }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.modifyColumns).toEqual({ description: { type: "text", previousType: "varchar" } });
        });

        test("Handles NOT NULL to NULL conversion in dialect-specific logic", () => {
            const oldMetaData: MetadataHeader = {
                email: { type: "varchar", length: 255, allowNull: false }
            };

            const newMetaData: MetadataHeader = {
                email: { type: "varchar", length: 255, allowNull: true }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.nullableColumns).toEqual(["email"]);
        });

        test("Handles unique constraint removal with dialect-specific behavior", () => {
            const oldMetaData: MetadataHeader = {
                username: { type: "varchar", length: 100, unique: true, allowNull: false }
            };

            const newMetaData: MetadataHeader = {
                username: { type: "varchar", length: 100, unique: false, allowNull: false }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.noLongerUnique).toEqual(["username"]);
        });
    });
});

Object.values(DB_CONFIG).forEach((config) => {
    describe(`Primary Key Handling Tests for ${config.sqlDialect.toUpperCase()}`, () => {
        let db: Database;
        let dialectConfig: DialectConfig;

        beforeAll(() => {
            db = Database.create(config);
            dialectConfig = db.getDialectConfig();
        });

        test("Detects added primary key correctly", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false }
            };

            const newMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual(["id"]);
        });

        test("Detects removed primary key but retains a primary key if needed", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true }
            };

            const newMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false }
            };
            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual([]); // `id` stays primary
        });

        test("A new key column doesn't replace the old key by itself", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true }
            };

            const newMetaData: MetadataHeader = {
                uuid: { type: "int", length: 11, allowNull: false, primary: true }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual([]);
            expect(result.renameColumns).toEqual([]);
        });

        // A new column is forced nullable (R11) but a primary key must be NOT NULL,
        // so widening onto `email` waits for a run where it already exists as NOT NULL.
        test("Does not widen onto a column that is new this run (would be forced nullable)", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true }
            };

            const newMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false },
                email: { type: "varchar", length: 255, allowNull: false, primary: true }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual([]);
        });

        test("Widens onto an already-existing non-null column", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true },
                email: { type: "varchar", length: 255, allowNull: false }
            };

            const newMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true },
                email: { type: "varchar", length: 255, allowNull: false, primary: true }
            };

            const { changes: result, updatedMetaData } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual(["id", "email"]);
            expect(result.primaryKeyExistedBefore).toBe(true);
            // compareMetaData can't see `updatePrimaryKey`, so the dialect layer sets the flag, and only when the ALTER runs.
            expect(updatedMetaData.email.primary).toBeFalsy();
        });

        test("Does not widen onto an already-existing but nullable column", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true },
                email: { type: "varchar", length: 255, allowNull: true }
            };

            const newMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true },
                email: { type: "varchar", length: 255, allowNull: true, primary: true }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual([]);
        });

        test("Adding a key to a currently-keyless table reports primaryKeyExistedBefore: false", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false }
            };

            const newMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual(["id"]);
            expect(result.primaryKeyExistedBefore).toBe(false);
        });

        test("Handles removal of a primary key by not allowing the change as it is not additive and would break existing data in the table", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, allowNull: false, primary: true },
                email: { type: "varchar", length: 255, allowNull: false, primary: true }
            };

            const newMetaData: MetadataHeader = {
                email: { type: "varchar", length: 255, allowNull: false, primary: true }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual([]);
        });

        test("A new key column beside other columns doesn't replace the old key", () => {
            const oldMetaData: MetadataHeader = {
                id: { type: "int", length: 11, primary: true, allowNull: false },
                name: { type: "varchar", length: 100, allowNull: false, unique: true },
                created_at: { type: "datetime", allowNull: false },
                email: { type: "varchar", length: 255, allowNull: false, unique: true }
            };
            
            const newMetaData: MetadataHeader = {
                uuid: { type: "int", length: 11, primary: true, allowNull: false },
                name: { type: "varchar", length: 100, allowNull: false, unique: true },
                created_at: { type: "datetime", allowNull: false },
                email: { type: "varchar", length: 255, allowNull: false, unique: true }
            };

            const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
            expect(result.primaryKeyChanges).toEqual([]);
            expect(result.renameColumns).toEqual([]);
        })

        test("Simple text with added column and lower length", () => {

            const oldMetaData: MetadataHeader = {
                id: { type: "int", primary: true, autoIncrement: true, allowNull: false },
                name: { type: "varchar", length: 255, allowNull: false, unique: true }
            };

            const newMetaData: MetadataHeader = {                                                                                                                                                                                                                                                                                                                     
                id: {
                  type: 'boolean',
                  length: 1,
                  allowNull: false,
                  unique: true,
                  index: false,
                  pseudounique: false,
                  primary: false,
                  autoIncrement: false,
                  decimal: 0
                },
                name: {
                  type: 'varchar',
                  length: 5,
                  allowNull: false,
                  unique: true,
                  index: false,
                  pseudounique: false,
                  primary: false,
                  autoIncrement: false,
                  decimal: 0
                },
                email: {
                  type: 'varchar',
                  length: 17,
                  allowNull: false,
                  unique: true,
                  index: false,
                  pseudounique: false,
                  primary: false,
                  autoIncrement: false,
                  decimal: 0
                }
              }
              const { changes: result } = compareMetaData(oldMetaData, newMetaData, dialectConfig);
              // Existing rows have no value for an added column, so it is nullable even when inferred NOT NULL (R11).
              expect(result.addColumns.email).toEqual({ ...newMetaData.email, allowNull: true })
              expect(result.modifyColumns).toEqual({})
              expect(result.primaryKeyChanges).toEqual([])
        })
    });
});
