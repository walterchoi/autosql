import { DB_CONFIG, Database } from "./utils/testConfig";

// runQuery returns success:false instead of throwing, so an unchecked CREATE would report success
// and the load would later fail with a misleading "schema does not exist".

const RESTRICTED_USER = "autosql_nocreate";
const RESTRICTED_PASSWORD = "NoCreate_pw1";
const DENIED_SCHEMA = "autosql_denied_schema";
const NEW_SCHEMA = "autosql_create_schema_test";

const EXPECTED_CODE: Record<string, string> = { mysql: "ER_DBACCESS_DENIED_ERROR", pgsql: "42501" };

Object.values(DB_CONFIG)
    .filter((config) => config.sqlDialect === "pgsql" || config.sqlDialect === "mysql")
    .forEach((config) => {
        const isMySQL = config.sqlDialect === "mysql";

        describe(`createSchema (live) for ${config.sqlDialect.toUpperCase()}`, () => {
            let admin: Database;

            const run = async (query: string) => {
                const r = await admin.runQuery({ query, params: [] });
                if (!r.success) throw new Error(`setup query failed: ${query}: ${r.error}`);
            };

            beforeAll(async () => {
                admin = Database.create({ ...config, schema: "test_schema" });
                await admin.establishConnection();
                if (isMySQL) {
                    await run(`DROP USER IF EXISTS '${RESTRICTED_USER}'@'%'`);
                    await run(`CREATE USER '${RESTRICTED_USER}'@'%' IDENTIFIED BY '${RESTRICTED_PASSWORD}'`);
                    // Just enough to connect with test_schema as the default database.
                    await run(`GRANT SELECT ON test_schema.* TO '${RESTRICTED_USER}'@'%'`);
                } else {
                    await run(`DROP ROLE IF EXISTS ${RESTRICTED_USER}`);
                    // A plain login role has no CREATE ON DATABASE, since PUBLIC isn't granted it by default.
                    await run(`CREATE ROLE ${RESTRICTED_USER} LOGIN PASSWORD '${RESTRICTED_PASSWORD}'`);
                }
                await run(`DROP SCHEMA IF EXISTS ${NEW_SCHEMA}`);
            });

            afterAll(async () => {
                await admin.runQuery({ query: `DROP SCHEMA IF EXISTS ${NEW_SCHEMA}`, params: [] });
                await admin.runQuery({ query: isMySQL ? `DROP USER IF EXISTS '${RESTRICTED_USER}'@'%'` : `DROP ROLE IF EXISTS ${RESTRICTED_USER}`, params: [] });
                await admin.closeConnection();
            });

            test("a successful create returns { [schemaName]: true } (plus deprecated success)", async () => {
                expect(await admin.createSchema(NEW_SCHEMA)).toEqual({ [NEW_SCHEMA]: true, success: true });
                expect(await admin.checkSchemaExists(NEW_SCHEMA)).toEqual({ [NEW_SCHEMA]: true });
            });

            test("an existing schema still succeeds (IF NOT EXISTS)", async () => {
                await admin.createSchema(NEW_SCHEMA);
                expect((await admin.createSchema(NEW_SCHEMA))[NEW_SCHEMA]).toBe(true);
            });

            test("a login without create rights rejects with the driver code", async () => {
                const restricted = Database.create({
                    ...config,
                    user: RESTRICTED_USER,
                    password: RESTRICTED_PASSWORD,
                    ...(isMySQL ? { database: "test_schema" } : {}),
                    schema: "test_schema",
                });
                await restricted.establishConnection();
                try {
                    const err: any = await restricted.createSchema(DENIED_SCHEMA).then(
                        () => { throw new Error("createSchema resolved for a login without create rights"); },
                        (e) => e,
                    );
                    expect(err.code).toBe(EXPECTED_CODE[config.sqlDialect]);
                    expect(err.message).toContain(DENIED_SCHEMA);
                    expect(err.message).toContain(EXPECTED_CODE[config.sqlDialect]);
                } finally {
                    await restricted.closeConnection();
                }
                expect(await admin.checkSchemaExists(DENIED_SCHEMA)).toEqual({ [DENIED_SCHEMA]: false });
            });
        });
    });
