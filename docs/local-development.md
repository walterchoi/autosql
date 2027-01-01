# Local development

The `tests/docker-init` folder contains a prebuilt Docker Compose setup to run AutoSQL tools
locally. This is especially useful for integration testing or working with supported databases in
a consistent environment.

## Running the test databases

From the repository root:

```bash
npm run db:up     # starts MySQL, Postgres and SQL Server, and waits until they are healthy
npm test
npm run db:down
```

`npm run test:unit` needs no database.

## Ports

The tests create and drop tables, so the test databases have ports of their own. That way the tests
can't reach a database you already run on a standard port.

| Database   | Port  | To use another port, set    |
| ---------- | ----- | --------------------------- |
| MySQL      | 33306 | `AUTOSQL_TEST_MYSQL_PORT`     |
| Postgres   | 35432 | `AUTOSQL_TEST_PGSQL_PORT`     |
| SQL Server | 31433 | `AUTOSQL_TEST_SQLSERVER_PORT` |

Docker Compose, the tests and the benchmarks all read these variables, so set them for every command.

The tests refuse to connect to 3306, 5432 or 1433. If the server there is yours to write to, allow it
with `AUTOSQL_TEST_STANDARD_PORTS=1`.

## Using other databases

For a different host or login, copy `tests/utils/config.local.template.json` to
`tests/utils/config.local.json` and edit it. Git ignores that file. It replaces the MySQL and Postgres
settings, including their ports, so the two port variables above no longer affect the tests. SQL Server
isn't read from it.
