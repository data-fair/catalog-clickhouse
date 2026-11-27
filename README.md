# <img alt="Data FAIR logo" src="https://cdn.jsdelivr.net/gh/data-fair/data-fair@master/ui/public/assets/logo.svg" width="40"> @data-fair/catalog-clickhouse

ClickHouse plugin for the Data Fair catalogs service.

The catalog browses databases, then their tables and views, and imports each table as a CSV file.
It also publishes a Data Fair dataset as a ClickHouse table, by creating a new table or replacing an existing one.

## Configuration

| Field | Required | Description |
|-------|----------|-------------|
| `url` | yes | HTTP(S) endpoint of ClickHouse. `http://host:8123` over HTTP, `https://host:8443` on ClickHouse Cloud. Credentials must not be in the URL. |
| `username` | no | ClickHouse user. `default` when empty. |
| `password` | no | Password of the user. Empty when the user has none. |
| `database` | no | Restricts the catalog to this database: listing, imports, publications and deletions refuse any other database. Otherwise every accessible database is listed. |
| `dataFairApiKey` | no | Data Fair API key, only used to publish private datasets. Empty to publish public datasets only. |

The password and the API key are stored as secrets and masked (`********`) in the configuration.

The URL is chosen by the user: connections to non public addresses (loopback, private networks, link-local…) are refused (SSRF protection of `@data-fair/lib-node`). A legitimate server on a private network must be added to the `SSRF_PUBLIC_IPS` environment variable of the catalogs service.

## Import

- Navigation: database → tables and views → CSV import.
- The search filters the current level by name.
- Hidden: system databases, temporary tables, inner tables of materialized views (`.inner*`), and the technical tables of a running or interrupted publication (`__df_tmp_*`, `__df_old_*`).
- ClickHouse columns are mapped to the data-fair schema: integers up to 64 bits, floats and decimals, booleans, dates, date-times, strings. 128 and 256 bits integers are imported as strings. Complex types (Array, Map, Tuple, JSON, Variant, Dynamic…) are imported as JSON strings. Nested columns are split by ClickHouse into `n.a`, `n.b`… and imported as JSON arrays. `EPHEMERAL` columns cannot be read and are skipped.
- Field keys are escaped like data-fair escapes CSV headers (lower case, `_` separators): `ID` becomes `id`, `Prix €` becomes `prix_euro`. When two columns escape to the same key (`A B` and `a_b`) or a name escapes to nothing (`日本`), the column is renamed in the CSV header (`a_b_2`, `column_5`), and the original name stays in `x-originalName`.
- The export uses the `JSONEachRow` format rather than the native ClickHouse CSV: one value per column, NULLs preserved, ISO 8601 date-times in UTC. A server error raised while the rows are streamed fails the import on every supported version, instead of leaving a truncated file:
  - up to 25.10, ClickHouse writes the error as a last `{"exception": "..."}` row, which the plugin detects;
  - from 25.11, the client reports it, or the server closes the connection; the error then names the query to look for in `system.query_log`.

## Publication

Two actions are available:

- **Create a table**: creates a table in the selected database. Its name is derived from the dataset slug; a `_2`, `_3`… suffix is added when the name is taken.
- **Replace a table**: replaces the selected table.

The lines are read from the dataset's Data Fair API (`/lines`, pages of 5 000 lines, each page retried on network errors, truncated bodies, 429 and 5xx answers), then inserted into a temporary `MergeTree` table, in batches of up to 100 000 lines (or 16 MB) while the next pages are read. The table is swapped into place only once every line is inserted: a failed publication never touches the previous table.

When replacing, the swap uses `EXCHANGE TABLES`, which is atomic on Atomic and Replicated databases (the default engines, and ClickHouse Cloud), then drops the replaced table. Databases that do not support it (`Ordinary`…) fall back on a double `RENAME`, which leaves a short window without the table.

Field keys are normalized to valid ClickHouse column names: accents removed, non alphanumeric characters replaced by `_`, duplicates suffixed. Data Fair calculated fields (e.g. `_geopoint`) are not published. Multi-valued fields (with a separator) are published as strings (`"2021; 2022"`). Date-times are stored as `DateTime64(3, 'UTC')`.

The API key is only sent to the origin of the dataset: redirections are refused when a key is set, and the `next` links must stay on the same origin.

To publish a private dataset, set `dataFairApiKey` with a key that can read the dataset. Without a key, the dataset must be publicly readable.

**Deleting a publication drops its table** (the catalogs service turns a creation into a replacement after the first run), including a table that existed before and was replaced by the publication. Deleting the catalog together with its publications drops all of them.

## Requirements

- A ClickHouse user that can read `system.databases`, `system.tables` and `system.columns`, and `SELECT` the tables to import.
- For publications: `CREATE TABLE`, `INSERT`, `RENAME TABLE` / `EXCHANGE TABLES` and `DROP TABLE` on the target database.
- ClickHouse 24.8 or newer (supported by `@clickhouse/client` 1.x).
- On ClickHouse Cloud, allow HTTP(S) access from the catalogs service.

## Known limitations

- ClickHouse has no schema level: the tree is database → table.
- No pagination in the plugin: the whole current level is returned, like the other SQL connectors.
- Publications neither create nor replace databases (no folder action).
- Replacing a table drops the previous one: its engine, sorting key, TTL, grants and comment are lost, and the views and tables that depend on it must be recreated.
- On a self-hosted cluster, the published table is a plain `MergeTree` on the node behind the URL (no `ON CLUSTER`). ClickHouse Cloud converts it to `SharedMergeTree` itself.
- `metadata_modification_time` is used as the update date: it is the last change of the schema, not of the data.
- Field names are normalized for ClickHouse; the original names are not kept in the published table.
- A table whose name contains `/` cannot be addressed by the `database/table` id of the catalog.

## Tests

`npm test` runs the unit tests (mocked ClickHouse client) and the integration tests of `test-it/test-clickhouse-integration.ts` against real ClickHouse servers (24.8 and 26.8, `test-it/docker-compose.yml`). The integration tests start and stop the containers themselves, and are skipped when Docker is not available.
