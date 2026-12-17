# Output Mapping

Output mapping library for Keboola Runner and Workspaces. Processes component outputs and uploads them to Keboola Storage API.

**Tables:**
- Local staging: Uploads tables as gzipped CSV files to Storage API
  - Slicing: Large CSV files are automatically split into multiple compressed chunks for parallel upload (via external slicer binary)
    - Requires: `output-mapping-slice` feature flag, default CSV format (`,` delimiter, `"` enclosure), no custom `columns` mapping
    - Sliced files must have `columns` or `schema` specified in configuration
- Workspace staging (Snowflake/BigQuery): Loads tables directly from workspace database objects (no file upload, no slicing)
- Direct-grant tables (`unload_strategy: direct-grant`): written by the component straight into Storage, so there is no load job. Output mapping refreshes their metadata through the workspace unload endpoint (`only-direct-grants`), including for a failed job - like a `write_always` table. A job which never calls `uploadTables()` (e.g. a terminated job) must call `TableLoader::refreshDirectGrantMetadata()` instead.
- Failed job (`isFailedJob`): only `write_always` tables are written, and a table which cannot be written is skipped with a warning instead of failing the output mapping.
- Descriptions: Table and column descriptions (`description`, `schema[].description` or `KBC.description` metadata) are stored in the native Storage description field. A table created by the run always gets its description; on an existing table the description is only stored when the table's `isDescriptionSystemManaged` flag is set, so a description managed by the user is never overwritten.
- Partition-aware import: `partition_aware_import: true` sends `partitionAwareImport` to the Storage API import, which limits incremental BigQuery deduplication to the destination partitions present in the imported rows. Omitted or `false` sends nothing.
- Import method: `import_method` (`auto`, `single_statement` or `multi_statement`) sends `importMethod` to the Storage API import and selects how Snowflake writes the destination table. An omitted or `null` key is normalized to `auto`, the platform default, which sends nothing. An explicit `single_statement` or `multi_statement` on a non-Snowflake bucket makes the import fail with a 400. The key has no effect on direct-grant tables (there is no import) and on a table created by its first load from a file without known columns (Storage creates it with `create-async`, which does not take the option).
- Partitioning and clustering (BigQuery only): `time_partitioning` (`type`, optional `field`, `expiration_ms`), `range_partitioning` (`field`, `range.start/end/interval`) and `clustering` (`fields`) are sent with the table definition when output mapping creates the table; only one of the two partitionings can be set. A value in the configuration overrides the manifest. An existing table is never altered: when its layout differs from the requested one, a warning is logged and the table is loaded as before. A table whose columns are unknown (no `columns`/`schema`) fails with a user error. On another backend the keys are not sent and a warning is logged. For a `direct-grant` table the keys are ignored with a warning.
- Policy tags (BigQuery only): `policy_tags` is an optional map of column name to BigQuery policy tag resource name (`{"email": "projects/<p>/locations/<l>/taxonomies/<t>/policyTags/<id>"}`). Output mapping applies the tags through Storage before the table is loaded: a new table is created with them, a column added by the run is added with its tag, and a column of an existing table without the tag or with a different one gets the configured tag (a replaced tag is logged as a warning). For an existing table the configured tags are sent on every load, because only Storage can compare them with the current state of the table; an unchanged tag changes nothing. When Storage cannot check them because of a server error and the tags it last recorded match the configuration, a warning is logged and the load continues. A tag is never removed: a column left out of the map keeps its tag. Every key must name a column of the table; a column the table does not have yet must be declared in `schema` or `columns`. On an existing table the keys match column names case-insensitively; a table created from a file or workspace object without `schema` or `columns` needs the exact column name, case included (for a CSV, the normalized header). When Storage refuses a tag (another backend, a project without policy-tag assignment, a tag outside the configured taxonomy), the job fails and nothing is loaded, but structure changes made before the refusal stay. A table created without its tags is dropped and the job fails. The key is only accepted in the configuration: a manifest which sets it fails the job, and so does a `direct-grant` table which sets it, because its rows are written by the component. The key has no schema default, so a configuration without it never gains it.

**Files:**
- Uploads files as-is to Storage API File Storage (works with all staging types)

## Development

### Prepare local environment

Create `.env.local` file from this `.env` template and fill the required environment variables:

```shell
cp .env .env.local
```

### Prepare resources

You need to provide the following environment variables:

* `STORAGE_API_URL` - The Keboola Storage API URL (e.g., `https://connection.keboola.com`)
* `STORAGE_API_TOKEN` - A non-admin token with "Full Access" to Files, Components & Buckets and Trash
* `STORAGE_API_TOKEN_MASTER` - An admin user token from the same project (with role `admin`)

**Optional (for BigQuery-specific tests only):**
* `BIGQUERY_STORAGE_API_URL` - BigQuery Storage API URL (e.g., `https://connection.keboola.com`)
* `BIGQUERY_STORAGE_API_TOKEN` - A non-admin token with "Full Access" to Files, Components & Buckets and Trash from a project with BigQuery backend

**Optional (for the policy tag tests in `tests/PolicyTags` only; skipped when not set):**
* `POLICY_TAGS_STORAGE_API_URL` and `POLICY_TAGS_STORAGE_API_TOKEN` - Storage API URL and a token of a BigQuery project with the policy-tag feature (`bigquery-policy-tags`) and `new-native-types`
* `POLICY_TAG_A` and `POLICY_TAG_B` - two policy tags of that project's taxonomy which the project can read, in the form Storage returns them in the column definition

### Available composer commands

**Development commands:**
* `composer phpcs` - Check code style
* `composer phpcbf` - Automatically fix code style issues
* `composer phpstan` - Run static analysis

**Testing commands:**
* `composer tests` - Run tests with PHPUnit
* `composer paratests` - Run tests in parallel with Paratest

## License

MIT licensed, see [LICENSE](./LICENSE) file.
