# library_updater

The updater downloads Flibusta's dumps into a private temporary directory under
`DATA_DIR` and loads them into private PostgreSQL staging schemas. Its database
role needs `CREATE` on the database for per-run staging schemas, in addition
to the existing DDL/DML permissions. Upon a hard kill, `library_staging_<id>`
schemas and `library-staging-*` directories can remain; remove them only after
confirming that the corresponding updater run is no longer active.

The following optional settings control merge and download safety:

| Variable | Default | Meaning |
| --- | --- | --- |
| `ALLOWED_LANGS` | `ru,be,uk` | Comma-separated primary language codes (two or three ASCII letters). |
| `MIN_STAGING_RATIO` | `0.5` | Minimum incoming and retained fraction of previous live books and link rows. |
| `ALLOW_MASS_DELETE` | `false` | Explicitly bypass the live-book reduction guard for an intentional language or catalog reduction. Does not bypass link guards. |
| `MAX_DECOMPRESSED_FILE_BYTES` | `8589934592` | Maximum decompressed size of one dump file. |
| `MAX_DECOMPRESSED_RUN_BYTES` | `34359738368` | Shared decompressed byte budget for all files, including failed download attempts. |
| `MAX_DUMP_LINE_BYTES` | `16777216` | Maximum UTF-8 line size in bytes, including its line ending. |

The `id` of the latest successful `catalog_updates` row for `flibusta` is the
published generation: the row becomes successful in the same transaction as
the catalog merge. `meilie_updater` checks this generation independently of
webhook delivery. If the services use different PostgreSQL roles, grant the
indexer read access to this updater-owned table.
