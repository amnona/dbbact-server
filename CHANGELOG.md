## v2026.12.22 (2026-12-22)

### Feat

- add `/experiments/delete_experiment`, which deletes an experiment and all its annotations if the requesting user created all of them
- add `/ontology/get_used_terms`, which lists the ontology terms used in annotations, with their synonyms and usage counts
- add the `no_shorter` and `no_longer` options to `/sequences/get_annotations`, `/sequences/get_list_annotations` and `/sequences/get_fast_annotations`
- add `database/dbbact_cleaned.sql.gz`, a template database for local installs with the ontologies, lookup tables, primer regions and the anonymous `na` user, but no experiments or annotations; also add `database/schema-dbbact.sql` and `database/primers_table.sql`
- add the `find_empty` command to `utils/ontology_manager.py`, which lists ontology terms with an empty description

### Fix

- use DBBACT_SEQUENCE_TRANSLATOR_ADDR instead of overriding it
- fall back to no translation when the sequence translator is unavailable
- `gunicorn(pg_pwd=...)` now sets the database password (it was set to the `pg_user` value)
- `/annotations/add` rejects an annotation in which the same ontology term appears more than once, and its error messages say why a term could not be added
- `/users/register_user` returns an error when `user` or `pwd` is missing or empty
- `dbbact_jobs/update_whole_seq_db.py` runs on Python 3.11 and later

### Perf

- `dbbact_jobs/update_whole_seq_db.py` bulk-loads the sequence matches into the translator database, instead of writing them one row at a time

### Docs

- update the README installation instructions: Python 3.12, the current dependencies, the template database and the valid `DBBACT_SERVER_TYPE` values
- versions are now dates without zero padding (`YYYY.M.D`); release with `cz bump <date>`

## v2024.8.30 (2024-08-30)

## v1.0.0 (2023-05-23)

### Refactor

- add github actions scripts for autmoatic relase and publish
- add github actions for automatic publishing
