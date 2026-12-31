## v2026.12.31 (2026-12-31)

### Feat

- add the `/ontology/get_term_list_children` endpoint, which gets the children of each term in a list of terms. It is much faster than calling `/ontology/get_term_children` for each term. If a term name appears in several ontologies (e.g. "disease"), it returns the children from all of them, whereas `/ontology/get_term_children` uses only one

### Fix

- `/ontology/get_term_children` no longer fails when `only_annotated` is missing or is a boolean (previously only strings worked)
- show the ontology name in the "ontology name not found" error message

## v2026.12.30.1 (2026-12-30)

**After upgrading:** restart the server and then run `dbbact_jobs/update_ontology_parents.py` on each database, to correct the existing term counts in `OntologyTable` (see the fixes below). Avoid adding annotations while it runs.

### Fix

- when adding an annotation, count its "low" terms in `annotation_neg_count` instead of `annotationCount`
- `dbbact_jobs/update_ontology_parents.py` without `--redo-all` now also calculates `annotation_neg_count` and `exp_count` correctly; it gives the same results as with `--redo-all`, so the flag no longer has an effect

### Perf

- `dbbact_jobs/update_ontology_parents.py` is much faster: it calculates the annotation parents and term counts inside postgres using a few bulk queries, and updates only the terms with modified counts instead of rebuilding `OntologyTable`

## v2026.12.30 (2026-12-30)

**Before upgrading:** run `dbbact_jobs/update_term_info.py --add-parents` on each database. It creates and fills `ParentTermInfoTable`, which `/sequences/get_fast_annotations` and `/ontology/get_term_stats` now require. To keep the counts up to date, add `-p update_term_info:add-parents:` to the `run_bg_jobs.py` command.

### Feat

- the term counts from `/sequences/get_fast_annotations` (when `get_parents` is true, the default) and `/ontology/get_term_stats` now also include the annotations of all descendant terms, so general terms get higher counts than before
- add the `--add-parents` option to `dbbact_jobs/update_term_info.py`, which also counts each annotation for all the ontology ancestors of its terms, and writes these counts to the new `ParentTermInfoTable`

### Fix

- skip terms with a missing total annotations count when getting term counts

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
