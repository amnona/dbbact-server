# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

The Flask REST-API server for dbBact, a microbiome knowledge base (api.dbbact.org; public API docs are served at `/docs`). Clients (the Calour plugin, the website, q2-dbbact, dbbact-examples) talk only to this API. The API sits on a PostgreSQL database. Sibling repos live under `~/git/`, for example `dbbact-sequence-translator`, `dbbact-website` and `dbbact-calour`.

## Running

The local run scripts use the conda env `dbbact2` (Python 3.12). Dependencies are not pinned (`requirements.txt` is empty). The main ones are flask, flask-login, **flask_selfdoc** (not flask-autodoc, which the README still mentions), psycopg2, requests, gunicorn and setproctitle. Install the package with `pip install -e .`.

```bash
# local server against the main-type DB, port 7001 (see run_server_local.sh)
export DBBACT_SERVER_TYPE="main"
gunicorn 'dbbact_server.Server_Main:gunicorn(debug_level=2)' -b 0.0.0.0:7001 --workers 1 --timeout 300 --reload

# ITS variant (run_server_its_local.sh), port 7005
gunicorn 'dbbact_server.Server_Main:gunicorn(debug_level=1, server_type="its-main")' -b 0.0.0.0:7005 --workers 1 --timeout 300 --reload
```

You can pass these arguments to `gunicorn(...)`: `server_type`, `pg_host`, `pg_port`, `pg_db`, `pg_user`, `pg_pwd`, `seq_trans_api`, `debug_level`. Setting `seq_trans_api=None` turns off the sequence translator.

### Server types and DB config

`db_access.connect_db()` hard-codes the credentials for each server type: `main` → db/user `dbbact`, `develop` → `dbbact_develop`, `test` → `dbbact_test`, `its-main` → `dbbact_its`, `its-develop` → `dbbact_its_develop`. Values in the environment variables `DBBACT_SERVER_TYPE`, `DBBACT_POSTGRES_{HOST,PORT,DATABASE,USER,PASSWORD}` and `DBBACT_SEQUENCE_TRANSLATOR_ADDR` override them (`Server_Main.set_env_params`). The translator address is resolved in this order: the `seq_trans_api` argument (`None` disables the translator), then `DBBACT_SEQUENCE_TRANSLATOR_ADDR`, then the server-type default (5021 for main/its, 5022 for develop, 5023 for test). The resolved address is logged at startup.

Database bootstrap files are in `database/`. `setup.psql` creates the `dbbact` and `dbbact_develop` users and DBs. Then load the template with `gunzip -c database/dbbact_cleaned.sql.gz | psql -U postgres -d dbbact`. This plain-SQL dump from PG 15 takes about 40 s to load. It creates all 22 tables and the pgcrypto/pg_trgm extensions, and it holds the ontologies, lookup tables, primers and the `na` user, but no experiments, sequences or annotations. `schema-dbbact.sql` is the same schema with no data. `dbbact-export.psql` is a 2019 dump and is out of date: it has no `AnnotationFlagsTable`, which current code requires.

## Tests

There is no pytest suite. `test/test_server.py` is an integration script. It starts its own gunicorn (`server_type="test"`, `seq_trans_api=None`, default `127.0.0.1:5002`), calls the endpoints over HTTP and checks the results with small assert helpers.

```bash
cd test   # the script uses paths relative to test/
./test_dbbact_server.sh [POSTGRES_BIN_DIR/] [127.0.0.1:5002]
```

`test_dbbact_server.sh` drops and recreates the `dbbact_test` DB, loads the schema from the outdated `database/dbbact-export.psql` (see above), seeds the lookup tables (the `na` user with id 0, annotation types, detail types, agent and method types) and then runs `test_server.py`. The tests check specific ids (for example, user id 1 and expId 2), so they only pass on a freshly recreated DB. Running a single test is not supported. To test one thing, edit or comment out parts of `test_server()`. There is no lint config; CI only runs CodeQL.

## Architecture

**Request lifecycle** (`dbbact_server/Server_Main.py`):
- Each request opens a fresh psycopg2 connection with a `DictCursor` and stores it in `g.con`/`g.cur` (`before_request`). `teardown_request` closes it.
- `g.seq_translate_api` holds the sequence-translator URL, or `None`.
- `after_request` adds CORS headers. On any non-200 response it also appends the contents of `dbbact-api-error-message.txt`, read from the CWD; this is how server-wide notices reach users.

**Layering.** The `*_Flask.py` files are Blueprints, one per area: Seq, Annotation, Exp, Ontology, Users, DBStats and Docs. They parse the request and call functions in the matching `db*.py` module (`dbsequences`, `dbannotations`, `dbexperiments`, `dbontology`, `dbuser`, `dbprimers`, `dbstats`, `dbidval`), which run raw SQL through `con`/`cur`. There is no ORM.

**Conventions worth matching:**
- DB-layer functions return `(err, value)`, where `err == ''` means success. Write functions take `commit=True`, so callers can batch several writes into one transaction.
- Endpoints read parameters from the JSON body, even for GET. They return `json.dumps(...)` on success and `(msg, 400)` on error. A GET with no data on a POST endpoint returns the docstring (`getdoc`) with status 400.
- Endpoint docstrings (Title/URL/Method/Data Params/Success Response) are the public API documentation. `@auto.doc()` (flask_selfdoc) collects them for `/docs`, so keep them accurate when you change an endpoint.
- Logging uses `utils.debug(level, msg)`, where 1 is debug and 10 is critical. The `debug_level` argument sets the threshold.
- Lookup tables (AnnotationTypes, MethodTypes, AgentTypes, DetailsTypes, ...) are resolved by lowercase description through `dbidval.GetIdFromDescription`. It can add missing values when `addifnone=True`.

**Auth.** Clients send `user`/`pwd` in the JSON body of every request. `load_user` (the flask-login `request_loader`) checks them against `UsersPrivateTable` (pgcrypto hashes). If the login fails, the request silently continues as the anonymous user `na` (id 0); it is not rejected. Endpoints use `current_user.user_id` to decide what the caller may see (private annotations and experiments) and edit. In the Annotation, Seq, Ontology and Exp blueprints, `@login_required` sits *above* `@route`, so it is never enforced. Even where it is placed correctly, `load_user` always returns an authenticated `User`, so it never blocks a request. Permission checks happen inside the db functions.

**Sequences.**
- Sequences are stored in lowercase in `SequencesTable` together with a `seedsequence`, their first 100 bp (`SEED_SEQ_LEN`). Shorter sequences are rejected.
- `dbsequences.GetSequenceId` finds candidates by seed and then accepts a match when the shorter of the two sequences is a prefix of the other. One query can therefore match several DB sequences.
- `no_shorter`/`no_longer` restrict matching; when both are set, only exact matches count.
- An all-digits input is treated as a Greengenes id. If `dbname` is set, the input is a SILVA/whole-seq id.
- The hot lookups use prepared statements created by `dbannotations._prepare_queries()`. Prepared statements do not persist across connections, so each request re-prepares them.

**Sequence translator.** A separate service (the `dbbact-sequence-translator` repo) links sequences from different primer regions through whole-sequence databases (SILVA). New sequences are queued for it with `POST {api}/add_sequences_to_queue`. Lookups extend the exact matches with `/get_ids_for_seqs`. All translator calls go through `dbsequences._call_seq_translator()`, which never raises. It returns `(err, response)` and uses `SEQ_TRANSLATOR_TIMEOUT` (5 s to connect, 120 s to answer).
- If the translator is down, times out or returns an error, lookups fall back to exact matches only.
- `AddSequences` still adds the sequences and logs a level-8 warning; to queue them later, run the translator's `scripts/import_all_seqs.py`.
- `get_whole_seq_taxonomy` and `get_species_seqs` return a 400 error, since only the translator has that data.
- `/add_sequences_to_queue` replies with plain text (`ok`), not JSON, so it is called with `parse_json=False`.

Pass `seq_trans_api=None` to run without the translator. An unrecognized `DBBACT_SERVER_TYPE` also turns it off.

**Ontology and annotations.**
- An annotation links an experiment, its sequences, and a list of `(detail, term)` pairs, where detail is `all`/`high`/`low`.
- When an annotation is added, `AddAnnotationParents` writes every ontology ancestor of every term into `AnnotationParentsTable`. It also increments the denormalized counters on `OntologyTable` (`seqCount`, `annotationCount`, `annotation_neg_count`). `update_counts_for_annotation_delete` decrements them when an annotation is deleted.
- Any code path that adds, removes or edits annotations or their sequences must keep these counters consistent.
- Term enrichment and term-pair logic live in `dbontology.py` and `term_pairs.py`.

## Background jobs and maintenance scripts

- `dbbact_jobs/run_bg_jobs.py` loops nightly, running at 23:00. It runs each script in its `commands` dict as a subprocess against the DB: `update_seq_taxonomy` (RDP), `update_seq_hash`, `update_term_info`, `update_seq_translator` (`update_whole_seq_db.py`) and `update_seq_counts`. Pass per-job options as `-p job:param:value`. Each job writes to `log-<job>.txt`. To stop the loop, create a file named `stop.run_bg_jobs` in its CWD. Example: `run_bg_scripts.default.sh`.
- `update_whole_seq_db.py` imports the `dbbact_sequence_translator` package and writes to the translator's own DB, not to dbBact's.
- `utils/` holds one-off maintenance scripts, such as adding OBO ontologies through the REST API (`add_ontology.py`, `oboparse.py`, `ontology_manager.py`) and cleaning terms or duplicates.

## Repo hygiene

- The working tree contains many large untracked files, such as DB dumps (`*.psql`), FASTA/taxonomy files, logs, notebooks and personal notes. Stage files explicitly and never use `git add -A` or `git add .`.
- Indentation differs between files. `dbbact_server/` uses 4 spaces, and most scripts in `dbbact_jobs/`, `utils/` and `test/` use tabs. Match the file you are editing.
- Versions are dates without zero padding (`YYYY.M.D`, for example `2024.8.30`). The version string is in `dbbact_server/__init__.py`. `setup.py` reads it, and the `/` page displays it. To release, run commitizen with an explicit date: `cz bump 2026.12.22`. It updates `__init__.py`, `pyproject.toml` and `CHANGELOG.md` together and creates the tag `v<version>`. Never zero-pad: commitizen normalizes versions under PEP 440, so a padded version in `__init__.py` is silently left unchanged. Plain `cz bump` without a version would produce semver-style increments of the date, so always pass the date.
