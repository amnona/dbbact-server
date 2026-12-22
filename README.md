![image](https://github.com/amnona/dbbact-server/assets/5832946/f7f670cd-f9d9-4762-9471-b305fc52b081)

<b>The dbBact paper has been published: [Nucleic Acids Research 2023](https://doi.org/10.1093/nar/gkad527)</b>

# dbBact-server

This is the REST-API server code for the [dbBact](http://dbbact.org) open microbiome knowledge-base.

The main dbBact server is running at: [dbbact.org](http://dbbact.org).

The dbBact API is available at: api.dbbact.org

API documentation is available at: [api.dbbact.org/docs](http://api.dbbact.org/docs)

Example notebooks for using the dbBact REST-API are available at: [github.com/amnona/dbbact-examples](https://github.com/amnona/dbbact-examples)

dbBact is used by the [Calour microbiome analysis tool](https://github.com/biocore/calour)

The dbBact message forum is now live at: [dbbact.boards.net](https://dbbact.boards.net)

## Installation:
> [!WARNING]
> We strongly recommend using the main running dbBact server (api.dbbact.org).
>
> By locally installing dbBact, the local installation will not be synchronized with the main dbBact server.

However, you may want to locally install dbBact in order to test new functions, or to run local queries.

1. dbBact server interfaces with a postgres SQL database containing the actual data. We recommend postgres 15 or higher (the database files in `database/` were dumped from postgres 15). postgres can be obtained [here](https://www.postgresql.org/).

2. Create the dbBact conda environment and install the needed packages (gunicorn and setproctitle are used to run the server; it can also run directly with flask, but not for production):
```
conda create -n dbbact python=3.12

conda activate dbbact

pip install flask flask-login flask-selfdoc psycopg2-binary requests networkx gunicorn setproctitle
```

3. Clone the dbbact github repository
```
git clone https://github.com/amnona/dbbact-server.git
```

4. change to the dbbact-server directory and install locally
```
cd dbbact-server

pip install -e .
```

5. Create the dbbact users and databases, and load the database template to postgres
```
psql -U postgres < database/setup.psql

gunzip -c database/dbbact_cleaned.sql.gz | psql -U postgres -d dbbact
```
(Password for dbbact is magNiv)

The template database contains the ontologies, lookup tables, primer regions and the anonymous user (`na`), but no experiments, sequences or annotations.

Alternatively, to erase the current dbbact database and start from the template, use:
```
dropdb -U postgres dbbact

createdb -U postgres -O dbbact dbbact

gunzip -c database/dbbact_cleaned.sql.gz | psql -U postgres -d dbbact
```

Full dbBact database snapshots are available [here](https://dbbact.org/download)

6. Set the dbbact server environment flag to specify which database to use:
```
export DBBACT_SERVER_TYPE="main"
```
Possible values are `main` (database `dbbact`), `develop` (database `dbbact_develop`), `test` (database `dbbact_test`), and `its-main` / `its-develop` (the ITS databases).
The postgres connection details for each server type are set in `dbbact_server/db_access.py`, and can be overridden using the `DBBACT_POSTGRES_HOST`, `DBBACT_POSTGRES_PORT`, `DBBACT_POSTGRES_DATABASE`, `DBBACT_POSTGRES_USER` and `DBBACT_POSTGRES_PASSWORD` environment variables.

7. run locally:
NOTE: the default port for dbbact-server should be 5001
```
gunicorn 'dbbact_server.Server_Main:gunicorn(debug_level=5, seq_trans_api=None)' -b 127.0.0.1:5001 --workers 4 --name=dbbact-rest-api --timeout 300 --reload
```
`seq_trans_api=None` turns off the [sequence translator](https://github.com/amnona/dbbact-sequence-translator), which links sequences from different primer regions. If you run the sequence translator, omit it (the default address is http://127.0.0.1:5021 for the `main` server type). If the sequence translator is enabled but not running, the server logs a warning and returns only exact sequence matches.

To check that the server is working, open http://127.0.0.1:5001/stats/stats
