#!/usr/bin/env python

''' Update the AnnotationParentsTable and the corresponding sequence counts
use it after adding/updating/changing an ontology in dbbbact
'''

import sys
import argparse
import setproctitle

from dbbact_server import db_access, dbannotations
from dbbact_server.utils import debug, SetDebugLevel

__version__ = "1.1"


def update_ontology_parents_overwrite(con, cur):
    '''Recalculate AnnotationParentsTable and the OntologyTable counts (seqCount, annotationCount, annotation_neg_count, exp_count) for all annotations

    All the calculations are done inside postgres using a small number of queries on entire tables (instead of queries for each annotation/term),
    and only the ontology terms with modified counts are updated, so it is fast also for large ontologies (i.e. gaz).
    Everything is done in one transaction, so if it fails the database is not changed.

    Parameters
    ----------
    con, cur: dbBact psycopg2 database connection and cursor
    '''
    debug(4, 'updating parents for all terms/ontologies')
    # more memory for the sorts/joins/index creation (for this transaction only)
    cur.execute("SET LOCAL work_mem='256MB'")
    cur.execute("SET LOCAL maintenance_work_mem='512MB'")

    cur.execute('SELECT COUNT(*) FROM AnnotationsTable WHERE seqCount=0')
    num_no_seqs = cur.fetchone()[0]
    if num_no_seqs > 0:
        debug(5, 'WARNING: %d annotations have no sequences in AnnotationsTable' % num_no_seqs)

    # Get all the parents (in all levels) for each term used in an annotation.
    # The parents of a term include the term itself, and also all the terms with the same term_id (and their parents).
    # NOTE: UNION (and not UNION ALL) removes duplicates, so it stops also if there is a circle in the ontology tree
    debug(4, 'getting the parents for all terms used in annotations')
    cur.execute('''
        CREATE TEMP TABLE tmp_term_parents ON COMMIT DROP AS
        WITH RECURSIVE used_terms AS (
            SELECT DISTINCT idontology AS id FROM AnnotationListTable
        ), parents(id, parent_id) AS (
            (SELECT id, id FROM used_terms
            UNION
            SELECT used_terms.id, same_term.id FROM used_terms
                JOIN OntologyTable ON OntologyTable.id = used_terms.id
                JOIN OntologyTable same_term ON same_term.term_id = OntologyTable.term_id
                WHERE OntologyTable.term_id <> '')
            UNION
            SELECT parents.id, tree.ontologyParentId FROM parents
                JOIN OntologyTreeStructureTable tree ON tree.ontologyId = parents.parent_id
        )
        SELECT id, parent_id FROM parents''')
    debug(4, 'found %d term-parent pairs' % cur.rowcount)
    cur.execute('ANALYZE tmp_term_parents')

    # DISTINCT since several terms in the same annotation can share a parent
    debug(4, 'calculating the parents for each annotation')
    cur.execute('''
        CREATE TEMP TABLE tmp_annotation_parents ON COMMIT DROP AS
        SELECT annotation_parents.idannotation, annotation_parents.annotationdetail, OntologyTable.description AS ontology, OntologyTable.term_id FROM (
            SELECT DISTINCT AnnotationListTable.idannotation, LOWER(AnnotationDetailsTypesTable.description) AS annotationdetail, tmp_term_parents.parent_id
            FROM AnnotationListTable
            JOIN AnnotationDetailsTypesTable ON AnnotationDetailsTypesTable.id = AnnotationListTable.idannotationdetail
            JOIN tmp_term_parents ON tmp_term_parents.id = AnnotationListTable.idontology
        ) annotation_parents
        JOIN OntologyTable ON OntologyTable.id = annotation_parents.parent_id''')
    cur.execute('ANALYZE tmp_annotation_parents')
    cur.execute("SELECT DISTINCT annotationdetail FROM tmp_annotation_parents WHERE annotationdetail NOT IN ('all', 'high', 'low')")
    for cres in cur:
        debug(6, 'annotation detail type %s not recognized' % cres['annotationdetail'])

    debug(4, 'calculating the counts for each term')
    cur.execute('''
        CREATE TEMP TABLE tmp_term_counts ON COMMIT DROP AS
        SELECT parents.term_id,
            COALESCE(SUM(AnnotationsTable.seqcount), 0)::integer AS seqcount,
            (COUNT(*) FILTER (WHERE parents.annotationdetail IN ('all', 'high')))::integer AS annotationcount,
            (COUNT(*) FILTER (WHERE parents.annotationdetail = 'low'))::integer AS annotation_neg_count,
            COUNT(DISTINCT AnnotationsTable.idexp)::integer AS exp_count
        FROM tmp_annotation_parents parents
        JOIN AnnotationsTable ON AnnotationsTable.id = parents.idannotation
        GROUP BY parents.term_id''')
    debug(4, 'found counts for %d terms' % cur.rowcount)
    cur.execute('ANALYZE tmp_term_counts')

    # Update only the terms where the counts changed, since most of the terms are not used in any annotation
    # (updating all the terms is very slow)
    debug(4, 'updating the counts in OntologyTable')
    cur.execute('''
        UPDATE OntologyTable SET
            seqcount = new_counts.seqcount,
            annotationcount = new_counts.annotationcount,
            annotation_neg_count = new_counts.annotation_neg_count,
            exp_count = new_counts.exp_count
        FROM (
            SELECT terms.id,
                COALESCE(counts.seqcount, 0) AS seqcount,
                COALESCE(counts.annotationcount, 0) AS annotationcount,
                COALESCE(counts.annotation_neg_count, 0) AS annotation_neg_count,
                COALESCE(counts.exp_count, 0) AS exp_count
            FROM OntologyTable terms LEFT JOIN tmp_term_counts counts ON counts.term_id = terms.term_id
        ) new_counts
        WHERE OntologyTable.id = new_counts.id
            AND (OntologyTable.seqcount, OntologyTable.annotationcount, OntologyTable.annotation_neg_count, OntologyTable.exp_count)
            IS DISTINCT FROM (new_counts.seqcount, new_counts.annotationcount, new_counts.annotation_neg_count, new_counts.exp_count)''')
    debug(4, 'updated the counts of %d terms' % cur.rowcount)

    # Replace AnnotationParentsTable last, since it is locked from here until the commit.
    # It is faster to create the indices after filling the table
    debug(4, 'replacing AnnotationParentsTable')
    cur.execute('TRUNCATE TABLE AnnotationParentsTable')
    for cindex in ['idannotation', 'ontology', 'term_id']:
        cur.execute('DROP INDEX IF EXISTS annotationparentstable_%s_idx' % cindex)
    cur.execute('''
        INSERT INTO AnnotationParentsTable (idAnnotation, annotationDetail, ontology, term_id)
        SELECT idannotation, annotationdetail, ontology, term_id FROM tmp_annotation_parents ORDER BY idannotation''')
    num_added = cur.rowcount
    debug(4, 'creating the indices for AnnotationParentsTable')
    for cindex in ['idannotation', 'ontology', 'term_id']:
        cur.execute('CREATE INDEX annotationparentstable_%s_idx ON AnnotationParentsTable (%s)' % (cindex, cindex))

    debug(4, 'committing')
    con.commit()
    # update the query planner statistics
    cur.execute('ANALYZE AnnotationParentsTable')
    con.commit()
    debug(4, 'added %d annotation parents' % num_added)


def update_ontology_parents(con, cur, overwrite=True, ontology=None):
    '''
    Fill the database AnnotationParentsTable

    Parameters
    ----------
    con, cur: dbBact psycopg2 database connection and cursor
    overwrite : bool (optional)
        True (default) to recalculate the parents and counts for all annotations (see update_ontology_parents_overwrite()), False to add parents only to annotations without parents
    ontology: str or None (optional)
        if None, update all ontologies. Otherwise, update only terms from the given ontology
    '''
    debug(4, 'updating ontology parents')
    if ontology is not None:
        raise ValueError('ontology specific operation not supported yet!')
    if overwrite:
        update_ontology_parents_overwrite(con, cur)
        return

    skipped = 0
    added = 0
    all_parents_dict = {}
    # iterate over all annotations
    cur.execute('SELECT id,seqCount from AnnotationsTable')
    annotations = cur.fetchall()
    debug(4, 'updating AnnotationParentsTable for %d annotations' % len(annotations))
    for cres in annotations:
        cid = cres[0]
        # if cid != 2305:
        #   continue
        cseqcount = cres[1]
        if cseqcount == 0:
            debug(5, 'WARNING: annotation %d has no sequences in AnnotationsTable' % cid)

        # don't add parents to entries already in the table
        cur.execute('SELECT idAnnotation from AnnotationParentsTable WHERE idAnnotation=%s', [cid])
        if cur.rowcount > 0:
            skipped += 1
            continue

        err, annotationdetails = dbannotations.get_annotation_details_termids(con, cur, cid)
        if err:
            debug(6, 'error: %s' % err)
            continue
        debug(3, 'adding annotation %d (%d)' % (cid, added))
        dbannotations.AddAnnotationParents(con, cur, cid, annotationdetails, numseqs=cseqcount, all_parents_dict=all_parents_dict, commit=False)
        added += 1

    debug(4, 'committing')
    con.commit()
    debug(4, 'added %d, skipped %d' % (added, skipped))


def main(argv):
    parser = argparse.ArgumentParser(description='Update the AnnotationParentsTable after changing ontologies. version ' + __version__, formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument('--port', help='postgres port', default=5432, type=int)
    parser.add_argument('--host', help='postgres host', default=None)
    parser.add_argument('--database', help='postgres database', default='dbbact')
    parser.add_argument('--user', help='postgres user', default='dbbact')
    parser.add_argument('--password', help='postgres password', default='magNiv')
    parser.add_argument('--proc-title', help='name of the process (to view in ps aux)')
    parser.add_argument('--debug-level', help='debug level (1 for debug ... 9 for critical)', default=2, type=int)
    parser.add_argument('--ontology', help='ontology to update parents for (empty to update all')
    parser.add_argument('--redo-all', help='recalculate for all ontologies/terms. This is also the default, so the flag has no effect (kept for backwards compatibility)', action='store_true')
    args = parser.parse_args(argv)

    SetDebugLevel(args.debug_level)
    # set the process name for ps aux
    if args.proc_title:
        setproctitle.setproctitle(args.proc_title)

    con, cur = db_access.connect_db(database=args.database, user=args.user, password=args.password, port=args.port, host=args.host)
    update_ontology_parents(con, cur, ontology=None if args.redo_all else args.ontology)


if __name__ == "__main__":
    main(sys.argv[1:])
