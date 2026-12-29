#!/usr/bin/env python

# Update the total number of annotations and experiments each term appears in

'''Update the total number of annotations and experiments each term appears in
'''

import sys

import argparse
import psycopg2
import psycopg2.extras
import setproctitle
from collections import defaultdict

from dbbact_server import db_access
from dbbact_server.utils import debug, SetDebugLevel

__version__ = "0.9"


def get_term_and_parents(cur, term_id, parents_cache, term_name_ids):
	'''Get the ids of a term and all its parents (all levels up the ontology tree)

	The same term name can appear in several ontologies with different ids. All ids sharing a name are represented by a single id,
	so an annotation reaching the same name through several ontologies is counted only once.

	Parameters
	----------
	cur
	term_id: int
		the term id (in OntologyTable)
	parents_cache: dict of {term_id(int): set of int}
		results for terms already encountered. Checked before querying the database, and updated with new results
	term_name_ids: dict of {term name(str): term_id(int)}
		the id representing each term name. Updated with new names

	Returns
	-------
	set of int: the ids of the term and all its parents
	'''
	if term_id in parents_cache:
		return parents_cache[term_id]
	# get all the levels in one query. UNION (rather than UNION ALL) removes duplicates, so it also stops if there is a circle in the tree
	cur.execute('''
		WITH RECURSIVE parents(id) AS (
			SELECT %s::integer
			UNION
			SELECT tree.ontologyParentId FROM OntologyTreeStructureTable tree INNER JOIN parents ON tree.ontologyId=parents.id
		)
		SELECT OntologyTable.id, OntologyTable.description FROM parents INNER JOIN OntologyTable ON OntologyTable.id=parents.id''', [term_id])
	term_ids = {term_name_ids.setdefault(cres['description'], cres['id']) for cres in cur}
	parents_cache[term_id] = term_ids
	return term_ids


class TermCounts:
	'''The experiments and annotations each term appears in, separately for positive ("all"/"high") and negative ("low") terms'''
	def __init__(self):
		self.pos_exps = defaultdict(set)
		self.neg_exps = defaultdict(set)
		self.pos_anno = defaultdict(set)
		self.neg_anno = defaultdict(set)
		self.term_ids = set()

	def add(self, term_id, detail_type, exp_id, annotation_id):
		self.term_ids.add(term_id)
		# if LOWER IN
		if detail_type == 2:
			self.neg_exps[term_id].add(exp_id)
			self.neg_anno[term_id].add(annotation_id)
		else:
			self.pos_exps[term_id].add(exp_id)
			self.pos_anno[term_id].add(annotation_id)


def create_parent_term_info_table(cur):
	'''Create ParentTermInfoTable (same columns and indexes as TermInfoTable) if it does not exist'''
	cur.execute("SELECT to_regclass('ParentTermInfoTable')")
	if cur.fetchone()[0] is not None:
		return
	debug(3, 'ParentTermInfoTable does not exist. creating')
	cur.execute('CREATE TABLE ParentTermInfoTable (term text, TotalExperiments integer, TotalAnnotations integer, TermType text)')
	cur.execute('CREATE INDEX parentterminfotable_term_idx ON ParentTermInfoTable USING btree (term)')
	cur.execute('CREATE INDEX parentterminfotable_termtype_idx ON ParentTermInfoTable USING btree (TermType)')


def write_term_counts(cur, table_name, counts):
	'''Replace the contents of a term info table with new counts. Does not commit

	Parameters
	----------
	cur
	table_name: str
		'TermInfoTable' or 'ParentTermInfoTable' (inserted as is into the sql, so should not come from user input)
	counts: TermCounts
	'''
	debug(3, 'Found %d terms for %s' % (len(counts.term_ids), table_name))
	debug(2, 'deleting old %s' % table_name)
	cur.execute('DELETE FROM ' + table_name)
	debug(2, 'adding stats to %s' % table_name)
	for ctermid in counts.term_ids:
		cur.execute('SELECT description FROM OntologyTable WHERE id=%s LIMIT 1', [ctermid])
		if cur.rowcount == 0:
			debug(5, 'no term name in OntologyTable for termid %d. skipping' % ctermid)
			continue
		cterm = cur.fetchone()[0]
		for cname, exps, annotations in [(cterm, counts.pos_exps, counts.pos_anno), ('-' + cterm, counts.neg_exps, counts.neg_anno)]:
			# a term with only positive or only negative annotations still gets a row (with 0 counts) for the other one
			tot_exps = len(exps[ctermid])
			tot_anno = len(annotations[ctermid])
			# test if we already have the term in the table
			# if the term was already added (so same term name with 2 different term_ids (from 2 ontologies) in different annotations)
			# we want to agglomerate the count
			cur.execute('SELECT TotalExperiments, TotalAnnotations FROM ' + table_name + ' WHERE term=%s LIMIT 1', [cname])
			if cur.rowcount > 0:
				res = cur.fetchone()
				debug(2, 'already found %s' % cname)
				tot_exps += res[0]
				tot_anno += res[1]
				cur.execute('DELETE FROM ' + table_name + ' WHERE term=%s', [cname])
			cur.execute('INSERT INTO ' + table_name + ' (term, TotalExperiments, TotalAnnotations, TermType) VALUES (%s, %s, %s, %s)', [cname, tot_exps, tot_anno, 'single'])


def update_term_info(con, cur, add_parents=False):
	'''Recalculate TermInfoTable (number of experiments / annotations for each term), and optionally also ParentTermInfoTable

	Parameters
	----------
	con, cur
	add_parents: bool, optional
		False (default) to update only TermInfoTable (counting only the terms appearing in each annotation)
		True to update also ParentTermInfoTable, where each annotation is counted also for all the parents (in the ontology tree) of its terms.
		The table is created if it does not exist
	'''
	cur2 = con.cursor(cursor_factory=psycopg2.extras.DictCursor)
	debug(3, 'update_term_info started')
	term_counts = TermCounts()
	# used only if add_parents is True
	cur3 = con.cursor(cursor_factory=psycopg2.extras.DictCursor)
	parent_counts = TermCounts()
	parents_cache = {}
	term_name_ids = {}
	debug(2, 'processing annotations')
	# iterate all annotationes / annotationsdetails
	cur.execute('SELECT id, idexp FROM AnnotationsTable')
	for idx, cres in enumerate(cur):
		cannoid = cres['id']
		cexp = cres['idexp']
		if idx % 1000 == 0:
			debug(2, 'processing annotation %d' % cannoid)
		cur2.execute('SELECT idontology, idannotationdetail FROM AnnotationListTable WHERE idannotation=%s', [cannoid])
		for cdres in cur2:
			ctype = cdres['idannotationdetail']
			ctermid = cdres['idontology']
			term_counts.add(ctermid, ctype, cexp, cannoid)
			if add_parents:
				for cparentid in get_term_and_parents(cur3, ctermid, parents_cache, term_name_ids):
					parent_counts.add(cparentid, ctype, cexp, cannoid)

	write_term_counts(cur2, 'TermInfoTable', term_counts)
	if add_parents:
		create_parent_term_info_table(cur2)
		write_term_counts(cur2, 'ParentTermInfoTable', parent_counts)

	debug(2, 'committing')
	con.commit()
	debug(3, 'done')


def update_term_info_old(con, cur):
	cur2 = con.cursor(cursor_factory=psycopg2.extras.DictCursor)
	cur3 = con.cursor(cursor_factory=psycopg2.extras.DictCursor)

	debug(3, 'update_term_info started')
	debug(2, 'dropping old TermInfoTable')
	cur.execute('DELETE FROM TermInfoTable')
	debug(2, 'processing terms')
	cur.execute('SELECT id,description FROM OntologyTable')
	for idx, cres in enumerate(cur):
		term_exps_pos = set()
		term_exps_neg = set()
		term_annotations_pos = set()
		term_annotations_neg = set()
		ctermid = cres['id']
		cterm = cres['description']
		# get all the annotations containing this term
		cur2.execute('SELECT idannotation,idannotationdetail FROM AnnotationListTable WHERE idontology=%s', [ctermid])
		for ctres in cur2:
			ctype = ctres['idannotationdetail']
			cannotation = ctres['idannotation']

			# get more info about the annotation
			cur3.execute('SELECT idexp FROM AnnotationsTable WHERE id=%s LIMIT 1', [cannotation])
			cares = cur3.fetchone()
			cexp = cares['idexp']

			# if it's "LOWER IN cterm" it is neg
			if ctype == 2:
				term_exps_neg.add(cexp)
				term_annotations_neg.add(cannotation)
			else:
				term_exps_pos.add(cexp)
				term_annotations_pos.add(cannotation)

		cur2.execute('INSERT INTO TermInfoTable (term, TotalExperiments, TotalAnnotations,TermType) VALUES (%s, %s, %s, %s)', [cterm, len(term_exps_pos), len(term_annotations_pos), 'single'])
		cur2.execute('INSERT INTO TermInfoTable (term, TotalExperiments, TotalAnnotations,TermType) VALUES (%s, %s, %s, %s)', ['-' + cterm, len(term_exps_neg), len(term_annotations_neg), 'single'])
		if idx % 1000 == 0:
			debug(2, 'processed term %d: %s. pos exps %d, pos anno %d, neg exps %d, neg anno %d' % (idx, cterm, len(term_exps_pos), len(term_annotations_pos), len(term_exps_neg), len(term_annotations_neg)))
		if cterm == 'small village':
			debug(2, 'processed term %d: %s. pos exps %d, pos anno %d, neg exps %d, neg anno %d' % (idx, cterm, len(term_exps_pos), len(term_annotations_pos), len(term_exps_neg), len(term_annotations_neg)))

	debug(2, 'committing')
	con.commit()
	debug(3, 'done')


def main(argv):
	parser = argparse.ArgumentParser(description='Add annotation/experiment counts to all dbbact sequences. version ' + __version__)
	parser.add_argument('--port', help='postgres port', default=5432, type=int)
	parser.add_argument('--host', help='postgres host', default=None)
	parser.add_argument('--database', help='postgres database', default='dbbact')
	parser.add_argument('--user', help='postgres user', default='dbbact')
	parser.add_argument('--password', help='postgres password', default='magNiv')
	parser.add_argument('--proc-title', help='name of the process (to view in ps aux)')
	parser.add_argument('--debug-level', help='debug level (1 for debug ... 9 for critical)', default=2, type=int)
	parser.add_argument('--add-parents', help='update also ParentTermInfoTable, where each annotation is counted also for all the parents (in the ontology tree) of its terms', action='store_true')
	args = parser.parse_args(argv)

	SetDebugLevel(args.debug_level)
	# set the process name for ps aux
	if args.proc_title:
		setproctitle.setproctitle(args.proc_title)

	con, cur = db_access.connect_db(database=args.database, user=args.user, password=args.password, port=args.port, host=args.host)
	update_term_info(con, cur, add_parents=args.add_parents)


if __name__ == "__main__":
	main(sys.argv[1:])
