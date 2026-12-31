"""Tests of mupifDB.dbcheck: documents checked against the models."""

import datetime

from . import dbcheck


def _execution(**kw):
    return dict(WorkflowID='w', WorkflowVersion=1, CreatedDate=datetime.datetime(2026, 12, 20), RequestedBy='x', Inputs='', Outputs='') | kw


def test_reportsUndeclaredKeys(mongo, capsys):
    'An undeclared key (a typo) is reported with its collection, location and count; valid documents are not.'
    db = mongo['dbcheck_test']
    try:
        db.WorkflowExecutions.insert_many([_execution(), _execution(Statuss='Finished'), _execution(Statuss='Failed')])
        db.UseCases.insert_one(dict(ucid='u', Description=''))
        problems = dbcheck.checkDatabase(db)
        assert [(p.collection, p.loc, p.type, p.count) for p in problems] == [('WorkflowExecutions', 'Statuss', 'extra_forbidden', 2)]
        assert dbcheck.checkDatabase(db, types={'missing'}) == []
        # the command line: problems printed, exit status 1
        assert dbcheck.main([f'mongodb://127.0.0.1:{mongo.PORT}', 'dbcheck_test']) == 1
        out = capsys.readouterr().out
        assert 'WorkflowExecutions: Statuss: Extra inputs are not permitted [extra_forbidden] in 2 document(s)' in out
        db.WorkflowExecutions.delete_many({'Statuss': {'$exists': True}})
        assert dbcheck.main([f'mongodb://127.0.0.1:{mongo.PORT}', 'dbcheck_test']) == 0
    finally:
        mongo.drop_database('dbcheck_test')


def test_gridfsFilesValidate(mongo):
    'Files stored by GridFS (with filename, as pymongo writes them) validate.'
    import gridfs
    db = mongo['dbcheck_gridfs']
    try:
        gridfs.GridFS(db).put(b'data', filename='a.txt', metadata={'parent': None})
        assert dbcheck.checkDatabase(db) == []
    finally:
        mongo.drop_database('dbcheck_gridfs')
