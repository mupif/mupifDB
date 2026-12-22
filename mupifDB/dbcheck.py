"""
Check that the documents of a MuPIF database validate against :mod:`mupifDB.models`.

The models refuse unknown keys (``extra='forbid'`` of :class:`~mupifDB.models.StrictBase`), so a document with a key
its model does not declare cannot be read by the API. Run this on a copy of a database before deploying a version
which changes the models::

    python -m mupifDB.dbcheck mongodb://localhost:27017 MuPIF

It reads only. It prints every problem (collection, key, error, how many documents, an example ``_id``) and exits
with status 1 if there is one. The test fixtures run it on the databases the tests wrote (see ``conftest.py``), so
code which writes keys the models do not declare fails the tests.
"""

import collections
import sys
from typing import Dict, Iterable, List, NamedTuple, Optional, Type

import pydantic

from . import models

#: collection -> the model its documents are read with
COLLECTIONS: Dict[str, Type[pydantic.BaseModel]] = {
    'UseCases': models.UseCase_Model,
    'Workflows': models.Workflow_Model,
    'WorkflowsHistory': models.Workflow_Model,
    'WorkflowExecutions': models.WorkflowExecution_Model,
    'IOData': models.IODataRecord_Model,
    'Models': models.ModelPackage_Model,
    'fs.files': models.GridFSFile_Model,
    'Settings': models.Settings_Model,
}


class Problem(NamedTuple):
    """Documents of one collection failing validation in the same way."""
    #: the collection
    collection: str
    #: where in the document, as pydantic gives it (e.g. ``Models.0.Module``)
    loc: str
    #: pydantic's error type (e.g. ``extra_forbidden``)
    type: str
    #: pydantic's message
    msg: str
    #: number of documents
    count: int
    #: ``_id`` of one of them
    example: str

    def __str__(self):
        return f'{self.collection}: {self.loc}: {self.msg} [{self.type}] in {self.count} document(s), e.g. _id={self.example}'


def checkCollection(coll, model: Type[pydantic.BaseModel], name: Optional[str] = None, types: Optional[Iterable[str]] = None) -> List[Problem]:
    """
    Validate every document of the collection *coll* with *model*.

    :param coll: a :class:`pymongo.collection.Collection`
    :param model: the model of its documents
    :param name: the collection's name in the report (default: ``coll.name``)
    :param types: report only these pydantic error types (e.g. ``{'extra_forbidden'}``); default: all
    :return: the problems found, grouped by location and error type (list indices are kept: they tell which item of
             a list fails)
    """
    name = name or coll.name
    found: Dict[tuple, list] = collections.OrderedDict()
    for doc in coll.find():
        try:
            model.model_validate(doc)
        except pydantic.ValidationError as e:
            for err in e.errors():
                if types is not None and err['type'] not in types:
                    continue
                key = ('.'.join(str(l) for l in err['loc']), err['type'], err['msg'])
                found.setdefault(key, [0, str(doc.get('_id'))])[0] += 1
    return [Problem(name, loc, typ, msg, n, ex) for (loc, typ, msg), (n, ex) in found.items()]


def checkDatabase(db, collections: Optional[Iterable[str]] = None, types: Optional[Iterable[str]] = None) -> List[Problem]:
    """
    Validate the documents of the collections of :data:`COLLECTIONS` which exist in *db*.

    :param db: a :class:`pymongo.database.Database`
    :param collections: names of collections to check (default: all of :data:`COLLECTIONS`)
    :param types: report only these pydantic error types (see :func:`checkCollection`)
    :return: the problems found (empty: all documents validate)
    """
    present = set(db.list_collection_names())
    ret = []
    for name in (collections or COLLECTIONS):
        if name in present:
            ret += checkCollection(db[name], COLLECTIONS[name], name, types=None if types is None else set(types))
    return ret


def main(argv=None):
    """Command line: ``python -m mupifDB.dbcheck [MONGODB_URI [DATABASE]]`` (default ``mongodb://localhost:27017``, ``MuPIF``)."""
    import pymongo
    argv = sys.argv[1:] if argv is None else argv
    if any(a in ('-h', '--help') for a in argv) or len(argv) > 2:
        print(main.__doc__)
        return 2
    uri = argv[0] if argv else 'mongodb://localhost:27017'
    dbName = argv[1] if len(argv) > 1 else 'MuPIF'
    client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=20000)
    try:
        problems = checkDatabase(client[dbName])
    finally:
        client.close()
    for p in problems:
        print(p)
    print(f'{len(problems)} problem(s) in database {dbName}')
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main())
