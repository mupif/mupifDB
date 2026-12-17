"""
Tests of the Entity Data Model (EDM) endpoints of the REST API (mupifDB.api.main) against a throwaway MongoDB.

As in test_model_api: the API module is imported once the test MongoDB runs; authentication is
replaced by a fixed user (an admin, or a plain user where an action needs administrator rights).
The EDM database uses the example schema ``mupifDB/api/edm/dms-schema.json``.
"""

import copy
import importlib
import json
import os
import sys

import pytest

#: name of the EDM database of the tests
DB = 'edmtest'

#: the example schema (beam, cross section, concrete RVE, their states)
SCHEMA = json.load(open(os.path.join(os.path.dirname(__file__), 'edm', 'dms-schema.json')))

#: a BeamState with nested entities, an entity shared by relative links, and lists of links
STATE = {
    "beam": {
        "length": {"value": 2500, "unit": "mm"},
        "height": {"value": 20, "unit": "cm"},
        "density": {"value": 3.5, "unit": "g/cm3"},
        "cs": {
            "rvePositions": {"value": [[1, 2, 3], [4, 5, 6]], "unit": "mm"},
            "rve": {
                "origin": {"value": [5, 5, 5], "unit": "mm"},
                "size": {"value": [150, 161, 244], "unit": "um"},
                "ct": {"id": {"value": "scan-000"}},
                "materials": [
                    {"name": {"value": "mat0"}, "props": {"origin": "CZ", "year": 2018}},
                    {"name": {"value": "mat1"}, "props": {"origin": "PL", "year": 2016}},
                ],
            },
        },
    },
    "cs": ".beam.cs",
    "npointz": 2,
    "csState": [
        {"eps_axial": {"value": 344, "unit": "um/m"},
         "bendingMoment": {"value": 869, "unit": "kN*m"},
         "meta": {"tags": ["tagCommon", "tag1"]},
         "rveStates": [
             {"rve": "...beam.cs.rve", "sigmaHom": {"value": 89.5, "unit": "MPa"}},
             {"rve": "...beam.cs.rve", "sigmaHom": {"value": 81.4, "unit": "MPa"}},
         ]},
        {"eps_axial": {"value": 878, "unit": "um/m"},
         "bendingMoment": {"value": 123, "unit": "kN*m"},
         "meta": {"tags": ["tagCommon", "tag2"]},
         "rveStates": [
             {"rve": "...beam.cs.rve", "sigmaHom": {"value": 55.6, "unit": "MPa"}},
         ]},
    ],
}


@pytest.fixture(scope='module')
def api(mongo):
    """``(TestClient, main module, users)``: the API on the test MongoDB with the EDM database *DB*; ``users['admin']``, ``users['plain']``."""
    os.environ['MUPIFDB_MONGODB_PORT'] = str(mongo.PORT)
    from fastapi.testclient import TestClient
    if 'mupifDB.api.main' in sys.modules:
        main = importlib.reload(sys.modules['mupifDB.api.main'])
    else:
        import mupifDB.api.main as main
    mongo.drop_database(DB)
    users = {'admin': main.User_Model(mail='admin@test', name='a', surname='a', password='x', rights_admin=True),
             'plain': main.User_Model(mail='user@test', name='u', surname='u', password='x', rights_admin=False)}
    current = {'user': users['admin']}
    main.app.dependency_overrides[main.get_current_authenticated_user] = lambda: current['user']
    with TestClient(main.app) as client:
        client.current = current
        r = client.post(f'/api/EDM/{DB}/schema', json=SCHEMA, params={'force': True})
        assert r.status_code == 200, r.text
        yield client, main, users


def post(client, type, data):
    """Create an entity of *type* from *data*; return its ID (asserting success)."""
    r = client.post(f'/api/EDM/{DB}/{type}', json=data)
    assert r.status_code == 200, r.text
    return r.json()


def get(client, type, id, **params):
    """Read entity *id* (or ``path=``) of *type* (asserting success)."""
    r = client.get(f'/api/EDM/{DB}/{type}/{id}', params=params)
    assert r.status_code == 200, r.text
    return r.json()


@pytest.fixture
def state(api):
    """ID of a new BeamState created from *STATE*."""
    client, main, users = api
    return post(client, 'BeamState', copy.deepcopy(STATE))


def test_create_and_read(api, state):
    """The example state is created with its nested entities, shared entities and units converted to the schema."""
    client, main, users = api
    assert get(client, 'BeamState', state, path='beam.length') == {'value': 2.5, 'unit': 'm'}
    d = get(client, 'BeamState', state)
    assert d['cs']['meta']['id'] == d['beam']['cs']['meta']['id']
    assert d['csState'][0]['rveStates'][1]['rve']['meta']['id'] == d['beam']['cs']['rve']['meta']['id']
    assert get(client, 'BeamState', state, path='csState[:].rveStates[:].rve.materials[:].name') == 3 * [{'value': 'mat0'}, {'value': 'mat1'}]


def test_bare_values(api):
    """
    A unitless value may be given without ``{"value": ...}``, as a number or a (nested) list.

    Regression: a bare list was passed to the validation with the arguments shifted, an internal
    error (TypeError) instead of the value being stored.
    """
    client, main, users = api
    ID = post(client, 'Beam', {'bc_0': [True, False, True], 'bc_1': {'value': [False, False, True]}})
    assert get(client, 'Beam', ID, path='bc_0') == {'value': [True, False, True]}
    assert get(client, 'Beam', ID, path='bc_1') == {'value': [False, False, True]}
    ID = post(client, 'BeamState', {'npointz': 4})
    assert get(client, 'BeamState', ID, path='npointz') == {'value': 4}


def test_filters(api, state):
    """
    A filter is evaluated on the linked entities selected by the subscript it is written on.

    Regression: filters were evaluated on the entity at the end of the path, so a filter on an
    earlier subscript (``csState[:|eps_axial...].rveStates[:]``) saw a ConcreteRVEState and failed.
    """
    client, main, users = api
    # on the last subscript of the path
    assert len(get(client, 'BeamState', state, path='csState[:|eps_axial["value"]<800]')) == 1
    assert len(get(client, 'BeamState', state, path='csState[:].rveStates[:|sigmaHom["value"]<85]')) == 2
    assert get(client, 'BeamState', state, path='csState[:].rveStates[:].rve.materials[:|name["value"].endswith("0")].name') == 3 * [{'value': 'mat0'}]
    # on an earlier subscript: the RVE states of the cross-section states with a small axial strain
    r = get(client, 'BeamState', state, path='csState[:|eps_axial["value"]<800].rveStates[:].sigmaHom')
    assert [v['value'] for v in r] == pytest.approx([89.5, 81.4])     # dtype f is stored as float32
    # metadata and links of the filtered entity
    assert len(get(client, 'BeamState', state, path='csState[:|"tag1" in meta.tags].rveStates[:]')) == 2
    assert len(get(client, 'BeamState', state, path='csState[:|len(rveStates)>1].eps_axial')) == 1
    assert len(get(client, 'BeamState', state, path='csState[:|all([r.sigmaHom["value"]>80 for r in rveStates])]')) == 1
    # a filter on a plain index makes the result a list (empty if the item is dropped)
    assert get(client, 'BeamState', state, path='csState[1|eps_axial["value"]<800]') == []
    assert len(get(client, 'BeamState', state, path='csState[0|eps_axial["value"]<800]')) == 1


def test_relative_links_with_index(api):
    """
    A relative link may point to an item of a list of links; such a structure can be cloned.

    Regression: an index in a relative path (``"..csState[0].rveStates[0].rve"``) was parsed into
    a tuple instead of a name and an index (an internal error), so it could not be written, and
    ``clone`` failed for an entity shared after its first occurrence in a list (``tracking``
    writes such paths).
    """
    client, main, users = api
    data = {
        # created first, as an item of a list
        "csState": [{"rveStates": [{"rve": {"origin": {"value": [1, 2, 3], "unit": "mm"}}}]}],
        # from the CrossSection (beam.cs): two levels up to the BeamState, then down
        "beam": {"cs": {"rve": "..csState[0].rveStates[0].rve"}},
    }
    ID = post(client, 'BeamState', data)
    d = get(client, 'BeamState', ID)
    rveId = d['csState'][0]['rveStates'][0]['rve']['meta']['id']
    assert d['beam']['cs']['rve']['meta']['id'] == rveId
    # tracking: the second occurrence is a relative path from the top level, with the index
    assert get(client, 'BeamState', ID, tracking=True)['beam']['cs']['rve'] == '...csState[0].rveStates[0].rve'
    # a deep copy keeps the RVE shared within the copy
    r = client.get(f'/api/EDM/{DB}/BeamState/{ID}/clone')
    assert r.status_code == 200, r.text
    d2 = get(client, 'BeamState', r.json())
    rve2 = d2['csState'][0]['rveStates'][0]['rve']['meta']['id']
    assert rve2 != rveId and d2['beam']['cs']['rve']['meta']['id'] == rve2
    assert d2['beam']['cs']['rve']['meta']['upstream'] == rveId


def test_clone_shares_safe_links(api, state):
    """Cloning with the safe links of the modified attributes copies only the entities on the way to them."""
    client, main, users = api
    mods = 'csState[0].bendingMoment csState[1].bendingMoment'
    safe = client.get(f'/api/EDM/{DB}/BeamState/{state}/safe-links', params={'paths': mods}).json()
    r = client.get(f'/api/EDM/{DB}/BeamState/{state}/clone', params={'shallow': ' '.join(safe)})
    assert r.status_code == 200, r.text
    d, d2 = get(client, 'BeamState', state), get(client, 'BeamState', r.json())
    assert d2['meta']['upstream'] == state
    assert d2['csState'][0]['meta']['id'] != d['csState'][0]['meta']['id']
    assert d2['beam']['meta']['id'] == d['beam']['meta']['id']
    assert d2['csState'][0]['rveStates'][0]['meta']['id'] == d['csState'][0]['rveStates'][0]['meta']['id']


def test_large_entity(api, mongo):
    """
    A large entity (stored in GridFS) can be written, listed and found by its metadata.

    Regression: PATCH wrote into the stub record, which is not read for GridFS-stored entities, so
    the write was silently lost (including the ``meta.execution`` stamp of workflow outputs); the
    size was measured on the whole request, so small entities nested in a large request were
    stored in GridFS too.
    """
    from bson.objectid import ObjectId
    client, main, users = api
    rows = [[i, i + 0.5, i + 0.25] for i in range(250000)]   # well above the 20 MB (in Python objects) limit
    ID = post(client, 'CrossSection', {'rvePositions': {'value': rows, 'unit': 'm'}, 'meta': {'tags': ['big']},
                                      'rve': {'origin': {'value': [1, 2, 3], 'unit': 'm'}}})
    stub = mongo[DB]['CrossSection'].find_one({'_id': ObjectId(ID)})
    assert '__gridfs_file__' in stub and stub['meta'] == {'tags': ['big']}
    rveId = get(client, 'CrossSection', ID, path='rve')['meta']['id']
    assert '__gridfs_file__' not in mongo[DB]['ConcreteRVE'].find_one({'_id': ObjectId(rveId)})
    assert len(get(client, 'CrossSection', ID, path='rvePositions')['value']) == len(rows)
    nFiles = mongo[DB]['fs.files'].count_documents({})
    # a value
    r = client.patch(f'/api/EDM/{DB}/CrossSection/{ID}', json={'path': 'rvePositions', 'data': {'value': [[1, 2, 3]], 'unit': 'm'}})
    assert r.status_code == 200, r.text
    assert get(client, 'CrossSection', ID, path='rvePositions') == {'value': [[1.0, 2.0, 3.0]], 'unit': 'm'}
    # metadata: also in the stub, so that it can be listed and found
    r = client.patch(f'/api/EDM/{DB}/CrossSection/{ID}', json={'path': 'meta', 'data': {'execution': 'E-large'}})
    assert r.status_code == 200, r.text
    assert get(client, 'CrossSection', ID, path='meta')['execution'] == 'E-large'
    assert client.put(f'/api/EDM/{DB}/CrossSection/find', json={'filter': {'meta.execution': 'E-large'}}).json() == [ID]
    # each write replaced the GridFS file of the entity
    assert mongo[DB]['fs.files'].count_documents({}) == nFiles


def test_errors(api, state):
    """
    Errors are reported as 404 (unknown database, type, entity, file) or 400 (invalid request), with the reason.

    Regression: every error was an internal server error (500) without the reason.
    """
    client, main, users = api
    missing = '0123456789abcdef01234567'
    def status(r, code, text):
        assert r.status_code == code, r.text
        assert text in r.json()['detail'], r.text
    status(client.get(f'/api/EDM/{DB}/BeamState/{missing}'), 404, missing)
    status(client.get(f'/api/EDM/nosuchdb/BeamState/{state}'), 404, 'nosuchdb')
    status(client.get(f'/api/EDM/{DB}/NoSuchType/{state}'), 404, 'NoSuchType')
    status(client.get(f'/api/EDM/{DB}/blob/{missing}'), 404, 'NoFile')
    status(client.get(f'/api/EDM/{DB}/BeamState/not-an-id'), 400, 'not-an-id')
    status(client.get(f'/api/EDM/{DB}/BeamState/{state}', params={'path': 'beam.nosuchattr'}), 400, 'nosuchattr')
    status(client.get(f'/api/EDM/{DB}/BeamState/{state}', params={'path': 'csState.bendingMoment'}), 400, 'subscripted')
    status(client.get(f'/api/EDM/{DB}/BeamState/{state}', params={'path': 'csState[:|nonsense_name>1]'}), 400, 'filter')
    status(client.patch(f'/api/EDM/{DB}/BeamState/{state}', json={'path': 'beam.length', 'data': {'value': 1, 'unit': 'kg'}}), 400, 'kg')
    status(client.patch(f'/api/EDM/{DB}/BeamState/{state}', json={'path': 'csState[:].bendingMoment', 'data': {'value': 1, 'unit': 'kN*m'}}), 400, 'list')
    status(client.patch(f'/api/EDM/{DB}/BeamState/{state}', json={'path': 'beam.length.value', 'data': {'value': 1, 'unit': 'm'}}), 400, 'tail')
    status(client.post(f'/api/EDM/{DB}/Beam', json={'nosuchattr': 1}), 400, 'nosuchattr')
    status(client.post(f'/api/EDM/{DB}/Beam', json={'length': {'unit': 'm'}}), 400, 'value')
    # a relative link to nothing created (yet)
    status(client.post(f'/api/EDM/{DB}/BeamState', json={'beam': {'cs': {'rve': '..csState[3].rveStates[0].rve'}}}), 400, 'Unable to resolve')
    # the entity is unchanged by the refused writes
    assert get(client, 'BeamState', state, path='beam.length') == {'value': 2.5, 'unit': 'm'}


def test_access(api):
    """
    Setting a schema needs an administrator; the EDM endpoints do not reach databases without an
    EDM schema (MuPIF DB's own, MongoDB's system databases) nor run JavaScript in queries.

    Regression: any user could replace a schema; find, listing and files accessed any database and
    collection by name (e.g. ``/api/EDM/MuPIF/user/find`` with a regular expression on password
    hashes), and find accepted ``$where``.
    """
    client, main, users = api
    missing = '0123456789abcdef01234567'
    client.current['user'] = users['plain']
    try:
        assert client.post(f'/api/EDM/{DB}/schema', json=SCHEMA, params={'force': True}).status_code == 403
        # data can still be read and written by any user
        assert client.get(f'/api/EDM/{DB}').status_code == 200
        assert client.post(f'/api/EDM/{DB}/Beam', json={'length': {'value': 1, 'unit': 'm'}}).status_code == 200
    finally:
        client.current['user'] = users['admin']
    main_db = main.db.name
    for r in [client.put(f'/api/EDM/{main_db}/user/find', json={'filter': {}}),
              client.get(f'/api/EDM/{main_db}/user'),
              client.get(f'/api/EDM/{main_db}/blob/{missing}'),
              client.put('/api/EDM/admin/system.users/find', json={'filter': {}}),
              client.put(f'/api/EDM/{DB}/NoSuchType/find', json={'filter': {}}),
              client.get(f'/api/EDM/{DB}/NoSuchType')]:
        assert r.status_code == 404, r.text
    assert client.post(f'/api/EDM/{main_db}/schema', json=SCHEMA, params={'force': True}).status_code == 400
    assert client.post('/api/EDM/edmtest-other/schema', json={'blob': {'x': {}}}).status_code == 400
    for f in [{'$where': 'true'},
              {'$and': [{'meta': {'$exists': True}}, {'$expr': {'$function': {'body': 'function() {return true}', 'args': [], 'lang': 'js'}}}]}]:
        r = client.put(f'/api/EDM/{DB}/Beam/find', json={'filter': f})
        assert r.status_code == 400 and 'not allowed' in r.text, r.text
    assert client.put(f'/api/EDM/{DB}/Beam/find', json={'filter': {'length.value': {'$gt': 0}}}).status_code == 200


def test_edm_execution_iotype(api, monkeypatch):
    """
    ``/api/edm_execution/{uid}/{entity}/{iotype}`` gives the entities of the input roots for ``input``
    and of the created (output) roots for ``output``.

    Regression: the roots with ``createFrom``/``createNew`` were returned as inputs, and the others as outputs.
    """
    import types
    client, main, users = api
    M = main.models.EDMMapping_Model
    execution = types.SimpleNamespace(entity=types.SimpleNamespace(EDMMapping=[
        M(Name='in', EDMEntity='BeamState', DBName=DB, id='i1'),
        M(Name='out', EDMEntity='BeamState', DBName=DB, id='o1', createFrom='in'),
        M(Name='lst', EDMEntity='Beam', DBName=DB, ids=['n1', 'n2'], createNew={}, EDMList=True),
    ]))
    monkeypatch.setattr(main, 'get_edm_execution_uid', lambda uid, current_user: execution)
    assert client.get('/api/edm_execution/E1/BeamState/input').json() == ['i1']
    assert client.get('/api/edm_execution/E1/BeamState/output').json() == ['o1']
    assert client.get('/api/edm_execution/E1/Beam/output').json() == ['n1', 'n2']
    assert client.get('/api/edm_execution/E1/Beam/input').json() == []


def test_schema_graphviz(api):
    """
    The schema as a Graphviz digraph: a record node for each type with its attributes (dtype, shape,
    unit), an edge for each link (lists of links with a crow's foot); ``meta`` is left out.

    Regression: the attributes (pydantic models) were tested with ``'link' in item``, which is always
    false, so the graph had no edges and no dtype, shape nor unit.
    """
    client, main, users = api
    r = client.get(f'/api/EDM/{DB}/schema/graphviz')
    assert r.status_code == 200, r.text
    dot = r.json()
    links = [(k, n, i['link'], bool(i.get('shape'))) for k, a in SCHEMA.items() for n, i in a.items() if 'link' in i]
    edges = [l for l in dot.splitlines() if ' -> ' in l]
    assert len(edges) == len(links) == 9
    for k, n, t, many in links:
        assert f'   "{k}":"{n}" -> "{t}":"_head"' + (' [arrowhead="crow"]' if many else '') + ';' in edges
    for field in ['<length> length: f (m)', '<rvePositions> rvePositions: f[-1×3] (m)', '<npointz> npointz: i',
                  '<materials> materials[-1] → MaterialRecord', '<cs> cs → CrossSection']:
        assert field in dot
    assert all(f'"{k}" [label="<_head> {k}|' in dot for k in SCHEMA)
    assert '<meta>' not in dot and dot.startswith('digraph g {') and dot.rstrip().endswith('}')


def test_list_databases(api, mongo):
    """GET /api/EDM/ lists the databases with an EDM schema, not MuPIF DB's own nor databases without a schema."""
    client, main, users = api
    mongo['edmtest-noschema']['T'].insert_one({'x': 1})
    r = client.get('/api/EDM/')
    assert r.status_code == 200, r.text
    names = r.json()
    assert DB in names and names == sorted(names)
    assert main.db.name not in names and 'admin' not in names and 'edmtest-noschema' not in names
    mongo.drop_database('edmtest-noschema')


def test_schema_dry_run(api, mongo):
    """
    POST /api/EDM/{db}/schema?dry_run=true validates a schema as saving it would, returns it as it would be
    stored, stores nothing, and needs no administrator rights.
    """
    client, main, users = api
    before = mongo[DB]['schema'].find_one()
    client.current['user'] = users['plain']
    try:
        r = client.post(f'/api/EDM/{DB}/schema', json={'T': {'x': {'unit': 'mm'}, 'l': {'link': 'T'}}}, params={'dry_run': True})
        assert r.status_code == 200, r.text
        assert r.json()['T']['x'] == {'dtype': 'f', 'unit': 'mm', 'shape': [], 'link': None, 'implicit': {}}
        assert 'meta' in r.json()['T']
        # refused as when saving: an unknown unit (body validation, 422), a reserved or impossible name (400)
        r = client.post(f'/api/EDM/{DB}/schema', json={'T': {'x': {'unit': 'parsecs per fortnight'}}}, params={'dry_run': True})
        assert r.status_code == 422 and 'parsecs' in r.text
        r = client.post(f'/api/EDM/{DB}/schema', json={'blob': {}}, params={'dry_run': True})
        assert r.status_code == 400 and 'Reserved' in r.json()['detail']
        r = client.post(f'/api/EDM/{DB}/schema', json={'T$': {}}, params={'dry_run': True})
        assert r.status_code == 400 and 'collections' in r.json()['detail']
        # without dry_run, a plain user may not set it
        assert client.post(f'/api/EDM/{DB}/schema', json={'T': {}}, params={'force': True}).status_code == 403
    finally:
        client.current['user'] = users['admin']
    assert mongo[DB]['schema'].find_one() == before


def test_schema_usage(api, mongo):
    """
    GET /api/EDM/{db}/schema/usage counts the stored entities per type and attribute, the large (GridFS)
    entities, the stored attributes the schema does not have, and collections without a type.
    """
    client, main, users = api
    db = 'edmtest-usage'
    mongo.drop_database(db)
    r = client.post(f'/api/EDM/{db}/schema', json={'A': {'x': {'unit': 'm'}, 'y': {}, 'l': {'link': 'B'}}, 'B': {}})
    assert r.status_code == 200, r.text
    for body in [{'x': {'value': 1, 'unit': 'm'}, 'l': {}}, {'x': {'value': 2, 'unit': 'm'}, 'y': 3}, {}]:
        assert client.post(f'/api/EDM/{db}/A', json=body).status_code == 200
    mongo[db]['A'].update_one({'y': {'$exists': True}}, {'$set': {'z': 1}})         # not in the schema
    mongo[db]['A'].insert_one({'__gridfs_file__': '0' * 24, 'meta': {}})          # a large entity (stub)
    mongo[db]['Orphan'].insert_many([{'a': 1}, {'a': 2}])                         # no type in the schema
    r = client.get(f'/api/EDM/{db}/schema/usage')
    assert r.status_code == 200, r.text
    u = r.json()
    assert u['types']['A'] == {'entities': 4, 'large': 1, 'attributes': {'x': 2, 'y': 1, 'l': 1}, 'unknownAttributes': {'z': 1}}
    assert u['types']['B'] == {'entities': 1, 'large': 0, 'attributes': {}, 'unknownAttributes': {}}
    assert u['collectionsWithoutType'] == {'Orphan': 2}
    assert client.get('/api/EDM/nosuchdb/schema/usage').status_code == 404
    mongo.drop_database(db)


def test_entity_list_created_date(api, mongo):
    """
    GET /api/EDM/{db}/{type} gives as ``createdDate`` the end date of the execution which created an entity, as a
    string whether the execution record stores it as a string (as leases._localNow) or as a date.

    Regression: a date stored as a date failed the validation of the record (500), so no entity of the page
    could be listed.
    """
    import datetime
    import bson
    client, main, users = api
    db = 'edmtest-list'
    mongo.drop_database(db)
    assert client.post(f'/api/EDM/{db}/schema', json={'A': {'x': {}}}).status_code == 200
    ends = {'date': datetime.datetime(2026, 9, 24, 14, 22, 12, 594000), 'text': '2026-09-24T15:00:00.123456', 'none': None}
    execs = {k: str(mongo.MuPIF.WorkflowExecutions.insert_one({'EndDate': v}).inserted_id) for k, v in ends.items()}
    ids = {}
    for k, x in execs.items():
        r = client.post(f'/api/EDM/{db}/A', json={'x': {'value': 1}})
        assert r.status_code == 200, r.text
        ids[k] = r.json()
        mongo[db]['A'].update_one({'_id': bson.ObjectId(ids[k])}, {'$set': {'meta.execution': x}})
    r = client.get(f'/api/EDM/{db}/A', params={'pageSize': 10})
    assert r.status_code == 200, r.text
    got = {rec['id']: rec for rec in r.json()['collection']}
    assert got[ids['date']]['createdDate'] == '2026-09-24T14:22:12.594000'
    assert got[ids['text']]['createdDate'] == '2026-09-24T15:00:00.123456'
    assert got[ids['none']]['createdDate'] is None
    assert got[ids['date']]['executionId'] == execs['date']
    mongo.MuPIF.WorkflowExecutions.delete_many({'_id': {'$in': [bson.ObjectId(x) for x in execs.values()]}})
    mongo.drop_database(db)
