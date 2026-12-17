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
    assert [v['value'] for v in r] == [89.5, 81.4]
    # metadata and links of the filtered entity
    assert len(get(client, 'BeamState', state, path='csState[:|"tag1" in meta.tags].rveStates[:]')) == 2
    assert len(get(client, 'BeamState', state, path='csState[:|len(rveStates)>1].eps_axial')) == 1
    assert len(get(client, 'BeamState', state, path='csState[:|all([r.sigmaHom["value"]>80 for r in rveStates])]')) == 1
    # a filter on a plain index makes the result a list (empty if the item is dropped)
    assert get(client, 'BeamState', state, path='csState[1|eps_axial["value"]<800]') == []
    assert len(get(client, 'BeamState', state, path='csState[0|eps_axial["value"]<800]')) == 1
