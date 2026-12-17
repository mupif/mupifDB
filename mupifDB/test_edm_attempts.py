"""
Tests of the EDM output objects of an execution attempt (:func:`mupifDB.workflowmanager.createOutputEDMMappingObjects`)
and of the REST client's retries in the execution script; the REST client is replaced by fakes.
"""
import types

import pytest


@pytest.fixture
def edmFakes(monkeypatch):
    """
    Fakes of the client functions used to create EDM objects: a namespace with the execution's
    ``mappings`` and ``outputs`` (to be filled by the test) and the list of ``calls`` made.
    """
    from mupifDB import workflowmanager
    monkeypatch.delenv('MUPIFDB_LEASE', raising=False)     # no lease epoch in the stamps unless a test sets it
    F = types.SimpleNamespace(calls=[], mappings=[], outputs=[], newIds=iter(f'new{i}' for i in range(1, 100)))
    calls = F.calls
    c = workflowmanager.client
    monkeypatch.setattr(c, 'getExecutionRecord', lambda eid: types.SimpleNamespace(EDMMapping=F.mappings))
    monkeypatch.setattr(c, 'getExecutionOutputRecord', lambda eid: F.outputs)
    monkeypatch.setattr(c, 'getSafeLinks', lambda **kw: calls.append(('safe', kw['ID'], kw['paths'])) or [])
    monkeypatch.setattr(c, 'createEDMData', lambda **kw: calls.append(('create', kw['Type'], kw['data'])) or next(F.newIds))
    monkeypatch.setattr(c, 'cloneEDMData', lambda **kw: calls.append(('clone', kw['ID'])) or next(F.newIds))
    monkeypatch.setattr(c, 'setExecutionOntoBaseObjectID', lambda eid, name, value: calls.append(('setId', name, value)))
    monkeypatch.setattr(c, 'setExecutionOntoBaseObjectIDs', lambda eid, name, value: calls.append(('setIds', name, value)))
    monkeypatch.setattr(c, 'setEDMData', lambda **kw: calls.append(('meta', kw['ID'], kw['data'])))
    return F


@pytest.fixture
def fakeClient(edmFakes):
    """An execution with an input root, two output roots created by an earlier attempt and a user's root; returns the list of calls made."""
    from mupifDB import models
    M = models.EDMMapping_Model
    edmFakes.mappings[:] = [
        M(Name='inp', EDMEntity='T', DBName='db', id='in1'),                               # input, given by the user
        M(Name='res', EDMEntity='T', DBName='db', id='old1', createNew={}),                # created by an earlier attempt
        M(Name='cpy', EDMEntity='T', DBName='db', id='old2', createFrom='inp'),
        M(Name='usr', EDMEntity='T', DBName='db', id='u1'),                                # output into a user's object
    ]
    return edmFakes.calls


def test_each_attempt_creates_fresh_objects(fakeClient, monkeypatch):
    """
    An attempt creates its own output objects (stamped with its lease epoch) instead of writing into
    those of an earlier attempt, which may still be written by a run cut off from the database; the
    earlier ones are marked orphaned. Objects given by the user are left alone.
    """
    from mupifDB import workflowmanager
    monkeypatch.setenv('MUPIFDB_LEASE', 'E1:s1:3')
    workflowmanager.createOutputEDMMappingObjects(app=None, eid='E1', outputs=[])
    assert ('create', 'T', {}) in fakeClient and ('clone', 'in1') in fakeClient
    assert ('setId', 'res', 'new1') in fakeClient and ('setId', 'cpy', 'new2') in fakeClient
    assert ('meta', 'new1', {'execution': 'E1', 'epoch': 3}) in fakeClient
    assert ('meta', 'old1', {'execution': 'E1', 'orphaned': True, 'replacedByEpoch': 3}) in fakeClient
    assert ('meta', 'old2', {'execution': 'E1', 'orphaned': True, 'replacedByEpoch': 3}) in fakeClient
    assert not any(c[1] in ('u1', 'in1') for c in fakeClient if c[0] in ('meta', 'setId'))


def test_createNew_data(edmFakes):
    """
    ``createNew`` gives the data of the new entity; the record of the former model (``{"id": None, "ids": []}``) means an empty one.

    Regression: ``createNew`` was a model of entity IDs which dropped any other key, so the data
    given in the workflow metadata were ignored and an empty entity was always created; ``{}`` was
    not even created by the code testing ``createNew`` for truth.
    """
    from mupifDB import workflowmanager, models
    M = models.EDMMapping_Model
    assert M(Name='a', createNew={'id': None, 'ids': []}).createNew == {}
    assert M(Name='a', createNew={'id': {'value': 'scan-0'}}).createNew == {'id': {'value': 'scan-0'}}
    assert M(Name='a').isOutput() is False and M(Name='a', createNew={}).isOutput() is True
    data = {'length': {'value': 2, 'unit': 'm'}}
    edmFakes.mappings[:] = [M(Name='new', EDMEntity='Beam', DBName='db', createNew=data),
                            M(Name='empty', EDMEntity='Beam', DBName='db', createNew={'id': None, 'ids': []})]
    workflowmanager.createOutputEDMMappingObjects(app=None, eid='E1', outputs=[])
    assert [c for c in edmFakes.calls if c[0] == 'create'] == [('create', 'Beam', data), ('create', 'Beam', {})]
    assert ('setId', 'new', 'new1') in edmFakes.calls and ('setId', 'empty', 'new2') in edmFakes.calls


def test_edmlist_output_roots(edmFakes):
    """
    An output root with ``EDMList`` gets one entity for each item of the DataList output mapped to it,
    cloned (``createFrom``) or new (``createNew``); the safe links use only the paths into the root.

    Regression: creating such roots failed (``.get`` called on pydantic models), and a root whose
    name is a prefix of another (``BS``, ``BS_out``) took the output paths of both.
    """
    import mupif
    from mupifDB import workflowmanager, models
    M = models.EDMMapping_Model
    R = models.IODataRecordItem_Model
    edmFakes.mappings[:] = [
        M(Name='BS', EDMEntity='T', DBName='db', id='in1'),
        M(Name='BS_out', EDMEntity='T', DBName='db', createFrom='BS', EDMList=True),
        M(Name='BS_new', EDMEntity='T', DBName='db', createNew={}, EDMList=True),
    ]
    edmFakes.outputs[:] = [
        R(Name='o1', Type='mupif.DataList[mupif.Property]', Type_ID='mupif.DataID.PID_Concentration', Units='', ObjID='', EDMPath='BS_out.csState[0].x'),
        R(Name='o2', Type='mupif.DataList[mupif.Property]', Type_ID='mupif.DataID.PID_Concentration', Units='', ObjID='', EDMPath='BS_new.y'),
        R(Name='o3', Type='mupif.Property', Type_ID='mupif.DataID.PID_Concentration', Units='', ObjID='', EDMPath='BS.z'),
    ]

    class App:
        'Gives the DataList outputs: 3 items for o1 (on BS_out), then 2 for o2 (on BS_new).'
        def __init__(self): self.n = iter([3, 2])
        def get(self, dataID, time, objectID):
            return types.SimpleNamespace(isInstance=lambda klass: klass is mupif.DataList, objs=[0] * next(self.n))
    workflowmanager.createOutputEDMMappingObjects(app=App(), eid='E1', outputs=[])
    calls = edmFakes.calls
    assert ('safe', 'in1', ['csState[0].x']) in calls
    assert [c for c in calls if c[0] == 'clone'] == 3 * [('clone', 'in1')]
    assert ('setIds', 'BS_out', ['new1', 'new2', 'new3']) in calls
    assert [c for c in calls if c[0] == 'create'] == 2 * [('create', 'T', {})]
    assert ('setIds', 'BS_new', ['new4', 'new5']) in calls
    assert all(('meta', i, {'execution': 'E1'}) in calls for i in ['new1', 'new2', 'new3', 'new4', 'new5'])


def test_requests_retried_in_the_execution_script(monkeypatch):
    """The execution script (MUPIFDB_RETRY_SECONDS set by the scheduler) waits out a short REST API outage; others do not."""
    import requests
    from mupifDB.api import client_util
    attempts = []

    def get(url, headers=None, **kw):
        attempts.append(url)
        if len(attempts) < 3:
            raise requests.ConnectionError('refused')
        return types.SimpleNamespace(status_code=200, reason='OK', text='{}', json=lambda: {}, request=types.SimpleNamespace(method='GET', url=url))
    monkeypatch.setattr(client_util.requests, 'get', get)
    monkeypatch.setattr(client_util.time, 'sleep', lambda s: None)
    monkeypatch.delenv('MUPIFDB_RETRY_SECONDS', raising=False)
    with pytest.raises(requests.ConnectionError):
        client_util.rGetRaw('api/x')
    attempts.clear()
    monkeypatch.setenv('MUPIFDB_RETRY_SECONDS', 'inf')        # as the scheduler sets it
    assert client_util.rGetRaw('api/x').status_code == 200 and len(attempts) == 3
