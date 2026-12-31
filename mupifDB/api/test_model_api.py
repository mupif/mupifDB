"""
Tests of the model package endpoints of the REST API (mupifDB.api.main) against a throwaway MongoDB.

As in test_lease_api: the API module is imported once the test MongoDB runs; authentication is
replaced by a fixed user (an admin, or a plain user where publishing must be refused).
"""

import importlib
import io
import os
import stat
import sys
import zipfile

import pytest

from mupif import modelpackage as mpk

MANIFEST = '''
ID = "{id}"
Version = "{version}"
Entrypoint = "mymodel.model:MyModel"
RequiresHost = ["abaqus"]
[Runtime]
Type = "pixi"
'''


def archive(id='oofem-thermal', version='1.0', extra=()):
    'A package archive (as mupif.modelpackage.buildArchive would make), with extra (name, content) members.'
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w') as zf:
        zf.writestr(mpk.MANIFEST_NAME, MANIFEST.format(id=id, version=version))
        zf.writestr('mymodel/__init__.py', '')
        zf.writestr('mymodel/model.py', f'VERSION = {version!r}\n')
        for info, content in extra:
            zf.writestr(info, content)
    return buf.getvalue()


@pytest.fixture(scope='module')
def api(mongo):
    """``(TestClient, main module, users)``: the API on the test MongoDB; ``users['admin']``, ``users['plain']``."""
    os.environ['MUPIFDB_MONGODB_PORT'] = str(mongo.PORT)
    from fastapi.testclient import TestClient
    if 'mupifDB.api.main' in sys.modules:
        main = importlib.reload(sys.modules['mupifDB.api.main'])
    else:
        import mupifDB.api.main as main
    main.db.Models.drop()
    users = {'admin': main.User_Model(mail='admin@test', name='a', surname='a', password='x', rights_admin=True),
             'plain': main.User_Model(mail='server@test', name='s', surname='s', password='x', rights_admin=False)}
    current = {'user': users['admin']}
    main.app.dependency_overrides[main.get_current_authenticated_user] = lambda: current['user']
    with TestClient(main.app) as client:
        client.current = current
        yield client, main, users


def publish(client, data, name='p.zip'):
    return client.post('/api/models', files={'package': (name, data, 'application/zip')})


def test_publish_and_resolve(api):
    client, main, users = api
    data = archive(version='1.9')
    r = publish(client, data)
    assert r.status_code == 200, r.text
    rec = r.json()
    assert (rec['ID'], rec['Version'], rec['Entrypoint'], rec['RequiresHost']) == ('oofem-thermal', '1.9', 'mymodel.model:MyModel', ['abaqus'])
    assert (rec['Runtime']['Type'], rec['Runtime']['Environment'], rec['Runtime']['Image']) == ('pixi', 'default', '')
    assert rec['Digest'] == mpk.digest(data) and rec['Size'] == len(data) and rec['Publisher'] == 'admin@test'
    assert rec['FileName'] == 'oofem-thermal-1.9.zip' and rec['_id']
    # the archive is downloadable by its GridFS ID, unchanged (servers verify the digest)
    f = client.get(f'/api/file/{rec["GridFSID"]}')
    assert f.status_code == 200 and f.content == data
    assert publish(client, archive(version='1.10')).status_code == 200
    # latest by version order (1.10 after 1.9), or a given version
    assert client.get('/api/models/oofem-thermal/versions/latest').json()['Version'] == '1.10'
    assert client.get('/api/models/oofem-thermal/versions/1.9').json()['Digest'] == rec['Digest']
    assert [r['Version'] for r in client.get('/api/models/oofem-thermal').json()] == ['1.9', '1.10']
    assert [r['Version'] for r in client.get('/api/models', params={'id': 'oofem-thermal'}).json()] == ['1.9', '1.10']
    assert client.get('/api/models/oofem-thermal/versions/7').status_code == 404
    assert client.get('/api/models/nope/versions/latest').status_code == 404
    assert client.get('/api/models/nope').status_code == 404


@pytest.mark.parametrize('member', ['.apptainer/image.sif', 'sub/.pixi/envs/default/bin/python'])
def test_publish_refuses_excluded_directories(api, member):
    '''
    A package with members in the directories execution servers create themselves (.apptainer, .pixi, ...) is refused:
    a published .apptainer/image.sif was run by execution servers instead of the verified image of the manifest. The
    check is mupifDB's own, so execution servers of any mupif version are protected.
    '''
    client, main, users = api
    r = publish(client, archive(id='excluded', version='1', extra=[(member, 'x')]))
    assert r.status_code == 400 and 'excluded directory' in r.json()['detail'], r.text
    assert client.get('/api/models/excluded').status_code == 404


def test_version_immutable(api):
    client, main, users = api
    assert publish(client, archive(id='immutable', version='1')).status_code == 200
    # the same version again, even with other content: refused
    r = publish(client, archive(id='immutable', version='1', extra=[('more.py', 'x')]))
    assert r.status_code == 409
    assert len(client.get('/api/models/immutable').json()) == 1


def test_publish_needs_admin(api):
    client, main, users = api
    client.current['user'] = users['plain']
    try:
        assert publish(client, archive(id='by-plain')).status_code == 403
        # reading is allowed (execution servers use a plain account)
        assert client.get('/api/models').status_code == 200
    finally:
        client.current['user'] = users['admin']
    assert client.get('/api/models/by-plain').status_code == 404


def test_invalid_packages_refused(api):
    client, main, users = api
    link = zipfile.ZipInfo('link')
    link.external_attr = (stat.S_IFLNK | 0o777) << 16
    bad = {
        'not a zip': b'nonsense',
        'unsafe path': archive(id='bad1', extra=[('../evil.py', 'x')]),
        'link': archive(id='bad2', extra=[(link, '/etc/passwd')]),
        'invalid manifest': archive(id='bad id with spaces'),
        'reserved version': archive(id='bad3', version='latest'),
    }
    for what, data in bad.items():
        r = publish(client, data)
        assert r.status_code == 400, (what, r.text)
    assert not [r for r in client.get('/api/models').json() if r['ID'].startswith('bad')]


def test_too_large(api, monkeypatch):
    client, main, users = api
    monkeypatch.setattr(main, 'MAX_MODEL_PACKAGE_BYTES', 10)
    assert publish(client, archive(id='large')).status_code == 413


def test_execution_records_model_packages(api):
    'The execution script stores ModelPackages through set_param (a dict of dicts); cleared when the execution runs again.'
    client, main, users = api
    weid = str(main.db.WorkflowExecutions.insert_one({'Status': 'Running', 'Attempts': 0, 'WorkflowID': 'wf', 'WorkflowVersion': 1,
                                                      'CreatedDate': '2026-01-01T10:00:00', 'RequestedBy': 'u', 'Inputs': '', 'Outputs': ''}).inserted_id)
    pkg = {'ID': 'oofem-thermal', 'Version': '1.2', 'Digest': 'sha256:' + 'a' * 64}
    r = client.patch(f'/api/executions/{weid}/set_param', json={'key': 'ModelPackages', 'value': {'m': pkg}})
    assert r.status_code == 200, r.text
    assert main.db.WorkflowExecutions.find_one({'_id': main.bson.objectid.ObjectId(weid)})['ModelPackages'] == {'m': pkg}
    assert client.get(f'/api/executions/{weid}').json()['entity']['ModelPackages'] == {'m': pkg}
    # model servers are still a dict of strings
    assert client.patch(f'/api/executions/{weid}/set_param', json={'key': 'ModelServers', 'value': {'m': 'Exec.node1'}}).status_code == 200


def test_publish_apptainer_package(api):
    'A container package (runtime apptainer): the image fields are stored; an unpinned image is refused (validated by mupif).'
    client, main, users = api
    h = 'c' * 64
    # an archive with the given [Runtime] (instead of the pixi one of archive())
    def withRuntime(id, runtime):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, 'w') as zf:
            zf.writestr(mpk.MANIFEST_NAME, MANIFEST.format(id=id, version='1').replace('Type = "pixi"', runtime))
            zf.writestr('mymodel/__init__.py', '')
        return buf.getvalue()
    r = publish(client, withRuntime('in-container', f'Type = "apptainer"\nImage = "docker://ghcr.io/x/m@sha256:{h}"\nGpu = true'))
    assert r.status_code == 200, r.text
    assert r.json()['Runtime'] == {'Type': 'apptainer', 'Environment': 'default', 'Image': f'docker://ghcr.io/x/m@sha256:{h}', 'ImageDigest': '', 'Gpu': True, 'Python': 'python3'}
    assert client.get('/api/models/in-container/versions/latest').json()['Runtime']['Gpu'] is True
    assert publish(client, withRuntime('by-tag', 'Type = "apptainer"\nImage = "docker://ghcr.io/x/m:latest"')).status_code == 400


WORKFLOW = '''
import mupif as mp
class EdmWorkflow(mp.Workflow):
    def __init__(self, metadata=None):
        MD = {{'Name': 'w', 'ID': '{wid}', 'Description': 'd', 'Inputs': [], 'Models': [],
              'Outputs': [{{'Name': 'o', 'Type': 'mupif.Property', 'Type_ID': 'mupif.DataID.PID_Length', 'Units': 'm',
                           'ValueType': 'Scalar', 'EDMPath': '{path}'}}],
              'EDMMapping': [{{'Name': 'BS_in', 'EDMEntity': 'BeamState', 'DBName': 'edm'}},
                             {{'Name': 'BS_out', 'EDMEntity': 'BeamState', 'DBName': 'edm', 'createFrom': 'BS_in'}}]}}
        super().__init__(metadata=MD)
        self.updateMetadata(metadata)
'''


def test_workflow_with_broken_edm_mapping_refused(api):
    '''
    A workflow whose mapping to the twin breaks a rule (here: an EDMPath root not in EDMMapping) is refused when it is
    uploaded, with the rule in the message. It used to be registered, and failed when executed: for an output, after
    the workflow had run, losing its results.
    '''
    import mupif
    if not hasattr(mupif.meta, 'UNMAPPED_TYPES'):
        pytest.skip('mupif without the rules of the mapping to the twin (mupif.meta.WorkflowMeta._edmMapping_rules)')
    client, main, users = api
    def upload(wid, path):
        # a module name of its own for each upload: the API imports the uploaded file
        return client.post('/api/usecases/uc/workflows', files={'workflow_file': (f'{wid}.py', WORKFLOW.format(wid=wid, path=path), 'text/x-python')})
    r = upload('edmbroken', 'BS_ot.x')
    assert r.status_code == 400, r.text
    assert 'root "BS_ot" is not in EDMMapping' in r.json()['detail']
    assert main.db.Workflows.find_one({'wid': 'edmbroken'}) is None
    r = upload('edmvalid', 'BS_out.x')
    assert r.status_code == 200, r.text
    assert main.db.Workflows.find_one({'wid': 'edmvalid'})['EDMMapping'][1]['createFrom'] == 'BS_in'


TIMEOUT_WORKFLOW = '''
import mupif as mp
class TimeoutWorkflow(mp.Workflow):
    def __init__(self, metadata=None):
        super().__init__(metadata={{'Name': 'w', 'ID': '{wid}', 'Description': 'd', 'Inputs': [], 'Outputs': [], 'Models': []}} | {meta})
'''


def test_workflow_timeout_from_metadata(api):
    '''
    The workflow record gets the timeout the workflow declares: Timeout, or the deprecated Execution.Timeout (which the
    schema used to document) when Timeout is not set. Only Timeout used to be read, so such a workflow had no limit.
    '''
    import mupifDB.models
    client, main, users = api
    for wid, meta, expected in [('to_top', {'Timeout': 5}, 5), ('to_exec', {'Execution': {'Timeout': 7}}, 7),
                                ('to_both', {'Timeout': 5, 'Execution': {'Timeout': 7}}, 5), ('to_none', {}, 0)]:
        r = client.post('/api/usecases/uc/workflows', files={'workflow_file': (f'{wid}.py', TIMEOUT_WORKFLOW.format(wid=wid, meta=meta), 'text/x-python')})
        assert r.status_code == 200, r.text
        assert main.db.Workflows.find_one({'wid': wid})['Timeout'] == expected, wid
    assert mupifDB.models.effectiveTimeout({'Timeout': None, 'Execution': None}) == 0


def test_database_checked_at_startup(api, mongo, caplog, monkeypatch):
    '''
    When the API starts, the documents are checked against the models in a background thread (mupifDB.dbcheck), and
    every problem is logged as an error: such documents cannot be read (requests reading them answer 500). The server
    starts anyway. MUPIFDB_STARTUP_DBCHECK=0 turns the check off.
    '''
    import logging, datetime
    client, main, users = api
    db = mongo['startup_check']
    try:
        db.WorkflowExecutions.insert_one(dict(WorkflowID='w', WorkflowVersion=1, CreatedDate=datetime.datetime(2026, 12, 20), RequestedBy='x',
                                              Inputs='', Outputs='', OldField=1))
        with caplog.at_level(logging.INFO, logger='mupifDB.api.server'):
            assert main._logDatabaseProblems(db) == 1
        assert 'WorkflowExecutions: OldField: Extra inputs are not permitted' in caplog.text and 'cannot read' in caplog.text
        # the startup hook runs it in a thread, unless turned off
        calls = []
        monkeypatch.setattr(main, '_logDatabaseProblems', lambda database: calls.append(database) or 0)
        main.start_database_check().join(10)
        assert calls == [main.db]
        monkeypatch.setenv('MUPIFDB_STARTUP_DBCHECK', '0')
        assert main.start_database_check() is None and len(calls) == 1
    finally:
        mongo.drop_database('startup_check')
