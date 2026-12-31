import pydantic
import json
import datetime
import re
import os
import requests
from .. import models
from .client_util import *
from rich import print_json
from rich.pretty import pprint
from typing import List, Optional, Tuple, Any, Dict

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Iterator

thisDir = os.path.dirname(os.path.abspath(__file__))

API_PREFIX = "api/"

# --------------------------------------------------
# Helper for Pydantic / generic serializable data
# --------------------------------------------------

def _dump(data: Any) -> Any:
    if isinstance(data, pydantic.BaseModel):
        return data.model_dump(mode='json')
    if isinstance(data, list):
        return [_dump(item) for item in data]
    if isinstance(data, dict):
        return {k: _dump(v) for k, v in data.items()}
    return data

# --------------------------------------------------
# Authentication
# --------------------------------------------------

API_CREDENTIALS_FILE = os.environ.get('API_CREDENTIALS_FILE', None)

api_credentials = {'username': '', 'password': ''}
if API_CREDENTIALS_FILE is not None and os.path.exists(API_CREDENTIALS_FILE):
    with open(API_CREDENTIALS_FILE) as json_data_file:
        credentials = json.load(json_data_file)
        api_credentials = {'username': credentials['username'], 'password': credentials['password']}

bearer_token: dict[str, Any] = {}
bearer_token_expires_at: float = 0

# Holds an explicit Bearer token (raw token string, without "Bearer ") for the current request/thread
_override_auth_token: ContextVar[str | None] = ContextVar("override_auth_token", default=None)

def setAuthToken(token: str | None) -> None:
    """
    Set an explicit Bearer token for the current execution context (passing None clears it).
    Accepts either a raw JWT string or a full 'Bearer <token>' header value.
    """
    if token is not None and token.lower().startswith("bearer "):
        token = token[7:].strip()
    _override_auth_token.set(token)

@contextmanager
def useAuthToken(token: str | None) -> Iterator[None]:
    """
    Context manager that temporarily uses the given Bearer token for outgoing requests,
    then automatically restores the previous context value.
    """
    if token is not None and token.lower().startswith("bearer "):
        token = token[7:].strip()
    reset_token = _override_auth_token.set(token)
    try:
        yield
    finally:
        _override_auth_token.reset(reset_token)

def setAPICredentials(username: str, password: str) -> None:
    """
    Set the REST API account after import, replacing what was read from ``API_CREDENTIALS_FILE``.

    The credentials file is read once, when this module is imported; code that cannot set the
    environment early enough (e.g. tests inside the ``mupifDB`` package, which pytest imports
    together with the package) uses this function instead. Any cached access token is dropped,
    so the next request logs in with the new account.

    :param username: account name (e-mail) used for ``/login``
    :param password: account password
    """
    global api_credentials, bearer_token, bearer_token_expires_at
    api_credentials = {'username': username, 'password': password}
    bearer_token = {}
    bearer_token_expires_at = 0

def getAuthToken() -> dict[str, Any] | None:
    # no account configured (neither API_CREDENTIALS_FILE nor setAPICredentials): send requests without a token
    if api_credentials['username'] == '' and api_credentials['password'] == '':
        return None

    global bearer_token
    global bearer_token_expires_at
    time_now = datetime.datetime.now()
    time_secs = time_now.timestamp()
    if time_secs > bearer_token_expires_at - 10:
        try:
            headers = {
                'Content-Type': 'application/x-www-form-urlencoded',
                'Accept-Charset': 'UTF-8',
                'Accept': 'application/json',
            }
            response = rPost(f"{API_PREFIX}login", data={
                "grant_type": "password",
                "username": api_credentials['username'],
                "password": api_credentials['password'],
            }, headers=headers)
            bearer_token = response
            bearer_token_expires_at = 0
            if 'expires_at' in bearer_token:
                expiration = bearer_token['expires_at']
                dt_expiration = datetime.datetime.fromisoformat(expiration)
                bearer_token_expires_at = dt_expiration.timestamp()
        except Exception as e:
            print(f"Error obtaining auth token: {e}")
            return None

    elif time_secs > bearer_token_expires_at - 15 * 60:
        try:
            headers = {
                'Content-Type': 'application/json',
                'Accept-Charset': 'UTF-8',
                'Accept': 'application/json',
                'Authorization': f"Bearer {bearer_token['access_token']}"
            }
            response = rPost(f"{API_PREFIX}refresh_token", headers=headers)
            bearer_token = response
            bearer_token_expires_at = 0
            if 'expires_at' in bearer_token:
                expiration = bearer_token['expires_at']
                dt_expiration = datetime.datetime.fromisoformat(expiration)
                bearer_token_expires_at = dt_expiration.timestamp()
        except Exception as e:
            print(f"Error refreshing auth token: {e}")
            return None

    return bearer_token

def _reauthenticate() -> dict[str, str] | None:
    """
    Drop the cached access token and log in again (hook for 401 responses, see ``client_util``).

    :return: the new ``Authorization`` header, or None if using an override token, no credentials are set, or login failed
    """
    if _override_auth_token.get() is not None:
        return None
    global bearer_token, bearer_token_expires_at
    bearer_token = {}
    bearer_token_expires_at = 0
    token = getAuthToken()
    return {'Authorization': f"Bearer {token['access_token']}"} if token else None

from . import client_util as _client_util
_client_util.onUnauthorized = _reauthenticate

def getRequestHeaders(content_type: str | None = None) -> dict[str, str]:
    headers = {'Accept-Charset': 'UTF-8'}
    if content_type is not None:
        headers['Content-type'] = content_type
    override_token = _override_auth_token.get()
    if override_token is not None:
        headers['Authorization'] = f"Bearer {override_token}"
    else:
        token = getAuthToken()
        if token is not None:
            headers['Authorization'] = f"Bearer {token['access_token']}"
    # the lease the request is made under (scheduler job threads, the workflow execution script):
    # writes to a held execution are checked against it by the API (mupifDB.api.leases)
    lease = currentLease()
    if lease is not None:
        headers['X-MupifDB-Lease'] = lease
    return headers


# --------------------------------------------------
# Usecases
# --------------------------------------------------

def getUsecaseRecords():
    return [models.UseCase_Model.model_validate(rec) for rec in rGet(f"{API_PREFIX}usecases", headers=getRequestHeaders())['collection']]

def getUsecaseRecord(ucid):
    return rGet(f"{API_PREFIX}usecases/{ucid}", headers=getRequestHeaders())['entity']

def insertUsecaseRecord(ucid, description):
    return rPost(f"{API_PREFIX}usecases", json={"ucid": ucid, "Description": description}, headers=getRequestHeaders())


# --------------------------------------------------
# Workflows
# --------------------------------------------------

def getWorkflowRecords() -> List[models.Workflow_Model]:
    return [models.Workflow_Model.model_validate(record) for record in rGet(f"{API_PREFIX}workflows", headers=getRequestHeaders())['collection']]

def getWorkflowRecordsWithUsecase(usecase) -> List[models.Workflow_Model]:
    return [models.Workflow_Model.model_validate(record) for record in rGet(f"{API_PREFIX}usecases/{usecase}/workflows", headers=getRequestHeaders())['collection']]

pydantic.validate_call(validate_return=True)
def getWorkflowRecord(wid, version: int) -> models.Workflow_Model:
    return models.Workflow_Model.model_validate(rGet(f"{API_PREFIX}workflows_by_wid/{wid}/version/{version}", headers=getRequestHeaders())['entity'])

def postWorkflowFiles(usecaseid, path_workflow, paths_additional):
    files = {}
    if path_workflow is None or not os.path.exists(path_workflow):
        print(f"Error: Workflow file not found at {path_workflow}")
        return None
    files['workflow_file'] = (
        os.path.basename(path_workflow),
        open(path_workflow, 'rb'),
        'application/octet-stream'  # may be 'text/x-python'
    )

    additional_files_for_request = []
    for i, file_path in enumerate(paths_additional):
        if file_path and os.path.exists(file_path):
            filename = os.path.basename(file_path)
            mime_type = 'application/octet-stream'
            if filename.endswith('.txt'):
                mime_type = 'text/plain'
            elif filename.endswith('.json'):
                mime_type = 'application/json'
            elif filename.endswith('.py'):
                mime_type = 'text/x-python'
            elif filename.endswith('.md'):
                mime_type = 'text/markdown'

            additional_files_for_request.append(
                (filename, open(file_path, 'rb'), mime_type)
            )
        elif file_path:
            print(f"Warning: Additional file {file_path} not found, skipping.")

    if additional_files_for_request:
        files['additional_files'] = additional_files_for_request

    try:
        response = rPost(f"{API_PREFIX}usecases/{usecaseid}/workflows", files=files, headers=getRequestHeaders())
        return response['wid']

    except requests.exceptions.ConnectionError as e:
        print(f"Error: Could not connect to FastAPI server. {e}")
    except Exception as e:
        print(f"An unexpected error occurred: {e}")


# --------------------------------------------------
# Executions
# --------------------------------------------------

pydantic.validate_call(validate_return=True)
def getExecutionRecords(workflow_id: str | None = None, workflow_version: int | None = None, label: str | None = None, num_limit: int | None = None, status: str | None = None, sort: str | None = None, ready: bool = False) -> List[models.WorkflowExecution_Model]:
    """
    List execution records matching the given filters.

    :param sort: order of the records: ``CreatedDate`` or ``SubmittedDate``, ascending, or descending
                 with a leading ``-``; None uses the API default (``-CreatedDate``, newest first)
    :param ready: only pending executions which may be claimed now (retry delay passed)
    """
    query = f"{API_PREFIX}executions?noparam"
    if workflow_version is not None and workflow_version < 0:
        workflow_version = None
    # 'sort' must be passed on: the scheduler takes pending executions oldest submitted first
    # (sort='SubmittedDate'); without it the API returns the newest first and old executions wait
    for n, a in [('pageSize', num_limit), ('label', label), ('workflow_id', workflow_id), ('workflow_version', workflow_version), ('status', status), ('sort', sort), ('ready', 'true' if ready else None)]:
        if a is not None:
            query += f"&{n}={str(a)}"
    return [models.WorkflowExecution_Model.model_validate(record) for record in rGet(query, headers=getRequestHeaders(), timeout=15)['collection']]

pydantic.validate_call(validate_return=True)
def getExecutionRecord(weid: str) -> models.WorkflowExecution_Model:
    return models.WorkflowExecution_Model.model_validate(rGet(f"{API_PREFIX}executions/{weid}", headers=getRequestHeaders())['entity'])

def getScheduledExecutions(num_limit: int | None = None):
    return getExecutionRecords(status="Scheduled", num_limit=num_limit)

def getPendingExecutions(num_limit: int | None = None, sort: str | None = None, ready: bool = False):
    return getExecutionRecords(status="Pending", num_limit=num_limit, sort=sort, ready=ready)


# --------------------------------------------------
# Leases (several schedulers; see mupifDB.api.leases). Conditions failing raise ConflictResponse.
# --------------------------------------------------

def _backoffJson(backoff: tuple[float, float, float] | None):
    return None if backoff is None else {'base': backoff[0], 'max': backoff[1], 'jitter': backoff[2]}


def claimExecution(weid: str, schedulerId: str, leaseSeconds: float) -> models.WorkflowExecution_Model:
    """Take a pending execution under a new lease; ConflictResponse if another scheduler took it (or it is not pending/due)."""
    return models.WorkflowExecution_Model.model_validate(rPatch(f"{API_PREFIX}executions/{weid}/claim", json={'scheduler_id': schedulerId, 'lease_seconds': leaseSeconds}, headers=getRequestHeaders()))


def transitionExecution(weid: str, schedulerId: str, epoch: int, to: str, incAttempts: int = 0, resetAttempts: bool = False,
                        backoff: tuple[float, float, float] | None = None, leaseSeconds: float | None = None) -> models.WorkflowExecution_Model:
    """Change the status of an execution held under the lease (scheduler, epoch); ConflictResponse if the lease is lost."""
    body = {'scheduler_id': schedulerId, 'epoch': int(epoch), 'to': to, 'incAttempts': incAttempts, 'resetAttempts': resetAttempts,
            'backoff': _backoffJson(backoff), 'lease_seconds': leaseSeconds}
    return models.WorkflowExecution_Model.model_validate(rPost(f"{API_PREFIX}executions/{weid}/transition", json=body, headers=getRequestHeaders()))


def deferExecution(weid: str, backoff: tuple[float, float, float]) -> models.WorkflowExecution_Model:
    """Postpone a pending execution whose resources are unavailable (attempt + 1); ConflictResponse if another scheduler did it already."""
    return models.WorkflowExecution_Model.model_validate(rPatch(f"{API_PREFIX}executions/{weid}/defer", json={'backoff': _backoffJson(backoff)}, headers=getRequestHeaders()))


def takeOverExecutions(schedulerId: str, leaseSeconds: float, limit: int = 50) -> List[models.WorkflowExecution_Model]:
    """Take over executions whose lease expired and whose scheduler is not alive."""
    return [models.WorkflowExecution_Model.model_validate(r) for r in rPost(f"{API_PREFIX}executions/leases/takeover", json={'scheduler_id': schedulerId, 'lease_seconds': leaseSeconds, 'limit': limit}, headers=getRequestHeaders())]


def takeOverOwnExecutions(schedulerId: str, instance: str, leaseSeconds: float) -> List[models.WorkflowExecution_Model]:
    """At the start of a scheduler: take over the executions of its previous process."""
    return [models.WorkflowExecution_Model.model_validate(r) for r in rPost(f"{API_PREFIX}executions/leases/takeover-own", json={'scheduler_id': schedulerId, 'instance': instance, 'lease_seconds': leaseSeconds}, headers=getRequestHeaders())]


def acquireSchedulerIdentity(schedulerId: str, instance: str, host: str, pid: int, heartbeatSeconds: float, replace: str | None = None) -> bool:
    """Take the scheduler identity; False if another live process holds it (*replace*: an instance found dead, taken over too)."""
    try:
        return bool(rPost(f"{API_PREFIX}schedulers/{schedulerId}/acquire", json={'instance': instance, 'host': host, 'pid': pid, 'heartbeat_seconds': heartbeatSeconds, 'replace': replace}, headers=getRequestHeaders()))
    except ConflictResponse:
        return False


def schedulerHeartbeat(schedulerId: str, instance: str, heartbeatSeconds: float, leaseSeconds: float, leases: List[tuple[str, int]],
                       stats: dict | None = None, draining: bool | None = None) -> dict:
    """Renew the heartbeat and the leases; return ``{'identity': bool, 'held': [execution IDs still held]}``."""
    body = {'instance': instance, 'heartbeat_seconds': heartbeatSeconds, 'lease_seconds': leaseSeconds,
            'leases': [{'weid': w, 'epoch': int(e)} for w, e in leases], 'stats': stats, 'draining': draining}
    return rPost(f"{API_PREFIX}schedulers/{schedulerId}/heartbeat", json=body, headers=getRequestHeaders())


def releaseSchedulerIdentity(schedulerId: str, instance: str) -> None:
    """Give up the scheduler identity at a clean shutdown."""
    rPost(f"{API_PREFIX}schedulers/{schedulerId}/release", json={'instance': instance}, headers=getRequestHeaders())


def getSchedulers() -> List[models.SchedulerInstance_Model]:
    """List the registered schedulers (live or not)."""
    return [models.SchedulerInstance_Model.model_validate(r) for r in rGet(f"{API_PREFIX}schedulers", headers=getRequestHeaders())]

def checkExecutionInputs(execution_id: str) -> bool:
    """
    Ask the REST API whether all compulsory inputs of an execution are set.

    :param execution_id: execution ID
    :return: true if the execution has all its compulsory inputs
    """
    return bool(rGet(f"{API_PREFIX}executions/{execution_id}/check_inputs", headers=getRequestHeaders()))

def scheduleExecution(execution_id: str):
    return rPatch(f"{API_PREFIX}executions/{execution_id}/schedule", headers=getRequestHeaders())

def setExecutionParameter(execution_id: str, param: str, value: Any, val_type="str"):
    return rPatch(f"{API_PREFIX}executions/{execution_id}/set_param", json={"key": str(param), "value": _dump(value)}, headers=getRequestHeaders())

def setExecutionOntoBaseObjectID(execution_id, name, value):
    return rPatch(f"{API_PREFIX}executions/{execution_id}/set_onto_base_object_id", json={"name": str(name), "value": _dump(value)}, headers=getRequestHeaders())

def setExecutionOntoBaseObjectIDMultiple(execution_id, data):
    return rPatch(f"{API_PREFIX}executions/{execution_id}/set_onto_base_object_id_multiple", json={"data": _dump(data)}, headers=getRequestHeaders())

def setExecutionOntoBaseObjectIDs(execution_id, name, value):
    return rPatch(f"{API_PREFIX}executions/{execution_id}/set_onto_base_object_ids", json={"name": str(name), "value": _dump(value)}, headers=getRequestHeaders())

def setExecutionModelServers(execution_id: str, modelServers: Dict[str, str]):
    """Store the model servers the models of an execution were allocated on (model name -> registered server name)."""
    return setExecutionParameter(execution_id, "ModelServers", dict(modelServers))

def setExecutionModelPackages(execution_id: str, modelPackages: Dict[str, Dict[str, str]]):
    """Store the model packages execution servers ran for the models of an execution (model name -> {ID, Version, Digest})."""
    return setExecutionParameter(execution_id, "ModelPackages", {m: dict(p) for m, p in modelPackages.items()})

def setExecutionAttemptsCount(execution_id, val):
    return setExecutionParameter(execution_id, "Attempts", str(val), "int")

def setExecutionStatus(execution_id: str, status: models.ExecutionStatus_Literal, revertPending=False):
    if status == 'Created':
        setExecutionParameter(execution_id, "SubmittedDate", str(datetime.datetime.now()))
    elif status == 'Pending' and not revertPending:
        setExecutionAttemptsCount(execution_id, 0)
    return setExecutionParameter(execution_id, "Status", status)

def createExecution(wid: str, version: int, ip: str, no_edm=False, executionProfileIndex: int = -1):
    wec = models.WorkflowExecutionCreate_Model(wid=wid, version=version, ip=ip, no_edm=no_edm, ExecutionProfileIndex=executionProfileIndex)
    return rPost(f"{API_PREFIX}executions/create", json=wec.model_dump(mode='json'), headers=getRequestHeaders())

pydantic.validate_call(validate_return=True)
def insertExecution(m: models.WorkflowExecution_Model):
    return rPost(f"{API_PREFIX}executions", json=m.model_dump(mode='json'), headers=getRequestHeaders())

def getExecutionInputRecord(weid) -> List[models.IODataRecordItem_Model]:
    return [models.IODataRecordItem_Model.model_validate(record) for record in rGet(f"{API_PREFIX}executions/{weid}/inputs", headers=getRequestHeaders())]

def getExecutionOutputRecord(weid) -> List[models.IODataRecordItem_Model]:
    return [models.IODataRecordItem_Model.model_validate(record) for record in rGet(f"{API_PREFIX}executions/{weid}/outputs", headers=getRequestHeaders())]

def getExecutionInputRecordItem(weid, name, obj_id) -> Optional[models.IODataRecordItem_Model]:
    io_data = getExecutionInputRecord(weid)
    for elem in io_data:
        if elem.Name == name and elem.ObjID == obj_id:
            return elem

def getExecutionOutputRecordItem(weid, name, obj_id) -> Optional[models.IODataRecordItem_Model]:
    io_data = getExecutionOutputRecord(weid)
    for elem in io_data:
        if elem.Name == name and elem.ObjID == obj_id:
            return elem


# --------------------------------------------------
# IO Data
# --------------------------------------------------

pydantic.validate_call(validate_return=True)
def getIODataRecord(iod_id: str):
    return models.IODataRecord_Model.model_validate(rGet(f"{API_PREFIX}iodata/{iod_id}", headers=getRequestHeaders()))

pydantic.validate_call(validate_return=True)
def insertIODataRecord(data: models.IODataRecord_Model):
    return rPost(f"{API_PREFIX}iodata", json=data.model_dump(mode='json'), headers=getRequestHeaders())

def setExecutionInputLink(weid, name, obj_id, link_eid, link_name, link_obj_id):
    return rPatch(f"{API_PREFIX}executions/{weid}/input_item/{name}/{obj_id}", json={"link": {"ExecID": link_eid, "Name": link_name, "ObjID": link_obj_id}}, headers=getRequestHeaders())

# TODO: validate input
def setExecutionInputObject(weid, name, obj_id, object_dict):
    return rPatch(f"{API_PREFIX}executions/{weid}/input_item/{name}/{obj_id}", json={"object": _dump(object_dict)}, headers=getRequestHeaders())

# TODO: validate input
def setExecutionOutputObject(weid, name, obj_id, object_dict):
    return rPatch(f"{API_PREFIX}executions/{weid}/output_item/{name}/{obj_id}", json={"object": _dump(object_dict)}, headers=getRequestHeaders())

def getPropertyArrayData(file_id, i_start, i_count):  # may not be used
    return rGet(f"{API_PREFIX}property_array_data/{file_id}/{i_start}/{i_count}", headers=getRequestHeaders())


# --------------------------------------------------
# Files
# --------------------------------------------------

from email.message import Message

def fileNameFromContentDisposition(value: str) -> str:
    """
    Extract the file name from a ``Content-Disposition`` header (RFC 6266).

    The REST API sends both forms, ``filename="name"; filename*=utf-8\'\'name``; the extended
    form (percent-encoded, any charset) is preferred, then the quoted or plain ``filename``.

    :param value: header value, e.g. ``attachment; filename="files.zip"; filename*=utf-8\'\'files.zip``
    :return: the file name, or an empty string if the header names none
    """
    import urllib.parse
    m = re.search(r"filename\*\s*=\s*([^']*)'[^']*'([^;]+)", value)
    if m:
        return urllib.parse.unquote(m.group(2).strip(), encoding=m.group(1) or 'utf-8')
    m = re.search(r'filename\s*=\s*"((?:[^"\\]|\\.)*)"', value)
    if m:
        return m.group(1)
    m = re.search(r'filename\s*=\s*([^;]+)', value)
    return m.group(1).strip() if m else ''

def getBinaryFileByID(fid) -> Tuple[bytes, str]:
    response = rGetRaw(f"{API_PREFIX}file/{fid}", headers=getRequestHeaders(), timeout=(4.0, 600.0))
    return response.content, fileNameFromContentDisposition(response.headers['Content-Disposition'])

def uploadBinaryFile(binary_data) -> str:
    return rPost(f"{API_PREFIX}file", files={"file": binary_data}, headers=getRequestHeaders())


# --------------------------------------------------
# Stat
# --------------------------------------------------

def getStatus():
    return rGet(f"{API_PREFIX}status", headers=getRequestHeaders())

def getExecutionStatistics() -> models.MupifDBStatus_Model.ExecutionStatistics_Model:
    return models.MupifDBStatus_Model.ExecutionStatistics_Model.model_validate(rGet(f"{API_PREFIX}execution_statistics", headers=getRequestHeaders()))

def getStatScheduler():
    return models.MupifDBStatus_Model.Stat_Model.SchedulerStat_Model.model_validate(rGet(f"{API_PREFIX}scheduler_statistics", headers=getRequestHeaders()))

def setStatScheduler(*args, session=None, **kw):
    return updateStatScheduler(*args, **kw)

def updateStatScheduler(runningTasks=None, scheduledTasks=None, load=None, processedTasks=None, waitingTasks=None, pendingTasks=None):
    """
    Store the scheduler statistics in the database, all given fields in one request (fields that are None are left unchanged).

    Needs an API which accepts ``values`` in ``PATCH scheduler_statistics`` (same version of mupifDB).
    """
    given = dict(runningTasks=runningTasks, scheduledTasks=scheduledTasks, load=load, processedTasks=processedTasks,
                 waitingTasks=waitingTasks, pendingTasks=pendingTasks)
    values = {f"scheduler.{k}": _dump(v) for k, v in given.items() if v is not None}
    if values:
        rPatch(f"{API_PREFIX}scheduler_statistics", json={"values": values}, headers=getRequestHeaders())


# --------------------------------------------------
# Settings
# --------------------------------------------------

pydantic.validate_call(validate_return=True)
def getSettings(maybe_init_db: bool = False) -> models.Settings_Model:
    if maybe_init_db:
        rGet(f"{API_PREFIX}database/maybe_init", headers=getRequestHeaders())
    return models.Settings_Model.model_validate(rGet(f"{API_PREFIX}settings", headers=getRequestHeaders()))


# --------------------------------------------------
# EDM
# --------------------------------------------------

def getEDMDataArray(DBName, Type):
    return rGet(f"{API_PREFIX}EDM/{DBName}/{Type}", headers=getRequestHeaders())

def getEDMData(DBName, Type, ID, path):
    if ID == '' or ID is None:
        return None
    return rGet(f"{API_PREFIX}EDM/{DBName}/{Type}/{ID}?path={path}", headers=getRequestHeaders())

def setEDMData(DBName, Type, ID, path, data):
    return rPatch(f"{API_PREFIX}EDM/{DBName}/{Type}/{ID}", json={"path": str(path), "data": _dump(data)}, headers=getRequestHeaders())

def createEDMData(DBName, Type, data):
    return rPost(f"{API_PREFIX}EDM/{DBName}/{Type}", json=_dump(data), headers=getRequestHeaders())

def cloneEDMData(DBName, Type, ID, shallow=[]):
    return rGet(f"{API_PREFIX}EDM/{DBName}/{Type}/{ID}/clone", params={"shallow": ' '.join(shallow)}, headers=getRequestHeaders())

def getSafeLinks(DBName, Type, ID, paths=[]):
    return rGet(f"{API_PREFIX}EDM/{DBName}/{Type}/{ID}/safe-links", params={"paths": ' '.join(paths)}, headers=getRequestHeaders())

def getEDMEntityIDs(DBName, Type, filter=None):
    return rPut(f"{API_PREFIX}EDM/{DBName}/{Type}/find", json={"filter": (filter if filter else {})}, headers=getRequestHeaders())

def uploadEDMBinaryFile(DBName, binary_data) -> str:
    return rPost(f"{API_PREFIX}EDM/{DBName}/blob/upload", files={"blob": binary_data}, headers=getRequestHeaders())

def getEDMBinaryFileByID(DBName, fid) -> Tuple[bytes, str]:
    response = rGetRaw(f"{API_PREFIX}EDM/{DBName}/blob/{fid}", headers=getRequestHeaders())
    d = response.headers['Content-Disposition']
    filename = re.findall("filename=(.+)", d)[0]
    return response.content, filename