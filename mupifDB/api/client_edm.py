"""
Python client of the Entity Data Model (EDM) part of the MuPIF DB REST API (``/api/EDM/...``).

The functions are re-exported by :mod:`mupifDB.api.client`. They use the server and the account
of :mod:`mupifDB.api.client_mupif` (``MUPIFDB_REST_SERVER``, ``API_CREDENTIALS_FILE``) and send the
lease of the current attempt, if any (``X-MupifDB-Lease``), so that writes made by a workflow are
fenced. Failed requests raise an exception (see :mod:`mupifDB.api.client_util`).

In all functions, *DBName* is the name of the EDM database (e.g. ``dms0``), *Type* an entity type
of its schema and *ID* the ID of an entity of that type. Paths use the dot notation described in
the EDM chapter of the documentation (e.g. ``csState[0].bendingMoment``).
"""
from mupifDB.api.client_mupif import getRequestHeaders
from .client_util import *
import json
import re
from typing import Any, Tuple
import pydantic

def _dump(data: Any) -> Any:
    """
    Convert *data* to JSON-compatible values, recursively: pydantic models are dumped (without
    ``None`` values, and without an empty ``id``, so that a model of a new entity does not carry it).

    :param data: pydantic model, list, dict or a plain value
    :return: *data* with all models replaced by dictionaries
    """
    if isinstance(data, pydantic.BaseModel):
        # Exclude None values and drop 'id' if creating a brand new entity
        d = data.model_dump(mode='json', exclude_none=True)
        if 'id' in d and (d['id'] is None or d['id'] == ''):
            d.pop('id', None)
        return d
    if isinstance(data, list):
        return [_dump(item) for item in data]
    if isinstance(data, dict):
        return {k: _dump(v) for k, v in data.items()}
    return data

def getEDMDataArray(DBName, Type, page=1, pageSize=20):
    """
    List the entities of type *Type*, one page at a time (``GET /api/EDM/{DBName}/{Type}``).

    :param str DBName: EDM database
    :param str Type: entity type
    :param int page: page number, from 1
    :param int pageSize: entities per page
    :return: ``{"collection": [{"id", "meta", "executionId", "createdDate", ...}], "pagination": {"page", "pageSize", "totalCount"}}``
    :rtype: dict
    """
    return rGet(f"api/EDM/{DBName}/{Type}", params={"page": page, "pageSize": pageSize}, headers=getRequestHeaders())

def getEDMData(DBName, Type, ID, path):
    """
    Read data addressed by a dot-notation path from an entity (``GET /api/EDM/{DBName}/{Type}/{ID}``).

    :param str DBName: EDM database
    :param str Type: entity type
    :param str ID: entity ID; empty or ``None`` returns ``None`` without a request
    :param str path: dot-notation path from the entity; empty: the entity itself
    :return: the value (e.g. ``{"value": 2.5, "unit": "m"}``), the entity as a dictionary, or a list
        of them for a path with wildcards
    """
    if ID == '' or ID is None:
        return None
    # as a query parameter, so that it is URL-encoded (filters may contain &, #, +, ...)
    return rGet(f"api/EDM/{DBName}/{Type}/{ID}", params={"path": path}, headers=getRequestHeaders())

def setEDMData(DBName, Type, ID, path, data):
    """
    Set attributes addressed by a dot-notation path (``PATCH /api/EDM/{DBName}/{Type}/{ID}``).

    :param str DBName: EDM database
    :param str Type: entity type
    :param str ID: entity ID
    :param str path: dot-notation path ending with a value attribute or ``meta``
    :param data: the value (e.g. ``{"value": 0.005, "unit": "km"}``), or a list of values, one for
        each path a path with wildcards resolves to; ``meta`` is merged with the given dictionary
    """
    return rPatch(f"api/EDM/{DBName}/{Type}/{ID}", json={"path": str(path), "data": _dump(data)}, headers=getRequestHeaders())

def createEDMData(DBName, Type, data):
    """
    Create an entity, with nested entities (``POST /api/EDM/{DBName}/{Type}``).

    The key ``_id`` of *data* (a MongoDB ID, never an attribute) is not sent.

    :param str DBName: EDM database
    :param str Type: entity type
    :param data: the attributes of the new entity; a link is a dictionary (new entity), an
        existing ID or a relative path to an entity created in the same request
    :return: ID of the new entity
    :rtype: str
    """
    payload = _dump(data)
    if isinstance(payload, dict):
        payload.pop('_id', None)
    return rPost(f"api/EDM/{DBName}/{Type}", json=payload, headers=getRequestHeaders())

def cloneEDMData(DBName, Type, ID, shallow=[]):
    """
    Copy an entity with the entities reachable from it (``GET /api/EDM/{DBName}/{Type}/{ID}/clone``).

    :param str DBName: EDM database
    :param str Type: entity type
    :param str ID: entity to copy
    :param list[str] shallow: IDs of entities the copy links to instead of copying them (see
        :func:`getSafeLinks`)
    :return: ID of the copy
    :rtype: str
    """
    return rGet(f"api/EDM/{DBName}/{Type}/{ID}/clone", params={"shallow": ' '.join(shallow)}, headers=getRequestHeaders())

def getSafeLinks(DBName, Type, ID, paths=[]):
    """
    IDs of the entities a clone can share, given the attributes which will be written into it
    (``GET /api/EDM/{DBName}/{Type}/{ID}/safe-links``).

    :param str DBName: EDM database
    :param str Type: entity type
    :param str ID: entity to be cloned
    :param list[str] paths: dot-notation paths (relative to the entity) of the attributes which will
        be modified
    :return: IDs of the reachable entities not on a path to any modified attribute
    :rtype: list[str]
    """
    return rGet(f"api/EDM/{DBName}/{Type}/{ID}/safe-links", params={"paths": ' '.join(paths)}, headers=getRequestHeaders())

def getEDMEntityIDs(DBName, Type, filter=None):
    """
    IDs of the entities matching a MongoDB query (``PUT /api/EDM/{DBName}/{Type}/find``).

    :param str DBName: EDM database
    :param str Type: entity type
    :param dict filter: MongoDB query on the stored entities, e.g. ``{"name.value": "mat0"}`` or
        ``{"meta.execution": "<execution ID>"}``; ``None``: all entities
    :rtype: list[str]
    """
    return rPut(f"api/EDM/{DBName}/{Type}/find", json={"filter": (filter if filter else {})}, headers=getRequestHeaders())

def uploadEDMBinaryFile(DBName, binary_data):
    """
    Store a file in the EDM database (``POST /api/EDM/{DBName}/blob/upload``).

    :param str DBName: EDM database
    :param binary_data: the file, an open binary file object or ``bytes``
    :return: ID of the stored file, to be referenced from an entity (e.g. ``{"FileID": ...}``)
    :rtype: str
    """
    return rPost(f"api/EDM/{DBName}/blob/upload", files={"blob": binary_data}, headers=getRequestHeaders())

def getEDMBinaryFileByID(DBName, fid) -> Tuple[bytes, str]:
    """
    Download a file stored by :func:`uploadEDMBinaryFile` (``GET /api/EDM/{DBName}/blob/{fid}``).

    :param str DBName: EDM database
    :param str fid: ID of the file
    :return: the content of the file and its name
    :rtype: tuple[bytes, str]
    """
    response = rGetRaw(f"api/EDM/{DBName}/blob/{fid}", headers=getRequestHeaders())
    d = response.headers['Content-Disposition']
    filename = re.findall("filename=(.+)", d)[0]
    return response.content, filename
