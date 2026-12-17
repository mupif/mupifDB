"""
Unit tests of the EDM functions of the REST client (:mod:`mupifDB.api.client_edm`); ``requests`` is
replaced by a fake recording the requests, no REST API is needed.
"""
import types
import urllib.parse

import pytest


@pytest.fixture
def sent(monkeypatch):
    """The list of ``(method, url, params)`` of the requests sent; every request succeeds with ``{}``."""
    import requests
    from mupifDB.api import client_util, client_mupif
    calls = []

    def fakeRequest(method):
        def request(url, headers=None, params=None, **kw):
            calls.append((method, url, params))
            prepared = requests.Request(method.upper(), url, params=params).prepare()
            return types.SimpleNamespace(status_code=200, reason='OK', text='{}', json=lambda: {},
                                         request=types.SimpleNamespace(method=method.upper(), url=prepared.url))
        return request
    for method in ('get', 'post', 'patch', 'put', 'delete'):
        monkeypatch.setattr(client_util.requests, method, fakeRequest(method))
    monkeypatch.setattr(client_mupif, 'getAuthToken', lambda: None)
    return calls


def test_path_is_encoded(sent):
    """
    The path of getEDMData is sent as a query parameter, so that it is URL-encoded.

    Regression: the path was put into the URL as it was, so a filter with ``&``, ``#`` or ``+``
    (e.g. ``csState[:|a+b>1]``) reached the API cut or changed.
    """
    import requests
    from mupifDB.api import client_edm
    path = 'csState[:|eps_axial["value"]+1>800 and "a&b#c" != ""].bendingMoment'
    client_edm.getEDMData('db', 'BeamState', 'ID1', path)
    method, url, params = sent[-1]
    assert url.endswith('api/EDM/db/BeamState/ID1') and params == {'path': path}
    query = urllib.parse.urlparse(requests.Request('GET', url, params=params).prepare().url).query
    assert urllib.parse.parse_qs(query)['path'] == [path]
    # no request without an ID
    n = len(sent)
    assert client_edm.getEDMData('db', 'BeamState', '', path) is None and len(sent) == n


def test_list_pages(sent):
    """getEDMDataArray asks for the given page of the (paginated) listing."""
    from mupifDB.api import client_edm
    client_edm.getEDMDataArray('db', 'Beam')
    assert sent[-1][2] == {'page': 1, 'pageSize': 20}
    client_edm.getEDMDataArray('db', 'Beam', page=3, pageSize=50)
    assert sent[-1][2] == {'page': 3, 'pageSize': 50}
