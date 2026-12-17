"""
Tests of serving DT Explorer (``mount_dt_explorer`` of mupifDB.api.main): the static files of its directory under
``/dt_explorer/``, nothing outside it, and nothing at all without the directory.

The API module is imported once the test MongoDB runs (as in the other API tests); the mount is tried on fresh
FastAPI applications, with a fake DT Explorer directory.
"""

import importlib
import os
import sys

import pytest


@pytest.fixture(scope='module')
def main(mongo):
    """The API module (on the test MongoDB)."""
    os.environ['MUPIFDB_MONGODB_PORT'] = str(mongo.PORT)
    if 'mupifDB.api.main' in sys.modules:
        return importlib.reload(sys.modules['mupifDB.api.main'])
    import mupifDB.api.main as main
    return main


@pytest.fixture
def explorer_dir(tmp_path):
    """A fake DT Explorer: the page, a module, a style; and a file next to the directory (not to be served)."""
    root = tmp_path / 'DTExplorer'
    (root / 'src').mkdir(parents=True)
    (root / 'css').mkdir()
    (root / 'index.html').write_text('<!DOCTYPE html><title>DT Explorer</title>')
    (root / 'src' / 'config.js').write_text("export const API_URL = '/api/';\n")
    (root / 'css' / 'explorer.css').write_text('body {}\n')
    (tmp_path / 'secret.txt').write_text('not served')
    return root


def test_serves_the_directory(main, explorer_dir):
    """The page, its modules (as JavaScript, which browsers require of modules) and styles are served."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    app = FastAPI()
    assert main.mount_dt_explorer(app, str(explorer_dir)) is True
    client = TestClient(app)
    r = client.get('/dt_explorer/')
    assert r.status_code == 200 and 'DT Explorer' in r.text and r.headers['content-type'].startswith('text/html')
    # without the slash, a redirect (the page's relative URLs need it)
    r = client.get('/dt_explorer', follow_redirects=False)
    assert r.status_code in (301, 307) and r.headers['location'].endswith('/dt_explorer/')
    r = client.get('/dt_explorer/src/config.js')
    assert r.status_code == 200 and 'API_URL' in r.text
    assert r.headers['content-type'].split(';')[0] in ('text/javascript', 'application/javascript')
    assert client.get('/dt_explorer/css/explorer.css').headers['content-type'].startswith('text/css')
    assert client.get('/dt_explorer/nothing.js').status_code == 404


def test_nothing_outside_the_directory(main, explorer_dir):
    """Paths leaving the directory are refused."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    app = FastAPI()
    main.mount_dt_explorer(app, str(explorer_dir))
    client = TestClient(app)
    for path in ['/dt_explorer/../secret.txt', '/dt_explorer/%2e%2e/secret.txt', '/dt_explorer/src/..%2f..%2fsecret.txt']:
        r = client.get(path)
        assert r.status_code == 404 and 'not served' not in r.text, path


def test_no_directory(main, tmp_path):
    """Without the directory (or its index.html) nothing is mounted: /dt_explorer/ is 404, the API starts."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    app = FastAPI()
    assert main.mount_dt_explorer(app, str(tmp_path / 'missing')) is False
    (tmp_path / 'empty').mkdir()
    assert main.mount_dt_explorer(app, str(tmp_path / 'empty')) is False
    assert TestClient(app).get('/dt_explorer/').status_code == 404
