"""Shared test fixtures: a throwaway MongoDB server (skipped when ``mongod`` is missing)."""

import os
import shutil
import socket
import subprocess
import tempfile

import pymongo
import pytest

#: mongod binary: $MUPIFDB_TEST_MONGOD, else the one on $PATH, else the traditional system location
MONGOD = os.environ.get('MUPIFDB_TEST_MONGOD') or shutil.which('mongod') or '/usr/bin/mongod'


def _checkDatabases(client):
    """
    Fail if a document the tests wrote has a key its model does not declare (:mod:`mupifDB.dbcheck`): the API could
    not read it back. (Missing fields are not checked: some tests insert minimal records directly.)
    """
    from mupifDB import dbcheck
    problems = []
    for name in client.list_database_names():
        if name not in ('admin', 'local', 'config'):
            problems += [f'{name}: {p}' for p in dbcheck.checkDatabase(client[name], types={'extra_forbidden'})]
    if problems:
        pytest.fail('Documents written by the tests have keys mupifDB.models do not declare:\n' + '\n'.join(problems))


@pytest.fixture(scope='session')
def mongo():
    """A mongod on a free port for the whole test session; yields a client (its port: ``client.PORT``)."""
    if not os.path.exists(MONGOD):
        pytest.skip(f'mongod not found ({MONGOD})')
    s = socket.socket()
    s.bind(('127.0.0.1', 0))
    port = s.getsockname()[1]
    s.close()
    tmp = tempfile.mkdtemp(prefix='mupifdb-test-api-')
    proc = subprocess.Popen([MONGOD, '--port', str(port), '--bind_ip', '127.0.0.1', '--dbpath', tmp, '--quiet'],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    client = pymongo.MongoClient(f'mongodb://127.0.0.1:{port}', serverSelectionTimeoutMS=20000)
    client.PORT = port
    try:
        client.admin.command('ping')
        yield client
        _checkDatabases(client)
    finally:
        client.close()
        proc.terminate()
        try:
            proc.wait(30)
        except subprocess.TimeoutExpired:
            # mongod sometimes takes long to shut down; waiting 10 s only failed the last test of the session
            proc.kill()
            proc.wait()
        shutil.rmtree(tmp, ignore_errors=True)
