"""
Tests of the live log endpoint of the REST API (``GET /executions/{uid}/livelog/{num}``): it reads the tail of the
execution's logger, which need not be trusted, so a pickled answer must be refused and not run.
"""

import logging
import pickle
import threading

import pytest
import Pyro5.api

import mupif as mp
from mupifDB.api.test_lease_api import api, add  # noqa: F401 (api is a fixture)


class CreatesMarker:
    """Pickled, this object creates the file *path* when unpickled (``open(path, 'w')``)."""
    def __init__(self, path): self.path = str(path)
    def __reduce__(self): return (open, (self.path, 'w'))


@Pyro5.api.expose
class PickleTail:
    """A malicious logger: its tail is a pickle which creates the marker file *path* when unpickled."""
    def __init__(self, path): self.path = path
    def tail(self, num=-1, raw=False): return pickle.dumps(CreatesMarker(self.path))


@pytest.fixture
def daemon():
    """A Pyro daemon on 127.0.0.1, running in a thread of this process (where the API runs, and a payload would)."""
    d = Pyro5.api.Daemon(host='127.0.0.1')
    threading.Thread(target=d.requestLoop, daemon=True).start()
    yield d
    d.shutdown()


def test_livelogRefusesPickle(api, daemon, tmp_path):
    """The logger answers with a pickle: the request fails and the pickle is not run."""
    client, main, user = api
    weid = add(main, status='Running', loggerURI=str(daemon.register(PickleTail(tmp_path / 'marker'))))
    with pytest.raises(ValueError, match='refused'):
        client.get(f'/api/executions/{weid}/livelog/10')
    assert not (tmp_path / 'marker').exists()


def test_livelogFormatsRecords(api, daemon):
    """A mupif log receiver: its last records are returned formatted."""
    client, main, user = api
    tail = mp.pyrolog.TailLogHandler(capacity=10)
    tail.emit(logging.makeLogRecord({'msg': 'step %d done', 'args': (3,), 'levelname': 'INFO', 'levelno': 20, 'filename': 'wf.py', 'lineno': 12}))
    weid = add(main, status='Running', loggerURI=str(daemon.register(mp.pyrolog.PyroLogReceiver(tailHandler=tail))))
    r = client.get(f'/api/executions/{weid}/livelog/10')
    assert r.status_code == 200
    [line] = r.json()
    assert line.endswith('INFO wf.py:12 step 3 done')
