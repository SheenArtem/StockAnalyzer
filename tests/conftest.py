"""Shared pytest fixtures + sys.path bootstrap.

Project layout is flat (analysis_engine.py / piotroski.py at REPO root, not in
src/). Adding REPO to sys.path here so tests can `from piotroski import ...`
without packaging gymnastics.
"""
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


import pytest


@pytest.fixture
def local_web_client(monkeypatch):
    """AppTest has no WebSocket. Supply the same transport as a local browser."""
    from types import SimpleNamespace
    from tornado.httputil import HTTPHeaders
    from streamlit.runtime import context

    request = SimpleNamespace(remote_ip='127.0.0.1', headers=HTTPHeaders({'Host': 'localhost:8501'}))
    monkeypatch.setattr(context, '_get_request', lambda: request)
