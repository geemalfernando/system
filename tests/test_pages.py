"""Smoke tests: every main page renders with local storage in a temp folder."""
import importlib
import sys

import pytest

PAGES = [
    "/",
    "/vehicles",
    "/vehicles/shipping",
    "/vehicles/sold",
    "/vehicles/create",
    "/sales",
    "/tax",
    "/reports/taxes",
]


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("APP_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("UPLOAD_FOLDER", str(tmp_path / "uploads"))
    sys.modules.pop("server", None)
    server = importlib.import_module("server")
    return server.app.test_client()


@pytest.mark.parametrize("path", PAGES)
def test_page_renders(client, path):
    assert client.get(path).status_code == 200
