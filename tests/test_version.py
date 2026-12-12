from __future__ import annotations

from starlette.testclient import TestClient


def test_version_public(main_module):
    client = TestClient(main_module.app)
    r = client.get("/version")
    assert r.status_code == 200
    data = r.json()
    assert data.get("version")
    assert data.get("name")
    fp = data.get("code_fingerprint")
    assert isinstance(fp, str)
    assert len(fp) == 12


_ROOT = __import__("pathlib").Path(__file__).resolve().parent.parent


def _version_file() -> str:
    return (_ROOT / "VERSION").read_text(encoding="utf-8").strip()


def test_version_comes_from_version_file(main_module, monkeypatch) -> None:
    monkeypatch.delenv("MIGRATION_ENGINE_VERSION", raising=False)
    assert main_module.release_version() == _version_file()
    monkeypatch.setenv("MIGRATION_ENGINE_VERSION", "9.9.9-build")
    assert main_module.release_version() == "9.9.9-build"


def test_version_endpoint_reports_version_file(main_module) -> None:
    client = TestClient(main_module.app)
    assert client.get("/version").json()["version"] == main_module.app.version


def test_version_file_is_semver() -> None:
    import re

    assert re.fullmatch(r"\d+\.\d+\.\d+", _version_file())
