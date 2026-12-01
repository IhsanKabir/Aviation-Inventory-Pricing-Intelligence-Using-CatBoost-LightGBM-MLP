"""/api/v1/app — the desktop self-update channel.

Field report 1 Dec 2026: every Travel Ops Console install saw "Could not check
for updates" because the iata-code-validator repo went PRIVATE and the router
read GitHub anonymously (404 -> 502). With APP_RELEASE_GITHUB_TOKEN set, the
release and its files are read through the GitHub API with the token; the
token never follows GitHub's redirect to its file storage host.
"""
import sys
import urllib.request
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).parent.parent))

from apps.api.app.routers import app_release as ar  # noqa: E402

API = "https://api.github.com/repos/IhsanKabir/iata-code-validator/releases/assets"
RELEASE = {
    "tag_name": "v1.60.0", "body": "notes", "published_at": "2026-11-30T11:00:33Z",
    "assets": [
        {"name": "TravelOpsConsole.exe", "url": f"{API}/1",
         "browser_download_url": "https://github.com/x/releases/download/v1.60.0/TravelOpsConsole.exe"},
        {"name": "TravelOpsConsole.exe.sha256", "url": f"{API}/2",
         "browser_download_url": "https://github.com/x/releases/download/v1.60.0/TravelOpsConsole.exe.sha256"},
    ],
}


class _Body:
    def __init__(self, data: bytes):
        self._data = data

    def read(self, *_a):
        data, self._data = self._data, b""
        return data

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_a):
        return False


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(ar.router, prefix="/api/v1/app")
    return TestClient(app)


def test_with_a_token_files_are_read_through_the_api_with_it(monkeypatch):
    monkeypatch.setattr(ar, "_GH_TOKEN", "tok")
    req = ar._asset_request(RELEASE["assets"][0], "text/plain")
    assert req.full_url == f"{API}/1"
    assert req.get_header("Authorization") == "Bearer tok"
    assert req.get_header("Accept") == "application/octet-stream"


def test_without_a_token_files_are_read_from_the_public_link(monkeypatch):
    monkeypatch.setattr(ar, "_GH_TOKEN", "")
    req = ar._asset_request(RELEASE["assets"][0], "text/plain")
    assert req.full_url.startswith("https://github.com/")
    assert req.get_header("Authorization") is None
    assert req.get_header("Accept") == "text/plain"


def test_the_token_is_not_sent_on_to_another_host():
    handler = ar._DropAuthOnOtherHost()
    req = urllib.request.Request(f"{API}/1", headers={"Authorization": "Bearer tok"})
    away = handler.redirect_request(
        req, None, 302, "Found", {}, "https://objects.githubusercontent.com/f?sig=1")
    same = handler.redirect_request(req, None, 302, "Found", {}, f"{API}/9")
    assert away.get_header("Authorization") is None
    assert same.get_header("Authorization") == "Bearer tok"


def test_latest_answers_for_a_private_repo_with_its_checksum(monkeypatch):
    monkeypatch.setattr(ar, "_GH_TOKEN", "tok")
    monkeypatch.setattr(ar, "_fetch_latest_release", lambda _k, _c: RELEASE)
    seen = []

    def fake_open(req, timeout):
        seen.append((req.full_url, req.get_header("Authorization")))
        return _Body(b"abc123  TravelOpsConsole.exe\n")

    monkeypatch.setattr(ar, "_open", fake_open)
    res = _client().get("/api/v1/app/latest")
    assert res.status_code == 200
    body = res.json()
    assert body["version"] == "1.60.0"
    assert body["sha256"] == "abc123"
    assert body["download_url"].endswith("/api/v1/app/download")
    assert seen == [(f"{API}/2", "Bearer tok")]


def test_download_streams_the_exe_read_with_the_token(monkeypatch):
    monkeypatch.setattr(ar, "_GH_TOKEN", "tok")
    monkeypatch.setattr(ar, "_fetch_latest_release", lambda _k, _c: RELEASE)
    seen = []

    def fake_open(req, timeout):
        seen.append(req.full_url)
        return _Body(b"MZ-exe-bytes")

    monkeypatch.setattr(ar, "_open", fake_open)
    res = _client().get("/api/v1/app/download")
    assert res.status_code == 200
    assert res.content == b"MZ-exe-bytes"
    assert 'filename="TravelOpsConsole.exe"' in res.headers["content-disposition"]
    assert seen == [f"{API}/1"]


def test_a_failed_github_lookup_is_still_a_502(monkeypatch):
    def boom(_k, _c):
        raise RuntimeError("404")

    monkeypatch.setattr(ar, "_fetch_latest_release", boom)
    assert _client().get("/api/v1/app/latest").status_code == 502
