"""routers/app_release.py - desktop-app self-update channel.

WHY THIS EXISTS
    The Travel Ops Console / IATA Code Validator desktop client used to
    check GitHub Releases directly for updates. Corporate networks (e.g.
    USBA) block github.com / api.github.com / objects.githubusercontent.com,
    so those users could never update — but they CAN reach this API (the
    client already authenticates against it). This router mirrors the GitHub
    release to firewalled clients: CI keeps publishing the .exe to GitHub,
    and the backend (which has internet) fronts it.

MOUNT in app/main.py (next to the other include_router calls, ~line 54):
    from .routers import app_release as app_release_router
    app.include_router(
        app_release_router.router, prefix="/api/v1/app", tags=["App Updates"],
    )

ENDPOINTS
    GET /api/v1/app/latest    -> {version, notes, download_url, sha256}  (auth)
    GET /api/v1/app/download  -> streams the latest .exe                 (auth)

The desktop client (src/updater.py) calls /latest FIRST, falls back to
GitHub on any failure, and verifies the streamed bytes against `sha256`
before swapping the running exe.

CLOUD RUN NOTE
    Streaming a ~420MB binary needs a longer request timeout than the 300s
    default. Deploy with `--timeout=600` (the CI deploy step's gcloud run
    deploy). Memory is fine — the stream is chunked, never buffered.

OPTIONAL ENV
    APP_RELEASE_GITHUB_REPO   default "IhsanKabir/iata-code-validator"
    APP_RELEASE_ASSET_NAME    default "TravelOpsConsole.exe"
                              (falls back to the legacy IATACodeValidator.exe)
    APP_RELEASE_GITHUB_TOKEN  read-only token (Contents: read). REQUIRED while
                              the iata repo is private: GitHub answers 404 to
                              anonymous reads, so /latest gave 502 and no
                              install could update (field report 1 Dec 2026).
                              With it, release files are read through the API
                              asset URL; the token never leaves api.github.com.
    APP_PUBLIC_BASE_URL       optional explicit https base for download_url
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse

log = logging.getLogger(__name__)
router = APIRouter()

# MULTI-APP: one release channel per desktop product, selected by ?app=<key>.
# "iata" stays the default so existing updaters (no query param) keep working.
APPS: dict[str, dict[str, str]] = {
    "iata": {
        "repo": os.environ.get("APP_RELEASE_GITHUB_REPO", "IhsanKabir/iata-code-validator"),
        # The exe was renamed to TravelOpsConsole.exe; releases carry BOTH names for
        # a while. Serve the NEW name when present, fall back to the legacy one so
        # older releases still resolve. APP_RELEASE_ASSET_NAME overrides the choice.
        "asset": os.environ.get("APP_RELEASE_ASSET_NAME", "TravelOpsConsole.exe"),
        "asset_fallback": "IATACodeValidator.exe",
    },
    "discount-report": {
        "repo": os.environ.get(
            "DISCOUNT_APP_GITHUB_REPO",
            "IhsanKabir/Aviation-Inventory-Pricing-Intelligence-Using-CatBoost-LightGBM-MLP"),
        "asset": os.environ.get("DISCOUNT_APP_ASSET_NAME", "OTADiscountReport.exe"),
    },
}
_DEFAULT_APP = "iata"
_GH_TOKEN = os.environ.get("APP_RELEASE_GITHUB_TOKEN", "").strip()
_PUBLIC_BASE = os.environ.get("APP_PUBLIC_BASE_URL", "").rstrip("/")
_UA = "aero-pulse-api/app-release-proxy"

# Short PER-APP in-process cache so up-to-10 Cloud Run instances don't blow
# GitHub's unauthenticated 60-req/hour/IP limit on the metadata call. Keyed by
# app so one product's cached release can never be served for another.
_CACHE_TTL = 300.0
_cache: dict[str, dict[str, object]] = {}


def _app_config(app_key: str | None) -> tuple[str, dict[str, str]]:
    key = (app_key or _DEFAULT_APP).strip().lower()
    cfg = APPS.get(key)
    if not cfg:
        raise HTTPException(status_code=404, detail=f"Unknown app '{key}'.")
    return key, cfg


def _gh_request(url: str, accept: str) -> urllib.request.Request:
    headers = {"Accept": accept, "User-Agent": _UA}
    if _GH_TOKEN:
        headers["Authorization"] = f"Bearer {_GH_TOKEN}"
    return urllib.request.Request(url, headers=headers)


# GitHub's asset CDN can 403 a datacenter request with a generic User-Agent.
_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)


class _DropAuthOnOtherHost(urllib.request.HTTPRedirectHandler):
    """An API asset read is redirected to GitHub's file storage host, which
    rejects a request carrying a second credential and must never see our
    token. Keep Authorization only while the host stays the same."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None and urlparse(newurl).hostname != urlparse(req.full_url).hostname:
            new.remove_header("Authorization")
        return new


_OPENER = urllib.request.build_opener(_DropAuthOnOtherHost)


def _open(req: urllib.request.Request, timeout: float):
    return _OPENER.open(req, timeout=timeout)


def _asset_request(asset: dict, accept: str, user_agent: str = _UA) -> urllib.request.Request:
    """Request for one release file. With a token (needed while the repo is
    private, where the public link 404s) read it through the API asset URL,
    which serves the bytes only for Accept: application/octet-stream."""
    if _GH_TOKEN and asset.get("url"):
        return urllib.request.Request(asset["url"], headers={
            "Accept": "application/octet-stream",
            "User-Agent": user_agent,
            "Authorization": f"Bearer {_GH_TOKEN}",
        })
    return urllib.request.Request(
        asset["browser_download_url"], headers={"Accept": accept, "User-Agent": user_agent})


_NEGATIVE_CACHE_TTL = 60.0   # failed lookups (rate limit, 404) back off briefly too


def _fetch_latest_release(app_key: str, cfg: dict[str, str]) -> dict:
    """GitHub releases/latest for one app, cached briefly per app (success AND
    failure — otherwise a rate-limited/absent release makes every request hammer
    GitHub and burn the anonymous quota even faster)."""
    now = time.monotonic()
    entry = _cache.get(app_key, {})
    if entry.get("data") is not None and (now - float(entry.get("at", 0.0))) < _CACHE_TTL:
        return entry["data"]  # type: ignore[return-value]
    if entry.get("failed_at") is not None \
            and (now - float(entry["failed_at"])) < _NEGATIVE_CACHE_TTL:
        raise RuntimeError("release lookup recently failed (negative cache)")
    api = f"https://api.github.com/repos/{cfg['repo']}/releases/latest"
    try:
        with urllib.request.urlopen(
            _gh_request(api, "application/vnd.github+json"), timeout=20,
        ) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception:
        _cache[app_key] = {**entry, "failed_at": now}
        raise
    _cache[app_key] = {"data": data, "at": now}
    return data


def _asset_names(cfg: dict[str, str]) -> tuple[str, ...]:
    """Preferred asset name first, then any legacy alias."""
    names = [cfg["asset"]]
    fb = cfg.get("asset_fallback")
    if fb and fb != cfg["asset"]:
        names.append(fb)
    return tuple(names)


def _find_asset(cfg: dict[str, str], data: dict) -> dict | None:
    """The first asset (preferred name first) this release actually has."""
    assets = data.get("assets") or []
    for name in _asset_names(cfg):
        for a in assets:
            if a.get("name") == name and a.get("browser_download_url"):
                return a
    return None


def _resolve_asset(cfg: dict[str, str], data: dict) -> tuple[str, str] | None:
    """(filename, download_url) of the first asset name this release actually has."""
    a = _find_asset(cfg, data)
    return (a["name"], a["browser_download_url"]) if a else None


def _asset_url(cfg: dict[str, str], data: dict) -> str | None:
    hit = _resolve_asset(cfg, data)
    return hit[1] if hit else None


def _sha256_from_release(cfg: dict[str, str], data: dict) -> str:
    """Read the sibling <asset>.sha256 release asset, if CI published one."""
    hit = _resolve_asset(cfg, data)
    served = hit[0] if hit else cfg["asset"]
    for a in (data.get("assets") or []):
        if a.get("name") == f"{served}.sha256":
            try:
                with _open(_asset_request(a, "text/plain"), timeout=15) as resp:
                    return resp.read().decode("utf-8").strip().split()[0]
            except Exception:  # noqa: BLE001
                return ""
    return ""


@router.get("/latest")
def latest_version(
    request: Request,
    app: str | None = None,
) -> dict:
    """Version manifest for the desktop updater. PUBLIC on purpose: the release
    metadata is already public on GitHub, the /download mirror below is public,
    and a signed-out (or expired-session) install must still be able to learn an
    update exists — otherwise a broken old version could never receive the fix.
    Auth-gating this broke the auto-update channel + the /downloads page
    (field report 2026-07-07). ?app=<key> selects the product (default 'iata')."""
    app_key, cfg = _app_config(app)
    try:
        data = _fetch_latest_release(app_key, cfg)
    except Exception as exc:  # noqa: BLE001
        log.warning("app/latest[%s]: GitHub fetch failed: %s", app_key, exc)
        raise HTTPException(status_code=502, detail="Upstream release unavailable.")
    if data.get("draft") or data.get("prerelease") or not _asset_url(cfg, data):
        raise HTTPException(status_code=404, detail="No published release asset.")
    tag = (data.get("tag_name") or "").strip()
    if not tag:
        raise HTTPException(status_code=404, detail="No published release.")
    base = _PUBLIC_BASE or str(request.base_url).rstrip("/")
    # Behind the Cloud Run proxy request.base_url is http:// — but the public
    # service is https-only and the desktop's open_download allowlist matches
    # the https origin, so an http URL would be refused by the client.
    if base.startswith("http://") and not any(
            h in base for h in ("localhost", "127.0.0.1")):
        base = "https://" + base[len("http://"):]
    suffix = "" if app_key == _DEFAULT_APP else f"?app={app_key}"
    return {
        "version": _version_from_tag(tag),
        "notes": data.get("body") or "",
        "published_at": data.get("published_at") or "",
        "download_url": f"{base}/api/v1/app/download{suffix}",
        "sha256": _sha256_from_release(cfg, data),
    }


def _version_from_tag(tag: str) -> str:
    """Extract the dotted numeric version from a release tag. Handles both
    'v1.2.3' (iata) and 'desktop-v0.1.5' (discount) — `lstrip('v')` failed the
    latter (leading 'd'), so every discount-app updater saw a non-numeric
    version and reported 'up to date' forever. Falls back to the raw tag."""
    m = re.search(r"v?(\d+(?:\.\d+)*)\s*$", tag)
    return m.group(1) if m else tag


@router.get("/download")
def download(app: str | None = None) -> StreamingResponse:
    """Stream the latest binary through this (reachable) host. PUBLIC by design.

    Intentionally unauthenticated: the website Download button is a plain
    browser navigation that cannot send the X-User-Session header. The app's
    builds are shared with every staff install anyway; this mirror makes the
    download reachable on corporate networks that block GitHub, and (with
    APP_RELEASE_GITHUB_TOKEN) while the repo is private. The desktop updater
    also hits this route (its session header is just ignored here).
    ?app=<key> selects the product (default 'iata').

    A 302 redirect to GitHub would defeat the purpose — the corporate client
    can't reach GitHub — so we proxy the bytes, chunked (constant memory).
    """
    app_key, cfg = _app_config(app)
    try:
        asset = _find_asset(cfg, _fetch_latest_release(app_key, cfg))
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"release lookup failed: {exc}")
    if not asset:
        raise HTTPException(status_code=404, detail="No release asset.")
    served_name = asset["name"]

    # Browser-like User-Agent (see _BROWSER_UA). Fetch eagerly and surface any
    # failure as 502 rather than an unhandled 500. We deliberately do NOT set a
    # manual Content-Length on the streaming response — Starlette chunks it.
    try:
        upstream = _open(
            _asset_request(asset, "application/octet-stream", _BROWSER_UA), timeout=60)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"asset fetch failed: {exc}")

    def _stream():
        try:
            while True:
                chunk = upstream.read(1024 * 256)  # 256 KB
                if not chunk:
                    break
                yield chunk
        finally:
            upstream.close()

    return StreamingResponse(
        _stream(),
        media_type="application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{served_name}"'},
    )
