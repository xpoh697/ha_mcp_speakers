"""Hybrid local 'My Wave' recommendation engine for ha_mcp_speakers.

Stores profiles, feedback, artist weights, playlists, sessions, and settings in
SQLite (/data/wave.db) using WAL mode, schema migrations, and BEGIN IMMEDIATE
write retries. Integrates with Last.fm (optional API key, LRU TTL cache, safe
fallback to local DB) and Music Assistant WebSocket API (persistent background
event loop, optional token auth pinned to MA origin, circuit breaker).
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from datetime import datetime, timezone
import hashlib
import ipaddress
import json
import math
import os
import random
import re
import shutil
import sqlite3
import stat
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable, Coroutine, Optional

try:
    import websockets
except ImportError:  # pragma: no cover - optional only during isolated tests
    websockets = None  # type: ignore[assignment]


DEFAULT_DB_PATH = "/data/wave.db"
DEFAULT_OPTIONS_PATH = "/data/options.json"
DEFAULT_MA_URL = "http://192.168.100.5:8095"
LASTFM_API_BASE = "https://ws.audioscrobbler.com/2.0/"
DEEZER_API_BASE = "https://api.deezer.com"
MUSICBRAINZ_API_BASE = "https://musicbrainz.org/ws/2"
LISTENBRAINZ_LABS_BASE = "https://labs.api.listenbrainz.org"
LISTENBRAINZ_SIMILAR_ALGO = (
    "session_based_days_7500_session_300_contribution_5_threshold_10_limit_100_filter_True_skip_30"
)
HTTP_USER_AGENT = "ha_mcp_speakers/1.6.10 (https://github.com/xpoh1980/ha_mcp_speakers)"
_MBID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_PLAYER_ID_RE = re.compile(r"^[A-Za-z0-9_.:@\-]{1,128}$")
LIVE_PROBE_COALESCE_SECONDS = 2.0
LIVE_CACHE_MAX_ENTRIES = 128
LIVE_CACHE_TTL_SECONDS = 30.0
SCHEMA_VERSION = 2

DEFAULT_PROFILES = ("Виталий", "Алёна", "Макс", "Таня", "Дом")
PROFILE_ALIASES = {
    "татьяна": "Таня",
    "танечка": "Таня",
    "виталик": "Виталий",
    "максим": "Макс",
    "алена": "Алёна",
    "общий": "Дом",
    "семья": "Дом",
}
DEFAULT_IDENTITY_MAP_PATH = "/data/identity_map.json"
DEFAULT_MA_USER_TOKENS_PATH = "/data/ma_user_tokens.json"
DEFAULT_MA_FAVORITE_PROFILE = "Дом"
MA_USER_TOKENS_MAX_BYTES = 64 * 1024
MA_USER_HTTP_MAX_BYTES = 1024 * 1024
MA_USER_HTTP_TIMEOUT_SECONDS = 8.0
ALLOWED_MEDIA_TYPES = ("auto", "track", "artist", "album", "playlist", "radio")
ALLOWED_ZONES = ("all", "floor1", "floor2", "local")
ALLOWED_PLAYBACK_CONTROL_ACTIONS = (
    "pause",
    "resume",
    "stop",
    "next",
    "prev",
    "seek",
    "volume_up",
    "volume_down",
    "volume_set",
    "zone",
)
_ZONE_EXACT_NAMES: dict[str, tuple[str, ...]] = {
    "all": ("везде", "все колонки", "все яндекс колонки", "all"),
    "floor1": ("1й этаж", "1 й этаж", "1 этаж", "первый этаж", "этаж 1", "floor 1", "floor1"),
    "floor2": ("2й этаж", "2 й этаж", "2 этаж", "второй этаж", "этаж 2", "floor 2", "floor2"),
}
_ZONE_SUBSTR_NAMES: dict[str, tuple[str, ...]] = {
    "all": ("везде", "все колонки", "все яндекс"),
    "floor1": ("1й этаж", "1 этаж", "первый этаж"),
    "floor2": ("2й этаж", "2 этаж", "второй этаж"),
}
MAX_SEEK_SECONDS = 24 * 3600
WAVE_QUEUE_PRELOAD_COUNT = 10
DEDUP_TTL_SECONDS = 60.0
DEDUP_MAX_ENTRIES = 256
_OPAQUE_USER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")


class _SecretStr:
    """Wrapper preventing bearer tokens from leaking into repr/str/tracebacks."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        self._value = value

    def reveal(self) -> str:
        return self._value

    def __bool__(self) -> bool:
        return bool(self._value)

    def __repr__(self) -> str:
        return "***"

    def __str__(self) -> str:
        return "***"
DEFAULT_MA_SYNC_INTERVAL_SECONDS = 300
MIN_MA_SYNC_INTERVAL_SECONDS = 30
MAX_MA_SYNC_INTERVAL_SECONDS = 3600
MA_FAV_PAGE_LIMIT = 100
MA_FAV_MAX_PAGES = 500
MA_SYNC_DEBOUNCE_SECONDS = 1.5
MA_REVERSE_QUEUE_MAX = 64
ALLOWED_FEEDBACK_ACTIONS = ("like", "dislike", "skip", "play")
WEIGHT_DELTAS = {
    "like": 2.0,
    "play": 0.2,
    "skip": -0.5,
    "dislike": -3.0,
}
WEIGHT_MIN = -5.0
WEIGHT_MAX = 10.0

RECENT_EXCLUDE_LIMIT = 20
MAX_PLAYLIST_ITEMS = 500
MAX_TEXT_LEN = 200
MAX_DESC_LEN = 500
MAX_SETTING_LEN = 2048
MAX_LASTFM_RESPONSE_BYTES = 512 * 1024
LASTFM_CACHE_MAX_ENTRIES = 500
LASTFM_CACHE_MAX_BYTES = 2 * 1024 * 1024
LASTFM_CACHE_TTL_SECONDS = 3600.0
LASTFM_TIMEOUT_SECONDS = 4.0

MA_WS_TIMEOUT_SECONDS = 8.0
MA_CB_THRESHOLD = 3
MA_CB_COOLDOWN_SECONDS = 20.0
MA_RECONNECT_BASE_SECONDS = 0.5
MA_RECONNECT_MAX_SECONDS = 30.0

# Reject arbitrary direct network/file schemes when dispatching play_media to MA.
DISALLOWED_MEDIA_SCHEMES = {"http", "https", "file", "ftp", "ftps", "sftp", "smb", "data", "javascript"}


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def normalize_key(text: str) -> str:
    cleaned = re.sub(r"\s+", " ", (text or "").strip().lower())
    return cleaned


def make_track_key(artist: str, track: str) -> str:
    return f"{normalize_key(artist)}::{normalize_key(track)}"


def _clean_text(value: Any, max_len: int = MAX_TEXT_LEN) -> str:
    if value is None:
        return ""
    s = str(value).replace("\x00", "").replace("\r", " ").replace("\n", " ").strip()
    return s[:max_len]


def _sanitize_error(exc: Any, secrets: tuple[str, ...] = ()) -> str:
    """Return a concise, secret-free error description safe for logs/UI."""
    if isinstance(exc, urllib.error.HTTPError):
        return f"HTTPError({exc.code})"
    if isinstance(exc, urllib.error.URLError):
        return f"URLError({type(exc.reason).__name__})"
    msg = f"{type(exc).__name__}"
    raw = str(exc) if exc is not None else ""
    # Strip query strings and secret tokens from any message.
    if raw:
        raw = re.sub(r"https?://\S+", "[url]", raw)
        raw = re.sub(r"(?i)(api_key|token|authorization)=([^&\s\"']+)", r"\1=[redacted]", raw)
        raw = re.sub(r"(?i)bearer\s+[A-Za-z0-9._\-]+", "Bearer [redacted]", raw)
        for sec in secrets:
            if sec and len(sec) >= 4:
                raw = raw.replace(sec, "[redacted]")
        raw = re.sub(r"[\x00-\x1f\x7f]+", " ", raw).strip()[:160]
        if raw:
            msg = f"{msg}: {raw}"
    return msg


def validate_ma_url(url: str) -> tuple[bool, str, str]:
    """Validate MA base URL and return (ok, normalized_http_url, origin_or_error).

    Only http/https schemes without userinfo, query, or fragment are allowed.
    Private LAN IP addresses and hostnames are intentionally permitted.
    """
    raw = _clean_text(url, MAX_SETTING_LEN)
    if not raw:
        return False, "", "MA URL не может быть пустым"
    parsed = urllib.parse.urlsplit(raw)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        return False, "", "Разрешены только схемы http:// или https://"
    if parsed.username or parsed.password:
        return False, "", "Логин/пароль в URL запрещены"
    if parsed.query or parsed.fragment:
        return False, "", "Query-параметры и фрагменты в MA URL запрещены"
    host = parsed.hostname
    if not host:
        return False, "", "Не указан хост в MA URL"
    # Validate host format (IP or hostname label chars only).
    try:
        ip_obj = ipaddress.ip_address(host)
        host_fmt = f"[{ip_obj.compressed}]" if ip_obj.version == 6 else ip_obj.compressed
    except ValueError:
        if not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?", host):
            return False, "", "Некорректный хост в MA URL"
        host_fmt = host.lower()
    try:
        port = parsed.port
    except ValueError:
        return False, "", "Некорректный порт в MA URL"
    if port is not None and not (1 <= port <= 65535):
        return False, "", "Порт должен быть в диапазоне 1..65535"

    default_port = 443 if scheme == "https" else 80
    origin_port = port if port is not None else default_port
    netloc = f"{host_fmt}:{port}" if port is not None else host_fmt
    path = parsed.path.rstrip("/")
    if path and not re.fullmatch(r"/[A-Za-z0-9._/-]*", path):
        return False, "", "Некорректный путь в MA URL"
    normalized = f"{scheme}://{netloc}{path}"
    origin = f"{scheme}://{host_fmt}:{origin_port}"
    return True, normalized, origin


def http_url_to_ws(ma_url: str) -> str:
    ok, normalized, _ = validate_ma_url(ma_url)
    if not ok:
        raise ValueError("Invalid MA URL")
    parsed = urllib.parse.urlsplit(normalized)
    ws_scheme = "wss" if parsed.scheme == "https" else "ws"
    base_path = parsed.path.rstrip("/")
    ws_path = base_path if base_path.endswith("/ws") else f"{base_path}/ws"
    return urllib.parse.urlunsplit((ws_scheme, parsed.netloc, ws_path, "", ""))


def is_safe_ma_uri(uri: str) -> bool:
    """Allow only MA provider URIs (block raw http/file/smb/script/relative URLs and traversal)."""
    if not uri or not isinstance(uri, str):
        return False
    if "\x00" in uri or "\r" in uri or "\n" in uri:
        return False
    # Strip control/non-printable characters before inspecting scheme.
    cleaned = "".join(ch for ch in uri if ch.isprintable()).strip()
    if not cleaned or len(cleaned) > 512:
        return False
    if cleaned.startswith(("/", "\\")):
        return False
    # Reject any whitespace inside the scheme/prefix before '://'.
    if "://" not in cleaned:
        return False
    scheme, rest = cleaned.split("://", 1)
    scheme = scheme.lower()
    if not re.fullmatch(r"[a-z][a-z0-9_+-]*", scheme):
        return False
    if scheme in DISALLOWED_MEDIA_SCHEMES:
        return False
    if any(seg == ".." for seg in re.split(r"[/\\]", rest)):
        return False
    unquoted = urllib.parse.unquote(rest)
    if "\x00" in unquoted or any(seg == ".." for seg in re.split(r"[/\\]", unquoted)):
        return False
    return True


def _parse_seed(seed: str) -> tuple[str, str]:
    """Split optional seed string like 'Artist - Track' into (artist, track)."""
    cleaned = _clean_text(seed, MAX_TEXT_LEN)
    if not cleaned:
        return "", ""
    for sep in (" — ", " – ", " - "):
        if sep in cleaned:
            left, right = cleaned.split(sep, 1)
            if left.strip() and right.strip():
                return left.strip(), right.strip()
    return cleaned, ""


class _LRUCache:
    """Thread-safe bounded LRU + byte-budget + TTL cache."""

    def __init__(
        self,
        max_entries: int = LASTFM_CACHE_MAX_ENTRIES,
        max_bytes: int = LASTFM_CACHE_MAX_BYTES,
        ttl_seconds: float = LASTFM_CACHE_TTL_SECONDS,
    ) -> None:
        self._max_entries = max_entries
        self._max_bytes = max_bytes
        self._ttl = ttl_seconds
        self._lock = threading.Lock()
        self._store: OrderedDict[str, tuple[float, int, Any]] = OrderedDict()
        self._total_bytes = 0

    def get(self, key: str) -> Any:
        now = time.monotonic()
        with self._lock:
            item = self._store.get(key)
            if item is None:
                return None
            expires_at, size, value = item
            if now >= expires_at:
                del self._store[key]
                self._total_bytes -= size
                return None
            self._store.move_to_end(key)
            return value

    def set(self, key: str, value: Any) -> None:
        try:
            size = len(json.dumps(value, ensure_ascii=False).encode("utf-8"))
        except Exception:
            return
        if size > self._max_bytes:
            return
        expires_at = time.monotonic() + self._ttl
        with self._lock:
            old = self._store.pop(key, None)
            if old is not None:
                self._total_bytes -= old[1]
            self._store[key] = (expires_at, size, value)
            self._total_bytes += size
            while len(self._store) > self._max_entries or self._total_bytes > self._max_bytes:
                _, (_, removed_size, _) = self._store.popitem(last=False)
                self._total_bytes -= removed_size

    def clear(self) -> None:
        with self._lock:
            self._store.clear()
            self._total_bytes = 0


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "Redirect blocked", headers, fp)


def _safe_get_json(
    opener: Any,
    url: str,
    timeout: float,
    max_bytes: int = MAX_LASTFM_RESPONSE_BYTES,
    secrets: tuple[str, ...] = (),
) -> tuple[Any, Optional[str]]:
    """Fetch JSON over HTTP(S) with strict timeout, size cap, and error sanitization."""
    req = urllib.request.Request(
        url,
        method="GET",
        headers={"User-Agent": HTTP_USER_AGENT, "Accept": "application/json"},
    )
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw_bytes = resp.read(max_bytes + 1)
            if len(raw_bytes) > max_bytes:
                return None, "response_too_large"
            data = json.loads(raw_bytes.decode("utf-8", errors="replace"))
            return data, None
    except json.JSONDecodeError:
        return None, "invalid_json"
    except Exception as exc:
        return None, _sanitize_error(exc, secrets)


class LastFmClient:
    """Minimal Last.fm REST client using stdlib urllib with bounded LRU cache."""

    def __init__(
        self,
        timeout: float = LASTFM_TIMEOUT_SECONDS,
        opener: Any = None,
        cache: Optional[_LRUCache] = None,
    ) -> None:
        self._timeout = timeout
        self._opener = opener or urllib.request.build_opener(_NoRedirectHandler())
        self._cache = cache or _LRUCache()

    def _call(self, api_key: str, method: str, params: dict[str, Any]) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        if not api_key:
            return None, "missing_api_key"
        key_tag = hashlib.sha256(api_key.encode("utf-8", errors="ignore")).hexdigest()[:8]
        cache_key = json.dumps([key_tag, method, sorted((str(k), str(v)) for k, v in params.items())], ensure_ascii=False)
        cached = self._cache.get(cache_key)
        if cached is not None:
            return cached, None

        query = {
            "method": method,
            "api_key": api_key,
            "format": "json",
            **params,
        }
        url = f"{LASTFM_API_BASE}?{urllib.parse.urlencode(query)}"
        data, err = _safe_get_json(self._opener, url, self._timeout, secrets=(api_key,))
        if err:
            return None, err

        if not isinstance(data, dict):
            return None, "invalid_json"
        if "error" in data:
            code = data.get("error")
            return None, f"lastfm_error_{code}"
        self._cache.set(cache_key, data)
        return data, None

    def track_get_similar(self, api_key: str, artist: str, track: str, limit: int = 20) -> tuple[list[dict[str, Any]], Optional[str]]:
        data, err = self._call(api_key, "track.getSimilar", {"artist": artist, "track": track, "limit": min(max(int(limit), 1), 50), "autocorrect": 1})
        if err or not data:
            return [], err
        items = ((data.get("similartracks") or {}).get("track")) or []
        if isinstance(items, dict):
            items = [items]
        out: list[dict[str, Any]] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            t_name = _clean_text(it.get("name"))
            art_obj = it.get("artist")
            a_name = _clean_text(art_obj.get("name") if isinstance(art_obj, dict) else art_obj)
            if t_name and a_name:
                try:
                    match = float(it.get("match") or 0.5)
                except (TypeError, ValueError):
                    match = 0.5
                out.append({"artist": a_name, "track": t_name, "score": max(0.0, min(match, 1.0)), "source": "lastfm_track_similar"})
        return out, None

    def artist_get_similar(self, api_key: str, artist: str, limit: int = 10) -> tuple[list[dict[str, Any]], Optional[str]]:
        data, err = self._call(api_key, "artist.getSimilar", {"artist": artist, "limit": min(max(int(limit), 1), 30), "autocorrect": 1})
        if err or not data:
            return [], err
        items = ((data.get("similarartists") or {}).get("artist")) or []
        if isinstance(items, dict):
            items = [items]
        out: list[dict[str, Any]] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            a_name = _clean_text(it.get("name"))
            if a_name:
                try:
                    match = float(it.get("match") or 0.5)
                except (TypeError, ValueError):
                    match = 0.5
                out.append({"artist": a_name, "score": max(0.0, min(match, 1.0))})
        return out, None

    def artist_get_top_tracks(self, api_key: str, artist: str, limit: int = 10) -> tuple[list[dict[str, Any]], Optional[str]]:
        data, err = self._call(api_key, "artist.getTopTracks", {"artist": artist, "limit": min(max(int(limit), 1), 30), "autocorrect": 1})
        if err or not data:
            return [], err
        items = ((data.get("toptracks") or {}).get("track")) or []
        if isinstance(items, dict):
            items = [items]
        out: list[dict[str, Any]] = []
        for idx, it in enumerate(items):
            if not isinstance(it, dict):
                continue
            t_name = _clean_text(it.get("name"))
            art_obj = it.get("artist")
            a_name = _clean_text(art_obj.get("name") if isinstance(art_obj, dict) else artist)
            if t_name and a_name:
                rank_score = max(0.2, 1.0 - idx * 0.05)
                out.append({"artist": a_name, "track": t_name, "score": rank_score, "source": "lastfm_artist_top"})
        return out, None

    def track_get_top_tags(self, api_key: str, artist: str, track: str, limit: int = 10) -> tuple[list[str], Optional[str]]:
        data, err = self._call(api_key, "track.getTopTags", {"artist": artist, "track": track, "autocorrect": 1})
        if err or not data:
            return [], err
        items = ((data.get("toptags") or {}).get("tag")) or []
        if isinstance(items, dict):
            items = [items]
        tags: list[str] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            name = normalize_key(_clean_text(it.get("name"), 60))
            if name and name not in tags:
                tags.append(name)
            if len(tags) >= limit:
                break
        return tags, None


def _is_positive_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val > 0


class DeezerClient:
    """Keyless Deezer Public API client using stdlib urllib + bounded LRU cache."""

    def __init__(
        self,
        timeout: float = LASTFM_TIMEOUT_SECONDS,
        opener: Any = None,
        cache: Optional[_LRUCache] = None,
    ) -> None:
        self._timeout = timeout
        self._opener = opener or urllib.request.build_opener(_NoRedirectHandler())
        self._cache = cache or _LRUCache()

    def _get(self, path: str, params: Optional[dict[str, Any]] = None) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        qs = f"?{urllib.parse.urlencode(params)}" if params else ""
        url = f"{DEEZER_API_BASE}{path}{qs}"
        cache_key = f"dz:{path}:{json.dumps(sorted((str(k), str(v)) for k, v in (params or {}).items()), ensure_ascii=False)}"
        cached = self._cache.get(cache_key)
        if cached is not None:
            return cached, None
        data, err = _safe_get_json(self._opener, url, self._timeout)
        if err:
            return None, err
        if not isinstance(data, dict):
            return None, "invalid_json"
        if "error" in data:
            err_obj = data.get("error")
            code = err_obj.get("code") if isinstance(err_obj, dict) else "unknown"
            return None, f"deezer_error_{code}"
        self._cache.set(cache_key, data)
        return data, None

    def search_artist(self, query: str, limit: int = 3) -> tuple[list[dict[str, Any]], Optional[str]]:
        q = _clean_text(query, 120)
        if not q:
            return [], None
        data, err = self._get("/search/artist", {"q": q, "limit": min(max(int(limit), 1), 10)})
        if err or not data:
            return [], err
        out: list[dict[str, Any]] = []
        for it in data.get("data") or []:
            if not isinstance(it, dict):
                continue
            aid = it.get("id")
            name = _clean_text(it.get("name"))
            if _is_positive_int(aid) and name:
                out.append({"id": aid, "name": name})
        return out, None

    def artist_related(self, artist_id: int, limit: int = 10) -> tuple[list[dict[str, Any]], Optional[str]]:
        if isinstance(artist_id, bool):
            return [], "invalid_artist_id"
        try:
            aid = int(artist_id)
        except (TypeError, ValueError):
            return [], "invalid_artist_id"
        if aid <= 0:
            return [], "invalid_artist_id"
        data, err = self._get(f"/artist/{aid}/related", {"limit": min(max(int(limit), 1), 25)})
        if err or not data:
            return [], err
        out: list[dict[str, Any]] = []
        seen_ids: set[int] = {aid}
        items = data.get("data") or []
        for idx, it in enumerate(items):
            if not isinstance(it, dict):
                continue
            rid = it.get("id")
            name = _clean_text(it.get("name"))
            if _is_positive_int(rid) and rid not in seen_ids and name:
                seen_ids.add(rid)
                score = max(0.3, 1.0 - idx * 0.06)
                out.append({"id": rid, "name": name, "score": score})
        return out, None

    def artist_top_tracks(self, artist_id: int, limit: int = 10, fallback_artist: str = "") -> tuple[list[dict[str, Any]], Optional[str]]:
        if isinstance(artist_id, bool):
            return [], "invalid_artist_id"
        try:
            aid = int(artist_id)
        except (TypeError, ValueError):
            return [], "invalid_artist_id"
        if aid <= 0:
            return [], "invalid_artist_id"
        data, err = self._get(f"/artist/{aid}/top", {"limit": min(max(int(limit), 1), 25)})
        if err or not data:
            return [], err
        out: list[dict[str, Any]] = []
        for idx, it in enumerate(data.get("data") or []):
            if not isinstance(it, dict):
                continue
            t_name = _clean_text(it.get("title") or it.get("title_short"))
            art_obj = it.get("artist")
            a_name = _clean_text(art_obj.get("name") if isinstance(art_obj, dict) else fallback_artist)
            if t_name and a_name:
                rank_score = max(0.25, 0.95 - idx * 0.05)
                out.append({"artist": a_name, "track": t_name, "score": rank_score, "source": "deezer_artist_top"})
        return out, None

    def search_track(self, query: str, limit: int = 10) -> tuple[list[dict[str, Any]], Optional[str]]:
        q = _clean_text(query, 160)
        if not q:
            return [], None
        data, err = self._get("/search/track", {"q": q, "limit": min(max(int(limit), 1), 25)})
        if err or not data:
            return [], err
        out: list[dict[str, Any]] = []
        for idx, it in enumerate(data.get("data") or []):
            if not isinstance(it, dict):
                continue
            t_name = _clean_text(it.get("title") or it.get("title_short"))
            art_obj = it.get("artist")
            a_name = _clean_text(art_obj.get("name") if isinstance(art_obj, dict) else "")
            if t_name and a_name:
                rank_score = max(0.25, 0.9 - idx * 0.05)
                out.append({"artist": a_name, "track": t_name, "score": rank_score, "source": "deezer_search_track"})
        return out, None


class ListenBrainzClient:
    """Keyless MusicBrainz + ListenBrainz Labs similar-artists client."""

    def __init__(
        self,
        timeout: float = LASTFM_TIMEOUT_SECONDS,
        opener: Any = None,
        cache: Optional[_LRUCache] = None,
    ) -> None:
        self._timeout = timeout
        self._opener = opener or urllib.request.build_opener(_NoRedirectHandler())
        self._cache = cache or _LRUCache()

    def search_artist_mbid(self, artist: str) -> tuple[Optional[str], Optional[str]]:
        clean = _clean_text(artist, 120).replace('"', " ").strip()
        if not clean:
            return None, None
        cache_key = f"mb:artist:{normalize_key(clean)}"
        cached = self._cache.get(cache_key)
        if cached is not None:
            return (cached or None), None
        query = urllib.parse.urlencode({"query": f'artist:"{clean}"', "fmt": "json", "limit": 1})
        url = f"{MUSICBRAINZ_API_BASE}/artist/?{query}"
        data, err = _safe_get_json(self._opener, url, self._timeout)
        if err:
            return None, err
        if not isinstance(data, dict):
            return None, "invalid_json"
        artists = data.get("artists") or []
        if not isinstance(artists, list) or not artists:
            self._cache.set(cache_key, "")
            return None, None
        first = artists[0]
        mbid = _clean_text(first.get("id") if isinstance(first, dict) else "", 64)
        if not _MBID_RE.fullmatch(mbid):
            return None, None
        self._cache.set(cache_key, mbid)
        return mbid, None

    def similar_artists(self, artist_mbid: str, limit: int = 10) -> tuple[list[dict[str, Any]], Optional[str]]:
        mbid = _clean_text(artist_mbid, 64).lower()
        if not _MBID_RE.fullmatch(mbid):
            return [], "invalid_mbid"
        lim = min(max(int(limit), 1), 25)
        cache_key = f"lb:sim:{mbid}:{lim}"
        cached = self._cache.get(cache_key)
        if cached is not None:
            return cached, None
        query = urllib.parse.urlencode({"artist_mbid": mbid, "algorithm": LISTENBRAINZ_SIMILAR_ALGO})
        url = f"{LISTENBRAINZ_LABS_BASE}/similar-artists/json?{query}"
        data, err = _safe_get_json(self._opener, url, self._timeout)
        if err:
            return [], err

        # Support both current dict format {"similar_artists": [...]} and bare list responses.
        if isinstance(data, dict):
            items = data.get("similar_artists") or []
        elif isinstance(data, list):
            items = data
        else:
            return [], "invalid_json"

        raw_scores: list[float] = []
        parsed: list[tuple[str, str, float]] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            name = _clean_text(it.get("name"))
            if not name:
                continue
            r_mbid = _clean_text(it.get("artist_mbid") or "", 64)
            try:
                sc = float(it.get("score") if it.get("score") is not None else 0.5)
            except (TypeError, ValueError):
                sc = 0.5
            parsed.append((name, r_mbid if _MBID_RE.fullmatch(r_mbid) else "", max(0.0, sc)))
            raw_scores.append(max(0.0, sc))

        max_score = max(raw_scores) if raw_scores else 1.0
        scale = max_score if max_score > 1.0 else 1.0
        out: list[dict[str, Any]] = []
        for name, r_mbid, sc in parsed[:lim]:
            out.append({"artist": name, "mbid": r_mbid, "score": round(min(sc / scale, 1.0), 3)})
        self._cache.set(cache_key, out)
        return out, None

    def find_similar_artists(self, artist: str, limit: int = 8) -> tuple[list[dict[str, Any]], Optional[str]]:
        mbid, err = self.search_artist_mbid(artist)
        if err:
            return [], err
        if not mbid:
            return [], None
        return self.similar_artists(mbid, limit=limit)


class MusicAssistantError(Exception):
    def __init__(self, status: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


class TrackConflictError(Exception):
    """Raised when feedback targets a stale/changed/unavailable live MA track (HTTP 409)."""

    def __init__(self, status: str, message: str, current_track: Optional[dict[str, Any]] = None) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.current_track = current_track


def _ws_is_closed(ws: Any) -> bool:
    if ws is None:
        return True
    closed = getattr(ws, "closed", None)
    if isinstance(closed, bool):
        return closed
    state = getattr(ws, "state", None)
    if state is not None:
        name = getattr(state, "name", "")
        if name:
            return name != "OPEN"
    return False


def _extract_ma_track(item: Any) -> Optional[dict[str, Any]]:
    """Safely extract normalized track metadata from a Music Assistant payload."""
    if not isinstance(item, dict):
        return None
    mtype = item.get("media_type")
    if mtype is not None and str(mtype).strip().lower() != "track":
        return None
    track = _clean_text(item.get("name"))
    artists = item.get("artists")
    a_names: list[str] = []
    if isinstance(artists, list):
        for a in artists:
            name = _clean_text(a.get("name") if isinstance(a, dict) else a)
            if name:
                a_names.append(name)
    elif isinstance(artists, dict):
        name = _clean_text(artists.get("name"))
        if name:
            a_names.append(name)
    if not a_names:
        for alt_key in ("artist", "artist_str"):
            alt = _clean_text(item.get(alt_key))
            if alt:
                a_names.append(alt)
                break
    artist = a_names[0] if a_names else ""
    if not artist or not track:
        return None
    raw_uri = _clean_text(item.get("uri"), 512)
    uri = raw_uri if is_safe_ma_uri(raw_uri) else ""
    item_id = _clean_text(item.get("item_id"), 120)
    fav = item.get("favorite")
    if not isinstance(fav, bool):
        fav = None
    return {
        "artist": artist,
        "track": track,
        "track_key": make_track_key(artist, track),
        "uri": uri,
        "item_id": item_id,
        "favorite": fav,
    }


def _is_ma_track_event(event_name: str, data: Any, object_id: str = "") -> bool:
    """Return True if a MA WS event could affect track favorites."""
    if event_name not in ("media_item_updated", "media_item_added", "media_item_deleted"):
        return False
    if isinstance(data, dict):
        mtype = data.get("media_type")
        if mtype is not None:
            if str(mtype).strip().lower() != "track":
                return False
        else:
            ref = f"{data.get('uri') or ''} {object_id or ''}".lower()
            if "://track/" not in ref and ":track:" not in ref:
                return False
        # Ignore high-frequency play_count / metadata updates that do not carry favorite state.
        if event_name == "media_item_updated" and "favorite" not in data:
            return False
        return True
    ref = str(object_id or "").lower()
    return event_name == "media_item_deleted" and ("://track/" in ref or ":track:" in ref)


def _is_valid_player_id(player_id: str) -> bool:
    return bool(player_id and _PLAYER_ID_RE.fullmatch(player_id))


def _normalize_playback_state(raw: Any) -> str:
    if raw is None:
        return ""
    if isinstance(raw, dict):
        raw = raw.get("value") or raw.get("state") or ""
    s = _clean_text(raw, 40).lower()
    if s in ("playing", "paused", "idle", "off", "standby", "buffering"):
        return s
    return s


def _split_artist_title(text: str) -> tuple[str, str]:
    """Split 'Artist - Track' into (artist, track), else return ('', text)."""
    cleaned = _clean_text(text, MAX_TEXT_LEN)
    if not cleaned:
        return "", ""
    for sep in (" — ", " – ", " - "):
        if sep in cleaned:
            left, right = cleaned.split(sep, 1)
            if left.strip() and right.strip():
                return _clean_text(left, MAX_TEXT_LEN), _clean_text(right, MAX_TEXT_LEN)
    return "", cleaned


def _extract_artists_list(artists: Any) -> list[str]:
    names: list[str] = []
    if isinstance(artists, list):
        for a in artists:
            name = _clean_text(a.get("name") if isinstance(a, dict) else a)
            if name:
                names.append(name)
    elif isinstance(artists, dict):
        name = _clean_text(artists.get("name"))
        if name:
            names.append(name)
    return names


def _tristate_bool(raw: dict[str, Any], key: str, default: bool = True) -> bool:
    val = raw.get(key, default)
    return default if val is None else bool(val)


def _normalize_ma_uri(uri: str) -> str:
    cleaned = _clean_text(uri, 512)
    if not cleaned or "://" not in cleaned:
        return ""
    scheme, rest = cleaned.split("://", 1)
    return f"{scheme.lower()}://{rest.rstrip('/')}"


def _compact_ma_current_media(raw: Any) -> Optional[dict[str, Any]]:
    """Extract only safe, compact metadata from Player.current_media (no external image URLs)."""
    if not isinstance(raw, dict):
        return None
    title = _clean_text(raw.get("title") or raw.get("name"), MAX_TEXT_LEN)
    artist = _clean_text(raw.get("artist"), MAX_TEXT_LEN)
    if not artist and title:
        split_a, split_t = _split_artist_title(title)
        if split_a:
            artist, title = split_a, split_t
    raw_uri = _clean_text(raw.get("uri"), 512)
    uri = raw_uri if is_safe_ma_uri(raw_uri) else ""
    mtype = _clean_text(raw.get("media_type") or "", 40).lower()
    if not (title or artist or uri):
        return None
    return {
        "artist": artist,
        "title": title,
        "uri": uri,
        "media_type": mtype,
    }


def _compact_ma_player(raw: Any) -> Optional[dict[str, Any]]:
    if not isinstance(raw, dict):
        return None
    pid = _clean_text(raw.get("player_id"), 120)
    if not pid:
        return None
    pb_state = _normalize_playback_state(raw.get("playback_state"))
    legacy_state = _normalize_playback_state(raw.get("state"))
    eff_state = pb_state or legacy_state
    active_source = _clean_text(raw.get("active_source"), 120)
    synced_to = _clean_text(raw.get("synced_to"), 120)
    group_raw = raw.get("group_members")
    group_members: list[str] = []
    if isinstance(group_raw, list):
        for gm in group_raw[:32]:
            if isinstance(gm, str) and (gm_id := _clean_text(gm, 120)):
                group_members.append(gm_id)
    cm = _compact_ma_current_media(raw.get("current_media"))
    vol_raw = raw.get("volume_level")
    vol_level: Optional[int] = None
    if isinstance(vol_raw, (int, float)) and not isinstance(vol_raw, bool) and 0 <= vol_raw <= 100:
        vol_level = int(round(vol_raw))
    return {
        "player_id": pid,
        "name": _clean_text(raw.get("display_name") or raw.get("name") or pid, 120),
        "available": _tristate_bool(raw, "available", True),
        "enabled": _tristate_bool(raw, "enabled", True),
        "state": eff_state,
        "playback_state": eff_state,
        "provider": _clean_text(raw.get("provider") or "", 60),
        "active_source": active_source,
        "synced_to": synced_to,
        "group_members": group_members,
        "type": _clean_text(raw.get("type") or "", 40).lower(),
        "current_media": cm,
        "volume_level": vol_level,
        "_compacted": True,
    }


def _compact_ma_queue(raw: Any, fallback_queue_id: str = "") -> Optional[dict[str, Any]]:
    if not isinstance(raw, dict):
        return None
    qid = _clean_text(raw.get("queue_id") or fallback_queue_id, 120)
    if not qid:
        return None
    state = _normalize_playback_state(raw.get("state"))
    active = bool(raw.get("active", False))
    cur_item_raw = raw.get("current_item")
    cur_item: Optional[dict[str, Any]] = None
    if isinstance(cur_item_raw, dict):
        mi = cur_item_raw.get("media_item")
        mi_dict = mi if isinstance(mi, dict) else {}
        mi_mtype = _clean_text(mi_dict.get("media_type") or cur_item_raw.get("media_type") or "", 40).lower()
        mi_artists = _extract_artists_list(mi_dict.get("artists"))
        if not mi_artists:
            for alt_key in ("artist", "artist_str"):
                alt = _clean_text(mi_dict.get(alt_key))
                if alt:
                    mi_artists.append(alt)
                    break
        mi_track = _clean_text(mi_dict.get("name"))
        qi_name = _clean_text(cur_item_raw.get("name"))
        stream_details = cur_item_raw.get("streamdetails")
        stream_title = _clean_text(stream_details.get("stream_title")) if isinstance(stream_details, dict) else ""
        if stream_title and (stream_title.startswith(("/", "\\")) or "://" in stream_title):
            stream_title = ""
        raw_uri = _clean_text(mi_dict.get("uri") or cur_item_raw.get("uri"), 512)
        uri = raw_uri if is_safe_ma_uri(raw_uri) else ""
        item_id = _clean_text(mi_dict.get("item_id") or cur_item_raw.get("queue_item_id"), 120)
        fav = mi_dict.get("favorite")
        if not isinstance(fav, bool):
            fav = None
        qi_artist = ""
        qi_track = ""
        if mi_track:
            qi_track = mi_track
            qi_artist = ", ".join(mi_artists) if mi_artists else ""
        elif qi_name:
            qi_artist, qi_track = _split_artist_title(qi_name)
        if not qi_artist and qi_track and qi_name and mi_mtype != "radio":
            sp_a, sp_t = _split_artist_title(qi_name)
            if sp_a:
                qi_artist, qi_track = sp_a, sp_t
        if mi_mtype == "radio" and stream_title:
            st_a, st_t = _split_artist_title(stream_title)
            if st_a:
                qi_artist, qi_track = st_a, st_t
            elif not qi_track:
                qi_track = stream_title
        if qi_artist or qi_track or uri or stream_title:
            cur_item = {
                "artist": qi_artist,
                "artists_count": len(mi_artists),
                "track": qi_track,
                "stream_title": stream_title,
                "uri": uri,
                "item_id": item_id,
                "favorite": fav,
                "media_type": mi_mtype,
            }
    cur_idx_raw = raw.get("current_index")
    cur_idx: Optional[int] = (
        int(cur_idx_raw)
        if isinstance(cur_idx_raw, int) and not isinstance(cur_idx_raw, bool) and cur_idx_raw >= 0
        else None
    )
    return {
        "queue_id": qid,
        "display_name": _clean_text(raw.get("display_name") or "", 120),
        "state": state,
        "active": active,
        "current_index": cur_idx,
        "current_item": cur_item,
        "_compacted": True,
    }


def _compact_ma_queue_item(raw: Any, index: int) -> Optional[dict[str, Any]]:
    if not isinstance(raw, dict):
        return None
    mi = raw.get("media_item")
    mi_dict = mi if isinstance(mi, dict) else {}
    mi_artists = _extract_artists_list(mi_dict.get("artists"))
    if not mi_artists:
        for alt_key in ("artist", "artist_str"):
            alt = _clean_text(mi_dict.get(alt_key))
            if alt:
                mi_artists.append(alt)
                break
    mi_track = _clean_text(mi_dict.get("name"))
    qi_name = _clean_text(raw.get("name"))
    mi_mtype = _clean_text(mi_dict.get("media_type") or raw.get("media_type") or "", 40).lower()
    stream_details = raw.get("streamdetails")
    stream_title = _clean_text(stream_details.get("stream_title")) if isinstance(stream_details, dict) else ""
    if stream_title and (stream_title.startswith(("/", "\\")) or "://" in stream_title):
        stream_title = ""
    raw_uri = _clean_text(mi_dict.get("uri") or raw.get("uri"), 512)
    uri = raw_uri if is_safe_ma_uri(raw_uri) else ""
    artist = ""
    title = ""
    if mi_track:
        title = mi_track
        artist = ", ".join(mi_artists) if mi_artists else ""
    elif qi_name:
        artist, title = _split_artist_title(qi_name)
    if not artist and title and qi_name and mi_mtype != "radio":
        sp_a, sp_t = _split_artist_title(qi_name)
        if sp_a:
            artist, title = sp_a, sp_t
    if mi_mtype == "radio" and stream_title:
        st_a, st_t = _split_artist_title(stream_title)
        if st_a:
            artist, title = st_a, st_t
        elif not title:
            title = stream_title
    if not (title or artist or uri):
        return None
    dur_raw = mi_dict.get("duration") if mi_dict.get("duration") is not None else raw.get("duration")
    duration = int(dur_raw) if isinstance(dur_raw, (int, float)) and not isinstance(dur_raw, bool) and math.isfinite(dur_raw) and dur_raw >= 0 else None
    source = _clean_text(mi_dict.get("provider") or raw.get("provider") or "ma", 40) or "ma"
    return {
        "index": index,
        "position": index + 1,
        "title": title or artist,
        "artist": artist,
        "source": source,
        "uri": uri,
        "media_type": mi_mtype,
        "duration": duration,
    }


def _player_semantic_sig(p: dict[str, Any]) -> tuple[Any, ...]:
    cm = p.get("current_media") or {}
    return (
        p.get("playback_state"),
        p.get("active_source"),
        p.get("synced_to"),
        p.get("available"),
        p.get("enabled"),
        cm.get("uri"),
        cm.get("artist"),
        cm.get("title"),
        cm.get("media_type"),
    )


def _queue_semantic_sig(q: dict[str, Any]) -> tuple[Any, ...]:
    ci = q.get("current_item") or {}
    return (
        q.get("state"),
        q.get("active"),
        ci.get("uri"),
        ci.get("item_id"),
        ci.get("artist"),
        ci.get("track"),
        ci.get("stream_title"),
        ci.get("media_type"),
    )


def _detect_track_kind(media_type: str, uri: str) -> str:
    mt = (media_type or "").lower()
    u = (uri or "").lower()
    if mt == "radio" or u.startswith("radio://"):
        return "radio"
    if mt == "track" or "://track/" in u or ":track:" in u:
        return "track"
    return "unknown"


def _resolve_player_track(
    player: dict[str, Any],
    players_by_id: dict[str, dict[str, Any]],
    queues_by_id: dict[str, dict[str, Any]],
) -> Optional[dict[str, Any]]:
    """Combine a MA player and its active/synced queue into a normalized live track snapshot."""
    pid = player["player_id"]
    pname = player["name"]
    master: Optional[dict[str, Any]] = None
    synced_to = player.get("synced_to") or ""
    if synced_to and synced_to != pid:
        master = players_by_id.get(synced_to)

    # Resolve queue: active_source -> master.active_source -> player_id -> master.player_id
    queue: Optional[dict[str, Any]] = None
    queue_candidates = [
        player.get("active_source") or "",
        (master.get("active_source") or "") if master else "",
        pid,
        master["player_id"] if master else "",
    ]
    for qid in queue_candidates:
        if qid and qid in queues_by_id:
            queue = queues_by_id[qid]
            break

    # Resolve effective playback state (player -> master -> queue).
    p_state = player.get("playback_state") or player.get("state") or ""
    m_state = (master.get("playback_state") or master.get("state") or "") if master else ""
    q_state = (queue.get("state") or "") if queue else ""
    eff_state = p_state or m_state or q_state
    if eff_state in ("", "idle", "off", "standby") and m_state in ("playing", "paused"):
        eff_state = m_state
    if eff_state not in ("playing", "paused"):
        return None

    qi = (queue.get("current_item") if isinstance(queue, dict) else None) or None
    cm = player.get("current_media") or (master.get("current_media") if master else None) or None

    qi_uri = (qi or {}).get("uri") or ""
    cm_uri = (cm or {}).get("uri") or ""
    qi_mtype = (qi or {}).get("media_type") or ""
    cm_mtype = (cm or {}).get("media_type") or ""
    eff_mtype = qi_mtype or cm_mtype
    eff_uri = qi_uri or cm_uri
    track_kind = _detect_track_kind(eff_mtype, eff_uri)

    artist = ""
    track = ""
    item_id = (qi or {}).get("item_id") or ""
    fav = (qi or {}).get("favorite") if qi else None
    same_uri = (not qi_uri) or (not cm_uri) or (qi_uri == cm_uri)

    if track_kind == "radio":
        if cm:
            artist = cm.get("artist") or ""
            track = cm.get("title") or ""
        if not artist and qi and qi.get("stream_title"):
            st_a, st_t = _split_artist_title(qi["stream_title"])
            if st_a:
                artist, track = st_a, st_t
            elif not track:
                track = st_t
        if not track and qi:
            track = qi.get("track") or ""
        if not artist and qi and qi.get("artist"):
            artist = qi["artist"]
    else:
        qi_artist = (qi or {}).get("artist") or ""
        qi_track = (qi or {}).get("track") or ""
        qi_acount = int((qi or {}).get("artists_count") or 0)
        cm_artist = (cm or {}).get("artist") or "" if same_uri else ""
        cm_title = (cm or {}).get("title") or "" if same_uri else ""
        if qi_track:
            track = qi_track
            # Preserve MA's formatted multi-artist string (e.g. "Mrazota x DarkD") when available.
            if cm_artist and qi_acount != 1:
                artist = cm_artist
            else:
                artist = qi_artist or cm_artist
        elif cm_title:
            track = cm_title
            artist = cm_artist or qi_artist
        elif cm_artist:
            artist = cm_artist

    if not (artist or track):
        return None

    return {
        "artist": _clean_text(artist, MAX_TEXT_LEN),
        "track": _clean_text(track, MAX_TEXT_LEN),
        "uri": eff_uri if is_safe_ma_uri(eff_uri) else "",
        "item_id": _clean_text(item_id, 120),
        "favorite": fav if isinstance(fav, bool) else None,
        "state": eff_state,
        "track_kind": track_kind,
        "player_id": pid,
        "player_name": pname,
        "queue_id": (queue.get("queue_id") or "") if queue else (player.get("active_source") or pid),
        "source": "music_assistant",
        "is_live": True,
    }


class _MAWorker:
    """Single background asyncio loop owning a persistent Music Assistant WS connection.

    Uses a single reader task per active connection so RPC responses and unsolicited
    MA events are demultiplexed without concurrent ws.recv() calls.
    """

    def __init__(
        self,
        ws_connect: Any = None,
        timeout: float = MA_WS_TIMEOUT_SECONDS,
        event_handler: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> None:
        self._ws_connect = ws_connect
        self._timeout = timeout
        self._event_handler = event_handler
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._state_lock = threading.RLock()
        self._conn_lock: Optional[asyncio.Lock] = None
        self._send_lock: Optional[asyncio.Lock] = None
        self._ws: Any = None
        self._reader_task: Optional[asyncio.Task[Any]] = None
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._conn_key: Optional[tuple[str, str]] = None
        self._authenticated: bool = False
        self._fail_count = 0
        self._cb_open_until = 0.0
        self._last_error = ""
        self._last_status = "unknown"
        self._stopping = False

    def set_event_handler(self, handler: Optional[Callable[[dict[str, Any]], None]]) -> None:
        with self._state_lock:
            self._event_handler = handler

    def is_connected(self) -> bool:
        with self._state_lock:
            ws = self._ws
        return ws is not None and not _ws_is_closed(ws)

    def _dispatch_event(self, msg: dict[str, Any]) -> None:
        with self._state_lock:
            handler = self._event_handler
        if handler is None:
            return
        try:
            handler(msg)
        except Exception:
            pass

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        with self._lock:
            if self._loop is not None and self._loop.is_running():
                return self._loop
            self._stopping = False
            loop = asyncio.new_event_loop()
            ready = threading.Event()

            def _runner() -> None:
                asyncio.set_event_loop(loop)
                self._conn_lock = asyncio.Lock()
                self._send_lock = asyncio.Lock()
                ready.set()
                try:
                    loop.run_forever()
                finally:
                    pending = asyncio.all_tasks(loop)
                    for t in pending:
                        t.cancel()
                    if pending:
                        loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                    loop.close()

            th = threading.Thread(target=_runner, name="wave-ma-loop", daemon=True)
            th.start()
            ready.wait(timeout=5.0)
            self._loop = loop
            self._thread = th
            return loop

    def run(self, coro: Coroutine[Any, Any, Any], timeout: Optional[float] = None) -> Any:
        loop = self._ensure_loop()
        fut = asyncio.run_coroutine_threadsafe(coro, loop)
        return fut.result(timeout=timeout or (self._timeout + 4.0))

    def reset_connection(self) -> None:
        with self._state_lock:
            self._fail_count = 0
            self._cb_open_until = 0.0
            self._last_status = "unknown"
            self._last_error = ""
        if self._loop is not None and self._loop.is_running():
            try:
                fut = asyncio.run_coroutine_threadsafe(self._close_ws(), self._loop)
                fut.result(timeout=3.0)
            except Exception:
                pass

    def close(self) -> None:
        self._stopping = True
        loop = self._loop
        if loop is None:
            return
        if loop.is_running():
            try:
                fut = asyncio.run_coroutine_threadsafe(self._close_ws(), loop)
                fut.result(timeout=3.0)
            except Exception:
                pass
            loop.call_soon_threadsafe(loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=3.0)
        with self._lock:
            self._loop = None
            self._thread = None

    def _fail_all_pending(self, exc: Exception) -> None:
        pending = list(self._pending.values())
        self._pending.clear()
        for fut in pending:
            if not fut.done():
                fut.set_exception(exc)

    async def _close_ws(self, target_ws: Any = None) -> None:
        if target_ws is not None and self._ws is not target_ws:
            return
        ws = self._ws
        reader = self._reader_task
        self._ws = None
        self._reader_task = None
        self._conn_key = None
        self._authenticated = False
        cur_task = asyncio.current_task()
        if reader is not None and reader is not cur_task and not reader.done():
            reader.cancel()
            try:
                await asyncio.wait_for(asyncio.gather(reader, return_exceptions=True), timeout=2.0)
            except Exception:
                pass
        self._fail_all_pending(ConnectionError("MA WS closed"))
        if ws is not None:
            try:
                await asyncio.wait_for(ws.close(), timeout=2.0)
            except Exception:
                pass

    async def _reader_loop(self, ws: Any) -> None:
        disconnect_exc: Optional[Exception] = None
        try:
            while not self._stopping:
                raw = await ws.recv()
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", errors="replace")
                try:
                    msg = json.loads(raw)
                except ValueError:
                    continue
                if not isinstance(msg, dict):
                    continue
                msg_id = msg.get("message_id")
                if msg_id is not None:
                    fut = self._pending.pop(str(msg_id), None)
                    if fut is not None:
                        if not fut.done():
                            fut.set_result(msg)
                        continue
                if "event" in msg:
                    self._dispatch_event(msg)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            disconnect_exc = exc
        finally:
            if self._ws is ws:
                self._ws = None
                self._conn_key = None
                self._authenticated = False
                self._reader_task = None
                err_obj = disconnect_exc or ConnectionError("MA WS disconnected")
                self._fail_all_pending(err_obj)
                await self._safe_close_obj(ws)
                if not self._stopping:
                    self._dispatch_event({"event": "_ws_disconnected"})

    async def _recv_for_id(self, ws: Any, message_id: str) -> dict[str, Any]:
        """Auth-phase single-consumer read before _reader_loop is started."""
        deadline = time.monotonic() + self._timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError("MA WS response timeout")
            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            if isinstance(raw, bytes):
                raw = raw.decode("utf-8", errors="replace")
            msg = json.loads(raw)
            if not isinstance(msg, dict):
                continue
            # Skip unsolicited event frames before auth completes.
            if msg.get("message_id") == message_id:
                return msg

    async def _connect_and_auth(self, ws_url: str, token: str) -> Any:
        connector = self._ws_connect
        if connector is None:
            if websockets is None:
                raise MusicAssistantError("missing_dependency", "Пакет websockets не установлен")
            connector = websockets.connect

        kwargs: dict[str, Any] = {"max_size": 10 * 1024 * 1024}
        try:
            ws = await asyncio.wait_for(
                connector(ws_url, open_timeout=self._timeout, close_timeout=2.0, **kwargs),
                timeout=self._timeout + 1.0,
            )
        except TypeError:
            # Compatibility with minimal mock connectors in tests.
            ws = await asyncio.wait_for(connector(ws_url), timeout=self._timeout + 1.0)

        # MA sends server info immediately upon WS connect.
        try:
            await asyncio.wait_for(ws.recv(), timeout=self._timeout)
        except Exception as exc:
            await self._safe_close_obj(ws)
            raise MusicAssistantError("offline", f"Нет ответа приветствия MA: {_sanitize_error(exc, (token,))}") from exc

        authenticated = False
        if token:
            auth_id = f"auth-{uuid.uuid4().hex[:10]}"
            payload = {"message_id": auth_id, "command": "auth", "args": {"token": token}}
            try:
                await asyncio.wait_for(ws.send(json.dumps(payload)), timeout=self._timeout)
                resp = await self._recv_for_id(ws, auth_id)
            except Exception as exc:
                await self._safe_close_obj(ws)
                raise MusicAssistantError("offline", f"Ошибка авторизации MA: {_sanitize_error(exc, (token,))}") from exc
            if resp.get("error_code") is not None:
                await self._safe_close_obj(ws)
                code = resp.get("error_code")
                if code == 20:
                    raise MusicAssistantError("auth_required", "Неверный или просроченный токен Music Assistant")
                raise MusicAssistantError("auth_error", f"MA отклонил авторизацию (код {code})")
            authenticated = True

        self._ws = ws
        self._conn_key = (ws_url, token)
        self._authenticated = authenticated
        self._reader_task = asyncio.get_running_loop().create_task(self._reader_loop(ws))
        return ws

    async def _safe_close_obj(self, ws: Any) -> None:
        try:
            await asyncio.wait_for(ws.close(), timeout=2.0)
        except Exception:
            pass

    async def send_command(self, ma_url: str, token: str, command: str, args: Optional[dict[str, Any]] = None) -> Any:
        now = time.monotonic()
        with self._state_lock:
            cb_until = self._cb_open_until
        if cb_until > now:
            wait_s = int(cb_until - now) + 1
            raise MusicAssistantError("circuit_open", f"Music Assistant временно недоступен (повтор через {wait_s} с)")

        ws_url = http_url_to_ws(ma_url)
        conn_key = (ws_url, token)
        if self._conn_lock is None:
            self._conn_lock = asyncio.Lock()
        if self._send_lock is None:
            self._send_lock = asyncio.Lock()

        msg_id = uuid.uuid4().hex[:12]
        frame: dict[str, Any] = {"message_id": msg_id, "command": command}
        if args:
            frame["args"] = args
        loop = asyncio.get_running_loop()
        ws: Any = None
        fut: Optional[asyncio.Future[dict[str, Any]]] = None

        try:
            async with self._conn_lock:
                if self._ws is None or _ws_is_closed(self._ws) or self._conn_key != conn_key:
                    await self._close_ws()
                    await self._connect_and_auth(ws_url, token)
                ws = self._ws
                if len(self._pending) >= 256:
                    await self._close_ws(target_ws=ws)
                    raise MusicAssistantError("offline", "Слишком много ожидающих запросов MA")
                fut = loop.create_future()
                self._pending[msg_id] = fut

            async with self._send_lock:
                await asyncio.wait_for(ws.send(json.dumps(frame)), timeout=self._timeout)

            resp = await asyncio.wait_for(fut, timeout=self._timeout)

            if resp.get("error_code") is not None:
                code = resp.get("error_code")
                raw_det = str(resp.get("details") or "")
                safe_det = _sanitize_error(raw_det, (token,))[:120]
                print(f"[ma ws err] cmd={command} code={code} details={safe_det}", flush=True)
                if code == 20:
                    await self._close_ws(target_ws=ws)
                    with self._state_lock:
                        self._last_status = "auth_required"
                        self._last_error = "Нужен токен Music Assistant"
                        self._fail_count = 0
                        self._cb_open_until = 0.0
                    raise MusicAssistantError(
                        "auth_required",
                        "Нужен токен Music Assistant (Settings → Profile → Security → Long-Lived Access Token)",
                    )
                raise MusicAssistantError("ma_error", f"Ошибка MA API (код {code})")

            with self._state_lock:
                self._fail_count = 0
                self._cb_open_until = 0.0
                self._last_status = "connected"
                self._last_error = ""
            return resp.get("result")
        except MusicAssistantError as exc:
            if exc.status in ("auth_required", "auth_error"):
                with self._state_lock:
                    self._last_status = exc.status
                    self._last_error = exc.message
                raise
            # Semantic MA API errors (e.g. end of queue on next) must not trip transport circuit breaker.
            if exc.status == "ma_error":
                raise
            self._record_failure(exc.status, exc.message)
            raise
        except Exception as exc:
            if ws is not None:
                await self._close_ws(target_ws=ws)
            err = _sanitize_error(exc, (token,))
            msg = self._record_failure("offline", f"MA недоступен: {err}")
            raise MusicAssistantError("offline", msg) from exc
        finally:
            self._pending.pop(msg_id, None)

    def _record_failure(self, status: str, message: str) -> str:
        with self._state_lock:
            self._fail_count += 1
            self._last_status = status
            self._last_error = message
            if self._fail_count >= MA_CB_THRESHOLD:
                delay = min(
                    MA_CB_COOLDOWN_SECONDS,
                    MA_RECONNECT_BASE_SECONDS * (2 ** min(self._fail_count, 6)),
                )
                delay = max(delay, 5.0)
                self._cb_open_until = time.monotonic() + delay + random.uniform(0.0, 2.0)
            return self._last_error

    def status_snapshot(self) -> dict[str, Any]:
        with self._state_lock:
            return {
                "status": self._last_status,
                "error": self._last_error,
                "fail_count": self._fail_count,
                "circuit_open": self._cb_open_until > time.monotonic(),
            }


class MusicAssistantClient:
    """High-level wrapper over _MAWorker for Music Assistant commands."""

    def __init__(self, ws_connect: Any = None, timeout: float = MA_WS_TIMEOUT_SECONDS) -> None:
        self._worker = _MAWorker(ws_connect=ws_connect, timeout=timeout)
        self._http_opener = urllib.request.build_opener(_NoRedirectHandler())

    def call_as_user(
        self,
        ma_url: str,
        user_token: str,
        command: str,
        args: Optional[dict[str, Any]] = None,
        timeout: float = MA_USER_HTTP_TIMEOUT_SECONDS,
    ) -> Any:
        """Execute a single MA JSON-RPC command over HTTP POST /api using a per-user LLAT.

        Pins origin via validate_ma_url, refuses redirects, bounds response size to 1 MB,
        never retries non-idempotent commands, and never leaks the token in exceptions.
        """
        ok, normalized, _ = validate_ma_url(ma_url)
        if not ok:
            raise MusicAssistantError("invalid_ma_url", "Недопустимый адрес Music Assistant")
        tok_raw = user_token.reveal() if isinstance(user_token, _SecretStr) else str(user_token or "")
        tok = tok_raw.strip()
        if not tok or "\r" in tok or "\n" in tok:
            raise MusicAssistantError("auth_required", "Некорректный токен пользователя MA")
        endpoint = f"{normalized.rstrip('/')}/api"
        payload = json.dumps(
            {
                "message_id": uuid.uuid4().hex[:12],
                "command": command,
                "args": args or {},
            },
            ensure_ascii=False,
        ).encode("utf-8")
        req = urllib.request.Request(
            endpoint,
            data=payload,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Authorization": f"Bearer {tok}",
                "User-Agent": HTTP_USER_AGENT,
            },
        )
        try:
            with self._http_opener.open(req, timeout=timeout) as resp:
                ct = (resp.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
                if ct and ct != "application/json":
                    raise MusicAssistantError("bad_response", "Неожиданный формат ответа Music Assistant")
                raw = resp.read(MA_USER_HTTP_MAX_BYTES + 1)
                if len(raw) > MA_USER_HTTP_MAX_BYTES:
                    raise MusicAssistantError("response_too_large", "Ответ Music Assistant превышает лимит")
                data = json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403):
                raise MusicAssistantError("user_not_permitted", "Токен пользователя MA отклонён или недостаточно прав") from None
            raise MusicAssistantError("http_error", f"Ошибка Music Assistant (HTTP {exc.code})") from None
        except MusicAssistantError:
            raise
        except Exception:
            raise MusicAssistantError("offline", "Music Assistant недоступен") from None
        if isinstance(data, dict) and data.get("error_code"):
            code = int(data.get("error_code") or 0)
            raw_det = str(data.get("details") or "")
            safe_det = _sanitize_error(raw_det, (tok,))[:120]
            print(f"[ma http err] cmd={command} code={code} details={safe_det}", flush=True)
            if code in (401, 403):
                raise MusicAssistantError("user_not_permitted", "Недостаточно прав пользователя в Music Assistant")
            raise MusicAssistantError("ma_error", f"Music Assistant отклонил команду (код {code})")
        if isinstance(data, dict) and "result" in data:
            return data["result"]
        return data

    def search_media(
        self,
        ma_url: str,
        token: str,
        query: str,
        media_type: str = "auto",
        limit: int = 5,
        as_user: bool = False,
    ) -> Optional[dict[str, Any]]:
        q = _clean_text(query, 160)
        if not q:
            return None
        mt = (media_type or "auto").strip().lower()
        if mt not in ALLOWED_MEDIA_TYPES:
            raise MusicAssistantError("invalid_media_type", "Недопустимый тип медиа")
        types = ["track", "artist", "album", "playlist", "radio"] if mt == "auto" else [mt]
        args = {"search_query": q, "media_types": types, "limit": min(max(int(limit), 1), 10)}
        res = self.call_as_user(ma_url, token, "music/search", args) if as_user else self.call(ma_url, token, "music/search", args)
        if not isinstance(res, dict):
            return None
        want = normalize_key(q)
        bucket_order = [
            ("track", "tracks"),
            ("playlist", "playlists"),
            ("artist", "artists"),
            ("album", "albums"),
            ("radio", "radio"),
        ]
        if mt != "auto":
            bucket_order = [(k, v) for k, v in bucket_order if k == mt]
        best = None
        best_rank = -1
        for mtype, key in bucket_order:
            items = res.get(key) or []
            if not isinstance(items, list):
                continue
            for it in items:
                if not isinstance(it, dict):
                    continue
                uri = _clean_text(it.get("uri"), 512)
                name = _clean_text(it.get("name"), 160)
                if not name or not is_safe_ma_uri(uri):
                    continue
                artists_raw = it.get("artists") or []
                a_names = [_clean_text(a.get("name") if isinstance(a, dict) else a) for a in artists_raw]
                artist_name = a_names[0] if a_names and a_names[0] else (name if mtype == "artist" else "")
                hay = normalize_key(f"{artist_name} {name}")
                rank = 4 if normalize_key(name) == want else (3 if hay == want else (2 if want in normalize_key(name) else (1 if want in hay else 0)))
                if rank > best_rank:
                    best_rank = rank
                    best = {
                        "media_type": mtype,
                        "uri": uri,
                        "name": name,
                        "artist": artist_name,
                        "track": name if mtype == "track" else "",
                        "provider": _clean_text(it.get("provider") or "", 60),
                    }
        return best

    def call(self, ma_url: str, token: str, command: str, args: Optional[dict[str, Any]] = None) -> Any:
        return self._worker.run(self._worker.send_command(ma_url, token, command, args))

    def get_players(self, ma_url: str, token: str) -> list[dict[str, Any]]:
        result = self.call(ma_url, token, "players/all")
        if not isinstance(result, list):
            return []
        players: list[dict[str, Any]] = []
        for p in result:
            compact = _compact_ma_player(p)
            if compact is not None:
                players.append(compact)
        return players

    def get_player_queues(self, ma_url: str, token: str) -> list[dict[str, Any]]:
        result = self.call(ma_url, token, "player_queues/all")
        if not isinstance(result, list):
            return []
        queues: list[dict[str, Any]] = []
        for q in result:
            compact = _compact_ma_queue(q)
            if compact is not None:
                queues.append(compact)
        return queues

    def get_active_queue(self, ma_url: str, token: str, player_id: str) -> Optional[dict[str, Any]]:
        pid = _clean_text(player_id, 120)
        if not pid or not _is_valid_player_id(pid):
            return None
        result = self.call(ma_url, token, "player_queues/get_active_queue", {"player_id": pid})
        return _compact_ma_queue(result, fallback_queue_id=pid)

    def get_queue_items(
        self,
        ma_url: str,
        token: str,
        queue_id: str,
        limit: int = 25,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        qid = _clean_text(queue_id, 120)
        if not qid or not _is_valid_player_id(qid):
            return []
        lim = min(max(int(limit), 1), 50)
        off = max(int(offset), 0)
        result = self.call(ma_url, token, "player_queues/items", {"queue_id": qid, "limit": lim, "offset": off})
        raw_items = result.get("items") if isinstance(result, dict) else result
        if not isinstance(raw_items, list):
            return []
        items: list[dict[str, Any]] = []
        for i, raw in enumerate(raw_items[:lim]):
            compact = _compact_ma_queue_item(raw, off + i)
            if compact is not None:
                items.append(compact)
        return items

    def search_track(self, ma_url: str, token: str, artist: str, track: str, limit: int = 5) -> Optional[dict[str, Any]]:
        query = f"{artist} {track}".strip()
        if not query:
            return None
        res = self.call(
            ma_url,
            token,
            "music/search",
            {"search_query": query, "media_types": ["track"], "limit": min(max(int(limit), 1), 10)},
        )
        tracks = res.get("tracks") if isinstance(res, dict) else (res if isinstance(res, list) else [])
        if not isinstance(tracks, list) or not tracks:
            return None
        want_artist = normalize_key(artist)
        want_track = normalize_key(track)
        best = None
        best_rank = -1
        for t in tracks:
            if not isinstance(t, dict):
                continue
            uri = _clean_text(t.get("uri"), 512)
            if not is_safe_ma_uri(uri):
                continue
            t_name = _clean_text(t.get("name"))
            artists = t.get("artists") or []
            a_names = [
                _clean_text(a.get("name") if isinstance(a, dict) else a)
                for a in artists
            ]
            t_norm = normalize_key(t_name)
            a_norm = " ".join(normalize_key(a) for a in a_names if a)
            rank = 0
            if want_track and want_track in t_norm:
                rank += 2
            if want_artist and want_artist in a_norm:
                rank += 2
            if rank > best_rank:
                best_rank = rank
                best = {
                    "uri": uri,
                    "artist": a_names[0] if a_names and a_names[0] else artist,
                    "track": t_name or track,
                    "provider": _clean_text(t.get("provider") or "", 60),
                }
        return best

    def play_media(self, ma_url: str, token: str, queue_id: str, uri: str) -> Any:
        if not is_safe_ma_uri(uri):
            raise MusicAssistantError("invalid_uri", "Недопустимый URI медиа")
        return self.call(
            ma_url,
            token,
            "player_queues/play_media",
            {"queue_id": queue_id, "media": [uri], "option": "play"},
        )

    def play_media_items(
        self,
        ma_url: str,
        token: str,
        queue_id: str,
        uris: list[str],
        option: str = "play",
    ) -> Any:
        if option not in ("play", "add", "next"):
            raise ValueError(f"Недопустимый option для play_media_items: {option}")
        opt = option
        safe_uris = [u for u in uris if is_safe_ma_uri(u)]
        if not safe_uris:
            raise MusicAssistantError("invalid_uri", "Нет допустимых URI медиа")
        return self.call(
            ma_url,
            token,
            "player_queues/play_media",
            {"queue_id": queue_id, "media": safe_uris[:100], "option": opt},
        )

    def get_playlists(self, ma_url: str, token: str, limit: int = 100, as_user: bool = False) -> list[dict[str, Any]]:
        args = {"limit": min(max(int(limit), 1), 200), "offset": 0, "order_by": "sort_name"}
        result = (
            self.call_as_user(ma_url, token, "music/playlists/library_items", args)
            if as_user
            else self.call(ma_url, token, "music/playlists/library_items", args)
        )
        items = result.get("items") if isinstance(result, dict) else result
        if not isinstance(items, list):
            return []
        out: list[dict[str, Any]] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            uri = _clean_text(it.get("uri"), 512)
            name = _clean_text(it.get("name"), 120)
            if not name or not is_safe_ma_uri(uri):
                continue
            out.append({
                "id": f"ma:{it.get('item_id') or ''}",
                "origin": "ma",
                "name": name,
                "uri": uri,
                "provider": _clean_text(it.get("provider") or "", 60),
                "owner": _clean_text(it.get("owner") or "", 80),
            })
        return out

    def add_playlist_tracks(self, ma_url: str, token: str, db_playlist_id: str, uris: list[str], as_user: bool = False) -> Any:
        pid = _clean_text(str(db_playlist_id or ""), 64)
        if not pid or "/" in pid or "\\" in pid or ".." in pid:
            raise MusicAssistantError("invalid_playlist_id", "Некорректный ID плейлиста MA")
        safe_uris = [u for u in uris if is_safe_ma_uri(u)]
        if not safe_uris:
            raise MusicAssistantError("invalid_uri", "Нет допустимых URI медиа")
        args = {"db_playlist_id": pid, "uris": safe_uris[:20]}
        return (
            self.call_as_user(ma_url, token, "music/playlists/add_playlist_tracks", args)
            if as_user
            else self.call(ma_url, token, "music/playlists/add_playlist_tracks", args)
        )

    def get_playlist_tracks(self, ma_url: str, token: str, db_playlist_id: str, as_user: bool = False) -> list[dict[str, Any]]:
        pid = _clean_text(str(db_playlist_id or ""), 64)
        if not pid or "/" in pid or "\\" in pid or ".." in pid:
            raise MusicAssistantError("invalid_playlist_id", "Некорректный ID плейлиста MA")
        args = {"db_playlist_id": pid}
        result = (
            self.call_as_user(ma_url, token, "music/playlists/playlist_tracks", args)
            if as_user
            else self.call(ma_url, token, "music/playlists/playlist_tracks", args)
        )
        if isinstance(result, dict):
            result = result.get("items")
        if not isinstance(result, list):
            return []
        return [it for it in result if isinstance(it, dict)]

    def remove_playlist_tracks(self, ma_url: str, token: str, db_playlist_id: str, positions: list[int], as_user: bool = False) -> Any:
        pid = _clean_text(str(db_playlist_id or ""), 64)
        if not pid or "/" in pid or "\\" in pid or ".." in pid:
            raise MusicAssistantError("invalid_playlist_id", "Некорректный ID плейлиста MA")
        # Descending order prevents index shifting if MA deletes sequentially.
        clean_pos = sorted({int(p) for p in positions if isinstance(p, int) and not isinstance(p, bool) and p >= 0}, reverse=True)
        if not clean_pos:
            raise MusicAssistantError("invalid_positions", "Не указаны позиции для удаления")
        args = {"db_playlist_id": pid, "positions_to_remove": clean_pos[:50]}
        return (
            self.call_as_user(ma_url, token, "music/playlists/remove_playlist_tracks", args)
            if as_user
            else self.call(ma_url, token, "music/playlists/remove_playlist_tracks", args)
        )

    def search_playlist(self, ma_url: str, token: str, query: str, limit: int = 10) -> Optional[dict[str, Any]]:
        q = _clean_text(query, 128)
        if not q:
            return None
        res = self.call(
            ma_url,
            token,
            "music/search",
            {"search_query": q, "media_types": ["playlist"], "limit": min(max(int(limit), 1), 20)},
        )
        playlists = res.get("playlists") if isinstance(res, dict) else (res if isinstance(res, list) else [])
        if not isinstance(playlists, list) or not playlists:
            return None
        want = normalize_key(q)
        best = None
        best_rank = -1
        for pl in playlists:
            if not isinstance(pl, dict):
                continue
            uri = _clean_text(pl.get("uri"), 512)
            name = _clean_text(pl.get("name"), 120)
            if not name or not is_safe_ma_uri(uri):
                continue
            norm = normalize_key(name)
            rank = 2 if norm == want else (1 if want in norm else 0)
            if rank > best_rank:
                best_rank = rank
                best = {
                    "id": f"ma:{pl.get('item_id') or ''}",
                    "origin": "ma",
                    "name": name,
                    "uri": uri,
                    "provider": _clean_text(pl.get("provider") or "", 60),
                }
        return best

    def next_track(self, ma_url: str, token: str, queue_id: str) -> Any:
        return self.call(ma_url, token, "player_queues/next", {"queue_id": queue_id})

    def prev_track(self, ma_url: str, token: str, queue_id: str) -> Any:
        return self.call(ma_url, token, "player_queues/previous", {"queue_id": queue_id})

    def play_queue_index(self, ma_url: str, token: str, queue_id: str, index: int) -> Any:
        qid = _clean_text(queue_id, 120)
        if not qid or not _is_valid_player_id(qid):
            raise MusicAssistantError("invalid_player_id", "Некорректный player_id")
        if isinstance(index, bool) or not isinstance(index, int) or index < 0 or index > 10000:
            raise MusicAssistantError("invalid_index", "Некорректный индекс трека в очереди")
        return self.call(ma_url, token, "player_queues/play_index", {"queue_id": qid, "index": index})

    def pause_playback(self, ma_url: str, token: str, player_id: str) -> Any:
        return self.call(ma_url, token, "players/cmd/pause", {"player_id": player_id})

    def resume_playback(self, ma_url: str, token: str, player_id: str) -> Any:
        return self.call(ma_url, token, "players/cmd/play", {"player_id": player_id})

    def stop_playback(self, ma_url: str, token: str, player_id: str) -> Any:
        return self.call(ma_url, token, "players/cmd/stop", {"player_id": player_id})

    def seek_queue(self, ma_url: str, token: str, queue_id: str, position: int) -> Any:
        return self.call(ma_url, token, "player_queues/seek", {"queue_id": queue_id, "position": int(position)})

    def transfer_queue(
        self,
        ma_url: str,
        token: str,
        source_queue_id: str,
        target_queue_id: str,
        auto_play: bool = True,
    ) -> Any:
        src = _clean_text(source_queue_id, 120)
        dst = _clean_text(target_queue_id, 120)
        if not src or not _is_valid_player_id(src) or not dst or not _is_valid_player_id(dst):
            raise MusicAssistantError("invalid_player_id", "Некорректный queue_id для переноса очереди")
        return self.call(
            ma_url,
            token,
            "player_queues/transfer",
            {"source_queue_id": src, "target_queue_id": dst, "auto_play": bool(auto_play)},
        )

    def volume_up(self, ma_url: str, token: str, player_id: str, as_user: bool = False) -> Any:
        args = {"player_id": player_id}
        return self.call_as_user(ma_url, token, "players/cmd/volume_up", args) if as_user else self.call(ma_url, token, "players/cmd/volume_up", args)

    def volume_down(self, ma_url: str, token: str, player_id: str, as_user: bool = False) -> Any:
        args = {"player_id": player_id}
        return self.call_as_user(ma_url, token, "players/cmd/volume_down", args) if as_user else self.call(ma_url, token, "players/cmd/volume_down", args)

    def volume_set(self, ma_url: str, token: str, player_id: str, volume_level: int, as_user: bool = False) -> Any:
        level = int(volume_level)
        if level < 0 or level > 100:
            raise MusicAssistantError("invalid_volume", "Громкость должна быть от 0 до 100")
        args = {"player_id": player_id, "volume_level": level}
        return self.call_as_user(ma_url, token, "players/cmd/volume_set", args) if as_user else self.call(ma_url, token, "players/cmd/volume_set", args)

    def get_library_tracks(
        self,
        ma_url: str,
        token: str,
        favorite: Optional[bool] = True,
        limit: int = MA_FAV_PAGE_LIMIT,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        args: dict[str, Any] = {
            "limit": min(max(int(limit), 1), 250),
            "offset": max(int(offset), 0),
            "order_by": "sort_name",
        }
        if favorite is not None:
            args["favorite"] = bool(favorite)
        result = self.call(ma_url, token, "music/tracks/library_items", args)
        if isinstance(result, dict):
            items = result.get("items")
        else:
            items = result
        if not isinstance(items, list):
            return []
        return [it for it in items if isinstance(it, dict)]

    def add_favorite(self, ma_url: str, token: str, uri: str) -> Any:
        if not is_safe_ma_uri(uri):
            raise MusicAssistantError("invalid_uri", "Недопустимый URI медиа")
        return self.call(ma_url, token, "music/favorites/add_item", {"item": uri})

    def set_event_handler(self, handler: Optional[Callable[[dict[str, Any]], None]]) -> None:
        self._worker.set_event_handler(handler)

    def is_connected(self) -> bool:
        return self._worker.is_connected()

    def reset(self) -> None:
        self._worker.reset_connection()

    def close(self) -> None:
        self._worker.close()

    def status_snapshot(self) -> dict[str, Any]:
        return self._worker.status_snapshot()


class WaveEngine:
    """Thread- and multi-process-safe local 'My Wave' recommendation engine."""

    def __init__(
        self,
        db_path: Optional[str] = None,
        options_path: Optional[str] = None,
        lastfm_client: Optional[LastFmClient] = None,
        ma_client: Optional[MusicAssistantClient] = None,
        rng: Optional[random.Random] = None,
        deezer_client: Optional[DeezerClient] = None,
        listenbrainz_client: Optional[ListenBrainzClient] = None,
        auto_start_sync: bool = False,
        sync_debounce_seconds: float = MA_SYNC_DEBOUNCE_SECONDS,
        identity_map_path: Optional[str] = None,
        ma_user_tokens_path: Optional[str] = None,
    ) -> None:
        self.db_path = db_path or os.environ.get("WAVE_DB_PATH") or DEFAULT_DB_PATH
        self.options_path = options_path or os.environ.get("HA_OPTIONS_PATH") or DEFAULT_OPTIONS_PATH
        self.identity_map_path = identity_map_path or os.environ.get("IDENTITY_MAP_PATH") or DEFAULT_IDENTITY_MAP_PATH
        self.ma_user_tokens_path = ma_user_tokens_path or os.environ.get("MA_USER_TOKENS_PATH") or DEFAULT_MA_USER_TOKENS_PATH
        self._dedup_lock = threading.Lock()
        self._dedup_cache: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
        self.lastfm = lastfm_client or LastFmClient()
        self.deezer = deezer_client or DeezerClient()
        self.listenbrainz = listenbrainz_client or ListenBrainzClient()
        self.ma = ma_client or MusicAssistantClient()
        self._fixed_rng = rng
        self._rng_local = threading.local()
        self._lock = threading.RLock()
        self._sync_lock = threading.Lock()
        self._sync_state_lock = threading.Lock()
        self._sync_stop = threading.Event()
        self._sync_trigger = threading.Event()
        self._sync_thread: Optional[threading.Thread] = None
        self._sync_debounce_seconds = max(0.0, float(sync_debounce_seconds))
        self._sync_running = False
        self._last_ws_event_at = ""
        self._reverse_enabled = False
        self._reverse_stop = threading.Event()
        self._reverse_cond = threading.Condition()
        self._reverse_pending: OrderedDict[str, tuple[str, str, str, str]] = OrderedDict()
        self._reverse_thread: Optional[threading.Thread] = None
        self._live_lock = threading.Lock()
        self._probe_lock = threading.Lock()
        self._preload_lock = threading.Lock()
        self._preload_gen: dict[int, int] = {}
        self._closed = False
        self._live_players: dict[str, dict[str, Any]] = {}
        self._live_queues: dict[str, dict[str, Any]] = {}
        self._live_player_seq: dict[str, int] = {}
        self._live_queue_seq: dict[str, int] = {}
        self._live_seq_counter = 0
        self._live_probe_at = 0.0
        self._live_updated_at = 0.0
        self._live_pinned_player_id = ""
        self._queues_unavailable = False
        self._init_db()
        if hasattr(self.ma, "set_event_handler"):
            self.ma.set_event_handler(self._on_ma_event)
        if auto_start_sync:
            self.start_ma_sync()

    def _get_rng(self) -> random.Random:
        if self._fixed_rng is not None:
            return self._fixed_rng
        r = getattr(self._rng_local, "rng", None)
        if r is None:
            r = self._rng_local.rng = random.Random()
        return r

    def _connect(self) -> sqlite3.Connection:
        parent = os.path.dirname(os.path.abspath(self.db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA wal_autocheckpoint=100")
        return conn

    def _secure_db_files(self) -> None:
        for suffix in ("", "-wal", "-shm"):
            p = f"{self.db_path}{suffix}"
            if os.path.isfile(p):
                try:
                    os.chmod(p, 0o600)
                except OSError:
                    pass

    def _run_write(self, fn):
        """Execute a write transaction with BEGIN IMMEDIATE and retry on SQLITE_BUSY."""
        last_err: Optional[Exception] = None
        for attempt in range(6):
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                result = fn(conn)
                conn.execute("COMMIT")
                return result
            except sqlite3.OperationalError as exc:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                    last_err = exc
                    time.sleep(0.05 * (2 ** attempt) + self._get_rng().uniform(0.0, 0.03))
                    continue
                raise
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()
        raise last_err or sqlite3.OperationalError("SQLite write retries exhausted")

    def _run_read(self, fn):
        conn = self._connect()
        try:
            return fn(conn)
        finally:
            conn.close()

    def _load_options_defaults(self) -> dict[str, str]:
        defaults = {
            "ma_url": DEFAULT_MA_URL,
            "ma_token": "",
            "lastfm_api_key": "",
            "ma_favorite_profile": DEFAULT_MA_FAVORITE_PROFILE,
            "ma_sync_interval_seconds": str(DEFAULT_MA_SYNC_INTERVAL_SECONDS),
        }
        if self.options_path and os.path.isfile(self.options_path):
            try:
                with open(self.options_path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                if isinstance(raw, dict):
                    for k in ("ma_url", "ma_token", "lastfm_api_key", "ma_favorite_profile"):
                        val = _clean_text(raw.get(k), MAX_SETTING_LEN)
                        if val:
                            defaults[k] = val
                    if "ma_sync_interval_seconds" in raw and raw["ma_sync_interval_seconds"] is not None:
                        try:
                            iv = int(raw["ma_sync_interval_seconds"])
                            if iv == 0 or (MIN_MA_SYNC_INTERVAL_SECONDS <= iv <= MAX_MA_SYNC_INTERVAL_SECONDS):
                                defaults["ma_sync_interval_seconds"] = str(iv)
                        except (TypeError, ValueError):
                            pass
            except Exception:
                pass
        return defaults

    def _init_db(self) -> None:
        with self._lock:
            old_umask = os.umask(0o077)
            try:
                conn = self._connect()
                try:
                    conn.execute("PRAGMA journal_mode=WAL")
                    ver = int(conn.execute("PRAGMA user_version").fetchone()[0])
                    if 0 < ver < SCHEMA_VERSION and os.path.isfile(self.db_path):
                        bak_path = f"{self.db_path}.bak-v{ver}"
                        if not os.path.exists(bak_path):
                            tmp_bak = f"{bak_path}.tmp-{os.getpid()}"
                            with open(self.db_path, "rb") as src, open(tmp_bak, "wb") as dst:
                                shutil.copyfileobj(src, dst)
                                dst.flush()
                                os.fsync(dst.fileno())
                            os.replace(tmp_bak, bak_path)
                            try:
                                os.chmod(bak_path, 0o600)
                            except OSError:
                                pass
                finally:
                    conn.close()

                opts = self._load_options_defaults()
                now = _utc_now()

                def _migrate(c: sqlite3.Connection) -> None:
                    c.execute(
                        """
                        CREATE TABLE IF NOT EXISTS profiles (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            name TEXT NOT NULL UNIQUE,
                            created_at TEXT NOT NULL
                        )
                        """
                    )
                    c.execute(
                        """
                        CREATE TABLE IF NOT EXISTS feedback (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            profile_id INTEGER NOT NULL,
                            artist TEXT NOT NULL,
                            track TEXT NOT NULL,
                            track_key TEXT NOT NULL,
                            action TEXT NOT NULL CHECK(action IN ('like', 'dislike', 'skip', 'play')),
                            mood TEXT NOT NULL DEFAULT '',
                            created_at TEXT NOT NULL,
                            FOREIGN KEY (profile_id) REFERENCES profiles(id) ON DELETE CASCADE
                        )
                        """
                    )
                    c.execute("CREATE INDEX IF NOT EXISTS idx_feedback_profile_track ON feedback(profile_id, track_key)")
                    c.execute("CREATE INDEX IF NOT EXISTS idx_feedback_profile_created ON feedback(profile_id, id DESC)")
                    c.execute(
                        """
                        CREATE TABLE IF NOT EXISTS artist_weights (
                            profile_id INTEGER NOT NULL,
                            artist_key TEXT NOT NULL,
                            artist_name TEXT NOT NULL,
                            weight REAL NOT NULL DEFAULT 0.0,
                            updated_at TEXT NOT NULL,
                            PRIMARY KEY (profile_id, artist_key),
                            FOREIGN KEY (profile_id) REFERENCES profiles(id) ON DELETE CASCADE
                        )
                        """
                    )
                    c.execute(
                        """
                        CREATE TABLE IF NOT EXISTS playlists (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            profile_id INTEGER NOT NULL,
                            name TEXT NOT NULL,
                            description TEXT NOT NULL DEFAULT '',
                            created_at TEXT NOT NULL,
                            updated_at TEXT NOT NULL,
                            FOREIGN KEY (profile_id) REFERENCES profiles(id) ON DELETE CASCADE
                        )
                        """
                    )
                    c.execute(
                        """
                        CREATE TABLE IF NOT EXISTS playlist_items (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            playlist_id INTEGER NOT NULL,
                            artist TEXT NOT NULL,
                            track TEXT NOT NULL,
                            uri TEXT NOT NULL DEFAULT '',
                            source TEXT NOT NULL DEFAULT '',
                            position INTEGER NOT NULL DEFAULT 0,
                            added_at TEXT NOT NULL,
                            FOREIGN KEY (playlist_id) REFERENCES playlists(id) ON DELETE CASCADE
                        )
                        """
                    )
                    c.execute(
                        """
                        CREATE TABLE IF NOT EXISTS settings (
                            key TEXT PRIMARY KEY,
                            value TEXT NOT NULL,
                            updated_at TEXT NOT NULL
                        )
                        """
                    )
                    c.execute(
                        """
                        CREATE TABLE IF NOT EXISTS wave_sessions (
                            profile_id INTEGER PRIMARY KEY,
                            player_id TEXT NOT NULL DEFAULT '',
                            player_name TEXT NOT NULL DEFAULT '',
                            seed TEXT NOT NULL DEFAULT '',
                            mood TEXT NOT NULL DEFAULT '',
                            current_artist TEXT NOT NULL DEFAULT '',
                            current_track TEXT NOT NULL DEFAULT '',
                            current_uri TEXT NOT NULL DEFAULT '',
                            source TEXT NOT NULL DEFAULT '',
                            updated_at TEXT NOT NULL,
                            FOREIGN KEY (profile_id) REFERENCES profiles(id) ON DELETE CASCADE
                        )
                        """
                    )
                    c.execute(
                        """
                        CREATE TABLE IF NOT EXISTS ma_favorites_sync (
                            profile_id INTEGER NOT NULL,
                            track_key TEXT NOT NULL,
                            artist TEXT NOT NULL,
                            track TEXT NOT NULL,
                            ma_uri TEXT NOT NULL DEFAULT '',
                            ma_item_id TEXT NOT NULL DEFAULT '',
                            feedback_id INTEGER,
                            weight_delta REAL NOT NULL DEFAULT 0.0,
                            active INTEGER NOT NULL DEFAULT 1,
                            updated_at TEXT NOT NULL,
                            PRIMARY KEY (profile_id, track_key),
                            FOREIGN KEY (profile_id) REFERENCES profiles(id) ON DELETE CASCADE,
                            FOREIGN KEY (feedback_id) REFERENCES feedback(id) ON DELETE SET NULL
                        )
                        """
                    )
                    cols = {r[1] for r in c.execute("PRAGMA table_info(ma_favorites_sync)").fetchall()}
                    if "weight_delta" not in cols:
                        c.execute("ALTER TABLE ma_favorites_sync ADD COLUMN weight_delta REAL NOT NULL DEFAULT 0.0")
                    c.execute("CREATE INDEX IF NOT EXISTS idx_ma_fav_uri ON ma_favorites_sync(profile_id, ma_uri)")
                    for name in DEFAULT_PROFILES:
                        c.execute(
                            "INSERT OR IGNORE INTO profiles (name, created_at) VALUES (?, ?)",
                            (name, now),
                        )

                    # Seed settings only when key is absent in SQLite.
                    ma_ok, ma_norm, ma_origin = validate_ma_url(opts["ma_url"])
                    if not ma_ok:
                        ma_norm = DEFAULT_MA_URL
                        _, _, ma_origin = validate_ma_url(ma_norm)
                    fav_profile = opts.get("ma_favorite_profile") or DEFAULT_MA_FAVORITE_PROFILE
                    if not c.execute("SELECT 1 FROM profiles WHERE lower(name) = lower(?)", (fav_profile,)).fetchone():
                        fav_profile = DEFAULT_MA_FAVORITE_PROFILE
                    seed_settings = {
                        "ma_url": ma_norm,
                        "ma_token": opts["ma_token"],
                        "ma_token_origin": ma_origin if opts["ma_token"] else "",
                        "lastfm_api_key": opts["lastfm_api_key"],
                        "ma_favorite_profile": fav_profile,
                        "ma_sync_interval_seconds": opts.get("ma_sync_interval_seconds") or str(DEFAULT_MA_SYNC_INTERVAL_SECONDS),
                        "ma_sync_consecutive_empty": "0",
                        "ma_sync_incomplete": "0",
                        "ma_sync_last_at": "",
                        "ma_sync_last_imported": "0",
                        "ma_sync_last_removed": "0",
                        "ma_sync_last_skipped": "0",
                        "ma_sync_last_error": "",
                    }
                    for k, v in seed_settings.items():
                        c.execute(
                            "INSERT OR IGNORE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                            (k, v, now),
                        )
                    c.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

                self._run_write(_migrate)
                self._secure_db_files()
            finally:
                os.umask(old_umask)

    def close(self) -> None:
        with self._preload_lock:
            self._closed = True
        self.stop_ma_sync()
        try:
            if hasattr(self.ma, "set_event_handler"):
                self.ma.set_event_handler(None)
            self.ma.close()
        finally:
            try:
                conn = self._connect()
                try:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                finally:
                    conn.close()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # Settings (single DB truth with origin pinning for ma_token)
    # ------------------------------------------------------------------
    @staticmethod
    def _parse_sync_interval(raw: Any, fallback: int = DEFAULT_MA_SYNC_INTERVAL_SECONDS) -> int:
        try:
            val = int(raw)
        except (TypeError, ValueError):
            return fallback
        if val == 0 or (MIN_MA_SYNC_INTERVAL_SECONDS <= val <= MAX_MA_SYNC_INTERVAL_SECONDS):
            return val
        return fallback

    def _get_raw_settings(self) -> dict[str, str]:
        def _read(c: sqlite3.Connection) -> dict[str, str]:
            rows = c.execute("SELECT key, value FROM settings").fetchall()
            data = {r["key"]: r["value"] for r in rows}
            return data

        data = self._run_read(_read)
        ma_url = data.get("ma_url") or DEFAULT_MA_URL
        ok, norm_url, cur_origin = validate_ma_url(ma_url)
        if not ok:
            norm_url = DEFAULT_MA_URL
            _, _, cur_origin = validate_ma_url(norm_url)
        return {
            "ma_url": norm_url,
            "ma_origin": cur_origin,
            "ma_token": data.get("ma_token") or "",
            "ma_token_origin": data.get("ma_token_origin") or "",
            "lastfm_api_key": data.get("lastfm_api_key") or "",
            "ma_favorite_profile": data.get("ma_favorite_profile") or DEFAULT_MA_FAVORITE_PROFILE,
            "ma_sync_interval_seconds": str(self._parse_sync_interval(data.get("ma_sync_interval_seconds"))),
            "ma_sync_consecutive_empty": data.get("ma_sync_consecutive_empty") or "0",
            "ma_sync_incomplete": data.get("ma_sync_incomplete") or "0",
            "ma_sync_last_at": data.get("ma_sync_last_at") or "",
            "ma_sync_last_imported": data.get("ma_sync_last_imported") or "0",
            "ma_sync_last_removed": data.get("ma_sync_last_removed") or "0",
            "ma_sync_last_skipped": data.get("ma_sync_last_skipped") or "0",
            "ma_sync_last_error": data.get("ma_sync_last_error") or "",
        }

    def _effective_ma_token(self, cfg: dict[str, str]) -> str:
        token = cfg.get("ma_token") or ""
        if not token:
            return ""
        pinned = cfg.get("ma_token_origin") or ""
        if not pinned or pinned != cfg.get("ma_origin"):
            # Origin mismatch: never exfiltrate token to a different host/port.
            return ""
        return token

    def get_public_settings(self) -> dict[str, Any]:
        cfg = self._get_raw_settings()
        token_ok = bool(self._effective_ma_token(cfg))
        return {
            "ma_url": cfg["ma_url"],
            "ma_url_is_https": cfg["ma_url"].startswith("https://"),
            "has_ma_token": bool(cfg["ma_token"]),
            "ma_token_origin_matches": token_ok if cfg["ma_token"] else True,
            "has_lastfm_api_key": bool(cfg["lastfm_api_key"]),
            "ma_favorite_profile": cfg["ma_favorite_profile"],
            "ma_sync_interval_seconds": self._parse_sync_interval(cfg["ma_sync_interval_seconds"]),
        }

    def update_settings(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise ValueError("Некорректный формат настроек")
        now = _utc_now()
        reset_ma = False

        def _write(c: sqlite3.Connection) -> dict[str, Any]:
            nonlocal reset_ma
            rows = c.execute("SELECT key, value FROM settings").fetchall()
            cur = {r["key"]: r["value"] for r in rows}

            old_url = cur.get("ma_url") or DEFAULT_MA_URL
            _, _, old_origin = validate_ma_url(old_url)
            new_url = old_url
            new_origin = old_origin
            origin_changed = False

            if "ma_url" in payload and payload["ma_url"] is not None:
                ok, norm, err_or_origin = validate_ma_url(str(payload["ma_url"]))
                if not ok:
                    raise ValueError(err_or_origin)
                new_url = norm
                new_origin = err_or_origin
                if new_origin != old_origin:
                    origin_changed = True
                if new_url != old_url:
                    reset_ma = True
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    ("ma_url", new_url, now),
                )

            token_cleared_by_origin = False
            if payload.get("clear_ma_token"):
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, '', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value='', updated_at=excluded.updated_at",
                    ("ma_token", now),
                )
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, '', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value='', updated_at=excluded.updated_at",
                    ("ma_token_origin", now),
                )
                reset_ma = True
            elif "ma_token" in payload and _clean_text(payload.get("ma_token"), MAX_SETTING_LEN):
                new_token = _clean_text(payload.get("ma_token"), MAX_SETTING_LEN)
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    ("ma_token", new_token, now),
                )
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    ("ma_token_origin", new_origin, now),
                )
                reset_ma = True
            elif origin_changed and cur.get("ma_token"):
                # Critical defense: changing MA origin wipes previously stored token.
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, '', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value='', updated_at=excluded.updated_at",
                    ("ma_token", now),
                )
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, '', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value='', updated_at=excluded.updated_at",
                    ("ma_token_origin", now),
                )
                token_cleared_by_origin = True
                reset_ma = True

            if payload.get("clear_lastfm_api_key"):
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, '', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value='', updated_at=excluded.updated_at",
                    ("lastfm_api_key", now),
                )
            elif "lastfm_api_key" in payload and _clean_text(payload.get("lastfm_api_key"), MAX_SETTING_LEN):
                new_key = _clean_text(payload.get("lastfm_api_key"), MAX_SETTING_LEN)
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    ("lastfm_api_key", new_key, now),
                )

            if "ma_favorite_profile" in payload and payload["ma_favorite_profile"] is not None:
                raw_prof = _clean_text(payload["ma_favorite_profile"], 80)
                prof = self._resolve_profile(c, raw_prof)
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    ("ma_favorite_profile", prof["name"], now),
                )

            if "ma_sync_interval_seconds" in payload and payload["ma_sync_interval_seconds"] is not None:
                raw_iv = payload["ma_sync_interval_seconds"]
                if isinstance(raw_iv, bool) or not isinstance(raw_iv, int):
                    raise ValueError("Интервал синхронизации должен быть целым числом")
                iv = raw_iv
                if iv != 0 and not (MIN_MA_SYNC_INTERVAL_SECONDS <= iv <= MAX_MA_SYNC_INTERVAL_SECONDS):
                    raise ValueError(
                        f"Интервал синхронизации: 0 или {MIN_MA_SYNC_INTERVAL_SECONDS}..{MAX_MA_SYNC_INTERVAL_SECONDS} с"
                    )
                c.execute(
                    "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    ("ma_sync_interval_seconds", str(iv), now),
                )
            return {"token_cleared_by_origin": token_cleared_by_origin}

        meta = self._run_write(_write)
        if reset_ma:
            self._clear_live_cache(reset_queues_flag=True)
            self.ma.reset()
        if self._sync_running:
            self._sync_trigger.set()
        res = self.get_public_settings()
        res["token_cleared_by_origin"] = bool(meta.get("token_cleared_by_origin"))
        return res

    # ------------------------------------------------------------------
    # Profiles & identity mapping
    # ------------------------------------------------------------------
    def _load_identity_map(self) -> dict[str, str]:
        try:
            with open(self.identity_map_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if not isinstance(raw, dict):
                return {}
            out: dict[str, str] = {}
            for k, v in raw.items():
                if isinstance(k, str) and _OPAQUE_USER_ID_RE.fullmatch(k.strip()) and isinstance(v, str) and v.strip():
                    out[k.strip()] = _clean_text(v, 80)
            return out
        except Exception:
            return {}

    def resolve_identity_profile(self, user_id: str) -> Optional[str]:
        """Resolve an opaque mcp_user_id from identity_map.json to a canonical wave.db profile name."""
        uid = (user_id or "").strip()
        if not _OPAQUE_USER_ID_RE.fullmatch(uid):
            return None
        mapped = self._load_identity_map().get(uid)
        if not mapped:
            return None
        try:
            prof = self._run_read(lambda c: dict(self._resolve_profile(c, mapped)))
            return str(prof["name"])
        except ValueError:
            return None

    def _load_ma_user_tokens_file(self) -> tuple[str, Optional[str], dict[str, _SecretStr]]:
        """Safely read optional per-user MA LLAT tokens with mandatory origin pinning.

        Returns (status, origin, tokens_by_norm_profile) where status is one of:
        'missing', 'ok', 'config_error'. Never logs or returns raw tokens.
        """
        path = self.ma_user_tokens_path
        if not path or not os.path.lexists(path):
            return "missing", None, {}
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(path, flags)
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or st.st_size > MA_USER_TOKENS_MAX_BYTES:
                    return "config_error", None, {}
                if os.name == "posix":
                    if (st.st_mode & 0o077) != 0:
                        return "config_error", None, {}
                    if hasattr(os, "getuid") and st.st_uid != os.getuid():
                        return "config_error", None, {}
                raw_bytes = os.read(fd, MA_USER_TOKENS_MAX_BYTES + 1)
                if len(raw_bytes) > MA_USER_TOKENS_MAX_BYTES:
                    return "config_error", None, {}
            finally:
                os.close(fd)
            doc = json.loads(raw_bytes.decode("utf-8"))
        except Exception:
            return "config_error", None, {}
        if not isinstance(doc, dict):
            return "config_error", None, {}
        raw_origin = doc.get("origin")
        raw_tokens = doc.get("tokens")
        if not isinstance(raw_origin, str) or not isinstance(raw_tokens, dict):
            return "config_error", None, {}
        ok_o, _, norm_origin = validate_ma_url(raw_origin.strip())
        if not ok_o:
            return "config_error", None, {}
        parsed: dict[str, _SecretStr] = {}
        for k, v in raw_tokens.items():
            if not isinstance(k, str) or not isinstance(v, str):
                continue
            tok = v.strip()
            name = _clean_text(k, 80).casefold()
            if not name or not tok or "\r" in tok or "\n" in tok:
                continue
            parsed[name] = _SecretStr(tok)
            alias = PROFILE_ALIASES.get(name)
            if alias and alias.casefold() not in parsed:
                parsed[alias.casefold()] = _SecretStr(tok)
        return "ok", norm_origin, parsed

    def _resolve_user_ma_token(self, cfg: dict[str, Any], profile_name: str) -> tuple[Optional[_SecretStr], str]:
        """Resolve MA bearer token for profile_name with strict origin pinning.

        Returns (secret_or_none, token_scope) where token_scope is one of:
        'user', 'home_token', 'shared_fallback', 'origin_mismatch', 'config_error'.
        """
        status, file_origin, tokens = self._load_ma_user_tokens_file()
        ok_u, _, cur_origin = validate_ma_url(cfg["ma_url"])
        if not ok_u:
            return None, "config_error"
        if status == "config_error":
            return None, "config_error"
        if status == "ok":
            if file_origin != cur_origin:
                return None, "origin_mismatch"
            key = _clean_text(profile_name, 80).casefold()
            alias_key = PROFILE_ALIASES.get(key, "").casefold()
            eff_key = key if key in tokens else (alias_key if alias_key in tokens else "")
            if eff_key:
                return tokens[eff_key], ("home_token" if eff_key == "дом" else "user")
        shared = self._effective_ma_token(cfg)
        if cfg.get("ma_token") and not shared:
            return None, "origin_mismatch"
        return (_SecretStr(shared) if shared else None), "shared_fallback"

    def get_ma_user_tokens_summary(self) -> dict[str, Any]:
        """Safe non-PII status summary of per-user MA tokens (no values, masks, or names)."""
        cfg = self._get_raw_settings()
        status, file_origin, tokens = self._load_ma_user_tokens_file()
        ok_u, _, cur_origin = validate_ma_url(cfg["ma_url"])
        unique_secrets = {t.reveal() for t in tokens.values()}
        return {
            "configured": status == "ok" and bool(unique_secrets),
            "status": status,
            "origin_matches": bool(status == "ok" and ok_u and file_origin == cur_origin),
            "token_count": len(unique_secrets),
            "home_token_present": "дом" in tokens if status == "ok" else False,
            "tls_transport": cur_origin.startswith("https://") if ok_u else False,
        }

    def get_ma_user_tokens_detail(self) -> dict[str, Any]:
        """Return per-profile boolean presence flags for MA user tokens (NEVER values or masks)."""
        cfg = self._get_raw_settings()
        ok_u, _, cur_origin = validate_ma_url(cfg["ma_url"])
        status, file_origin, tokens = self._load_ma_user_tokens_file()
        origin_matches = bool(status == "ok" and ok_u and file_origin == cur_origin)
        profiles = self.list_profiles()
        flags: dict[str, bool] = {}
        for p in profiles:
            pname = str(p["name"])
            k = pname.casefold()
            flags[pname] = bool(origin_matches and k in tokens)
        return {
            "origin": cur_origin if ok_u else "",
            "file_origin": file_origin or "",
            "status": status,
            "origin_matches": origin_matches,
            "tls_transport": cur_origin.startswith("https://") if ok_u else False,
            "configured_profiles": flags,
        }

    def update_ma_user_tokens(
        self,
        tokens_update: Optional[dict[str, Any]] = None,
        origin: Optional[str] = None,
        delete_profiles: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        """Atomically update /data/ma_user_tokens.json pinned strictly to server ma_url origin.

        Empty token string keeps the existing token (when file origin matches server ma_url).
        Rejects any origin that does not exactly match server ma_url origin (C-1).
        """
        cfg = self._get_raw_settings()
        ok_u, _, cur_origin = validate_ma_url(cfg["ma_url"])
        if not ok_u:
            raise ValueError("Некорректный серверный ma_url")
        if origin is not None and str(origin).strip() != "":
            ok_in, _, norm_in = validate_ma_url(str(origin).strip())
            if not ok_in or norm_in != cur_origin:
                raise ValueError("Origin должен совпадать с адресом Music Assistant в настройках волны")

        path = self.ma_user_tokens_path
        with self._lock:
            valid_profiles = {str(p["name"]).casefold(): str(p["name"]) for p in self.list_profiles()}
            status, file_origin, existing_tokens = self._load_ma_user_tokens_file()
            new_map: dict[str, str] = {}
            if status == "ok" and file_origin == cur_origin:
                for pname in valid_profiles.values():
                    k = pname.casefold()
                    if k in existing_tokens:
                        new_map[pname] = existing_tokens[k].reveal()

            if delete_profiles:
                for dp in delete_profiles:
                    dk = _clean_text(dp, 80).casefold()
                    dk = PROFILE_ALIASES.get(dk, dk).casefold()
                    canon = valid_profiles.get(dk)
                    if canon:
                        new_map.pop(canon, None)

            if tokens_update is not None:
                if not isinstance(tokens_update, dict):
                    raise ValueError("Ожидается объект tokens")
                for raw_prof, raw_tok in tokens_update.items():
                    if not isinstance(raw_prof, str) or not isinstance(raw_tok, str):
                        raise ValueError("Некорректная запись токена")
                    pk = _clean_text(raw_prof, 80).casefold()
                    pk = pk if pk in valid_profiles else PROFILE_ALIASES.get(pk, "").casefold()
                    canon = valid_profiles.get(pk)
                    if not canon:
                        raise ValueError("Указан неизвестный профиль")
                    tok = raw_tok.strip()
                    if not tok:
                        continue
                    if len(tok) > 2048 or "\r" in tok or "\n" in tok or "\x00" in tok:
                        raise ValueError("Некорректный формат токена")
                    new_map[canon] = tok

            parent = os.path.dirname(os.path.abspath(path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            if os.path.islink(path):
                raise ValueError("Отказ записи в символическую ссылку")
            payload = json.dumps({"origin": cur_origin, "tokens": new_map}, ensure_ascii=False, indent=2) + "\n"
            if len(payload.encode("utf-8")) > MA_USER_TOKENS_MAX_BYTES:
                raise ValueError("Файл токенов превышает лимит 64 КБ")
            import tempfile
            fd, tmp_path = tempfile.mkstemp(prefix=".ma_tok.", suffix=".tmp", dir=parent or ".")
            try:
                if os.name == "posix":
                    os.chmod(tmp_path, 0o600)
                with os.fdopen(fd, "w", encoding="utf-8") as tmp:
                    tmp.write(payload)
                    tmp.flush()
                    os.fsync(tmp.fileno())
                if os.path.islink(path):
                    raise ValueError("Отказ записи в символическую ссылку")
                os.replace(tmp_path, path)
                if os.name == "posix":
                    os.chmod(path, 0o600)
            except Exception:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise
            return self.get_ma_user_tokens_detail()

    def test_ma_user_token(self, profile: Any) -> dict[str, Any]:
        """Verify the saved MA LLAT for profile using auth/me without exposing the token or MA error body."""
        cfg = self._get_raw_settings()
        pname = _clean_text(profile, 80)
        if not pname:
            return {"ok": False, "status": "not_configured"}
        tok, scope = self._resolve_user_ma_token(cfg, pname)
        if scope == "origin_mismatch":
            return {"ok": False, "status": "origin_mismatch"}
        if scope == "config_error":
            return {"ok": False, "status": "config_error"}
        if scope not in ("user", "home_token") or tok is None:
            return {"ok": False, "status": "not_configured"}
        try:
            me = self.ma.call_as_user(cfg["ma_url"], tok, "auth/me", timeout=6.0)
            username = ""
            if isinstance(me, dict):
                username = _clean_text(me.get("display_name") or me.get("username") or me.get("name") or "", 64)
            return {"ok": True, "status": "ok", "ma_username": username}
        except MusicAssistantError as exc:
            if exc.status == "user_not_permitted":
                return {"ok": False, "status": "forbidden"}
            if exc.status == "auth_required":
                return {"ok": False, "status": "unauthorized"}
            if exc.status == "offline":
                return {"ok": False, "status": "offline"}
            return {"ok": False, "status": "error"}
        except Exception:
            return {"ok": False, "status": "error"}

    def list_ma_users(self) -> dict[str, Any]:
        """Best-effort fetch of Music Assistant users (graceful fallback if non-admin or unsupported)."""
        cfg = self._get_raw_settings()
        eff_token = self._effective_ma_token(cfg)
        if cfg.get("ma_token") and not eff_token:
            return {"available": False, "users": [], "status": "origin_mismatch"}
        try:
            raw = self.ma.call(cfg["ma_url"], eff_token, "auth/users")
        except MusicAssistantError as exc:
            return {"available": False, "users": [], "status": exc.status}
        except Exception:
            return {"available": False, "users": [], "status": "error"}
        items = raw.get("items") if isinstance(raw, dict) else raw
        if not isinstance(items, list):
            return {"available": False, "users": [], "status": "unsupported"}
        users: list[dict[str, str]] = []
        for u in items[:64]:
            if not isinstance(u, dict):
                continue
            users.append({
                "user_id": _clean_text(u.get("user_id") or u.get("id") or "", 64),
                "username": _clean_text(u.get("username") or "", 64),
                "display_name": _clean_text(u.get("display_name") or u.get("name") or u.get("username") or "", 64),
                "role": _clean_text(u.get("role") or "", 32),
            })
        return {"available": True, "users": users, "status": "ok"}

    def _dedup_get(self, scope: str, request_id: str, profile: str = "") -> Optional[dict[str, Any]]:
        rid = (request_id or "").strip()
        if not rid or not _REQUEST_ID_RE.fullmatch(rid):
            return None
        prof_k = normalize_key(str(profile or ""))
        key = f"{scope}:{prof_k}:{rid}"
        now = time.monotonic()
        with self._dedup_lock:
            entry = self._dedup_cache.get(key)
            if entry is None:
                return None
            ts, payload = entry
            if now - ts > DEDUP_TTL_SECONDS:
                self._dedup_cache.pop(key, None)
                return None
            self._dedup_cache.move_to_end(key)
            return dict(payload)

    def _dedup_set(self, scope: str, request_id: str, payload: dict[str, Any], profile: str = "") -> None:
        rid = (request_id or "").strip()
        if not rid or not _REQUEST_ID_RE.fullmatch(rid):
            return
        prof_k = normalize_key(str(profile or ""))
        key = f"{scope}:{prof_k}:{rid}"
        now = time.monotonic()
        with self._dedup_lock:
            self._dedup_cache[key] = (now, dict(payload))
            self._dedup_cache.move_to_end(key)
            while len(self._dedup_cache) > DEDUP_MAX_ENTRIES:
                self._dedup_cache.popitem(last=False)

    def _resolve_profile(self, conn: sqlite3.Connection, profile: Any) -> sqlite3.Row:
        if profile is None or str(profile).strip() == "":
            row = conn.execute("SELECT id, name, created_at FROM profiles WHERE name = ?", ("Дом",)).fetchone()
            if row:
                return row
            row = conn.execute("SELECT id, name, created_at FROM profiles ORDER BY id LIMIT 1").fetchone()
            if row:
                return row
            raise ValueError("Профили не найдены")
        if isinstance(profile, int) or (isinstance(profile, str) and profile.isdigit()):
            row = conn.execute("SELECT id, name, created_at FROM profiles WHERE id = ?", (int(profile),)).fetchone()
            if row:
                return row
        name = _clean_text(profile, 80)
        if _OPAQUE_USER_ID_RE.fullmatch(name):
            mapped = self._load_identity_map().get(name)
            if mapped:
                name = mapped
        row = conn.execute("SELECT id, name, created_at FROM profiles WHERE lower(name) = lower(?)", (name,)).fetchone()
        if row:
            return row
        # Fallback case-insensitive match via Python (handles Cyrillic casing reliably).
        name_cf = name.casefold()
        rows = conn.execute("SELECT id, name, created_at FROM profiles").fetchall()
        for r in rows:
            if r["name"].casefold() == name_cf:
                return r
        alias_target = PROFILE_ALIASES.get(name_cf)
        if alias_target:
            for r in rows:
                if r["name"].casefold() == alias_target.casefold():
                    print("[wave warn] profile resolved via migration alias", flush=True)
                    return r
        raise ValueError("Профиль не найден")

    def list_profiles(self) -> list[dict[str, Any]]:
        def _read(c: sqlite3.Connection) -> list[dict[str, Any]]:
            profiles = c.execute("SELECT id, name, created_at FROM profiles ORDER BY id").fetchall()
            out: list[dict[str, Any]] = []
            for p in profiles:
                pid = p["id"]
                counts = c.execute(
                    "SELECT action, COUNT(*) AS cnt FROM feedback WHERE profile_id = ? GROUP BY action",
                    (pid,),
                ).fetchall()
                cmap = {r["action"]: int(r["cnt"]) for r in counts}
                top_artists = c.execute(
                    "SELECT artist_name, weight FROM artist_weights WHERE profile_id = ? AND weight > 0 "
                    "ORDER BY weight DESC, updated_at DESC LIMIT 5",
                    (pid,),
                ).fetchall()
                sess = c.execute(
                    "SELECT player_id, player_name, seed, mood, current_artist, current_track, current_uri, source, updated_at "
                    "FROM wave_sessions WHERE profile_id = ?",
                    (pid,),
                ).fetchone()
                out.append({
                    "id": pid,
                    "name": p["name"],
                    "created_at": p["created_at"],
                    "stats": {
                        "likes": cmap.get("like", 0),
                        "dislikes": cmap.get("dislike", 0),
                        "skips": cmap.get("skip", 0),
                        "plays": cmap.get("play", 0),
                    },
                    "top_artists": [{"artist": r["artist_name"], "weight": round(float(r["weight"]), 2)} for r in top_artists],
                    "session": dict(sess) if sess else None,
                })
            return out

        return self._run_read(_read)

    # ------------------------------------------------------------------
    # Feedback & artist weights
    # ------------------------------------------------------------------
    def _clear_live_cache(self, reset_queues_flag: bool = False) -> None:
        with self._live_lock:
            self._live_players.clear()
            self._live_queues.clear()
            self._live_player_seq.clear()
            self._live_queue_seq.clear()
            self._live_probe_at = 0.0
            self._live_updated_at = 0.0
            if reset_queues_flag:
                self._queues_unavailable = False

    def _evict_live_dict(self, store: dict[str, dict[str, Any]], seq_map: dict[str, int], pinned_key: str = "") -> None:
        if len(store) <= LIVE_CACHE_MAX_ENTRIES:
            return
        candidates = [
            k for k in list(store.keys())
            if k != pinned_key and store[k].get("playback_state", store[k].get("state", "")) != "playing"
        ]
        while len(store) > LIVE_CACHE_MAX_ENTRIES and candidates:
            victim = candidates.pop(0)
            store.pop(victim, None)
            seq_map.pop(victim, None)
        # If every cached entry is actively playing, evict oldest non-pinned entries to keep bound.
        while len(store) > LIVE_CACHE_MAX_ENTRIES:
            victim = next((k for k in store if k != pinned_key), None)
            if victim is None:
                break
            store.pop(victim, None)
            seq_map.pop(victim, None)

    def _prune_seq_tombstones(self, store: dict[str, dict[str, Any]], seq_map: dict[str, int], max_age_seq: int = 64) -> None:
        now_seq = self._live_seq_counter
        for k in [k for k, v in seq_map.items() if k not in store and (now_seq - v) > max_age_seq]:
            seq_map.pop(k, None)

    def _can_probe_ma(self, cfg: dict[str, str], eff_token: str) -> tuple[bool, str, str]:
        if cfg["ma_token"] and not eff_token:
            return False, "token_origin_mismatch", "Токен MA привязан к другому адресу; введите токен заново"
        if hasattr(self.ma, "status_snapshot"):
            snap = self.ma.status_snapshot()
            if snap.get("circuit_open"):
                return False, "circuit_open", snap.get("error") or "Music Assistant временно недоступен"
        return True, "ok", ""

    def _probe_live_state(
        self,
        cfg: dict[str, str],
        eff_token: str,
        pinned_player_id: str = "",
        force: bool = False,
    ) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], str, str, bool]:
        """Single-flight coalesced fetch of MA players + queues into bounded live cache.

        Returns (players, queues_by_id, status, error, from_cache).
        """
        can_ok, can_status, can_err = self._can_probe_ma(cfg, eff_token)
        if not can_ok:
            return [], {}, can_status, can_err, False

        pin_override = pinned_player_id if _is_valid_player_id(pinned_player_id) else ""
        now = time.monotonic()
        if not force:
            with self._live_lock:
                if self._live_probe_at > 0 and (now - self._live_probe_at) < LIVE_PROBE_COALESCE_SECONDS:
                    return (
                        list(self._live_players.values()),
                        dict(self._live_queues),
                        "connected",
                        "",
                        True,
                    )

        acquired = self._probe_lock.acquire(timeout=2.0)
        if not acquired:
            with self._live_lock:
                if self._live_updated_at > 0 and (time.monotonic() - self._live_updated_at) <= LIVE_CACHE_TTL_SECONDS:
                    return (
                        list(self._live_players.values()),
                        dict(self._live_queues),
                        "connected",
                        "",
                        True,
                    )
            return [], {}, "offline", "Music Assistant перегружен (таймаут ожидания опроса)", False

        try:
            now = time.monotonic()
            if not force:
                with self._live_lock:
                    if self._live_probe_at > 0 and (now - self._live_probe_at) < LIVE_PROBE_COALESCE_SECONDS:
                        return (
                            list(self._live_players.values()),
                            dict(self._live_queues),
                            "connected",
                            "",
                            True,
                        )

            with self._live_lock:
                if pin_override:
                    self._live_pinned_player_id = pin_override
                p_seq_before = dict(self._live_player_seq)
                q_seq_before = dict(self._live_queue_seq)
                queues_unavail = self._queues_unavailable

            t0 = time.monotonic()
            try:
                raw_players = self.ma.get_players(cfg["ma_url"], eff_token)
            except MusicAssistantError as exc:
                return [], {}, exc.status, exc.message, False

            players_norm: list[dict[str, Any]] = []
            for rp in raw_players or []:
                if isinstance(rp, dict) and rp.get("player_id"):
                    if rp.get("_compacted") is True:
                        players_norm.append(dict(rp))
                    else:
                        cp = _compact_ma_player(rp)
                        if cp is not None:
                            players_norm.append(cp)

            queues_norm: list[dict[str, Any]] = []
            queues_fetched = False
            # Skip queue RPC if players/all was slow or queues command unsupported on this connection.
            if not queues_unavail and hasattr(self.ma, "get_player_queues") and (time.monotonic() - t0) < 3.0:
                try:
                    raw_queues = self.ma.get_player_queues(cfg["ma_url"], eff_token)
                    for rq in raw_queues or []:
                        if isinstance(rq, dict) and rq.get("queue_id"):
                            if rq.get("_compacted") is True:
                                queues_norm.append(dict(rq))
                            else:
                                cq = _compact_ma_queue(rq)
                                if cq is not None:
                                    queues_norm.append(cq)
                    queues_fetched = True
                except MusicAssistantError as exc:
                    if exc.status in ("auth_required", "auth_error", "circuit_open"):
                        return [], {}, exc.status, exc.message, False
                    if exc.status == "ma_error":
                        with self._live_lock:
                            self._queues_unavailable = True
                except Exception:
                    pass

            done_at = time.monotonic()
            with self._live_lock:
                pin = pin_override or self._live_pinned_player_id
                rpc_pids = set()
                for p in players_norm:
                    pid = p["player_id"]
                    rpc_pids.add(pid)
                    if self._live_player_seq.get(pid, 0) == p_seq_before.get(pid, 0):
                        self._live_players[pid] = p
                for stale_pid in list(self._live_players.keys()):
                    if stale_pid not in rpc_pids and self._live_player_seq.get(stale_pid, 0) == p_seq_before.get(stale_pid, 0):
                        self._live_players.pop(stale_pid, None)
                        self._live_player_seq.pop(stale_pid, None)
                self._evict_live_dict(self._live_players, self._live_player_seq, pin)
                self._prune_seq_tombstones(self._live_players, self._live_player_seq)

                if queues_fetched:
                    rpc_qids = set()
                    for q in queues_norm:
                        qid = q["queue_id"]
                        rpc_qids.add(qid)
                        if self._live_queue_seq.get(qid, 0) == q_seq_before.get(qid, 0):
                            self._live_queues[qid] = q
                    for stale_qid in list(self._live_queues.keys()):
                        if stale_qid not in rpc_qids and self._live_queue_seq.get(stale_qid, 0) == q_seq_before.get(stale_qid, 0):
                            self._live_queues.pop(stale_qid, None)
                            self._live_queue_seq.pop(stale_qid, None)
                    self._evict_live_dict(self._live_queues, self._live_queue_seq, "")
                    self._prune_seq_tombstones(self._live_queues, self._live_queue_seq)

                self._live_probe_at = done_at
                self._live_updated_at = done_at
                return list(self._live_players.values()), dict(self._live_queues), "connected", "", False
        finally:
            self._probe_lock.release()

    def _select_live_track(
        self,
        players: list[dict[str, Any]],
        queues_by_id: dict[str, dict[str, Any]],
        preferred_player_id: str = "",
        session_player_id: str = "",
        allow_other_players: bool = True,
    ) -> tuple[Optional[dict[str, Any]], list[dict[str, Any]]]:
        """Pick live current track and enrich players with compact live playback summaries."""
        players_by_id = {p["player_id"]: p for p in players if p.get("player_id")}
        resolved_by_id: dict[str, dict[str, Any]] = {}
        enriched_players: list[dict[str, Any]] = []

        for p in players:
            pid = p["player_id"]
            tr = _resolve_player_track(p, players_by_id, queues_by_id)
            if tr is not None:
                resolved_by_id[pid] = tr
            ep = {
                "player_id": pid,
                "name": p.get("name") or pid,
                "available": bool(p.get("available", True)),
                "enabled": bool(p.get("enabled", True)),
                "state": (tr["state"] if tr else (p.get("playback_state") or p.get("state") or "")),
                "playback_state": (tr["state"] if tr else (p.get("playback_state") or p.get("state") or "")),
                "provider": p.get("provider") or "",
                "active_source": p.get("active_source") or "",
                "synced_to": p.get("synced_to") or "",
                "current_artist": tr["artist"] if tr else "",
                "current_track": tr["track"] if tr else "",
                "track_kind": tr["track_kind"] if tr else "",
            }
            enriched_players.append(ep)

        pref = preferred_player_id if _is_valid_player_id(preferred_player_id) else ""
        sess_pid = session_player_id if _is_valid_player_id(session_player_id) else ""

        def _with_reason(tr: dict[str, Any], reason: str) -> dict[str, Any]:
            out = dict(tr)
            out["selection_reason"] = reason
            return out

        def _ordered_others(exclude: str) -> list[dict[str, Any]]:
            # Prefer session_player_id, then available+enabled players, deterministically.
            items = [p for p in players if p["player_id"] != exclude]
            items.sort(
                key=lambda p: (
                    0 if (sess_pid and p["player_id"] == sess_pid) else 1,
                    0 if p.get("available", True) else 1,
                    0 if p.get("enabled", True) else 1,
                )
            )
            return items

        if pref:
            tr_pref = resolved_by_id.get(pref)
            if tr_pref and tr_pref["state"] == "playing":
                return _with_reason(tr_pref, "selected_player_playing"), enriched_players
            if allow_other_players:
                for p in _ordered_others(pref):
                    if not p.get("available", True):
                        continue
                    tr = resolved_by_id.get(p["player_id"])
                    if tr and tr["state"] == "playing":
                        return _with_reason(tr, "active_playing_fallback"), enriched_players
            if tr_pref and tr_pref["state"] == "paused":
                return _with_reason(tr_pref, "selected_player_paused"), enriched_players
            if allow_other_players:
                for p in _ordered_others(pref):
                    if not p.get("available", True):
                        continue
                    tr = resolved_by_id.get(p["player_id"])
                    if tr and tr["state"] == "paused":
                        return _with_reason(tr, "paused_fallback"), enriched_players
            return None, enriched_players

        if not allow_other_players:
            return None, enriched_players

        ordered = _ordered_others("")
        for target_state, reason in (("playing", "active_playing"), ("paused", "active_paused")):
            for p in ordered:
                if not p.get("available", True):
                    continue
                tr = resolved_by_id.get(p["player_id"])
                if tr and tr["state"] == target_state:
                    return _with_reason(tr, reason), enriched_players
        return None, enriched_players

    def _resolve_live_track_for_feedback(
        self,
        profile_id: int,
        conn_sess_player_id: str,
        player_id: str = "",
        player_name: str = "",
    ) -> tuple[Optional[dict[str, Any]], str, str]:
        """Resolve live MA track for feedback without falling back to another speaker when player_id is explicit."""
        cfg = self._get_raw_settings()
        eff_token = self._effective_ma_token(cfg)
        can_ok, can_status, _ = self._can_probe_ma(cfg, eff_token)
        if not can_ok:
            return None, can_status, ""

        pid_req = player_id if _is_valid_player_id(player_id) else ""
        # Force fresh MA probe on feedback to prevent double-staleness between poll cache and action.
        players, queues_by_id, st, _, from_cache = self._probe_live_state(
            cfg,
            eff_token,
            pinned_player_id=pid_req or conn_sess_player_id,
            force=True,
        )
        if st != "connected":
            return None, st, ""

        source_tag = "cache" if from_cache else "live"
        eff_pid = pid_req
        if not eff_pid and player_name:
            want = normalize_key(_clean_text(player_name, 120))
            for p in players:
                if normalize_key(p.get("name") or "") == want or normalize_key(p.get("player_id") or "") == want:
                    eff_pid = p["player_id"]
                    break

        if eff_pid:
            # Strict mode: NEVER substitute a different speaker for explicit player_id feedback.
            tr, _ = self._select_live_track(
                players,
                queues_by_id,
                preferred_player_id=eff_pid,
                allow_other_players=False,
            )
            return tr, source_tag, eff_pid

        tr, _ = self._select_live_track(
            players,
            queues_by_id,
            preferred_player_id="",
            session_player_id=conn_sess_player_id,
            allow_other_players=True,
        )
        return tr, source_tag, (tr["player_id"] if tr else "")

    def record_feedback(
        self,
        profile: Any,
        action: str,
        artist: str = "",
        track: str = "",
        mood: str = "",
        sync_to_ma: bool = True,
        player_id: str = "",
        player_name: str = "",
        expected_uri: str = "",
        allow_session_fallback: Optional[bool] = None,
        request_id: str = "",
        wait_ma_favorite: bool = False,
    ) -> dict[str, Any]:
        cached_fb = self._dedup_get("feedback", request_id, profile=str(profile or ""))
        if cached_fb is not None:
            cached_fb["deduplicated"] = True
            return cached_fb
        act = normalize_key(action)
        if act not in ALLOWED_FEEDBACK_ACTIONS:
            raise ValueError(f"Недопустимое действие: {action}")
        artist_c = _clean_text(artist)
        track_c = _clean_text(track)
        mood_c = _clean_text(mood, 60)
        pid_c = _clean_text(player_id, 120)
        pname_c = _clean_text(player_name, 120)
        exp_uri_c = _clean_text(expected_uri, 512)
        if exp_uri_c and not is_safe_ma_uri(exp_uri_c):
            raise ValueError("Недопустимый expected_uri")
        if pid_c and not _is_valid_player_id(pid_c):
            raise ValueError("Некорректный player_id")
        if allow_session_fallback is None:
            allow_fb = not bool(pid_c)
        else:
            allow_fb = bool(allow_session_fallback)
        now = _utc_now()

        resolved_source = "explicit"
        resolved_uri = ""
        resolved_pid = ""
        resolved_pname = ""
        live_track: Optional[dict[str, Any]] = None

        if not artist_c or not track_c:
            def _read_sess(c: sqlite3.Connection) -> tuple[int, str]:
                prof = self._resolve_profile(c, profile)
                sess = c.execute(
                    "SELECT player_id FROM wave_sessions WHERE profile_id = ?",
                    (prof["id"],),
                ).fetchone()
                return prof["id"], (sess["player_id"] if sess else "")

            prof_id, sess_pid = self._run_read(_read_sess)
            live_track, live_src, _ = self._resolve_live_track_for_feedback(
                prof_id,
                sess_pid,
                player_id=pid_c,
                player_name=pname_c,
            )
            if live_track is not None:
                if live_track.get("track_kind") == "radio":
                    raise ValueError("Радиопоток нельзя оценить как трек")
                if exp_uri_c:
                    live_uri_norm = _normalize_ma_uri(live_track.get("uri") or "")
                    exp_uri_norm = _normalize_ma_uri(exp_uri_c)
                    if not live_uri_norm or live_uri_norm != exp_uri_norm:
                        raise TrackConflictError(
                            "track_changed",
                            "Трек в Music Assistant уже сменился — обновите статус и повторите действие",
                            current_track=live_track,
                        )
                if live_track.get("artist") and live_track.get("track"):
                    artist_c = live_track["artist"]
                    track_c = live_track["track"]
                    resolved_source = live_src if live_src in ("live", "cache") else "live"
                    resolved_uri = live_track.get("uri") or ""
                    resolved_pid = live_track.get("player_id") or ""
                    resolved_pname = live_track.get("player_name") or ""
                else:
                    raise TrackConflictError(
                        "live_track_incomplete",
                        "Не удалось определить исполнителя текущего трека в Music Assistant",
                        current_track=live_track,
                    )
            elif not allow_fb:
                raise TrackConflictError(
                    "live_track_unavailable",
                    "Сейчас на выбранной колонке ничего не играет в Music Assistant",
                    current_track=None,
                )
            elif exp_uri_c:
                raise TrackConflictError(
                    "track_changed",
                    "Воспроизведение в Music Assistant уже остановлено — обновите статус",
                    current_track=None,
                )

        def _write(c: sqlite3.Connection) -> dict[str, Any]:
            nonlocal resolved_source
            prof = self._resolve_profile(c, profile)
            pid = prof["id"]
            a = artist_c
            t = track_c
            if not a or not t:
                if not allow_fb:
                    raise TrackConflictError(
                        "live_track_unavailable",
                        "Не удалось определить текущий трек в Music Assistant",
                        current_track=live_track,
                    )
                sess = c.execute(
                    "SELECT current_artist, current_track, current_uri FROM wave_sessions WHERE profile_id = ?",
                    (pid,),
                ).fetchone()
                if sess:
                    if not a:
                        a = sess["current_artist"]
                    if not t:
                        t = sess["current_track"]
                    if a and t and resolved_source == "explicit":
                        resolved_source = "session_fallback"
            if not a or not t:
                raise ValueError("Не указаны artist/track и нет активного трека в профиле")

            t_key = make_track_key(a, t)
            a_key = normalize_key(a)
            c.execute(
                "INSERT INTO feedback (profile_id, artist, track, track_key, action, mood, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (pid, a, t, t_key, act, mood_c, now),
            )
            delta = WEIGHT_DELTAS[act]
            existing = c.execute(
                "SELECT weight FROM artist_weights WHERE profile_id = ? AND artist_key = ?",
                (pid, a_key),
            ).fetchone()
            cur_w = float(existing["weight"]) if existing else 0.0
            new_w = max(WEIGHT_MIN, min(WEIGHT_MAX, cur_w + delta))
            c.execute(
                "INSERT INTO artist_weights (profile_id, artist_key, artist_name, weight, updated_at) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(profile_id, artist_key) DO UPDATE SET "
                "artist_name=excluded.artist_name, weight=excluded.weight, updated_at=excluded.updated_at",
                (pid, a_key, a, new_w, now),
            )
            return {
                "ok": True,
                "profile": prof["name"],
                "action": act,
                "artist": a,
                "track": t,
                "artist_weight": round(new_w, 2),
                "resolved_track_source": resolved_source,
                "resolved_uri": resolved_uri if is_safe_ma_uri(resolved_uri) else "",
                "resolved_player_id": resolved_pid,
                "resolved_player_name": resolved_pname,
            }

        res = self._run_write(_write)
        if act == "like" and sync_to_ma:
            if wait_ma_favorite:
                fav_res = self._push_favorite_to_ma_detailed(
                    res["artist"],
                    res["track"],
                    uri_hint=resolved_uri,
                    profile=res["profile"],
                    force=True,
                )
                res["ma_favorite_pushed"] = bool(fav_res["pushed"])
                res["ma_favorite_sync"] = "pushed" if fav_res["pushed"] else fav_res["status"]
                res["ma_favorite_error"] = fav_res["error"]
                res["ma_favorite_token_scope"] = fav_res["token_scope"]
            elif self._enqueue_reverse_favorite(res["artist"], res["track"], uri_hint=resolved_uri, profile=res["profile"]):
                res["ma_favorite_sync"] = "queued"
            else:
                res["ma_favorite_sync"] = "skipped"
        self._dedup_set("feedback", request_id, res, profile=str(profile or ""))
        return res

    # ------------------------------------------------------------------
    # Music Assistant favorites synchronization (MA -> wave.db + best-effort reverse)
    # ------------------------------------------------------------------
    @staticmethod
    def _set_settings_bulk(c: sqlite3.Connection, updates: dict[str, str], now: str) -> None:
        for k, v in updates.items():
            c.execute(
                "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                (k, str(v), now),
            )

    def _on_ma_event(self, msg: dict[str, Any]) -> None:
        """Non-blocking callback invoked by _MAWorker._reader_loop (never performs RPC or DB I/O)."""
        if not isinstance(msg, dict):
            return
        event_name = str(msg.get("event") or "")
        if event_name == "_ws_disconnected":
            self._clear_live_cache(reset_queues_flag=True)
            if not self._sync_stop.is_set():
                self._sync_trigger.set()
            return
        data = msg.get("data")
        object_id = _clean_text(msg.get("object_id") or "", 120)
        if event_name in ("player_updated", "player_added"):
            cp = _compact_ma_player(data)
            if cp is not None:
                with self._live_lock:
                    pid = cp["player_id"]
                    prev = self._live_players.get(pid)
                    sig_changed = prev is None or _player_semantic_sig(prev) != _player_semantic_sig(cp)
                    self._live_players[pid] = cp
                    if sig_changed:
                        self._live_seq_counter += 1
                        self._live_player_seq[pid] = self._live_seq_counter
                    self._live_updated_at = time.monotonic()
                    self._evict_live_dict(self._live_players, self._live_player_seq, self._live_pinned_player_id)
            return
        if event_name == "player_removed":
            pid = object_id or (_clean_text(data.get("player_id"), 120) if isinstance(data, dict) else "")
            if pid:
                with self._live_lock:
                    self._live_players.pop(pid, None)
                    self._live_seq_counter += 1
                    self._live_player_seq[pid] = self._live_seq_counter
                    self._live_updated_at = time.monotonic()
            return
        if event_name == "queue_updated":
            cq = _compact_ma_queue(data, fallback_queue_id=object_id)
            if cq is not None:
                with self._live_lock:
                    qid = cq["queue_id"]
                    prev = self._live_queues.get(qid)
                    sig_changed = prev is None or _queue_semantic_sig(prev) != _queue_semantic_sig(cq)
                    self._live_queues[qid] = cq
                    if sig_changed:
                        self._live_seq_counter += 1
                        self._live_queue_seq[qid] = self._live_seq_counter
                    self._live_updated_at = time.monotonic()
                    self._evict_live_dict(self._live_queues, self._live_queue_seq, "")
            return
        if _is_ma_track_event(event_name, data, object_id):
            with self._sync_state_lock:
                self._last_ws_event_at = _utc_now()
            self._sync_trigger.set()

    def start_ma_sync(self) -> None:
        """Start background MA favorites sync and best-effort reverse push workers."""
        with self._sync_state_lock:
            if self._sync_running:
                return
            self._sync_stop.clear()
            self._reverse_stop.clear()
            self._sync_trigger.clear()
            self._sync_running = True
            self._reverse_enabled = True
            sync_th = threading.Thread(target=self._sync_worker_loop, name="wave-ma-fav-sync", daemon=True)
            rev_th = threading.Thread(target=self._reverse_worker_loop, name="wave-ma-fav-push", daemon=True)
            self._sync_thread = sync_th
            self._reverse_thread = rev_th
            sync_th.start()
            rev_th.start()

    def stop_ma_sync(self) -> None:
        """Gracefully stop background MA favorites sync workers with bounded wait."""
        self._sync_stop.set()
        self._sync_trigger.set()
        self._reverse_stop.set()
        with self._reverse_cond:
            self._reverse_cond.notify_all()
        sync_th = self._sync_thread
        rev_th = self._reverse_thread
        with self._sync_state_lock:
            self._sync_running = False
            self._reverse_enabled = False
            self._sync_thread = None
            self._reverse_thread = None
        if sync_th is not None and sync_th is not threading.current_thread():
            sync_th.join(timeout=4.0)
        if rev_th is not None and rev_th is not threading.current_thread():
            rev_th.join(timeout=4.0)

    def _enqueue_reverse_favorite(self, artist: str, track: str, uri_hint: str = "", profile: str = "") -> bool:
        with self._sync_state_lock:
            enabled = self._reverse_enabled
        if not enabled or self._reverse_stop.is_set():
            return False
        safe_hint = uri_hint if is_safe_ma_uri(uri_hint) else ""
        t_key = f"{normalize_key(profile)}:{make_track_key(artist, track)}"
        with self._reverse_cond:
            if t_key in self._reverse_pending:
                self._reverse_pending.move_to_end(t_key)
                self._reverse_pending[t_key] = (artist, track, safe_hint, profile)
            else:
                if len(self._reverse_pending) >= MA_REVERSE_QUEUE_MAX:
                    return False
                self._reverse_pending[t_key] = (artist, track, safe_hint, profile)
            self._reverse_cond.notify()
        return True

    def _lookup_local_safe_uri(self, artist: str, track: str) -> str:
        t_key = make_track_key(artist, track)
        a_norm = normalize_key(artist)
        t_norm = normalize_key(track)

        def _read(c: sqlite3.Connection) -> str:
            row = c.execute(
                "SELECT ma_uri FROM ma_favorites_sync WHERE track_key = ? AND ma_uri != '' ORDER BY updated_at DESC LIMIT 1",
                (t_key,),
            ).fetchone()
            if row and is_safe_ma_uri(row["ma_uri"]):
                return row["ma_uri"]
            row = c.execute(
                "SELECT current_uri FROM wave_sessions WHERE lower(current_artist) = ? AND lower(current_track) = ? AND current_uri != '' "
                "ORDER BY updated_at DESC LIMIT 1",
                (a_norm, t_norm),
            ).fetchone()
            if row and is_safe_ma_uri(row["current_uri"]):
                return row["current_uri"]
            row = c.execute(
                "SELECT uri FROM playlist_items WHERE lower(artist) = ? AND lower(track) = ? AND uri != '' ORDER BY id DESC LIMIT 1",
                (a_norm, t_norm),
            ).fetchone()
            if row and is_safe_ma_uri(row["uri"]):
                return row["uri"]
            return ""

        return self._run_read(_read)

    def _push_favorite_to_ma_detailed(
        self,
        artist: str,
        track: str,
        uri_hint: str = "",
        profile: str = "",
        force: bool = False,
    ) -> dict[str, Any]:
        """Push a like to MA favorites with explicit status/error reporting (zero token leaks)."""
        cfg = self._get_raw_settings()
        target_name = profile or cfg["ma_favorite_profile"]
        user_tok, token_scope = self._resolve_user_ma_token(cfg, target_name)
        if token_scope in ("origin_mismatch", "config_error"):
            return {"pushed": False, "status": token_scope, "error": token_scope, "uri": "", "token_scope": token_scope}
        use_http = token_scope in ("user", "home_token") and user_tok is not None and hasattr(self.ma, "call_as_user")
        eff_token = user_tok.reveal() if user_tok is not None else ""
        if cfg["ma_token"] and not eff_token:
            return {"pushed": False, "status": "token_origin_mismatch", "error": "token_origin_mismatch", "uri": "", "token_scope": token_scope}
        t_key = make_track_key(artist, track)

        def _already_active(c: sqlite3.Connection) -> bool:
            try:
                prof = self._resolve_profile(c, target_name)
            except ValueError:
                return False
            row = c.execute(
                "SELECT 1 FROM ma_favorites_sync WHERE profile_id = ? AND track_key = ? AND active = 1",
                (prof["id"], t_key),
            ).fetchone()
            return row is not None

        if not force and self._run_read(_already_active):
            return {"pushed": True, "status": "already_active", "error": "", "uri": "", "token_scope": token_scope}

        def _search_uri() -> str:
            if use_http:
                found = self.ma.search_media(cfg["ma_url"], eff_token, f"{artist} {track}", media_type="track", as_user=True)
            else:
                found = self.ma.search_track(cfg["ma_url"], eff_token, artist, track)
            cand = (found or {}).get("uri") or ""
            return cand if is_safe_ma_uri(cand) else ""

        def _call_add(target_uri: str) -> None:
            if use_http:
                self.ma.call_as_user(cfg["ma_url"], user_tok, "music/favorites/add_item", {"item": target_uri})
            else:
                self.ma.add_favorite(cfg["ma_url"], eff_token, target_uri)

        uri = uri_hint if is_safe_ma_uri(uri_hint) else ""
        if not uri:
            uri = self._lookup_local_safe_uri(artist, track)
        if not uri:
            try:
                uri = _search_uri()
            except Exception as exc:
                safe_err = _sanitize_error(exc, (eff_token,))
                print(f"[wave fav push warn] search failed: {safe_err}", flush=True)
                st = exc.status if isinstance(exc, MusicAssistantError) else "search_failed"
                return {"pushed": False, "status": st, "error": safe_err, "uri": "", "token_scope": token_scope}
        if not uri or not is_safe_ma_uri(uri):
            print("[wave fav push warn] uri_not_found for like", flush=True)
            return {"pushed": False, "status": "uri_not_found", "error": "uri_not_found", "uri": "", "token_scope": token_scope}
        try:
            _call_add(uri)
            return {"pushed": True, "status": "ok", "error": "", "uri": uri, "token_scope": token_scope}
        except Exception as exc:
            st = exc.status if isinstance(exc, MusicAssistantError) else "add_failed"
            # If MA rejected a non-library URI, retry once with a searched library URI.
            if st == "ma_error" and not uri.lower().startswith("library://"):
                try:
                    alt_uri = _search_uri()
                    if alt_uri and alt_uri != uri and alt_uri.lower().startswith("library://"):
                        _call_add(alt_uri)
                        return {"pushed": True, "status": "ok", "error": "", "uri": alt_uri, "token_scope": token_scope}
                except Exception as exc2:
                    exc = exc2
                    st = exc2.status if isinstance(exc2, MusicAssistantError) else "add_failed"
            safe_err = _sanitize_error(exc, (eff_token,))
            print(f"[wave fav push warn] add_favorite failed (scope={token_scope}, status={st}): {safe_err}", flush=True)
            return {"pushed": False, "status": st, "error": safe_err, "uri": uri, "token_scope": token_scope}

    def _push_favorite_to_ma(self, artist: str, track: str, uri_hint: str = "", profile: str = "") -> bool:
        """Best-effort push of a local like to MA favorites using the speaking user's token when configured."""
        return bool(self._push_favorite_to_ma_detailed(artist, track, uri_hint=uri_hint, profile=profile)["pushed"])

    def _reverse_worker_loop(self) -> None:
        while not self._reverse_stop.is_set():
            with self._reverse_cond:
                while not self._reverse_pending and not self._reverse_stop.is_set():
                    self._reverse_cond.wait(timeout=1.0)
                if self._reverse_stop.is_set():
                    return
                _, (artist, track, uri_hint, profile) = self._reverse_pending.popitem(last=False)
            res = self._push_favorite_to_ma_detailed(artist, track, uri_hint=uri_hint, profile=profile, force=False)
            if not res["pushed"]:
                print(f"[wave fav worker warn] status={res['status']} scope={res['token_scope']}", flush=True)

    def _sync_worker_loop(self) -> None:
        # Initial sync at startup establishes persistent WS listener and catches missed likes.
        res = self.sync_ma_favorites(trigger="startup")
        backoff = 300.0 if res.get("status") in ("auth_required", "auth_error", "token_origin_mismatch") else 5.0
        while not self._sync_stop.is_set():
            cfg = self._get_raw_settings()
            interval = self._parse_sync_interval(cfg["ma_sync_interval_seconds"])
            connected = hasattr(self.ma, "is_connected") and self.ma.is_connected()
            if interval > 0:
                wait_sec = max(float(interval), backoff) if (connected and backoff >= 300.0) else (float(interval) if connected else backoff)
            else:
                wait_sec = 60.0 if connected else backoff
            woken = self._sync_trigger.wait(timeout=wait_sec)
            if self._sync_stop.is_set():
                return
            if woken:
                if self._sync_debounce_seconds > 0:
                    if self._sync_stop.wait(timeout=self._sync_debounce_seconds):
                        return
                self._sync_trigger.clear()
                if self._sync_stop.is_set():
                    return
                res = self.sync_ma_favorites(trigger="event")
            elif interval > 0 or not connected:
                res = self.sync_ma_favorites(trigger="poll" if interval > 0 else "reconnect")
            else:
                continue
            if res.get("ok"):
                backoff = 5.0
            elif res.get("status") in ("auth_required", "auth_error", "token_origin_mismatch"):
                # Avoid spamming MA while credentials are missing or invalid; settings update wakes us immediately.
                backoff = 300.0
            else:
                backoff = min(60.0, backoff * 2.0)

    def sync_ma_favorites(
        self,
        trigger: str = "manual",
        limit: int = MA_FAV_PAGE_LIMIT,
        max_pages: int = MA_FAV_MAX_PAGES,
    ) -> dict[str, Any]:
        """Authoritatively pull favorite tracks from Music Assistant into wave.db.

        Idempotent: repeated calls do not duplicate feedback rows or inflate weights.
        Protects explicit local dislikes and manual/voice likes on both import and unfavorite.
        """
        if not self._sync_lock.acquire(blocking=False):
            return {"ok": False, "status": "already_running", "error": "Синхронизация уже выполняется"}
        try:
            cfg = self._get_raw_settings()
            eff_token = self._effective_ma_token(cfg)
            target_name = cfg["ma_favorite_profile"]
            now = _utc_now()

            if cfg["ma_token"] and not eff_token:
                err_msg = "Токен MA привязан к другому адресу; введите токен заново"
                self._run_write(lambda c: self._set_settings_bulk(c, {"ma_sync_last_error": err_msg}, now))
                return {"ok": False, "status": "token_origin_mismatch", "target_profile": target_name, "error": err_msg}

            page_limit = min(max(int(limit), 1), 250)
            pages_cap = max(1, int(max_pages))
            fetched: dict[str, dict[str, Any]] = {}
            incomplete = False
            offset = 0

            try:
                for page_idx in range(pages_cap):
                    if self._sync_stop.is_set():
                        return {"ok": False, "status": "stopped", "target_profile": target_name, "error": "Синхронизация остановлена"}
                    page = self.ma.get_library_tracks(
                        cfg["ma_url"],
                        eff_token,
                        favorite=True,
                        limit=page_limit,
                        offset=offset,
                    )
                    if not page:
                        break
                    for raw_item in page:
                        parsed = _extract_ma_track(raw_item)
                        if parsed is None:
                            continue
                        if parsed["favorite"] is False:
                            raise MusicAssistantError(
                                "ma_favorite_filter_ignored",
                                "MA вернул неизбранный трек при запросе favorite=true; импорт отменён",
                            )
                        t_key = parsed["track_key"]
                        prev = fetched.get(t_key)
                        if prev is None:
                            fetched[t_key] = parsed
                        else:
                            if not prev["uri"] and parsed["uri"]:
                                prev["uri"] = parsed["uri"]
                            if not prev["item_id"] and parsed["item_id"]:
                                prev["item_id"] = parsed["item_id"]
                    if len(page) < page_limit:
                        break
                    offset += len(page)
                    if page_idx == pages_cap - 1:
                        incomplete = True
            except MusicAssistantError as exc:
                err_msg = _clean_text(exc.message, 200)
                self._run_write(lambda c: self._set_settings_bulk(c, {"ma_sync_last_error": err_msg}, now))
                return {"ok": False, "status": exc.status, "target_profile": target_name, "error": err_msg}
            except Exception as exc:
                err_msg = _sanitize_error(exc, (eff_token,))
                self._run_write(lambda c: self._set_settings_bulk(c, {"ma_sync_last_error": err_msg}, now))
                return {"ok": False, "status": "sync_error", "target_profile": target_name, "error": err_msg}

            def _apply(c: sqlite3.Connection) -> dict[str, Any]:
                try:
                    prof = self._resolve_profile(c, target_name)
                except ValueError:
                    prof = self._resolve_profile(c, "")
                pid = prof["id"]
                resolved_name = prof["name"]

                existing_rows = {
                    r["track_key"]: dict(r)
                    for r in c.execute(
                        "SELECT track_key, artist, track, ma_uri, ma_item_id, feedback_id, weight_delta, active "
                        "FROM ma_favorites_sync WHERE profile_id = ?",
                        (pid,),
                    ).fetchall()
                }
                prev_active = sum(1 for r in existing_rows.values() if int(r["active"]) == 1)

                imported = 0
                skipped = 0
                removed = 0
                protected_dislikes = 0

                for t_key, item in fetched.items():
                    ex = existing_rows.get(t_key)
                    if ex is not None and int(ex["active"]) == 1:
                        if (item["uri"] and item["uri"] != ex["ma_uri"]) or (item["item_id"] and item["item_id"] != ex["ma_item_id"]):
                            c.execute(
                                "UPDATE ma_favorites_sync SET ma_uri = ?, ma_item_id = ?, updated_at = ? "
                                "WHERE profile_id = ? AND track_key = ?",
                                (item["uri"] or ex["ma_uri"], item["item_id"] or ex["ma_item_id"], now, pid, t_key),
                            )
                        skipped += 1
                        continue

                    latest_fb = c.execute(
                        "SELECT action FROM feedback WHERE profile_id = ? AND track_key = ? "
                        "AND action IN ('like', 'dislike') ORDER BY id DESC LIMIT 1",
                        (pid, t_key),
                    ).fetchone()
                    latest_act = latest_fb["action"] if latest_fb else ""

                    if latest_act == "dislike":
                        # Protect explicit local dislike; track in sync table with feedback_id=NULL.
                        c.execute(
                            "INSERT INTO ma_favorites_sync (profile_id, track_key, artist, track, ma_uri, ma_item_id, feedback_id, weight_delta, active, updated_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, NULL, 0.0, 1, ?) "
                            "ON CONFLICT(profile_id, track_key) DO UPDATE SET "
                            "artist=excluded.artist, track=excluded.track, ma_uri=excluded.ma_uri, ma_item_id=excluded.ma_item_id, "
                            "feedback_id=NULL, weight_delta=0.0, active=1, updated_at=excluded.updated_at",
                            (pid, t_key, item["artist"], item["track"], item["uri"], item["item_id"], now),
                        )
                        protected_dislikes += 1
                        skipped += 1
                        continue

                    if latest_act == "like":
                        # Manual/voice like already exists; link without duplicating or owning deletion.
                        c.execute(
                            "INSERT INTO ma_favorites_sync (profile_id, track_key, artist, track, ma_uri, ma_item_id, feedback_id, weight_delta, active, updated_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, NULL, 0.0, 1, ?) "
                            "ON CONFLICT(profile_id, track_key) DO UPDATE SET "
                            "artist=excluded.artist, track=excluded.track, ma_uri=excluded.ma_uri, ma_item_id=excluded.ma_item_id, "
                            "feedback_id=NULL, weight_delta=0.0, active=1, updated_at=excluded.updated_at",
                            (pid, t_key, item["artist"], item["track"], item["uri"], item["item_id"], now),
                        )
                        skipped += 1
                        continue

                    cur = c.execute(
                        "INSERT INTO feedback (profile_id, artist, track, track_key, action, mood, created_at) "
                        "VALUES (?, ?, ?, ?, 'like', '', ?)",
                        (pid, item["artist"], item["track"], t_key, now),
                    )
                    fb_id = int(cur.lastrowid)
                    a_key = normalize_key(item["artist"])
                    w_row = c.execute(
                        "SELECT weight FROM artist_weights WHERE profile_id = ? AND artist_key = ?",
                        (pid, a_key),
                    ).fetchone()
                    old_w = float(w_row["weight"]) if w_row else 0.0
                    new_w = max(WEIGHT_MIN, min(WEIGHT_MAX, old_w + WEIGHT_DELTAS["like"]))
                    actual_delta = round(new_w - old_w, 4)
                    c.execute(
                        "INSERT INTO artist_weights (profile_id, artist_key, artist_name, weight, updated_at) "
                        "VALUES (?, ?, ?, ?, ?) "
                        "ON CONFLICT(profile_id, artist_key) DO UPDATE SET "
                        "artist_name=excluded.artist_name, weight=excluded.weight, updated_at=excluded.updated_at",
                        (pid, a_key, item["artist"], new_w, now),
                    )
                    c.execute(
                        "INSERT INTO ma_favorites_sync (profile_id, track_key, artist, track, ma_uri, ma_item_id, feedback_id, weight_delta, active, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?) "
                        "ON CONFLICT(profile_id, track_key) DO UPDATE SET "
                        "artist=excluded.artist, track=excluded.track, ma_uri=excluded.ma_uri, ma_item_id=excluded.ma_item_id, "
                        "feedback_id=excluded.feedback_id, weight_delta=excluded.weight_delta, active=1, updated_at=excluded.updated_at",
                        (pid, t_key, item["artist"], item["track"], item["uri"], item["item_id"], fb_id, actual_delta, now),
                    )
                    imported += 1

                # Persisted 2-consecutive-empty guard prevents mass removal on transient empty MA replies.
                row_empty = c.execute(
                    "SELECT value FROM settings WHERE key = 'ma_sync_consecutive_empty'"
                ).fetchone()
                try:
                    consecutive_empty = int(row_empty["value"]) if row_empty else 0
                except (TypeError, ValueError):
                    consecutive_empty = 0

                can_deactivate = False
                mass_delete_held = False
                if incomplete:
                    # Never prune outside seen set when pagination hit safety cap.
                    can_deactivate = False
                elif len(fetched) == 0 and prev_active > 0:
                    consecutive_empty += 1
                    if consecutive_empty >= 2:
                        can_deactivate = True
                    else:
                        mass_delete_held = True
                else:
                    consecutive_empty = 0
                    can_deactivate = True

                if can_deactivate:
                    for t_key, ex in existing_rows.items():
                        if int(ex["active"]) != 1 or t_key in fetched:
                            continue
                        fid = ex.get("feedback_id")
                        w_delta = float(ex.get("weight_delta") or 0.0)
                        c.execute(
                            "UPDATE ma_favorites_sync SET active = 0, feedback_id = NULL, weight_delta = 0.0, updated_at = ? "
                            "WHERE profile_id = ? AND track_key = ?",
                            (now, pid, t_key),
                        )
                        if fid is not None:
                            del_cur = c.execute(
                                "DELETE FROM feedback WHERE id = ? AND profile_id = ? AND action = 'like'",
                                (int(fid), pid),
                            )
                            if del_cur.rowcount == 1 and w_delta != 0.0:
                                a_key = normalize_key(ex["artist"])
                                c.execute(
                                    "UPDATE artist_weights SET "
                                    "weight = MAX(?, MIN(?, weight - ?)), updated_at = ? "
                                    "WHERE profile_id = ? AND artist_key = ?",
                                    (WEIGHT_MIN, WEIGHT_MAX, w_delta, now, pid, a_key),
                                )
                        removed += 1

                total_active = int(
                    c.execute(
                        "SELECT COUNT(*) FROM ma_favorites_sync WHERE profile_id = ? AND active = 1",
                        (pid,),
                    ).fetchone()[0]
                )
                err_note = ""
                if incomplete:
                    err_note = "Синхронизация обрезана по лимиту страниц; удаление пропущено"
                elif mass_delete_held:
                    err_note = "MA вернул 0 избранных треков; удаление отложено до подтверждения"

                self._set_settings_bulk(
                    c,
                    {
                        "ma_sync_consecutive_empty": str(consecutive_empty),
                        "ma_sync_incomplete": "1" if incomplete else "0",
                        "ma_sync_last_at": now,
                        "ma_sync_last_imported": str(imported),
                        "ma_sync_last_removed": str(removed),
                        "ma_sync_last_skipped": str(skipped),
                        "ma_sync_last_error": err_note,
                    },
                    now,
                )
                return {
                    "ok": True,
                    "status": "incomplete" if incomplete else ("empty_held" if mass_delete_held else "ok"),
                    "trigger": trigger,
                    "target_profile": resolved_name,
                    "imported": imported,
                    "removed": removed,
                    "skipped": skipped,
                    "protected_dislikes": protected_dislikes,
                    "total_ma_favorites": len(fetched),
                    "total_synced": total_active,
                    "incomplete": incomplete,
                    "empty_held": mass_delete_held,
                    "last_sync_at": now,
                    "error": err_note,
                }

            return self._run_write(_apply)
        finally:
            self._sync_lock.release()

    def get_ma_sync_status(self) -> dict[str, Any]:
        cfg = self._get_raw_settings()
        target_name = cfg["ma_favorite_profile"]
        interval = self._parse_sync_interval(cfg["ma_sync_interval_seconds"])

        def _read(c: sqlite3.Connection) -> tuple[str, int]:
            try:
                prof = self._resolve_profile(c, target_name)
            except ValueError:
                prof = self._resolve_profile(c, "")
            cnt = int(
                c.execute(
                    "SELECT COUNT(*) FROM ma_favorites_sync WHERE profile_id = ? AND active = 1",
                    (prof["id"],),
                ).fetchone()[0]
            )
            return prof["name"], cnt

        resolved_name, total_synced = self._run_read(_read)
        with self._sync_state_lock:
            running = self._sync_running
            last_event_at = self._last_ws_event_at
        try:
            last_imp = int(cfg["ma_sync_last_imported"])
        except (TypeError, ValueError):
            last_imp = 0
        try:
            last_rem = int(cfg["ma_sync_last_removed"])
        except (TypeError, ValueError):
            last_rem = 0
        try:
            last_skip = int(cfg["ma_sync_last_skipped"])
        except (TypeError, ValueError):
            last_skip = 0
        return {
            "running": running,
            "target_profile": target_name,
            "resolved_profile": resolved_name,
            "interval_seconds": interval,
            "last_sync_at": cfg["ma_sync_last_at"],
            "last_event_at": last_event_at,
            "last_imported": last_imp,
            "last_removed": last_rem,
            "last_skipped": last_skip,
            "total_synced": total_synced,
            "incomplete": cfg["ma_sync_incomplete"] == "1",
            "last_error": cfg["ma_sync_last_error"],
        }

    # ------------------------------------------------------------------
    # Playlists
    # ------------------------------------------------------------------
    def list_playlists(self, profile: Any = None) -> list[dict[str, Any]]:
        def _read(c: sqlite3.Connection) -> list[dict[str, Any]]:
            if profile is not None and str(profile).strip() != "":
                prof = self._resolve_profile(c, profile)
                rows = c.execute(
                    "SELECT pl.id, pl.profile_id, p.name AS profile_name, pl.name, pl.description, "
                    "pl.created_at, pl.updated_at, "
                    "(SELECT COUNT(*) FROM playlist_items pi WHERE pi.playlist_id = pl.id) AS item_count "
                    "FROM playlists pl JOIN profiles p ON p.id = pl.profile_id "
                    "WHERE pl.profile_id = ? ORDER BY pl.id DESC",
                    (prof["id"],),
                ).fetchall()
            else:
                rows = c.execute(
                    "SELECT pl.id, pl.profile_id, p.name AS profile_name, pl.name, pl.description, "
                    "pl.created_at, pl.updated_at, "
                    "(SELECT COUNT(*) FROM playlist_items pi WHERE pi.playlist_id = pl.id) AS item_count "
                    "FROM playlists pl JOIN profiles p ON p.id = pl.profile_id "
                    "ORDER BY pl.id DESC"
                ).fetchall()
            return [dict(r) for r in rows]

        return self._run_read(_read)

    def create_playlist(self, profile: Any, name: str, description: str = "") -> dict[str, Any]:
        name_c = _clean_text(name, 120)
        if not name_c:
            raise ValueError("Название плейлиста обязательно")
        desc_c = _clean_text(description, MAX_DESC_LEN)
        now = _utc_now()

        def _write(c: sqlite3.Connection) -> dict[str, Any]:
            prof = self._resolve_profile(c, profile)
            cur = c.execute(
                "INSERT INTO playlists (profile_id, name, description, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                (prof["id"], name_c, desc_c, now, now),
            )
            return {
                "id": int(cur.lastrowid),
                "profile_id": prof["id"],
                "profile_name": prof["name"],
                "name": name_c,
                "description": desc_c,
                "item_count": 0,
                "created_at": now,
                "updated_at": now,
            }

        return self._run_write(_write)

    def delete_playlist(self, playlist_id: int) -> bool:
        pid = int(playlist_id)

        def _write(c: sqlite3.Connection) -> bool:
            cur = c.execute("DELETE FROM playlists WHERE id = ?", (pid,))
            return cur.rowcount > 0

        return self._run_write(_write)

    def get_playlist_items(self, playlist_id: int) -> Optional[dict[str, Any]]:
        pid = int(playlist_id)

        def _read(c: sqlite3.Connection) -> Optional[dict[str, Any]]:
            pl = c.execute(
                "SELECT pl.id, pl.profile_id, p.name AS profile_name, pl.name, pl.description, pl.created_at, pl.updated_at "
                "FROM playlists pl JOIN profiles p ON p.id = pl.profile_id WHERE pl.id = ?",
                (pid,),
            ).fetchone()
            if not pl:
                return None
            items = c.execute(
                "SELECT id, playlist_id, artist, track, uri, source, position, added_at "
                "FROM playlist_items WHERE playlist_id = ? ORDER BY position ASC, id ASC",
                (pid,),
            ).fetchall()
            out = dict(pl)
            out["items"] = [dict(r) for r in items]
            return out

        return self._run_read(_read)

    def add_playlist_item(
        self,
        playlist_id: int,
        artist: str,
        track: str,
        uri: str = "",
        source: str = "manual",
    ) -> dict[str, Any]:
        pid = int(playlist_id)
        artist_c = _clean_text(artist)
        track_c = _clean_text(track)
        if not artist_c or not track_c:
            raise ValueError("Укажите artist и track")
        uri_c = _clean_text(uri, 512)
        if uri_c and not is_safe_ma_uri(uri_c):
            raise ValueError("Недопустимый URI трека")
        source_c = _clean_text(source, 40) or "manual"
        now = _utc_now()

        def _write(c: sqlite3.Connection) -> dict[str, Any]:
            pl = c.execute("SELECT id FROM playlists WHERE id = ?", (pid,)).fetchone()
            if not pl:
                raise LookupError("Плейлист не найден")
            cnt = int(c.execute("SELECT COUNT(*) FROM playlist_items WHERE playlist_id = ?", (pid,)).fetchone()[0])
            if cnt >= MAX_PLAYLIST_ITEMS:
                raise ValueError("Достигнут лимит треков в плейлисте")
            pos = int(
                c.execute("SELECT COALESCE(MAX(position), -1) + 1 FROM playlist_items WHERE playlist_id = ?", (pid,)).fetchone()[0]
            )
            cur = c.execute(
                "INSERT INTO playlist_items (playlist_id, artist, track, uri, source, position, added_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (pid, artist_c, track_c, uri_c, source_c, pos, now),
            )
            c.execute("UPDATE playlists SET updated_at = ? WHERE id = ?", (now, pid))
            return {
                "id": int(cur.lastrowid),
                "playlist_id": pid,
                "artist": artist_c,
                "track": track_c,
                "uri": uri_c,
                "source": source_c,
                "position": pos,
                "added_at": now,
            }

        return self._run_write(_write)

    def delete_playlist_item(self, playlist_id: int, item_id: int) -> bool:
        def _write(c: sqlite3.Connection) -> bool:
            cur = c.execute(
                "DELETE FROM playlist_items WHERE id = ? AND playlist_id = ?",
                (int(item_id), int(playlist_id)),
            )
            return cur.rowcount > 0

        return self._run_write(_write)

    def list_all_playlists(self, profile: Any = None, include_ma: bool = True) -> dict[str, Any]:
        """Return profile-scoped local playlists plus optional Music Assistant library playlists."""
        prof = self._run_read(lambda c: dict(self._resolve_profile(c, profile)))
        local_rows = self.list_playlists(profile=prof["id"])
        combined: list[dict[str, Any]] = [
            {
                "id": f"local:{r['id']}",
                "local_id": r["id"],
                "origin": "local",
                "profile_id": r["profile_id"],
                "profile_name": r["profile_name"],
                "name": r["name"],
                "description": r["description"],
                "item_count": r["item_count"],
                "uri": "",
            }
            for r in local_rows
        ]
        ma_unavailable = False
        if include_ma and hasattr(self.ma, "get_playlists"):
            cfg = self._get_raw_settings()
            eff_token = self._effective_ma_token(cfg)
            if cfg["ma_token"] and not eff_token:
                ma_unavailable = True
            else:
                try:
                    ma_pls = self.ma.get_playlists(cfg["ma_url"], eff_token, limit=100)
                    for pl in ma_pls:
                        combined.append(pl)
                except Exception:
                    ma_unavailable = True
        return {
            "profile": prof["name"],
            "playlists": combined,
            "ma_unavailable": ma_unavailable,
        }

    def play_playlist(
        self,
        profile: Any,
        playlist_id: Any = None,
        uri: str = "",
        name: str = "",
        player_id: str = "",
        player_name: str = "",
        request_id: str = "",
        allow_home_playlist: bool = True,
    ) -> dict[str, Any]:
        """Play a local profile playlist or a Music Assistant playlist on the target player."""
        cached = self._dedup_get("play_playlist", request_id, profile=str(profile or ""))
        if cached is not None:
            cached["deduplicated"] = True
            return cached

        def _get_ctx(c: sqlite3.Connection) -> tuple[dict[str, Any], Optional[dict[str, Any]], dict[str, Any]]:
            prof_row = dict(self._resolve_profile(c, profile))
            home_row = c.execute("SELECT id, name FROM profiles WHERE name = ?", ("Дом",)).fetchone()
            sess_row = c.execute(
                "SELECT player_id, player_name FROM wave_sessions WHERE profile_id = ?",
                (prof_row["id"],),
            ).fetchone()
            return prof_row, (dict(home_row) if home_row else None), (dict(sess_row) if sess_row else {})

        prof, home_prof, prev_sess = self._run_read(_get_ctx)
        cfg = self._get_raw_settings()
        shared_token = self._effective_ma_token(cfg)
        user_tok, token_scope = self._resolve_user_ma_token(cfg, prof["name"])
        if token_scope in ("origin_mismatch", "config_error"):
            return {
                "ok": False,
                "profile": prof["name"],
                "token_scope": token_scope,
                "status": token_scope,
                "error": "Токены пользователей MA не совпадают с адресом или файл повреждён",
            }
        use_http = token_scope in ("user", "home_token") and user_tok is not None and hasattr(self.ma, "call_as_user")
        token = user_tok.reveal() if user_tok is not None else shared_token

        eff_player_id = _clean_text(player_id, 120) or prev_sess.get("player_id", "")
        eff_player_name = _clean_text(player_name, 120) or prev_sess.get("player_name", "")
        if eff_player_id and not _is_valid_player_id(eff_player_id):
            raise ValueError("Некорректный player_id")

        uri_c = _clean_text(uri, 512)
        name_c = _clean_text(name, 128)
        raw_pid = str(playlist_id).strip() if playlist_id is not None else ""
        if raw_pid.startswith("local:"):
            raw_pid = raw_pid.split(":", 1)[1]

        chosen_pl: Optional[dict[str, Any]] = None
        uris_to_play: list[str] = []
        first_artist = ""
        first_track = ""

        # 1) Explicit local playlist_id
        if raw_pid:
            if not raw_pid.isdigit():
                raise ValueError("Некорректный playlist_id")
            pl = self.get_playlist_items(int(raw_pid))
            if pl is None:
                raise LookupError("Плейлист не найден")
            allowed_pids = {prof["id"]}
            if allow_home_playlist and home_prof:
                allowed_pids.add(home_prof["id"])
            if pl["profile_id"] not in allowed_pids:
                raise PermissionError("permission_denied")
            chosen_pl = {"id": f"local:{pl['id']}", "origin": "local", "name": pl["name"], "uri": ""}
            items = pl.get("items") or []
            if not items:
                return {"ok": False, "profile": prof["name"], "status": "empty_playlist", "error": "Плейлист пуст"}
            for it in items[:20]:
                it_uri = _clean_text(it.get("uri") or "", 512)
                if it_uri and is_safe_ma_uri(it_uri):
                    uris_to_play.append(it_uri)
                elif use_http:
                    try:
                        found = self.ma.search_media(cfg["ma_url"], token, f"{it.get('artist', '')} {it.get('track', '')}", media_type="track", as_user=True)
                        if found and is_safe_ma_uri(found.get("uri", "")):
                            uris_to_play.append(found["uri"])
                    except MusicAssistantError:
                        pass
                elif hasattr(self.ma, "search_track"):
                    try:
                        found = self.ma.search_track(cfg["ma_url"], token, it.get("artist", ""), it.get("track", ""))
                        if found and is_safe_ma_uri(found.get("uri", "")):
                            uris_to_play.append(found["uri"])
                    except MusicAssistantError:
                        pass
            first_artist = _clean_text(items[0].get("artist") or "")
            first_track = _clean_text(items[0].get("track") or "")

        # 2) Explicit MA URI
        elif uri_c:
            if not is_safe_ma_uri(uri_c):
                raise ValueError("Недопустимый URI плейлиста")
            chosen_pl = {"id": "ma:", "origin": "ma", "name": name_c or "Плейлист", "uri": uri_c}
            uris_to_play = [uri_c]
            first_track = name_c or "Плейлист"

        # 3) Search by name: local profile -> local Дом -> MA search_playlist
        elif name_c:
            want = normalize_key(name_c)
            candidates = list(self.list_playlists(profile=prof["id"]))
            if allow_home_playlist and home_prof and home_prof["id"] != prof["id"]:
                candidates.extend(self.list_playlists(profile=home_prof["id"]))
            hit_local = next((c for c in candidates if normalize_key(c["name"]) == want), None)
            if hit_local is None:
                hit_local = next((c for c in candidates if want in normalize_key(c["name"])), None)
            if hit_local is not None:
                return self.play_playlist(
                    profile=prof["name"],
                    playlist_id=hit_local["id"],
                    player_id=eff_player_id,
                    player_name=eff_player_name,
                    request_id=request_id,
                    allow_home_playlist=allow_home_playlist,
                )
            if use_http:
                try:
                    found_pl = self.ma.search_media(cfg["ma_url"], token, name_c, media_type="playlist", as_user=True)
                except MusicAssistantError as exc:
                    return {"ok": False, "profile": prof["name"], "token_scope": token_scope, "status": exc.status, "error": exc.message}
                if found_pl and is_safe_ma_uri(found_pl.get("uri", "")):
                    chosen_pl = {"id": "ma:", "origin": "ma", "name": found_pl["name"], "uri": found_pl["uri"], "provider": found_pl.get("provider", "")}
                    uris_to_play = [found_pl["uri"]]
                    first_track = found_pl["name"]
            elif hasattr(self.ma, "search_playlist"):
                try:
                    found_pl = self.ma.search_playlist(cfg["ma_url"], token, name_c)
                except MusicAssistantError as exc:
                    return {"ok": False, "profile": prof["name"], "status": exc.status, "error": exc.message}
                if found_pl and is_safe_ma_uri(found_pl.get("uri", "")):
                    chosen_pl = found_pl
                    uris_to_play = [found_pl["uri"]]
                    first_track = found_pl["name"]
            if chosen_pl is None:
                return {"ok": False, "profile": prof["name"], "status": "playlist_not_found", "error": f"Плейлист «{name_c}» не найден"}
        else:
            raise ValueError("Укажите playlist_id, uri или name плейлиста")

        if not uris_to_play:
            return {"ok": False, "profile": prof["name"], "status": "not_found_in_ma", "error": "Треки плейлиста не найдены в Music Assistant"}

        player, p_err = self._resolve_ma_player(cfg["ma_url"], shared_token or token, eff_player_id, eff_player_name)
        if not player:
            return {"ok": False, "profile": prof["name"], "token_scope": token_scope, "playlist": chosen_pl, **p_err}

        eff_player_id = player["player_id"]
        eff_player_name = player["name"]
        try:
            if use_http:
                media_arg = uris_to_play[:100] if len(uris_to_play) > 1 else uris_to_play[0]
                self.ma.call_as_user(cfg["ma_url"], user_tok, "player_queues/play_media", {"queue_id": eff_player_id, "media": media_arg, "option": "play"})
            elif len(uris_to_play) > 1 and hasattr(self.ma, "play_media_items"):
                self.ma.play_media_items(cfg["ma_url"], token, eff_player_id, uris_to_play)
            else:
                self.ma.play_media(cfg["ma_url"], token, eff_player_id, uris_to_play[0])
        except MusicAssistantError as exc:
            return {"ok": False, "profile": prof["name"], "token_scope": token_scope, "playlist": chosen_pl, "status": exc.status, "error": exc.message}

        now = _utc_now()
        session_uri = uris_to_play[0]

        def _save_sess(c: sqlite3.Connection) -> None:
            c.execute(
                """
                INSERT INTO wave_sessions
                    (profile_id, player_id, player_name, seed, mood, current_artist, current_track, current_uri, source, updated_at)
                VALUES (?, ?, ?, '', '', ?, ?, ?, ?, ?)
                ON CONFLICT(profile_id) DO UPDATE SET
                    player_id=excluded.player_id,
                    player_name=excluded.player_name,
                    current_artist=excluded.current_artist,
                    current_track=excluded.current_track,
                    current_uri=excluded.current_uri,
                    source=excluded.source,
                    updated_at=excluded.updated_at
                """,
                (
                    prof["id"],
                    eff_player_id,
                    eff_player_name,
                    first_artist,
                    first_track,
                    session_uri,
                    f"playlist_{chosen_pl['origin']}",
                    now,
                ),
            )

        self._run_write(_save_sess)
        result = {
            "ok": True,
            "profile": prof["name"],
            "token_scope": token_scope,
            "playlist": chosen_pl,
            "tracks_queued": len(uris_to_play),
            "playback": {
                "ok": True,
                "status": "playing",
                "player_id": eff_player_id,
                "player_name": eff_player_name,
                "uri": session_uri,
            },
        }
        self._dedup_set("play_playlist", request_id, result, profile=str(profile or ""))
        return result

    def play_media_for_profile(
        self,
        profile: Any,
        query: str = "",
        media_type: str = "auto",
        uri: str = "",
        radio_mode: bool = False,
        player_id: str = "",
        player_name: str = "",
        request_id: str = "",
    ) -> dict[str, Any]:
        """Play ANY media (track, artist, album, playlist, radio) attributed to profile.

        Uses the speaking user's MA token when configured (so MA 2.11+ tracks play history
        under that user) and never silently falls back to the shared token on user-token errors.
        Always logs local play history / artist_weights strictly under prof['id'] (or Дом).
        """
        cached = self._dedup_get("play_media", request_id, profile=str(profile or ""))
        if cached is not None:
            cached["deduplicated"] = True
            return cached

        mt = (media_type or "auto").strip().lower()
        if mt not in ALLOWED_MEDIA_TYPES:
            raise ValueError("Недопустимый media_type")
        q = _clean_text(query, 160)
        uri_c = _clean_text(uri, 512)
        if not q and not uri_c:
            raise ValueError("Укажите query или uri для воспроизведения")
        if uri_c and not is_safe_ma_uri(uri_c):
            raise ValueError("Недопустимый URI медиа")

        def _get_ctx(c: sqlite3.Connection) -> tuple[dict[str, Any], dict[str, Any]]:
            prof_row = dict(self._resolve_profile(c, profile))
            sess_row = c.execute(
                "SELECT player_id, player_name FROM wave_sessions WHERE profile_id = ?",
                (prof_row["id"],),
            ).fetchone()
            return prof_row, (dict(sess_row) if sess_row else {})

        prof, prev_sess = self._run_read(_get_ctx)
        cfg = self._get_raw_settings()
        shared_token = self._effective_ma_token(cfg)
        user_tok, token_scope = self._resolve_user_ma_token(cfg, prof["name"])
        if token_scope in ("origin_mismatch", "config_error"):
            return {
                "ok": False,
                "profile": prof["name"],
                "token_scope": token_scope,
                "status": token_scope,
                "error": "Токены пользователей MA не совпадают с адресом или файл повреждён",
            }
        use_http = token_scope in ("user", "home_token") and user_tok is not None and hasattr(self.ma, "call_as_user")
        eff_token = user_tok.reveal() if user_tok is not None else shared_token

        eff_player_id = _clean_text(player_id, 120) or prev_sess.get("player_id", "")
        eff_player_name = _clean_text(player_name, 120) or prev_sess.get("player_name", "")
        if eff_player_id and not _is_valid_player_id(eff_player_id):
            raise ValueError("Некорректный player_id")

        item: dict[str, Any]
        if uri_c:
            item = {"media_type": mt if mt != "auto" else "track", "uri": uri_c, "name": q or uri_c, "artist": "", "track": q if mt in ("auto", "track") else ""}
        else:
            try:
                found = self.ma.search_media(cfg["ma_url"], eff_token, q, media_type=mt, as_user=use_http)
            except MusicAssistantError as exc:
                return {"ok": False, "profile": prof["name"], "token_scope": token_scope, "status": exc.status, "error": exc.message}
            if not found or not is_safe_ma_uri(found.get("uri") or ""):
                return {"ok": False, "profile": prof["name"], "token_scope": token_scope, "status": "not_found_in_ma", "error": "Медиа не найдено в Music Assistant"}
            item = found

        player, p_err = self._resolve_ma_player(cfg["ma_url"], shared_token or eff_token, eff_player_id, eff_player_name)
        if not player:
            return {"ok": False, "profile": prof["name"], "token_scope": token_scope, "item": item, **p_err}

        eff_player_id = player["player_id"]
        eff_player_name = player["name"]
        try:
            if use_http:
                args_pm: dict[str, Any] = {"queue_id": eff_player_id, "media": [item["uri"]], "option": "play"}
                if radio_mode:
                    args_pm["radio_mode"] = True
                self.ma.call_as_user(cfg["ma_url"], user_tok, "player_queues/play_media", args_pm)
            else:
                self.ma.play_media(cfg["ma_url"], eff_token, eff_player_id, item["uri"])
        except MusicAssistantError as exc:
            return {"ok": False, "profile": prof["name"], "token_scope": token_scope, "item": item, "status": exc.status, "error": exc.message}

        now = _utc_now()
        artist_save = _clean_text(item.get("artist") or "")
        track_save = _clean_text(item.get("track") or item.get("name") or "")

        def _record_play(c: sqlite3.Connection) -> None:
            c.execute(
                """
                INSERT INTO wave_sessions
                    (profile_id, player_id, player_name, seed, mood, current_artist, current_track, current_uri, source, updated_at)
                VALUES (?, ?, ?, '', '', ?, ?, ?, ?, ?)
                ON CONFLICT(profile_id) DO UPDATE SET
                    player_id=excluded.player_id,
                    player_name=excluded.player_name,
                    current_artist=excluded.current_artist,
                    current_track=excluded.current_track,
                    current_uri=excluded.current_uri,
                    source=excluded.source,
                    updated_at=excluded.updated_at
                """,
                (
                    prof["id"],
                    eff_player_id,
                    eff_player_name,
                    artist_save,
                    track_save,
                    item["uri"],
                    f"ma_play_{item['media_type']}",
                    now,
                ),
            )
            if artist_save or track_save:
                fb_artist = artist_save or track_save
                t_key = make_track_key(fb_artist, track_save or fb_artist)
                c.execute(
                    "INSERT INTO feedback (profile_id, artist, track, track_key, action, mood, created_at) "
                    "VALUES (?, ?, ?, ?, 'play', '', ?)",
                    (prof["id"], fb_artist, track_save or fb_artist, t_key, now),
                )
                if artist_save:
                    a_key = normalize_key(artist_save)
                    existing = c.execute(
                        "SELECT weight FROM artist_weights WHERE profile_id = ? AND artist_key = ?",
                        (prof["id"], a_key),
                    ).fetchone()
                    cur_w = float(existing["weight"]) if existing else 0.0
                    new_w = max(WEIGHT_MIN, min(WEIGHT_MAX, cur_w + WEIGHT_DELTAS["play"]))
                    c.execute(
                        "INSERT INTO artist_weights (profile_id, artist_key, artist_name, weight, updated_at) "
                        "VALUES (?, ?, ?, ?, ?) "
                        "ON CONFLICT(profile_id, artist_key) DO UPDATE SET "
                        "artist_name=excluded.artist_name, weight=excluded.weight, updated_at=excluded.updated_at",
                        (prof["id"], a_key, artist_save, new_w, now),
                    )

        self._run_write(_record_play)
        result = {
            "ok": True,
            "profile": prof["name"],
            "token_scope": token_scope,
            "media_type": item["media_type"],
            "item": item,
            "playback": {
                "ok": True,
                "status": "playing",
                "player_id": eff_player_id,
                "player_name": eff_player_name,
                "uri": item["uri"],
            },
        }
        self._dedup_set("play_media", request_id, result, profile=str(profile or ""))
        return result

    @staticmethod
    def _clean_playlist_name(name: Any) -> str:
        s = _clean_text(name, 120)
        if not s or "/" in s or "\\" in s or ".." in s:
            raise ValueError("Некорректное название плейлиста")
        return s

    def _resolve_active_queue_id(self, ma_url: str, token: str, player_id: str, player: Optional[dict[str, Any]] = None) -> str:
        """Resolve the active MA queue_id (follows synced_to group leader when present)."""
        if isinstance(player, dict):
            synced = _clean_text(player.get("synced_to") or "", 120)
            if synced and _is_valid_player_id(synced):
                return synced
        if hasattr(self.ma, "get_active_queue"):
            try:
                aq = self.ma.get_active_queue(ma_url, token, player_id)
                if isinstance(aq, dict):
                    qid = _clean_text(aq.get("queue_id") or "", 120)
                    if qid and _is_valid_player_id(qid):
                        return qid
            except Exception:
                pass
        return player_id

    @staticmethod
    def _normalize_zone_label(name: str) -> str:
        s = _clean_text(name, 120).lower().replace("ё", "е")
        s = re.sub(r"[_\-./]+", " ", s)
        return " ".join(s.split())

    def _match_zone_in_players(
        self,
        players: list[dict[str, Any]],
        zone: str,
        local_player_id: str = "",
        local_player_name: str = "",
    ) -> Optional[dict[str, Any]]:
        if zone == "local":
            if local_player_id:
                for p in players:
                    if p.get("player_id") == local_player_id:
                        return p
            if local_player_name:
                want = self._normalize_zone_label(local_player_name)
                for p in players:
                    if self._normalize_zone_label(p.get("name") or "") == want:
                        return p
            return None

        exact_names = _ZONE_EXACT_NAMES.get(zone, ())
        substr_names = _ZONE_SUBSTR_NAMES.get(zone, ())

        def _is_group(p: dict[str, Any]) -> bool:
            return p.get("type") in ("group", "sync_group") or bool(p.get("group_members"))

        def _rank(p: dict[str, Any]) -> tuple[int, int, int]:
            norm = self._normalize_zone_label(p.get("name") or "")
            if norm in exact_names:
                tier = 0
            elif any(re.search(rf"(?:^|\s){re.escape(tok)}(?:\s|$)", norm) for tok in substr_names):
                tier = 1
            else:
                return (99, 99, 99)
            return (tier, 0 if _is_group(p) else 1, 0 if p.get("available", True) else 1)

        candidates = [(r, p) for p in players if (r := _rank(p))[0] < 99]
        if not candidates:
            return None
        candidates.sort(key=lambda item: item[0])
        return candidates[0][1]

    def resolve_zone_target(
        self,
        zone: str,
        local_player_id: str = "",
        local_player_name: str = "",
    ) -> dict[str, Any]:
        z = _clean_text(zone, 20).lower()
        if z not in ALLOWED_ZONES:
            raise ValueError("Недопустимая зона воспроизведения")
        cfg = self._get_raw_settings()
        shared_token = self._effective_ma_token(cfg)
        if cfg["ma_token"] and not shared_token:
            return {"ok": False, "zone": z, "status": "token_origin_mismatch", "error": "Токен MA привязан к другому адресу"}
        try:
            players = self.ma.get_players(cfg["ma_url"], shared_token)
        except MusicAssistantError as exc:
            return {"ok": False, "zone": z, "status": exc.status, "error": exc.message}
        target = self._match_zone_in_players(players, z, local_player_id=local_player_id, local_player_name=local_player_name)
        if not target:
            return {"ok": False, "zone": z, "status": "zone_not_found", "error": f"Зона «{z}» не найдена в Music Assistant"}
        return {
            "ok": True,
            "zone": z,
            "player_id": target["player_id"],
            "player_name": target["name"],
        }

    def switch_zone(
        self,
        profile: Any,
        zone: str,
        local_player_id: str = "",
        local_player_name: str = "",
        request_id: str = "",
    ) -> dict[str, Any]:
        """Transfer active MA playback queue to a zone (all/floor1/floor2/local), or start My Wave if idle."""
        z = _clean_text(zone, 20).lower()
        if z not in ALLOWED_ZONES:
            raise ValueError("Недопустимая зона воспроизведения")
        cached = self._dedup_get("zone", request_id, profile=f"{profile or ''}:{z}")
        if cached is not None:
            cached["deduplicated"] = True
            return cached

        def _get_prof(c: sqlite3.Connection) -> dict[str, Any]:
            return dict(self._resolve_profile(c, profile))

        prof = self._run_read(_get_prof)
        cfg = self._get_raw_settings()
        shared_token = self._effective_ma_token(cfg)
        if cfg["ma_token"] and not shared_token:
            return {"ok": False, "profile": prof["name"], "zone": z, "status": "token_origin_mismatch", "error": "Токен MA привязан к другому адресу"}

        loc_pid = _clean_text(local_player_id, 120)
        if loc_pid and not _is_valid_player_id(loc_pid):
            raise ValueError("Некорректный player_id")
        loc_pname = _clean_text(local_player_name, 120)

        try:
            players = self.ma.get_players(cfg["ma_url"], shared_token)
        except MusicAssistantError as exc:
            return {"ok": False, "profile": prof["name"], "zone": z, "status": exc.status, "error": exc.message}

        target = self._match_zone_in_players(players, z, local_player_id=loc_pid, local_player_name=loc_pname)
        if not target:
            return {
                "ok": False,
                "profile": prof["name"],
                "zone": z,
                "status": "zone_not_found",
                "error": f"Зона «{z}» не найдена в Music Assistant",
            }
        target_qid = target["player_id"]
        target_name = target["name"]

        # Discover active source queue across local speaker, synced group, known zones, or any active player.
        players_by_id = {p["player_id"]: p for p in players if p.get("player_id")}
        candidate_qids: list[str] = []
        if loc_pid:
            lp = players_by_id.get(loc_pid)
            if lp:
                l_active = _clean_text(lp.get("active_source") or "", 120)
                if l_active and l_active != loc_pid and _is_valid_player_id(l_active):
                    candidate_qids.append(l_active)
                l_sync = _clean_text(lp.get("synced_to") or "", 120)
                if l_sync and l_sync != loc_pid and _is_valid_player_id(l_sync) and l_sync not in candidate_qids:
                    candidate_qids.append(l_sync)
            if loc_pid not in candidate_qids:
                candidate_qids.append(loc_pid)
        if target_qid not in candidate_qids:
            candidate_qids.append(target_qid)
        for zn in ("all", "floor1", "floor2"):
            zp = self._match_zone_in_players(players, zn)
            if zp and zp["player_id"] not in candidate_qids:
                candidate_qids.append(zp["player_id"])

        queues_by_id: dict[str, dict[str, Any]] = {}
        if hasattr(self.ma, "get_player_queues"):
            try:
                for q in self.ma.get_player_queues(cfg["ma_url"], shared_token):
                    if isinstance(q, dict) and q.get("queue_id"):
                        queues_by_id[q["queue_id"]] = q
            except Exception:
                pass
        if not queues_by_id and hasattr(self.ma, "get_active_queue"):
            for cid in candidate_qids:
                try:
                    aq = self.ma.get_active_queue(cfg["ma_url"], shared_token, cid)
                    if isinstance(aq, dict) and aq.get("queue_id"):
                        queues_by_id[aq["queue_id"]] = aq
                except Exception:
                    pass

        def _active_state(pid: str) -> str:
            p = players_by_id.get(pid)
            # If this player is currently driven by a sync group / different active_source,
            # it does not own the playing queue itself.
            if p:
                p_active = _clean_text(p.get("active_source") or "", 120)
                if p_active and p_active != pid and _is_valid_player_id(p_active):
                    return ""
            q = queues_by_id.get(pid)
            st = _normalize_playback_state((q or {}).get("state") or "")
            if st in ("playing", "paused"):
                return st
            pst = _normalize_playback_state((p or {}).get("playback_state") or (p or {}).get("state") or "")
            return pst if pst in ("playing", "paused") else ""

        src_qid = ""
        src_state = ""
        # Check playing first (priority order), then paused.
        ordered_pids = list(candidate_qids) + [pid for pid in players_by_id if pid not in candidate_qids]
        for want_state in ("playing", "paused"):
            for cid in ordered_pids:
                st = _active_state(cid)
                if st == want_state:
                    src_qid = cid
                    src_state = st
                    break
            if src_qid:
                break

        def _persist_zone(c: sqlite3.Connection) -> None:
            now = _utc_now()
            c.execute(
                "INSERT INTO wave_sessions (profile_id, player_id, player_name, seed, mood, current_artist, current_track, current_uri, source, updated_at) "
                "VALUES (?, ?, ?, '', '', '', '', '', '', ?) "
                "ON CONFLICT(profile_id) DO UPDATE SET player_id=excluded.player_id, player_name=excluded.player_name, updated_at=excluded.updated_at",
                (prof["id"], target_qid, target_name, now),
            )

        if src_qid and src_qid == target_qid:
            self._run_write(_persist_zone)
            res = {
                "ok": True,
                "profile": prof["name"],
                "zone": z,
                "status": "already_on_zone",
                "player_id": target_qid,
                "player_name": target_name,
                "playback_state": src_state,
            }
            self._dedup_set("zone", request_id, res, profile=f"{profile or ''}:{z}")
            return res

        if src_qid:
            auto_play = src_state == "playing"
            try:
                self.ma.transfer_queue(cfg["ma_url"], shared_token, src_qid, target_qid, auto_play=auto_play)
            except MusicAssistantError as exc:
                return {
                    "ok": False,
                    "profile": prof["name"],
                    "zone": z,
                    "status": exc.status,
                    "error": exc.message,
                }
            self._run_write(_persist_zone)
            res = {
                "ok": True,
                "profile": prof["name"],
                "zone": z,
                "status": "transferred",
                "source_queue_id": src_qid,
                "player_id": target_qid,
                "player_name": target_name,
                "auto_play": auto_play,
                "playback_state": src_state,
            }
            self._dedup_set("zone", request_id, res, profile=f"{profile or ''}:{z}")
            return res

        # Nothing playing anywhere in MA -> start My Wave on the target zone!
        wave_res = self.start_or_next(prof["name"], player_id=target_qid, player_name=target_name)
        pb = wave_res.get("playback") or {}
        res = {
            "ok": bool(wave_res.get("ok") and pb.get("ok")),
            "profile": prof["name"],
            "zone": z,
            "status": "wave_started" if (wave_res.get("ok") and pb.get("ok")) else (pb.get("status") or "wave_failed"),
            "player_id": target_qid,
            "player_name": target_name,
            "track": wave_res.get("track"),
            "playback": pb,
            "playback_state": "playing" if pb.get("ok") else "idle",
        }
        self._dedup_set("zone", request_id, res, profile=f"{profile or ''}:{z}")
        return res

    def control_playback(
        self,
        profile: Any,
        action: str,
        value: Any = None,
        player_id: str = "",
        player_name: str = "",
        request_id: str = "",
        zone: str = "",
    ) -> dict[str, Any]:
        """Execute direct MA playback/volume/zone control without any LLM involvement.

        Transport commands (pause/resume/stop/next/prev/seek/zone) use the shared device-scoped
        token. Volume commands prefer the speaking user's token when configured and never
        silently fall back to the shared token on user-token 401/403 errors.
        """
        act = normalize_key(action)
        if act == "zone":
            return self.switch_zone(
                profile=profile,
                zone=zone or (value if isinstance(value, str) else ""),
                local_player_id=player_id,
                local_player_name=player_name,
                request_id=request_id,
            )
        cached = self._dedup_get("control", request_id, profile=str(profile or ""))
        if cached is not None:
            cached["deduplicated"] = True
            return cached

        if act not in ALLOWED_PLAYBACK_CONTROL_ACTIONS:
            raise ValueError("Недопустимое действие управления")

        num_val: Optional[int] = None
        if act == "volume_set":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError("Для volume_set требуется числовое значение 0..100")
            if not math.isfinite(value) or float(value) != int(value):
                raise ValueError("Для volume_set требуется целое конечное значение 0..100")
            num_val = int(value)
            if num_val < 0 or num_val > 100:
                raise ValueError("Громкость должна быть в диапазоне 0..100")
        elif act == "seek":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError("Для seek требуется позиция в секундах")
            if not math.isfinite(value) or float(value) != int(value):
                raise ValueError("Для seek требуется целое конечное значение в секундах")
            num_val = int(value)
            if num_val < 0 or num_val > MAX_SEEK_SECONDS:
                raise ValueError("Недопустимая позиция перемотки")

        def _get_ctx(c: sqlite3.Connection) -> tuple[dict[str, Any], dict[str, Any]]:
            prof_row = dict(self._resolve_profile(c, profile))
            sess_row = c.execute(
                "SELECT player_id, player_name FROM wave_sessions WHERE profile_id = ?",
                (prof_row["id"],),
            ).fetchone()
            return prof_row, (dict(sess_row) if sess_row else {})

        prof, prev_sess = self._run_read(_get_ctx)
        cfg = self._get_raw_settings()
        shared_token = self._effective_ma_token(cfg)
        is_volume = act in ("volume_up", "volume_down", "volume_set")

        use_http = False
        token_scope = "shared_device"
        eff_token = shared_token
        if is_volume:
            user_tok, token_scope = self._resolve_user_ma_token(cfg, prof["name"])
            if token_scope in ("origin_mismatch", "config_error"):
                return {
                    "ok": False,
                    "profile": prof["name"],
                    "token_scope": token_scope,
                    "status": token_scope,
                    "error": "Токены пользователей MA не совпадают с адресом или файл повреждён",
                }
            use_http = token_scope in ("user", "home_token") and user_tok is not None and hasattr(self.ma, "call_as_user")
            eff_token = user_tok.reveal() if user_tok is not None else shared_token
        elif cfg["ma_token"] and not shared_token:
            return {
                "ok": False,
                "profile": prof["name"],
                "token_scope": "origin_mismatch",
                "status": "token_origin_mismatch",
                "error": "Токен MA привязан к другому адресу",
            }

        eff_player_id = _clean_text(player_id, 120) or prev_sess.get("player_id", "")
        eff_player_name = _clean_text(player_name, 120) or prev_sess.get("player_name", "")
        if eff_player_id and not _is_valid_player_id(eff_player_id):
            raise ValueError("Некорректный player_id")

        player, p_err = self._resolve_ma_player(cfg["ma_url"], shared_token or eff_token, eff_player_id, eff_player_name)
        if not player:
            return {"ok": False, "profile": prof["name"], "token_scope": token_scope, **p_err}

        pid = player["player_id"]
        pname = player["name"]
        pstate = _normalize_playback_state(player.get("playback_state") or player.get("state"))

        try:
            if act == "pause":
                self.ma.pause_playback(cfg["ma_url"], shared_token, pid)
                new_state = "paused"
            elif act == "resume":
                self.ma.resume_playback(cfg["ma_url"], shared_token, pid)
                new_state = "playing"
            elif act == "stop":
                self.ma.stop_playback(cfg["ma_url"], shared_token, pid)
                new_state = "idle"
            elif act == "next":
                target_qid = self._resolve_active_queue_id(cfg["ma_url"], shared_token, pid, player)
                try:
                    self.ma.next_track(cfg["ma_url"], shared_token, target_qid)
                    new_state = "playing"
                except MusicAssistantError as next_exc:
                    if next_exc.status != "ma_error":
                        raise
                    print(f"[wave control info] next on queue failed ({_sanitize_error(next_exc, (shared_token,))}); falling back to start_or_next", flush=True)
                    wave_res = self.start_or_next(prof["name"], player_id=pid, player_name=pname)
                    if not (wave_res.get("ok") and (wave_res.get("playback") or {}).get("ok")):
                        raise
                    with self._live_lock:
                        if pid in self._live_players:
                            self._live_players[pid]["state"] = "playing"
                            self._live_players[pid]["playback_state"] = "playing"
                    fb_res = {
                        "ok": True,
                        "profile": prof["name"],
                        "action": act,
                        "token_scope": wave_res.get("token_scope") or token_scope,
                        "status": "wave_next_fallback",
                        "player_id": pid,
                        "player_name": pname,
                        "track": wave_res.get("track"),
                        "playback": wave_res.get("playback"),
                        "playback_state": "playing",
                    }
                    self._dedup_set("control", request_id, fb_res, profile=str(profile or ""))
                    return fb_res
            elif act == "prev":
                target_qid = self._resolve_active_queue_id(cfg["ma_url"], shared_token, pid, player)
                self.ma.prev_track(cfg["ma_url"], shared_token, target_qid)
                new_state = "playing"
            elif act == "seek":
                assert num_val is not None
                target_qid = self._resolve_active_queue_id(cfg["ma_url"], shared_token, pid, player)
                self.ma.seek_queue(cfg["ma_url"], shared_token, target_qid, num_val)
                new_state = pstate or "playing"
            elif act == "volume_up":
                self.ma.volume_up(cfg["ma_url"], eff_token, pid, as_user=use_http)
                new_state = pstate
            elif act == "volume_down":
                self.ma.volume_down(cfg["ma_url"], eff_token, pid, as_user=use_http)
                new_state = pstate
            else:  # volume_set
                assert num_val is not None
                self.ma.volume_set(cfg["ma_url"], eff_token, pid, num_val, as_user=use_http)
                new_state = pstate
        except MusicAssistantError as exc:
            return {
                "ok": False,
                "profile": prof["name"],
                "action": act,
                "token_scope": token_scope,
                "status": exc.status,
                "error": exc.message,
                "fallback_yandex": is_volume and exc.status in ("ma_error", "http_error"),
            }

        with self._live_lock:
            if pid in self._live_players and new_state:
                self._live_players[pid]["state"] = new_state
                self._live_players[pid]["playback_state"] = new_state
            if pid in self._live_players and act == "volume_set" and num_val is not None:
                self._live_players[pid]["volume_level"] = num_val

        res: dict[str, Any] = {
            "ok": True,
            "profile": prof["name"],
            "action": act,
            "token_scope": token_scope,
            "player_id": pid,
            "player_name": pname,
            "playback_state": new_state,
        }
        if num_val is not None:
            res["value"] = num_val
        self._dedup_set("control", request_id, res, profile=str(profile or ""))
        return res

    def _resolve_track_for_playlist(
        self,
        prof_id: int,
        artist: str,
        track: str,
        uri: str,
        player_id: str,
        player_name: str,
    ) -> tuple[str, str, str, str]:
        artist_c = _clean_text(artist)
        track_c = _clean_text(track)
        uri_c = _clean_text(uri, 512)
        if uri_c and not is_safe_ma_uri(uri_c):
            raise ValueError("Недопустимый URI трека")
        if artist_c and track_c:
            return artist_c, track_c, uri_c, "explicit"

        def _get_sess_pid(c: sqlite3.Connection) -> str:
            row = c.execute("SELECT player_id FROM wave_sessions WHERE profile_id = ?", (prof_id,)).fetchone()
            return row["player_id"] if row else ""

        sess_pid = self._run_read(_get_sess_pid)
        live_track, live_src, _ = self._resolve_live_track_for_feedback(
            prof_id,
            sess_pid,
            player_id=_clean_text(player_id, 120),
            player_name=_clean_text(player_name, 120),
        )
        if live_track is not None:
            if live_track.get("track_kind") == "radio":
                raise ValueError("Радиопоток нельзя добавить или удалить из плейлиста")
            la = _clean_text(live_track.get("artist") or "")
            lt = _clean_text(live_track.get("track") or "")
            lu = _clean_text(live_track.get("uri") or "", 512)
            if lu and not is_safe_ma_uri(lu):
                lu = ""
            if la and lt:
                return la, lt, lu, live_src if live_src in ("live", "cache") else "live"
            raise TrackConflictError(
                "live_track_incomplete",
                "Не удалось определить исполнителя текущего трека",
                current_track=live_track,
            )
        raise TrackConflictError(
            "live_track_unavailable",
            "Сейчас ничего не играет в Music Assistant",
            current_track=None,
        )

    def _find_local_profile_playlist(self, prof_id: int, playlist_name: str) -> Optional[dict[str, Any]]:
        want = normalize_key(playlist_name)
        pls = self.list_playlists(profile=prof_id)
        exact = next((p for p in pls if normalize_key(p["name"]) == want), None)
        if exact is not None:
            return exact
        subs = [p for p in pls if want in normalize_key(p["name"])]
        if len(subs) == 1:
            return subs[0]
        return None

    def _find_ma_playlist_by_name(
        self,
        cfg: dict[str, str],
        token: str,
        use_http: bool,
        playlist_name: str,
    ) -> tuple[Optional[dict[str, Any]], str]:
        if not hasattr(self.ma, "get_playlists"):
            return None, "skipped"
        try:
            pls = self.ma.get_playlists(cfg["ma_url"], token, limit=100, as_user=use_http)
        except MusicAssistantError as exc:
            return None, exc.status
        want = normalize_key(playlist_name)
        exact = next((p for p in pls if normalize_key(p["name"]) == want), None)
        if exact is not None:
            return exact, "ok"
        subs = [p for p in pls if want in normalize_key(p["name"])]
        if len(subs) == 1:
            return subs[0], "ok"
        return None, "not_found"

    def add_track_to_playlist(
        self,
        profile: Any,
        playlist_name: str,
        artist: str = "",
        track: str = "",
        uri: str = "",
        player_id: str = "",
        player_name: str = "",
        request_id: str = "",
        create_if_missing: bool = False,
    ) -> dict[str, Any]:
        """Add current live (or explicit) track to caller's local playlist and best-effort to MA playlist.

        Never silently creates a missing playlist unless create_if_missing=True.
        Never falls back from a per-user MA token to the shared token on 401/403.
        """
        cached = self._dedup_get("playlist_add", request_id, profile=str(profile or ""))
        if cached is not None:
            cached["deduplicated"] = True
            return cached

        name_c = self._clean_playlist_name(playlist_name)
        prof = self._run_read(lambda c: dict(self._resolve_profile(c, profile)))
        pid_c = _clean_text(player_id, 120)
        if pid_c and not _is_valid_player_id(pid_c):
            raise ValueError("Некорректный player_id")

        artist_c, track_c, uri_c, track_src = self._resolve_track_for_playlist(
            prof["id"], artist, track, uri, pid_c, player_name
        )
        cfg = self._get_raw_settings()
        shared_token = self._effective_ma_token(cfg)
        user_tok, token_scope = self._resolve_user_ma_token(cfg, prof["name"])
        use_http = token_scope in ("user", "home_token") and user_tok is not None and hasattr(self.ma, "call_as_user")
        eff_token = user_tok.reveal() if user_tok is not None else shared_token
        # Only mutate MA library playlists with the user's own LLAT token (so MA enforces
        # ownership), or on the explicit shared "Дом" profile when using shared token.
        can_sync_ma = (
            token_scope not in ("origin_mismatch", "config_error")
            and bool(eff_token)
            and (use_http or prof["name"] == "Дом")
            and not (cfg["ma_token"] and not shared_token and not use_http)
        )

        local_pl = self._find_local_profile_playlist(prof["id"], name_c)
        ma_pl: Optional[dict[str, Any]] = None
        ma_sync_status = "skipped_no_user_token" if (not use_http and prof["name"] != "Дом") else "skipped"

        if can_sync_ma and hasattr(self.ma, "add_playlist_tracks"):
            ma_pl, ma_find_st = self._find_ma_playlist_by_name(cfg, eff_token, use_http, name_c)
            if ma_find_st == "user_not_permitted":
                ma_sync_status = "user_not_permitted"
                if local_pl is None and not create_if_missing:
                    return {
                        "ok": False,
                        "profile": prof["name"],
                        "token_scope": token_scope,
                        "status": "user_not_permitted",
                        "playlist_name": name_c,
                        "error": "Токен пользователя MA отклонён",
                    }

        if local_pl is None and ma_pl is None:
            if not create_if_missing:
                return {
                    "ok": False,
                    "profile": prof["name"],
                    "token_scope": token_scope,
                    "status": "playlist_not_found",
                    "playlist_name": name_c,
                    "artist": artist_c,
                    "track": track_c,
                    "error": f"Плейлист «{name_c}» не найден",
                }
            local_pl = self.create_playlist(prof["name"], name_c)

        already_present = False
        local_added = False
        resolved_uri = uri_c
        if not resolved_uri:
            resolved_uri = self._lookup_local_safe_uri(artist_c, track_c)

        if local_pl is not None:
            pl_data = self.get_playlist_items(int(local_pl["id"]))
            items = (pl_data or {}).get("items") or []
            want_tkey = make_track_key(artist_c, track_c)
            want_uri_norm = _normalize_ma_uri(resolved_uri) if resolved_uri else ""
            for it in items:
                it_uri_norm = _normalize_ma_uri(it.get("uri") or "") if it.get("uri") else ""
                if (want_uri_norm and it_uri_norm == want_uri_norm) or make_track_key(it.get("artist", ""), it.get("track", "")) == want_tkey:
                    already_present = True
                    break
            if not already_present:
                self.add_playlist_item(
                    playlist_id=int(local_pl["id"]),
                    artist=artist_c,
                    track=track_c,
                    uri=resolved_uri,
                    source="voice",
                )
                local_added = True

        partial = False
        if ma_pl is not None and hasattr(self.ma, "add_playlist_tracks") and ma_sync_status != "user_not_permitted":
            if not resolved_uri:
                ma_sync_status = "no_uri"
                partial = local_added
                if local_pl is None:
                    return {
                        "ok": False,
                        "profile": prof["name"],
                        "token_scope": token_scope,
                        "status": "uri_required",
                        "playlist_name": ma_pl["name"],
                        "artist": artist_c,
                        "track": track_c,
                        "ma_sync": ma_sync_status,
                        "error": "Не удалось получить URI трека для плейлиста Music Assistant",
                    }
            else:
                ma_db_id = str(ma_pl.get("id") or "").removeprefix("ma:")
                if not ma_db_id:
                    ma_sync_status = "no_playlist_id"
                    partial = local_added
                else:
                    try:
                        self.ma.add_playlist_tracks(cfg["ma_url"], eff_token, ma_db_id, [resolved_uri], as_user=use_http)
                        ma_sync_status = "synced"
                    except MusicAssistantError as exc:
                        ma_sync_status = exc.status
                        partial = local_added
                        if local_pl is None:
                            return {
                                "ok": False,
                                "profile": prof["name"],
                                "token_scope": token_scope,
                                "status": exc.status,
                                "playlist_name": ma_pl["name"],
                                "artist": artist_c,
                                "track": track_c,
                                "error": exc.message,
                            }

        res = {
            "ok": True,
            "profile": prof["name"],
            "token_scope": token_scope,
            "playlist_name": (local_pl or ma_pl)["name"],
            "origin": "both" if (local_pl is not None and ma_pl is not None) else ("local" if local_pl is not None else "ma"),
            "artist": artist_c,
            "track": track_c,
            "resolved_track_source": track_src,
            "already_present": already_present and ma_sync_status != "synced",
            "local_added": local_added,
            "ma_sync": ma_sync_status,
            "partial": partial,
        }
        self._dedup_set("playlist_add", request_id, res, profile=str(profile or ""))
        return res

    def remove_track_from_playlist(
        self,
        profile: Any,
        playlist_name: str,
        artist: str = "",
        track: str = "",
        uri: str = "",
        player_id: str = "",
        player_name: str = "",
        request_id: str = "",
    ) -> dict[str, Any]:
        """Remove current live (or explicit) track strictly from caller's own playlist."""
        cached = self._dedup_get("playlist_remove", request_id, profile=str(profile or ""))
        if cached is not None:
            cached["deduplicated"] = True
            return cached

        name_c = self._clean_playlist_name(playlist_name)
        prof = self._run_read(lambda c: dict(self._resolve_profile(c, profile)))
        pid_c = _clean_text(player_id, 120)
        if pid_c and not _is_valid_player_id(pid_c):
            raise ValueError("Некорректный player_id")

        artist_c, track_c, uri_c, track_src = self._resolve_track_for_playlist(
            prof["id"], artist, track, uri, pid_c, player_name
        )
        want_tkey = make_track_key(artist_c, track_c)
        want_uri_norm = _normalize_ma_uri(uri_c) if uri_c else ""

        local_pl = self._find_local_profile_playlist(prof["id"], name_c)
        removed_local = 0
        if local_pl is not None:
            pl_data = self.get_playlist_items(int(local_pl["id"]))
            for it in (pl_data or {}).get("items") or []:
                it_uri_norm = _normalize_ma_uri(it.get("uri") or "") if it.get("uri") else ""
                if (want_uri_norm and it_uri_norm == want_uri_norm) or make_track_key(it.get("artist", ""), it.get("track", "")) == want_tkey:
                    if self.delete_playlist_item(int(local_pl["id"]), int(it["id"])):
                        removed_local += 1

        cfg = self._get_raw_settings()
        shared_token = self._effective_ma_token(cfg)
        user_tok, token_scope = self._resolve_user_ma_token(cfg, prof["name"])
        use_http = token_scope in ("user", "home_token") and user_tok is not None and hasattr(self.ma, "call_as_user")
        eff_token = user_tok.reveal() if user_tok is not None else shared_token
        # Never mutate MA playlists with the shared admin token on behalf of a personal
        # profile lacking its own LLAT (prevents cross-profile deletion in MA library).
        can_sync_ma = (
            token_scope not in ("origin_mismatch", "config_error")
            and bool(eff_token)
            and (use_http or prof["name"] == "Дом")
            and not (cfg["ma_token"] and not shared_token and not use_http)
        )

        ma_pl: Optional[dict[str, Any]] = None
        ma_sync_status = "skipped_no_user_token" if (not use_http and prof["name"] != "Дом") else "skipped"
        removed_ma = 0
        if can_sync_ma and hasattr(self.ma, "get_playlist_tracks") and hasattr(self.ma, "remove_playlist_tracks"):
            ma_pl, ma_find_st = self._find_ma_playlist_by_name(cfg, eff_token, use_http, name_c)
            if ma_find_st == "user_not_permitted":
                ma_sync_status = "user_not_permitted"
            elif ma_pl is not None:
                ma_db_id = str(ma_pl.get("id") or "").removeprefix("ma:")
                if ma_db_id:
                    try:
                        ma_tracks = self.ma.get_playlist_tracks(cfg["ma_url"], eff_token, ma_db_id, as_user=use_http)
                        positions: list[int] = []
                        for idx, mt in enumerate(ma_tracks):
                            mt_uri = _normalize_ma_uri(_clean_text(mt.get("uri") or "", 512))
                            mt_name = _clean_text(mt.get("name") or "")
                            mt_artists = _extract_artists_list(mt.get("artists"))
                            mt_artist = mt_artists[0] if mt_artists else ""
                            if (want_uri_norm and mt_uri == want_uri_norm) or (mt_artist and mt_name and make_track_key(mt_artist, mt_name) == want_tkey):
                                pos_val = mt.get("position")
                                positions.append(int(pos_val) if isinstance(pos_val, int) and not isinstance(pos_val, bool) else idx)
                        if positions:
                            desc_pos = sorted(set(positions), reverse=True)
                            self.ma.remove_playlist_tracks(cfg["ma_url"], eff_token, ma_db_id, desc_pos, as_user=use_http)
                            removed_ma = len(desc_pos)
                            ma_sync_status = "synced"
                        else:
                            ma_sync_status = "track_not_in_playlist"
                    except MusicAssistantError as exc:
                        ma_sync_status = exc.status

        if local_pl is None and ma_pl is None:
            return {
                "ok": False,
                "profile": prof["name"],
                "token_scope": token_scope,
                "status": "playlist_not_found",
                "playlist_name": name_c,
                "error": f"Плейлист «{name_c}» не найден",
            }
        if removed_local == 0 and removed_ma == 0:
            return {
                "ok": False,
                "profile": prof["name"],
                "token_scope": token_scope,
                "status": "track_not_found",
                "playlist_name": (local_pl or ma_pl)["name"],
                "artist": artist_c,
                "track": track_c,
                "ma_sync": ma_sync_status,
                "error": "Текущий трек не найден в этом плейлисте",
            }
        res = {
            "ok": True,
            "profile": prof["name"],
            "token_scope": token_scope,
            "playlist_name": (local_pl or ma_pl)["name"],
            "artist": artist_c,
            "track": track_c,
            "resolved_track_source": track_src,
            "removed_local": removed_local,
            "removed_ma": removed_ma,
            "ma_sync": ma_sync_status,
        }
        self._dedup_set("playlist_remove", request_id, res, profile=str(profile or ""))
        return res

    # ------------------------------------------------------------------
    # Recommendation engine ('My Wave')
    # ------------------------------------------------------------------
    def _load_profile_context(self, conn: sqlite3.Connection, profile_id: int) -> dict[str, Any]:
        weights = {
            r["artist_key"]: float(r["weight"])
            for r in conn.execute(
                "SELECT artist_key, weight FROM artist_weights WHERE profile_id = ?",
                (profile_id,),
            ).fetchall()
        }
        top_artists = [
            r["artist_name"]
            for r in conn.execute(
                "SELECT artist_name FROM artist_weights WHERE profile_id = ? AND weight > 0 "
                "ORDER BY weight DESC, updated_at DESC LIMIT 5",
                (profile_id,),
            ).fetchall()
        ]
        disliked = {
            r["track_key"]
            for r in conn.execute(
                "SELECT DISTINCT track_key FROM feedback WHERE profile_id = ? AND action = 'dislike'",
                (profile_id,),
            ).fetchall()
        }
        recent = {
            r["track_key"]
            for r in conn.execute(
                "SELECT track_key FROM feedback WHERE profile_id = ? AND action IN ('play', 'skip') "
                "ORDER BY id DESC LIMIT ?",
                (profile_id, RECENT_EXCLUDE_LIMIT),
            ).fetchall()
        }
        local_liked = conn.execute(
            "SELECT artist, track, track_key, mood, action FROM feedback "
            "WHERE profile_id = ? AND action IN ('like', 'play') ORDER BY id DESC LIMIT 100",
            (profile_id,),
        ).fetchall()
        pl_items = conn.execute(
            "SELECT pi.artist, pi.track, pi.uri, pi.source FROM playlist_items pi "
            "JOIN playlists pl ON pl.id = pi.playlist_id "
            "WHERE pl.profile_id = ? ORDER BY pi.id DESC LIMIT 100",
            (profile_id,),
        ).fetchall()
        sess = conn.execute(
            "SELECT player_id, player_name, seed, mood, current_artist, current_track, current_uri "
            "FROM wave_sessions WHERE profile_id = ?",
            (profile_id,),
        ).fetchone()
        return {
            "weights": weights,
            "top_artists": top_artists,
            "disliked": disliked,
            "recent": recent,
            "local_liked": [dict(r) for r in local_liked],
            "playlist_items": [dict(r) for r in pl_items],
            "session": dict(sess) if sess else {},
        }

    def recommend_candidates(
        self,
        profile: Any,
        seed: str = "",
        mood: str = "",
        limit: int = 10,
        include_recent: bool = False,
    ) -> dict[str, Any]:
        """Compute ranked track recommendations without mutating playback or feedback."""
        cfg = self._get_raw_settings()
        api_key = cfg["lastfm_api_key"]
        lim = min(max(int(limit), 1), 30)

        def _read_ctx(c: sqlite3.Connection) -> tuple[dict[str, Any], dict[str, Any], str]:
            prof = self._resolve_profile(c, profile)
            pctx = self._load_profile_context(c, prof["id"])
            fallback_name = ""
            if (
                prof["name"] != "Дом"
                and not _clean_text(seed)
                and not pctx["session"].get("seed")
                and not pctx["top_artists"]
                and not pctx["local_liked"]
                and not pctx["playlist_items"]
            ):
                home_row = c.execute("SELECT id, name FROM profiles WHERE name = ?", ("Дом",)).fetchone()
                if home_row:
                    hctx = self._load_profile_context(c, home_row["id"])
                    if hctx["top_artists"] or hctx["local_liked"]:
                        pctx["top_artists"] = hctx["top_artists"]
                        pctx["local_liked"] = hctx["local_liked"]
                        pctx["weights"] = hctx["weights"]
                        fallback_name = str(home_row["name"])
            return dict(prof), pctx, fallback_name

        prof, ctx, cold_start_fallback = self._run_read(_read_ctx)
        sess = ctx["session"]
        eff_seed = _clean_text(seed) or sess.get("seed", "")
        eff_mood = normalize_key(_clean_text(mood, 60) or sess.get("mood", ""))
        seed_artist, seed_track = _parse_seed(eff_seed)

        candidates: dict[str, dict[str, Any]] = {}
        deezer_error: Optional[str] = None
        used_deezer = False
        listenbrainz_error: Optional[str] = None
        used_listenbrainz = False
        lastfm_error: Optional[str] = None
        used_lastfm = False

        def _add_candidate(artist: str, track: str, base_score: float, source: str, uri: str = "", row_mood: str = "") -> bool:
            a = _clean_text(artist)
            t = _clean_text(track)
            if not a or not t:
                return False
            t_key = make_track_key(a, t)
            if t_key in ctx["disliked"]:
                return False
            if not include_recent and t_key in ctx["recent"]:
                return False
            if t_key in candidates:
                if base_score > candidates[t_key]["base_score"]:
                    candidates[t_key]["base_score"] = base_score
                    candidates[t_key]["source"] = source
                if uri and not candidates[t_key].get("uri"):
                    candidates[t_key]["uri"] = uri
                return False
            candidates[t_key] = {
                "artist": a,
                "track": t,
                "track_key": t_key,
                "base_score": base_score,
                "source": source,
                "uri": uri,
                "mood": normalize_key(row_mood),
            }
            return True

        seed_artists: list[str] = [seed_artist] if seed_artist else list(ctx["top_artists"][:2])
        deezer_quota_hit = False

        # 1) Free default: Deezer Public API (search + top + related artists).
        if seed_artist and seed_track:
            dz_tracks, err = self.deezer.search_track(f"{seed_artist} {seed_track}", limit=8)
            if err:
                deezer_error = err
                if err == "deezer_error_4":
                    deezer_quota_hit = True
            for it in dz_tracks:
                if _add_candidate(it["artist"], it["track"], it["score"], it["source"]):
                    used_deezer = True

        for s_art in seed_artists:
            if deezer_quota_hit:
                break
            found_arts, err = self.deezer.search_artist(s_art, limit=1)
            if err:
                if not deezer_error:
                    deezer_error = err
                if err == "deezer_error_4":
                    deezer_quota_hit = True
                    break
            if not found_arts:
                continue
            aid = found_arts[0]["id"]
            if seed_artist:
                top_tr, err_t = self.deezer.artist_top_tracks(aid, limit=6, fallback_artist=found_arts[0]["name"])
                if err_t:
                    if not deezer_error:
                        deezer_error = err_t
                    if err_t == "deezer_error_4":
                        deezer_quota_hit = True
                        break
                for it in top_tr:
                    if _add_candidate(it["artist"], it["track"], it["score"], it["source"]):
                        used_deezer = True
            rel_arts, err_r = self.deezer.artist_related(aid, limit=6)
            if err_r:
                if not deezer_error:
                    deezer_error = err_r
                if err_r == "deezer_error_4":
                    deezer_quota_hit = True
                    break
            for rel in rel_arts[:3]:
                rel_tr, err_rel = self.deezer.artist_top_tracks(rel["id"], limit=3, fallback_artist=rel["name"])
                if err_rel == "deezer_error_4":
                    deezer_quota_hit = True
                    break
                for it in rel_tr:
                    if _add_candidate(it["artist"], it["track"], it["score"] * rel["score"], "deezer_related_artist"):
                        used_deezer = True

        # 2) Free complement/fallback: MusicBrainz + ListenBrainz Labs similar artists.
        if seed_artists and (len(candidates) < lim or not used_deezer) and not deezer_quota_hit:
            target_art = seed_artists[0]
            lb_sim, lb_err = self.listenbrainz.find_similar_artists(target_art, limit=6)
            if lb_err:
                listenbrainz_error = lb_err
            for sim_art in lb_sim[:3]:
                dz_found, err_f = self.deezer.search_artist(sim_art["artist"], limit=1)
                if err_f == "deezer_error_4":
                    deezer_quota_hit = True
                    break
                if dz_found:
                    lb_tr, _ = self.deezer.artist_top_tracks(
                        dz_found[0]["id"],
                        limit=3,
                        fallback_artist=sim_art["artist"],
                    )
                    for it in lb_tr:
                        if _add_candidate(
                            it["artist"],
                            it["track"],
                            it["score"] * max(0.35, sim_art["score"]),
                            "listenbrainz_similar_artist",
                        ):
                            used_listenbrainz = True

        # 3) Optional: Last.fm recommendations when user explicitly configured an API key.
        if api_key:
            if seed_artist and seed_track:
                sim, err = self.lastfm.track_get_similar(api_key, seed_artist, seed_track, limit=20)
                if err:
                    lastfm_error = err
                for it in sim:
                    used_lastfm = True
                    _add_candidate(it["artist"], it["track"], it["score"], it["source"])
            elif seed_artist:
                top_tracks, err1 = self.lastfm.artist_get_top_tracks(api_key, seed_artist, limit=8)
                if err1:
                    lastfm_error = err1
                for it in top_tracks:
                    used_lastfm = True
                    _add_candidate(it["artist"], it["track"], it["score"], it["source"])
                sim_artists, err2 = self.lastfm.artist_get_similar(api_key, seed_artist, limit=6)
                if err2 and not lastfm_error:
                    lastfm_error = err2
                for art in sim_artists[:4]:
                    a_tracks, _ = self.lastfm.artist_get_top_tracks(api_key, art["artist"], limit=3)
                    for it in a_tracks:
                        used_lastfm = True
                        _add_candidate(it["artist"], it["track"], it["score"] * art["score"], "lastfm_similar_artist")
            elif ctx["top_artists"]:
                for top_art in ctx["top_artists"][:3]:
                    sim_artists, err = self.lastfm.artist_get_similar(api_key, top_art, limit=5)
                    if err and not lastfm_error:
                        lastfm_error = err
                    for art in sim_artists[:3]:
                        a_tracks, _ = self.lastfm.artist_get_top_tracks(api_key, art["artist"], limit=3)
                        for it in a_tracks:
                            used_lastfm = True
                            _add_candidate(it["artist"], it["track"], it["score"] * art["score"], "lastfm_profile_radio")

        # 4) Local SQLite fallback (always added as reserve pool).
        used_local = False
        for row in ctx["local_liked"]:
            base = 0.9 if row["action"] == "like" else 0.45
            if _add_candidate(row["artist"], row["track"], base, f"local_{row['action']}", row_mood=row.get("mood") or ""):
                used_local = True
        for row in ctx["playlist_items"]:
            if _add_candidate(row["artist"], row["track"], 0.7, "local_playlist", uri=row.get("uri") or ""):
                used_local = True

        # 5) If seed itself is a specific track and pool is empty, allow seed track.
        if not candidates and seed_artist and seed_track:
            _add_candidate(seed_artist, seed_track, 0.8, "seed")

        # Score with artist weights + optional mood/tag boost (limited tag checks to keep latency bounded).
        scored: list[dict[str, Any]] = []
        tag_checks = 0
        for cand in candidates.values():
            a_key = normalize_key(cand["artist"])
            w = ctx["weights"].get(a_key, 0.0)
            score = cand["base_score"] + (w * 0.5)
            tags: list[str] = []
            if eff_mood:
                if cand.get("mood") and eff_mood in cand["mood"]:
                    score += 0.6
                elif api_key and used_lastfm and cand["source"].startswith("lastfm") and tag_checks < 4:
                    tags, _ = self.lastfm.track_get_top_tags(api_key, cand["artist"], cand["track"], limit=8)
                    tag_checks += 1
                    if any(eff_mood in tg for tg in tags):
                        score += 0.7
            # Small jitter prevents identical ordering on repeated calls.
            score += self._get_rng().uniform(0.0, 0.15)
            scored.append({
                "artist": cand["artist"],
                "track": cand["track"],
                "uri": cand.get("uri") or "",
                "source": cand["source"],
                "score": round(score, 3),
                "artist_weight": round(w, 2),
                "tags": tags,
            })

        scored.sort(key=lambda x: x["score"], reverse=True)
        providers_used: list[str] = []
        if used_deezer:
            providers_used.append("deezer")
        if used_listenbrainz:
            providers_used.append("listenbrainz")
        if used_lastfm:
            providers_used.append("lastfm")
        if used_local:
            providers_used.append("local")
        return {
            "profile": prof["name"],
            "cold_start_fallback": cold_start_fallback or None,
            "seed": eff_seed,
            "mood": eff_mood,
            "providers_used": providers_used,
            "deezer_used": used_deezer,
            "deezer_error": deezer_error,
            "listenbrainz_used": used_listenbrainz,
            "listenbrainz_error": listenbrainz_error,
            "lastfm_configured": bool(api_key),
            "lastfm_used": used_lastfm,
            "lastfm_error": lastfm_error,
            "items": scored[:lim],
        }

    # ------------------------------------------------------------------
    # Playback / session orchestration
    # ------------------------------------------------------------------
    def _resolve_ma_player(self, ma_url: str, token: str, player_id: str = "", player_name: str = "") -> tuple[Optional[dict[str, Any]], dict[str, Any]]:
        try:
            players = self.ma.get_players(ma_url, token)
        except MusicAssistantError as exc:
            return None, {"ok": False, "status": exc.status, "error": exc.message}

        if not players:
            return None, {"ok": False, "status": "no_players", "error": "В Music Assistant не найдено доступных плееров"}

        pid_q = _clean_text(player_id, 120)
        if pid_q:
            for p in players:
                if p["player_id"] == pid_q:
                    return p, {"ok": True, "status": "ok"}

        name_q = normalize_key(_clean_text(player_name, 120))
        if name_q:
            for p in players:
                if normalize_key(p["name"]) == name_q or normalize_key(p["player_id"]) == name_q:
                    return p, {"ok": True, "status": "ok"}
            for p in players:
                if name_q in normalize_key(p["name"]):
                    return p, {"ok": True, "status": "ok"}
            return None, {"ok": False, "status": "player_not_found", "error": f"Плеер «{player_name}» не найден в MA"}

        # Default to first available player.
        for p in players:
            if p.get("available"):
                return p, {"ok": True, "status": "ok"}
        return players[0], {"ok": True, "status": "ok"}

    def start_or_next(
        self,
        profile: Any,
        player_id: str = "",
        player_name: str = "",
        seed: str = "",
        mood: str = "",
        skip_current: bool = False,
        fallback_ma_next: bool = False,
    ) -> dict[str, Any]:
        rec = self.recommend_candidates(profile, seed=seed, mood=mood, limit=10)
        items = rec["items"]
        cfg = self._get_raw_settings()
        token = self._effective_ma_token(cfg)

        def _get_sess(c: sqlite3.Connection) -> tuple[dict[str, Any], dict[str, Any]]:
            prof = self._resolve_profile(c, profile)
            sess = c.execute(
                "SELECT player_id, player_name, seed, mood FROM wave_sessions WHERE profile_id = ?",
                (prof["id"],),
            ).fetchone()
            return dict(prof), (dict(sess) if sess else {})

        prof, prev_sess = self._run_read(_get_sess)
        eff_player_id = _clean_text(player_id, 120) or prev_sess.get("player_id", "")
        eff_player_name = _clean_text(player_name, 120) or prev_sess.get("player_name", "")

        if not items:
            playback: dict[str, Any] = {"ok": False, "status": "no_candidates", "error": "Нет кандидатов"}
            if fallback_ma_next and eff_player_id:
                try:
                    self.ma.next_track(cfg["ma_url"], token, eff_player_id)
                    playback = {"ok": True, "status": "ma_next_sent"}
                except MusicAssistantError as exc:
                    playback = {"ok": False, "status": exc.status, "error": exc.message}
            return {
                "ok": False,
                "profile": prof["name"],
                "track": None,
                "error": (
                    "Не удалось подобрать трек. Добавьте Last.fm API Key, задайте seed-артиста "
                    "или добавьте треки в локальный плейлист профиля."
                ),
                "lastfm_configured": rec["lastfm_configured"],
                "lastfm_error": rec["lastfm_error"],
                "playback": playback,
            }

        # Record skip only once we know a replacement candidate exists.
        if skip_current:
            try:
                self.record_feedback(
                    prof["name"],
                    "skip",
                    mood=mood,
                    sync_to_ma=False,
                    player_id=eff_player_id,
                    player_name=eff_player_name,
                    allow_session_fallback=True,
                )
            except (ValueError, TrackConflictError):
                pass

        # Weighted pick among top-3 so wave feels alive without dropping relevance.
        top_slice = items[: min(3, len(items))]
        chosen = self._get_rng().choice(top_slice)

        resolved_uri = chosen.get("uri") or ""
        playback_res: dict[str, Any]
        user_tok, token_scope = self._resolve_user_ma_token(cfg, prof["name"])
        use_http = token_scope in ("user", "home_token") and user_tok is not None and hasattr(self.ma, "call_as_user")
        eff_play_token = user_tok.reveal() if user_tok is not None else token

        if token_scope in ("origin_mismatch", "config_error"):
            playback_res = {
                "ok": False,
                "status": token_scope,
                "error": "Токен MA привязан к другому адресу или файл повреждён",
            }
        else:
            player, p_err = self._resolve_ma_player(cfg["ma_url"], token or eff_play_token, eff_player_id, eff_player_name)
            if not player:
                playback_res = p_err
            else:
                eff_player_id = player["player_id"]
                eff_player_name = player["name"]
                try:
                    if not resolved_uri:
                        if use_http:
                            found = self.ma.search_media(cfg["ma_url"], eff_play_token, f"{chosen['artist']} {chosen['track']}", media_type="track", as_user=True)
                        else:
                            found = self.ma.search_track(cfg["ma_url"], eff_play_token, chosen["artist"], chosen["track"])
                        if found:
                            resolved_uri = found["uri"]
                    if resolved_uri:
                        # Start the chosen track immediately so voice fast-path responds in ~1s;
                        # resolve and append the remaining wave tracks asynchronously in background.
                        if use_http:
                            self.ma.call_as_user(
                                cfg["ma_url"],
                                user_tok,
                                "player_queues/play_media",
                                {"queue_id": eff_player_id, "media": [resolved_uri], "option": "play"},
                            )
                        else:
                            self.ma.play_media(cfg["ma_url"], eff_play_token, eff_player_id, resolved_uri)

                        extra_candidates = [x for x in items if x is not chosen][: max(0, WAVE_QUEUE_PRELOAD_COUNT - 1)]
                        preload_scheduled = False
                        if extra_candidates and (use_http or hasattr(self.ma, "play_media_items")):
                            prof_id = int(prof["id"])
                            with self._preload_lock:
                                gen = self._preload_gen.get(prof_id, 0) + 1
                                self._preload_gen[prof_id] = gen
                                closed = self._closed
                            if not closed:
                                preload_scheduled = True
                                self._spawn_wave_preload(
                                    prof_id=prof_id,
                                    gen=gen,
                                    ma_url=cfg["ma_url"],
                                    use_http=use_http,
                                    user_tok=user_tok,
                                    play_token=eff_play_token,
                                    player_id=eff_player_id,
                                    first_uri=resolved_uri,
                                    candidates=extra_candidates,
                                )
                        playback_res = {
                            "ok": True,
                            "status": "playing",
                            "player_id": eff_player_id,
                            "player_name": eff_player_name,
                            "uri": resolved_uri,
                            "tracks_queued": 1,
                            "preload_scheduled": preload_scheduled,
                        }
                    elif fallback_ma_next:
                        if use_http:
                            self.ma.call_as_user(cfg["ma_url"], user_tok, "player_queues/next", {"queue_id": eff_player_id})
                        else:
                            self.ma.next_track(cfg["ma_url"], eff_play_token, eff_player_id)
                        playback_res = {"ok": True, "status": "ma_next_fallback", "player_id": eff_player_id, "player_name": eff_player_name}
                    else:
                        playback_res = {"ok": False, "status": "not_found_in_ma", "error": "Трек не найден в библиотеке/провайдерах MA"}
                except MusicAssistantError as exc:
                    playback_res = {"ok": False, "status": exc.status, "error": exc.message}

        now = _utc_now()

        def _save_session_and_play(c: sqlite3.Connection) -> None:
            c.execute(
                """
                INSERT INTO wave_sessions
                    (profile_id, player_id, player_name, seed, mood, current_artist, current_track, current_uri, source, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(profile_id) DO UPDATE SET
                    player_id=excluded.player_id,
                    player_name=excluded.player_name,
                    seed=excluded.seed,
                    mood=excluded.mood,
                    current_artist=excluded.current_artist,
                    current_track=excluded.current_track,
                    current_uri=excluded.current_uri,
                    source=excluded.source,
                    updated_at=excluded.updated_at
                """,
                (
                    prof["id"],
                    eff_player_id,
                    eff_player_name,
                    rec["seed"],
                    rec["mood"],
                    chosen["artist"],
                    chosen["track"],
                    resolved_uri,
                    chosen["source"],
                    now,
                ),
            )
            # Atomic play feedback + artist weight update in the same transaction.
            t_key = make_track_key(chosen["artist"], chosen["track"])
            a_key = normalize_key(chosen["artist"])
            c.execute(
                "INSERT INTO feedback (profile_id, artist, track, track_key, action, mood, created_at) "
                "VALUES (?, ?, ?, ?, 'play', ?, ?)",
                (prof["id"], chosen["artist"], chosen["track"], t_key, rec["mood"], now),
            )
            existing = c.execute(
                "SELECT weight FROM artist_weights WHERE profile_id = ? AND artist_key = ?",
                (prof["id"], a_key),
            ).fetchone()
            cur_w = float(existing["weight"]) if existing else 0.0
            new_w = max(WEIGHT_MIN, min(WEIGHT_MAX, cur_w + WEIGHT_DELTAS["play"]))
            c.execute(
                "INSERT INTO artist_weights (profile_id, artist_key, artist_name, weight, updated_at) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(profile_id, artist_key) DO UPDATE SET "
                "artist_name=excluded.artist_name, weight=excluded.weight, updated_at=excluded.updated_at",
                (prof["id"], a_key, chosen["artist"], new_w, now),
            )

        self._run_write(_save_session_and_play)

        return {
            "ok": True,
            "profile": prof["name"],
            "token_scope": token_scope,
            "cold_start_fallback": rec.get("cold_start_fallback"),
            "seed": rec["seed"],
            "mood": rec["mood"],
            "track": {
                "artist": chosen["artist"],
                "track": chosen["track"],
                "uri": resolved_uri,
                "source": chosen["source"],
                "score": chosen["score"],
            },
            "lastfm_configured": rec["lastfm_configured"],
            "lastfm_used": rec["lastfm_used"],
            "lastfm_error": rec["lastfm_error"],
            "playback": playback_res,
        }

    def _spawn_wave_preload(
        self,
        *,
        prof_id: int,
        gen: int,
        ma_url: str,
        use_http: bool,
        user_tok: Optional[_SecretStr],
        play_token: str,
        player_id: str,
        first_uri: str,
        candidates: list[dict[str, Any]],
    ) -> None:
        def _is_current() -> bool:
            with self._preload_lock:
                return (not self._closed) and (self._preload_gen.get(prof_id) == gen)

        def _worker() -> None:
            try:
                seen_uris: set[str] = {_normalize_ma_uri(first_uri)}
                add_uris: list[str] = []
                for extra in candidates:
                    if len(add_uris) >= WAVE_QUEUE_PRELOAD_COUNT - 1 or not _is_current():
                        return
                    ex_uri = _clean_text(extra.get("uri") or "", 512)
                    if ex_uri and not is_safe_ma_uri(ex_uri):
                        ex_uri = ""
                    if not ex_uri:
                        ex_artist = _clean_text(extra.get("artist") or "")
                        ex_track = _clean_text(extra.get("track") or "")
                        if not (ex_artist or ex_track):
                            continue
                        try:
                            if use_http:
                                ex_found = self.ma.search_media(
                                    ma_url,
                                    play_token,
                                    f"{ex_artist} {ex_track}".strip(),
                                    media_type="track",
                                    as_user=True,
                                )
                            else:
                                ex_found = self.ma.search_track(ma_url, play_token, ex_artist, ex_track)
                            if ex_found and is_safe_ma_uri(ex_found.get("uri") or ""):
                                ex_uri = ex_found["uri"]
                        except MusicAssistantError as exc:
                            if exc.status in ("offline", "auth_required", "user_not_permitted"):
                                return
                            continue
                    if not ex_uri:
                        continue
                    norm_u = _normalize_ma_uri(ex_uri)
                    if norm_u in seen_uris:
                        continue
                    seen_uris.add(norm_u)
                    add_uris.append(ex_uri)

                if not add_uris or not _is_current():
                    return
                target_qid = self._resolve_active_queue_id(ma_url, play_token, player_id)
                if use_http:
                    self.ma.call_as_user(
                        ma_url,
                        user_tok,
                        "player_queues/play_media",
                        {"queue_id": target_qid, "media": add_uris, "option": "add"},
                    )
                else:
                    self.ma.play_media_items(ma_url, play_token, target_qid, add_uris, option="add")
            except Exception as exc:
                safe_err = _sanitize_error(exc, (play_token,))
                print(f"[wave preload warn] failed to append {len(candidates)} tracks: {safe_err}", flush=True)

        threading.Thread(target=_worker, name=f"wave-preload-{prof_id}-{gen}", daemon=True).start()

    def get_playback_queue(
        self,
        profile: Any = None,
        player_id: str = "",
        limit: int = 25,
        allow_external_recs: bool = True,
    ) -> dict[str, Any]:
        """Return ordered playback queue (played / current / upcoming) for the active player.

        Prefers live Music Assistant queue items (player_queues/get_active_queue + player_queues/items)
        with safe fallback to local wave history + current session + upcoming recommendations.
        """
        lim = min(max(int(limit), 1), 50)
        prof_name = _clean_text(profile, 80) or "Дом"
        req_pid = _clean_text(player_id, 120)
        if req_pid and not _is_valid_player_id(req_pid):
            raise ValueError("Некорректный player_id")

        def _read_ctx(c: sqlite3.Connection) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
            prof = dict(self._resolve_profile(c, prof_name))
            sess_row = c.execute(
                "SELECT player_id, player_name, seed, mood, current_artist, current_track, current_uri, source "
                "FROM wave_sessions WHERE profile_id = ?",
                (prof["id"],),
            ).fetchone()
            fb_rows = c.execute(
                "SELECT artist, track, action FROM feedback "
                "WHERE profile_id = ? AND action IN ('play', 'skip') "
                "ORDER BY id DESC LIMIT 20",
                (prof["id"],),
            ).fetchall()
            return prof, (dict(sess_row) if sess_row else {}), [dict(r) for r in fb_rows]

        prof, sess, fb_rows = self._run_read(_read_ctx)
        eff_pid = req_pid or _clean_text(sess.get("player_id") or "", 120)
        cfg = self._get_raw_settings()
        eff_token = self._effective_ma_token(cfg)
        ma_err = ""

        # 1) Prefer live Music Assistant queue.
        can_ma = not (cfg["ma_token"] and not eff_token) and bool(cfg["ma_url"]) and hasattr(self.ma, "get_queue_items")
        if can_ma:
            if not eff_pid and hasattr(self.ma, "get_players"):
                try:
                    players = self.ma.get_players(cfg["ma_url"], eff_token)
                    playing = next((p for p in players if p.get("playback_state") == "playing" and p.get("available")), None)
                    chosen_p = playing or next((p for p in players if p.get("available")), None)
                    if chosen_p:
                        eff_pid = _clean_text(chosen_p.get("player_id") or "", 120)
                except MusicAssistantError as exc:
                    ma_err = exc.status

            if eff_pid:
                active_q: Optional[dict[str, Any]] = None
                try:
                    if hasattr(self.ma, "get_active_queue"):
                        active_q = self.ma.get_active_queue(cfg["ma_url"], eff_token, eff_pid)
                except MusicAssistantError as exc:
                    ma_err = exc.status
                if active_q is None and hasattr(self.ma, "get_player_queues"):
                    try:
                        all_qs = self.ma.get_player_queues(cfg["ma_url"], eff_token)
                        active_q = next((q for q in all_qs if q.get("queue_id") == eff_pid), None)
                    except MusicAssistantError as exc:
                        ma_err = ma_err or exc.status

                qid = (active_q or {}).get("queue_id") or eff_pid
                q_state = (active_q or {}).get("state") or ""
                cur_idx_raw = (active_q or {}).get("current_index")
                cur_idx_abs: Optional[int] = (
                    int(cur_idx_raw)
                    if isinstance(cur_idx_raw, int) and not isinstance(cur_idx_raw, bool) and cur_idx_raw >= 0
                    else None
                )
                window_offset = max(0, cur_idx_abs - 5) if cur_idx_abs is not None else 0
                try:
                    ma_items = self.ma.get_queue_items(cfg["ma_url"], eff_token, qid, limit=lim, offset=window_offset)
                except MusicAssistantError as exc:
                    ma_items = []
                    ma_err = exc.status

                if ma_items:
                    cur_item_meta = (active_q or {}).get("current_item") or {}
                    cur_uri_norm = _normalize_ma_uri(_clean_text(cur_item_meta.get("uri") or "", 512))
                    cur_tkey = (
                        make_track_key(cur_item_meta.get("artist") or "", cur_item_meta.get("track") or "")
                        if cur_item_meta.get("artist") and cur_item_meta.get("track")
                        else ""
                    )
                    if cur_idx_abs is None and (cur_uri_norm or cur_tkey):
                        for it in ma_items:
                            it_uri_norm = _normalize_ma_uri(it.get("uri") or "") if it.get("uri") else ""
                            it_tkey = make_track_key(it.get("artist") or "", it.get("title") or "") if it.get("artist") and it.get("title") else ""
                            if (cur_uri_norm and it_uri_norm == cur_uri_norm) or (cur_tkey and it_tkey == cur_tkey):
                                cur_idx_abs = int(it["index"])
                                break

                    out_items: list[dict[str, Any]] = []
                    rel_cur: Optional[int] = None
                    for pos_i, it in enumerate(ma_items):
                        idx_abs = int(it["index"])
                        if cur_idx_abs is not None:
                            if idx_abs < cur_idx_abs:
                                st = "played"
                            elif idx_abs == cur_idx_abs:
                                st = "current"
                                rel_cur = pos_i
                            else:
                                st = "upcoming"
                        else:
                            st = "upcoming"
                        out_items.append({
                            "index": idx_abs,
                            "position": int(it["position"]),
                            "title": it["title"],
                            "artist": it["artist"],
                            "source": it["source"],
                            "state": st,
                            "uri": it["uri"],
                            "duration": it["duration"],
                        })
                    return {
                        "ok": True,
                        "profile": prof["name"],
                        "player_id": eff_pid,
                        "queue_id": qid,
                        "source": "ma_queue",
                        "playback_state": q_state or ("playing" if rel_cur is not None else "idle"),
                        "current_index": rel_cur,
                        "items": out_items,
                        "ma_error": "",
                    }

        # 2) Graceful fallback: local My Wave history + current session + upcoming candidates.
        local_items: list[dict[str, Any]] = []
        cur_artist = _clean_text(sess.get("current_artist") or "")
        cur_track = _clean_text(sess.get("current_track") or "")
        cur_uri = _clean_text(sess.get("current_uri") or "", 512)
        if cur_uri and not is_safe_ma_uri(cur_uri):
            cur_uri = ""
        cur_tkey = make_track_key(cur_artist, cur_track) if (cur_artist and cur_track) else ""

        seen_hist: set[str] = {cur_tkey} if cur_tkey else set()
        hist_rev: list[dict[str, Any]] = []
        for r in fb_rows:
            a = _clean_text(r.get("artist") or "")
            t = _clean_text(r.get("track") or "")
            if not (a or t):
                continue
            tk = make_track_key(a, t)
            if tk in seen_hist:
                continue
            seen_hist.add(tk)
            hist_rev.append({"title": t or a, "artist": a, "source": "wave_history", "state": "played", "uri": "", "duration": None})
            if len(hist_rev) >= 5:
                break
        for entry in reversed(hist_rev):
            local_items.append(entry)

        cur_rel: Optional[int] = None
        if cur_artist or cur_track:
            cur_rel = len(local_items)
            local_items.append({
                "title": cur_track or cur_artist,
                "artist": cur_artist,
                "source": _clean_text(sess.get("source") or "wave_session", 40) or "wave_session",
                "state": "current",
                "uri": cur_uri,
                "duration": None,
            })

        rem = max(0, lim - len(local_items))
        if rem > 0 and allow_external_recs:
            try:
                rec = self.recommend_candidates(
                    prof["name"],
                    seed=_clean_text(sess.get("seed") or "", 160),
                    mood=_clean_text(sess.get("mood") or "", 60),
                    limit=rem + len(seen_hist),
                )
                for c_item in (rec.get("items") or []):
                    if rem <= 0:
                        break
                    ca = _clean_text(c_item.get("artist") or "")
                    ct = _clean_text(c_item.get("track") or "")
                    cu = _clean_text(c_item.get("uri") or "", 512)
                    if cu and not is_safe_ma_uri(cu):
                        cu = ""
                    if not (ca or ct):
                        continue
                    tk = make_track_key(ca, ct) if (ca and ct) else ""
                    if tk and tk in seen_hist:
                        continue
                    if tk:
                        seen_hist.add(tk)
                    local_items.append({
                        "title": ct or ca,
                        "artist": ca,
                        "source": _clean_text(c_item.get("source") or "wave", 40) or "wave",
                        "state": "upcoming",
                        "uri": cu,
                        "duration": None,
                    })
                    rem -= 1
            except Exception:
                pass

        for idx, item in enumerate(local_items):
            item["position"] = idx + 1

        return {
            "ok": True,
            "profile": prof["name"],
            "player_id": eff_pid,
            "queue_id": "",
            "source": "wave_local" if local_items else "empty",
            "playback_state": "idle",
            "current_index": cur_rel,
            "items": local_items,
            "ma_error": ma_err,
        }

    def play_queue_index(
        self,
        profile: Any,
        index: Any,
        player_id: str = "",
        player_name: str = "",
        request_id: str = "",
    ) -> dict[str, Any]:
        """Jump to an absolute 0-based track index in the active Music Assistant queue."""
        if isinstance(index, bool) or not isinstance(index, int) or index < 0 or index > 10000:
            raise ValueError("index должен быть целым числом от 0 до 10000")
        cached = self._dedup_get("play_queue_index", request_id, profile=str(profile or ""))
        if cached is not None:
            cached["deduplicated"] = True
            return cached

        def _get_ctx(c: sqlite3.Connection) -> tuple[dict[str, Any], dict[str, Any]]:
            prof_row = dict(self._resolve_profile(c, profile))
            sess_row = c.execute(
                "SELECT player_id, player_name FROM wave_sessions WHERE profile_id = ?",
                (prof_row["id"],),
            ).fetchone()
            return prof_row, (dict(sess_row) if sess_row else {})

        prof, prev_sess = self._run_read(_get_ctx)
        cfg = self._get_raw_settings()
        shared_token = self._effective_ma_token(cfg)
        if cfg["ma_token"] and not shared_token:
            return {
                "ok": False,
                "profile": prof["name"],
                "status": "token_origin_mismatch",
                "error": "Токен MA привязан к другому адресу",
            }
        eff_player_id = _clean_text(player_id, 120) or prev_sess.get("player_id", "")
        eff_player_name = _clean_text(player_name, 120) or prev_sess.get("player_name", "")
        if eff_player_id and not _is_valid_player_id(eff_player_id):
            raise ValueError("Некорректный player_id")

        player, p_err = self._resolve_ma_player(cfg["ma_url"], shared_token, eff_player_id, eff_player_name)
        if not player:
            return {"ok": False, "profile": prof["name"], **p_err}
        pid = player["player_id"]
        pname = player["name"]
        try:
            self.ma.play_queue_index(cfg["ma_url"], shared_token, pid, index)
        except MusicAssistantError as exc:
            return {"ok": False, "profile": prof["name"], "status": exc.status, "error": exc.message}

        with self._live_lock:
            if pid in self._live_players:
                self._live_players[pid]["state"] = "playing"
                self._live_players[pid]["playback_state"] = "playing"

        res = {
            "ok": True,
            "profile": prof["name"],
            "player_id": pid,
            "player_name": pname,
            "index": index,
            "playback_state": "playing",
        }
        self._dedup_set("play_queue_index", request_id, res, profile=str(profile or ""))
        return res

    def get_status(
        self,
        profile: Any = None,
        probe_ma: bool = True,
        player_id: str = "",
        force_probe: bool = False,
    ) -> dict[str, Any]:
        cfg = self._get_raw_settings()
        eff_token = self._effective_ma_token(cfg)
        profiles = self.list_profiles()
        selected_profile = None
        if profile is not None and str(profile).strip() != "":
            want = _clean_text(profile, 80).casefold()
            for p in profiles:
                if p["name"].casefold() == want or str(p["id"]) == want:
                    selected_profile = p
                    break
        sess_player_id = ""
        if selected_profile and isinstance(selected_profile.get("session"), dict):
            sess_player_id = selected_profile["session"].get("player_id") or ""

        pref_pid = _clean_text(player_id, 120)
        if pref_pid and not _is_valid_player_id(pref_pid):
            pref_pid = ""

        ma_status = "unknown"
        ma_error = ""
        live_source = "none"
        raw_players: list[dict[str, Any]] = []
        queues_by_id: dict[str, dict[str, Any]] = {}

        if cfg["ma_token"] and not eff_token:
            ma_status = "token_origin_mismatch"
            ma_error = "Токен MA привязан к другому адресу; введите токен заново"
            live_source = "token_origin_mismatch"
        elif probe_ma:
            raw_players, queues_by_id, ma_status, ma_error, from_cache = self._probe_live_state(
                cfg,
                eff_token,
                pinned_player_id=pref_pid or sess_player_id,
                force=force_probe,
            )
            if ma_status == "connected":
                live_source = "cache" if from_cache else "ma_live"
            else:
                live_source = ma_status
        else:
            snap = self.ma.status_snapshot()
            ma_status = snap["status"]
            ma_error = snap["error"]
            with self._live_lock:
                fresh = self._live_updated_at > 0 and (time.monotonic() - self._live_updated_at) <= LIVE_CACHE_TTL_SECONDS
                if fresh and not snap.get("circuit_open"):
                    raw_players = list(self._live_players.values())
                    queues_by_id = dict(self._live_queues)
                    live_source = "cache"
                else:
                    live_source = ma_status if ma_status != "unknown" else "cache_empty"

        current_track, players = self._select_live_track(
            raw_players,
            queues_by_id,
            preferred_player_id=pref_pid,
            session_player_id=sess_player_id,
            allow_other_players=True,
        )
        if current_track is None and live_source in ("ma_live", "cache"):
            live_source = "ma_idle"

        rec_source = "deezer+listenbrainz+lastfm" if cfg["lastfm_api_key"] else "deezer+listenbrainz"
        return {
            "ok": True,
            "db_ready": True,
            "ma_url": cfg["ma_url"],
            "ma_status": ma_status,
            "ma_error": ma_error,
            "has_ma_token": bool(cfg["ma_token"]),
            "has_lastfm_api_key": bool(cfg["lastfm_api_key"]),
            "recommendation_source": rec_source,
            "free_providers": ["deezer", "listenbrainz"],
            "players": players,
            "selected_player_id": pref_pid or (current_track["player_id"] if current_track else sess_player_id),
            "current_track": current_track,
            "live_source": live_source,
            "from_cache": live_source == "cache",
            "profiles": profiles,
            "selected_profile": selected_profile,
            "ma_sync": self.get_ma_sync_status(),
        }
