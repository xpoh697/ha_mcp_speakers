import asyncio
from collections import OrderedDict, deque
from dataclasses import dataclass
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import websockets

OPTIONS_PATH = "/data/options.json"
WAVE_PANEL_URL = os.environ.get("WAVE_PANEL_URL", "http://127.0.0.1:8099").rstrip("/")
IDENTITY_HMAC_KEY_PATH = os.environ.get("IDENTITY_HMAC_KEY_PATH", "/data/identity-hmac.key")
IDENTITY_MAP_PATH = os.environ.get("IDENTITY_MAP_PATH", "/data/identity_map.json")
INTERNAL_API_TOKEN_PATH = os.environ.get("INTERNAL_API_TOKEN_PATH", "/data/internal-api.token")
SPEAKERS_PATH = os.environ.get("SPEAKERS_PATH", "/data/speakers.json")
MAX_MCP_BODY_BYTES = 131072
MAX_MUSIC_BODY_BYTES = 16384
ALLOWED_WAVE_ACTIONS = {"like", "dislike", "skip"}
ALLOWED_MUSIC_FASTPATH_ACTIONS = {
    "status",
    "play",
    "control",
    "feedback",
    "playlist_list",
    "playlist_add",
    "playlist_remove",
}
ALLOWED_MCP_CONTROL_ACTIONS = (
    "next",
    "prev",
    "pause",
    "resume",
    "stop",
    "volume_up",
    "volume_down",
    "volume_set",
)
ALLOWED_ZONES = {"all", "floor1", "floor2", "local"}
ALLOWED_FASTPATH_CONTROL_ACTIONS = {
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
}
IDENTITY_MAX_SKEW_SECONDS = 60
IDENTITY_NONCE_TTL_SECONDS = 120
IDENTITY_NONCE_MAX = 4096
_MUSIC_RATE_MAX_KEYS = 512
_music_rate_lock = threading.Lock()
_music_rate_buckets = {}

_QUASAR_HEADER_NAMES = (
    "X-Quasar-Speaker-Id",
    "X-Quasar-User-Id",
    "X-Quasar-User-Type",
    "X-Quasar-User-Tag",
    "X-Quasar-User-Confidence",
    "X-Quasar-Identity-Ts",
    "X-Quasar-Identity-Nonce",
    "X-Quasar-Identity-Sig",
)
_USER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_SPEAKER_ID_RE = re.compile(r"^[a-z0-9_-]{1,48}$")
_USER_TAG_RE = re.compile(r"^[0-9a-f]{12}$")
_NONCE_RE = re.compile(r"^[0-9a-f]{16,64}$")
_SIG_RE = re.compile(r"^[0-9a-f]{64}$")

_nonce_lock = threading.Lock()
_nonce_cache = OrderedDict()

ALLOWED_SERVICES = {
    "light": {"turn_on", "turn_off", "toggle"},
    "switch": {"turn_on", "turn_off", "toggle"},
    "cover": {"open_cover", "close_cover", "stop_cover", "set_cover_position", "toggle"},
    "climate": {"set_temperature", "set_hvac_mode", "set_preset_mode", "turn_on", "turn_off"},
    "media_player": {"turn_on", "turn_off", "toggle", "media_play", "media_pause", "media_stop", "media_next_track", "media_previous_track", "volume_set", "volume_up", "volume_down", "volume_mute"},
    "fan": {"turn_on", "turn_off", "toggle", "set_percentage", "set_preset_mode"},
    "humidifier": {"turn_on", "turn_off", "set_humidity", "set_mode"},
    "vacuum": {"start", "pause", "stop", "return_to_base", "locate"},
    "scene": {"turn_on"},
    "input_boolean": {"turn_on", "turn_off", "toggle"},
    "ems": {"set_manual_override", "clear_manual_override", "clear_all_overrides"},
}


def load_options():
    opts = {
        "ha_url": "http://192.168.100.5:8123",
        "ha_token": "",
        "secret_path": "/mcp_speakers",
        "allowed_read_domains": ["sensor", "binary_sensor", "light", "switch", "cover", "climate", "weather"],
        "cache_ttl_seconds": 15,
    }
    if os.path.isfile(OPTIONS_PATH):
        with open(OPTIONS_PATH, "r", encoding="utf-8") as f:
            opts.update(json.load(f))
    if not opts.get("ha_token"):
        opts["ha_token"] = os.environ.get("SUPERVISOR_TOKEN", "")
        if opts["ha_token"] and opts["ha_url"].startswith("http://192.168.100.5"):
            opts["ha_url"] = "http://supervisor/core"
    opts["secret_path"] = "/" + str(opts.get("secret_path", "/mcp_speakers")).strip("/")
    return opts


OPTS = load_options()
HA_URL = OPTS["ha_url"].rstrip("/")
HA_TOKEN = OPTS["ha_token"]
SECRET_PATH = OPTS["secret_path"]
ALLOWED_READ_DOMAINS = set(OPTS.get("allowed_read_domains") or ["sensor", "binary_sensor", "light", "switch", "cover", "climate", "weather", "media_player", "fan", "humidifier", "vacuum", "scene", "input_boolean", "person", "calendar", "todo"])
CACHE_TTL = int(OPTS.get("cache_ttl_seconds") or 15)
IDENTITY_FORWARDING_ENABLED = bool(OPTS.get("identity_forwarding_enabled", True))
ALLOW_CROSS_PROFILE = bool(OPTS.get("allow_cross_profile", False))
MUSIC_FASTPATH_ENABLED = str(os.environ.get("MUSIC_FASTPATH_ENABLED", OPTS.get("music_fastpath_enabled", True))).strip().lower() not in ("0", "false", "no", "off")
MUSIC_FASTPATH_SPEAKERS = {
    str(s).strip()
    for s in (OPTS.get("music_fastpath_speakers") or [])
    if isinstance(s, str) and str(s).strip()
}


@dataclass
class IdentityContext:
    forwarded: bool = False
    profile: str = "Дом"
    user_id: str = ""
    user_type: str = ""
    user_tag: str = ""
    confidence: str = ""
    speaker_id: str = ""
    nonce: str = ""
    kill_switch: bool = False
    identity_unmapped: bool = False


def _ensure_secret_file(path, min_bytes=32):
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, (secrets.token_hex(min_bytes) + "\n").encode("ascii"))
        finally:
            os.close(fd)
    except FileExistsError:
        pass


def _read_secret_file(path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            val = f.read().strip()
        return val if len(val) >= 16 else ""
    except Exception:
        return ""


def _load_identity_map(path=None):
    target = path or IDENTITY_MAP_PATH
    try:
        with open(target, "r", encoding="utf-8") as f:
            raw = json.load(f)
        if not isinstance(raw, dict):
            return {}
        return {
            str(k).strip(): str(v).strip()
            for k, v in raw.items()
            if isinstance(k, str) and _USER_ID_RE.fullmatch(k.strip()) and isinstance(v, str) and v.strip()
        }
    except Exception:
        return {}


def _load_speaker_entry(speaker_id, path=None):
    sid = (speaker_id or "").strip()
    if not sid or not _SPEAKER_ID_RE.fullmatch(sid):
        return None
    target = path or SPEAKERS_PATH
    try:
        with open(target, "r", encoding="utf-8") as f:
            data = json.load(f)
        for s in data.get("speakers", []) if isinstance(data, dict) else []:
            if isinstance(s, dict) and s.get("id") == sid:
                return s
    except Exception:
        return None
    return None


def _check_and_store_nonce(nonce, now_ts):
    with _nonce_lock:
        cutoff = now_ts - IDENTITY_NONCE_TTL_SECONDS
        while _nonce_cache:
            oldest_k, oldest_t = next(iter(_nonce_cache.items()))
            if oldest_t >= cutoff:
                break
            _nonce_cache.popitem(last=False)
        if nonce in _nonce_cache:
            return False
        _nonce_cache[nonce] = now_ts
        while len(_nonce_cache) > IDENTITY_NONCE_MAX:
            _nonce_cache.popitem(last=False)
        return True


def _single_header(headers, name):
    if hasattr(headers, "get_all"):
        vals = headers.get_all(name)
        if not vals:
            return None, False
        if len(vals) > 1:
            return None, True
        return str(vals[0]), False
    val = headers.get(name)
    if val is None:
        return None, False
    return str(val), False


def compute_identity_signature(secret, method, path, ts, nonce, speaker_id, user_id, user_type, user_tag, conf, raw_body):
    body_sha = hashlib.sha256(raw_body or b"").hexdigest()
    msg = f"{method.upper()}|{path}|{ts}|{nonce}|{speaker_id}|{user_id}|{user_type}|{user_tag}|{conf}|{body_sha}"
    return hmac.new(secret.encode("utf-8"), msg.encode("utf-8"), hashlib.sha256).hexdigest()


def parse_identity_headers(headers, method, path, raw_body, now=None):
    """Validate optional HMAC-signed X-Quasar-* headers.

    Returns (IdentityContext, error_reason). If no X-Quasar-* headers are present,
    returns an unforwarded fallback context ('Дом') with error_reason=None.
    If any X-Quasar-* header is present, HMAC signature, timestamp, nonce, and
    format are strictly required (fail-closed).
    """
    present = any(k.lower().startswith("x-quasar-") for k in headers.keys())
    if not present:
        return IdentityContext(forwarded=False, profile="Дом"), None
    if not IDENTITY_FORWARDING_ENABLED:
        return IdentityContext(forwarded=False, profile="Дом", kill_switch=True), None

    vals = {}
    for hname in _QUASAR_HEADER_NAMES:
        v, dup = _single_header(headers, hname)
        if dup:
            return IdentityContext(), "duplicate_identity_header"
        vals[hname] = v or ""

    # Reject unknown X-Quasar-* headers as potential smuggling/confusion.
    allowed_lower = {h.lower() for h in _QUASAR_HEADER_NAMES}
    for k in headers.keys():
        kl = k.lower()
        if kl.startswith("x-quasar-") and kl not in allowed_lower:
            return IdentityContext(), "unknown_identity_header"

    secret = _read_secret_file(IDENTITY_HMAC_KEY_PATH)
    if not secret:
        return IdentityContext(), "identity_secret_missing"

    speaker_id = vals["X-Quasar-Speaker-Id"]
    user_id = vals["X-Quasar-User-Id"]
    user_type = vals["X-Quasar-User-Type"].lower()
    user_tag = vals["X-Quasar-User-Tag"].lower()
    conf = vals["X-Quasar-User-Confidence"].lower()
    ts_raw = vals["X-Quasar-Identity-Ts"]
    nonce = vals["X-Quasar-Identity-Nonce"].lower()
    sig = vals["X-Quasar-Identity-Sig"].lower()

    if not ts_raw or not nonce or not sig:
        return IdentityContext(), "missing_identity_signature"
    if not _NONCE_RE.fullmatch(nonce) or not _SIG_RE.fullmatch(sig):
        return IdentityContext(), "invalid_identity_signature_format"
    if not re.fullmatch(r"[0-9]{10}", ts_raw):
        return IdentityContext(), "invalid_identity_timestamp"
    ts_val = int(ts_raw)
    now_ts = int(time.time() if now is None else now)
    if abs(now_ts - ts_val) > IDENTITY_MAX_SKEW_SECONDS:
        return IdentityContext(), "expired_identity_timestamp"

    if speaker_id and not _SPEAKER_ID_RE.fullmatch(speaker_id):
        return IdentityContext(), "invalid_speaker_id"
    if user_id and not _USER_ID_RE.fullmatch(user_id):
        return IdentityContext(), "invalid_user_id"
    if user_type and user_type not in ("owner", "guest"):
        return IdentityContext(), "invalid_user_type"
    if user_tag and not _USER_TAG_RE.fullmatch(user_tag):
        return IdentityContext(), "invalid_user_tag"
    if conf and conf not in ("high", "low"):
        return IdentityContext(), "invalid_user_confidence"

    expected = compute_identity_signature(
        secret, method, path, ts_raw, nonce, speaker_id, user_id, user_type, user_tag, conf, raw_body
    )
    if not hmac.compare_digest(expected, sig):
        return IdentityContext(), "invalid_identity_signature"
    if not _check_and_store_nonce(nonce, now_ts):
        return IdentityContext(), "replayed_identity_nonce"

    if speaker_id and _load_speaker_entry(speaker_id) is None:
        return IdentityContext(), "unknown_speaker_id"

    if not user_id or not user_type:
        return IdentityContext(
            forwarded=False,
            profile="Дом",
            speaker_id=speaker_id,
            user_tag=user_tag,
            nonce=nonce,
            identity_unmapped=bool(user_tag and not user_id),
        ), None

    mapped = _load_identity_map().get(user_id)
    if not mapped:
        return IdentityContext(
            forwarded=False,
            profile="Дом",
            user_id=user_id,
            user_type=user_type,
            user_tag=user_tag,
            confidence=conf,
            speaker_id=speaker_id,
            nonce=nonce,
            identity_unmapped=True,
        ), None

    return IdentityContext(
        forwarded=True,
        profile=mapped,
        user_id=user_id,
        user_type=user_type,
        user_tag=user_tag,
        confidence=conf,
        speaker_id=speaker_id,
        nonce=nonce,
    ), None


def _audit_wave_call(tool_name, req_ctx, ok, started_at, token_scope=""):
    latency_ms = int((time.monotonic() - started_at) * 1000)
    entry = {
        "event": "wave_tool",
        "tool": tool_name,
        "speaker_id": req_ctx.speaker_id if req_ctx else "",
        "user_tag": req_ctx.user_tag if req_ctx else "",
        "identity_forwarded": bool(req_ctx.forwarded) if req_ctx else False,
        "token_scope": str(token_scope or ""),
        "ok": bool(ok),
        "latency_ms": latency_ms,
    }
    print(json.dumps(entry, ensure_ascii=False), flush=True)

_cache = {
    "states_ts": 0.0,
    "states": {},       # entity_id -> state dict
    "meta_ts": 0.0,
    "areas": {},        # area_id -> name
    "entities": {},     # entity_id -> {area, aliases, exposed, hidden}
}


def ha_api(method, path, body=None, timeout=10):
    url = f"{HA_URL}{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {HA_TOKEN}",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else {}


async def _fetch_ws_meta():
    ws_url = HA_URL.replace("https://", "wss://").replace("http://", "ws://") + "/api/websocket"
    if HA_URL == "http://supervisor/core":
        ws_url = "ws://supervisor/core/websocket"
    async with websockets.connect(ws_url, max_size=32 * 1024 * 1024, open_timeout=10) as ws:
        await ws.recv()  # auth_required
        await ws.send(json.dumps({"type": "auth", "access_token": HA_TOKEN}))
        auth_resp = json.loads(await ws.recv())
        if auth_resp.get("type") != "auth_ok":
            raise RuntimeError(f"HA WS auth failed: {auth_resp}")

        await ws.send(json.dumps({"id": 1, "type": "config/area_registry/list"}))
        areas_msg = json.loads(await ws.recv())
        areas = {a["area_id"]: a.get("name", "") for a in (areas_msg.get("result") or [])}

        await ws.send(json.dumps({"id": 2, "type": "config/device_registry/list"}))
        devs_msg = json.loads(await ws.recv())
        dev_area = {d["id"]: d.get("area_id") for d in (devs_msg.get("result") or [])}

        await ws.send(json.dumps({"id": 3, "type": "config/entity_registry/list"}))
        ents_msg = json.loads(await ws.recv())
        entities = {}
        for e in (ents_msg.get("result") or []):
            eid = e.get("entity_id", "")
            area_id = e.get("area_id") or dev_area.get(e.get("device_id"))
            opts = e.get("options") or {}
            conv = opts.get("conversation") or {}
            should_expose = conv.get("should_expose")
            entities[eid] = {
                "area": areas.get(area_id, "") if area_id else "",
                "aliases": e.get("aliases") or [],
                "exposed": bool(should_expose) if should_expose is not None else False,
                "hidden": e.get("hidden_by") is not None or e.get("disabled_by") is not None,
            }
        return areas, entities


def refresh_meta(force=False):
    now = time.time()
    if not force and (now - _cache["meta_ts"] < 60) and _cache["entities"]:
        return
    try:
        areas, entities = asyncio.run(_fetch_ws_meta())
        _cache["areas"] = areas
        _cache["entities"] = entities
        _cache["meta_ts"] = now
    except Exception as e:
        print(f"[warn] metadata refresh failed: {e}", flush=True)


def refresh_states(force=False):
    now = time.time()
    if not force and (now - _cache["states_ts"] < CACHE_TTL) and _cache["states"]:
        return
    arr = ha_api("GET", "/api/states")
    _cache["states"] = {s["entity_id"]: s for s in arr}
    _cache["states_ts"] = now


def tool_get_skill_guide(_args):
    return {
        "success": True,
        "guide": (
            "Safe Home Assistant MCP proxy for speakers. "
            "Read-only domains: " + ", ".join(sorted(ALLOWED_READ_DOMAINS)) + ". "
            "Allowed control services: light (turn_on, turn_off, toggle), "
            "switch (turn_on, turn_off, toggle), "
            "cover (open_cover, close_cover, stop_cover, set_cover_position, toggle), "
            "climate (set_temperature, set_hvac_mode, set_preset_mode, turn_on, turn_off), "
            "media_player (turn_on, turn_off, toggle, media_play, media_pause, media_stop, media_next_track, media_previous_track, volume_set, volume_up, volume_down, volume_mute), "
            "fan (turn_on, turn_off, toggle, set_percentage, set_preset_mode), "
            "humidifier (turn_on, turn_off, set_humidity, set_mode), "
            "vacuum (start, pause, stop, return_to_base, locate), "
            "scene (turn_on), "
            "input_boolean (turn_on, turn_off, toggle)."
        ),
    }


def tool_search(args):
    refresh_meta()
    refresh_states()
    domain_filter = (args.get("domain_filter") or "").strip().lower()
    query = (args.get("query") or "").strip().lower()
    limit = min(int(args.get("limit") or 200), 500)
    offset = max(int(args.get("offset") or 0), 0)

    if domain_filter and domain_filter not in ALLOWED_READ_DOMAINS:
        return {"success": True, "entities": [], "has_more": False, "partial": False, "next_offset": offset}

    items = []
    for eid, st in _cache["states"].items():
        dom = eid.split(".", 1)[0]
        if dom not in ALLOWED_READ_DOMAINS:
            continue
        if domain_filter and dom != domain_filter:
            continue
        meta = _cache["entities"].get(eid, {})
        if meta.get("hidden"):
            continue
        # Read-only sensors/binary_sensors are always searchable; controllable domains require Assist exposure
        if dom not in ("sensor", "binary_sensor", "weather", "cover", "media_player", "fan", "humidifier", "vacuum", "person", "calendar", "todo") and not meta.get("exposed", False):
            continue
        name = (st.get("attributes") or {}).get("friendly_name") or eid
        area = meta.get("area", "")
        aliases = meta.get("aliases", [])
        if query:
            hay = f"{eid} {name} {area} {' '.join(aliases)}".lower()
            if query not in hay:
                continue
        items.append({
            "entity_id": eid,
            "friendly_name": name,
            "state": st.get("state", ""),
            "area": area,
            "aliases": aliases,
        })

    items.sort(key=lambda x: x["entity_id"])
    page = items[offset:offset + limit]
    has_more = (offset + limit) < len(items)
    return {
        "success": True,
        "entities": page,
        "has_more": has_more,
        "partial": False,
        "next_offset": offset + len(page),
        "total": len(items),
    }


def tool_get_entity_exposure(args):
    eid = (args.get("entity_id") or "").strip()
    dom = eid.split(".", 1)[0] if "." in eid else ""
    if dom not in ALLOWED_READ_DOMAINS:
        return {"success": True, "entity_id": eid, "exposed_to": {"conversation": False}}
    refresh_meta()
    meta = _cache["entities"].get(eid, {})
    return {
        "success": True,
        "entity_id": eid,
        "exposed_to": {"conversation": bool(meta.get("exposed", False)) and not meta.get("hidden", False)},
    }


def _compact_attributes(eid, attrs):
    if eid == "sensor.dp":
        keep = {}
        for k in ("charge_hours", "discharge_hours", "pv_charge_hours", "solar_export_hours", "paid_import_hours", "last_calculation"):
            if k in attrs:
                keep[k] = attrs[k]
        sched = attrs.get("schedule") or []
        if isinstance(sched, list):
            keep["schedule_summary"] = [
                {
                    "date": s.get("date"),
                    "hour": s.get("hour"),
                    "mode": s.get("physical_mode") or s.get("action"),
                    "buy": round(float(s.get("buy_price", 0)), 2) if s.get("buy_price") is not None else None,
                    "sell": round(float(s.get("sell_price", 0)), 2) if s.get("sell_price") is not None else None,
                    "soc_pct": s.get("expected_end_soc") if "expected_end_soc" in s else None,
                }
                for s in sched[:48]
                if isinstance(s, dict)
            ]
        return keep
    if eid == "sensor.scheduler":
        return {
            k: attrs.get(k)
            for k in ("raw_mode", "battery_soc", "target_soc", "power", "grid_status", "last_dp_call", "mapping_reason")
            if k in attrs
        }
    return attrs


def tool_get_state(args):
    eid = (args.get("entity_id") or "").strip()
    dom = eid.split(".", 1)[0] if "." in eid else ""
    if dom not in ALLOWED_READ_DOMAINS:
        return {"success": False, "error": "Domain not allowed"}
    refresh_meta()
    meta = _cache["entities"].get(eid, {})
    if dom not in ("sensor", "binary_sensor", "weather", "cover", "media_player", "fan", "humidifier", "vacuum", "person", "calendar", "todo") and not meta.get("exposed", False):
        return {"success": False, "error": "Entity not exposed to Assist"}
    st = ha_api("GET", f"/api/states/{urllib.parse.quote(eid)}")
    if isinstance(st, dict) and isinstance(st.get("attributes"), dict):
        st = dict(st)
        st["attributes"] = _compact_attributes(eid, st["attributes"])
    return {"success": True, "state": st}


def tool_call_service(args):
    domain = (args.get("domain") or "").strip().lower()
    service = (args.get("service") or "").strip().lower()
    entity_id = (args.get("entity_id") or "").strip()
    data = dict(args.get("data") or {})

    allowed = ALLOWED_SERVICES.get(domain)
    if not allowed or service not in allowed:
        return {"success": False, "error": f"Service {domain}.{service} is forbidden by allowlist"}

    if domain == "ems":
        # Domain-level EMS services do not require an entity_id
        res = ha_api("POST", f"/api/services/{domain}/{service}", body=data)
        _cache["states_ts"] = 0.0
        return {"success": True, "result": res}

    if not entity_id or entity_id.split(".", 1)[0] != domain:
        return {"success": False, "error": "entity_id domain mismatch"}

    refresh_meta()
    meta = _cache["entities"].get(entity_id, {})
    if not meta.get("exposed", False):
        return {"success": False, "error": f"Entity {entity_id} is not exposed to Assist"}

    data["entity_id"] = entity_id
    res = ha_api("POST", f"/api/services/{domain}/{service}", body=data)
    _cache["states_ts"] = 0.0  # invalidate cache
    return {"success": True, "result": res}


def _wave_clean_str(val, max_len=160):
    if val is None:
        return ""
    if not isinstance(val, str):
        raise ValueError("Expected string parameter")
    return val.replace("\x00", "").replace("\r", " ").replace("\n", " ").strip()[:max_len]


def _wave_panel_request(method, path, body=None, timeout=10):
    url = f"{WAVE_PANEL_URL}{path}"
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    internal_tok = _read_secret_file(INTERNAL_API_TOKEN_PATH)
    if internal_tok:
        headers["X-Internal-Token"] = internal_tok
    headers["X-Internal-Source"] = "mcp"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        try:
            err_body = json.loads(exc.read().decode("utf-8"))
            err_msg = err_body.get("error") or f"HTTP {exc.code}"
        except Exception:
            err_msg = f"HTTP {exc.code}"
        return {"success": False, "error": str(err_msg)}
    except Exception as exc:
        return {"success": False, "error": f"Wave engine unreachable ({type(exc).__name__})"}


def _resolve_wave_player_target(args, req_ctx):
    if req_ctx is not None and req_ctx.speaker_id:
        sp = _load_speaker_entry(req_ctx.speaker_id)
        if sp and sp.get("ma_player_id"):
            return str(sp["ma_player_id"]), str(sp.get("ma_player_name") or "")
        # Speaker verified but no mapped ma_player_id: do not let LLM target arbitrary speakers.
        return "", ""
    return _wave_clean_str(args.get("player_id"), 120), _wave_clean_str(args.get("player_name") or args.get("query"), 120)


def _enforce_fixed_profile(args, req_ctx):
    if req_ctx is None:
        return _wave_clean_str(args.get("profile"), 80) or "Дом"
    # Anti-prompt-injection: ignore LLM-supplied profile when handling MCP HTTP requests.
    return req_ctx.profile if req_ctx.forwarded else "Дом"


def _enforce_playlist_profile(args, req_ctx):
    if req_ctx is None:
        return _wave_clean_str(args.get("profile"), 80) or "Дом", None
    caller_profile = req_ctx.profile if req_ctx.forwarded else "Дом"
    requested = _wave_clean_str(args.get("profile"), 80)
    if not requested or requested.casefold() == caller_profile.casefold():
        return caller_profile, None
    if requested.casefold() in ("дом", "общий", "семья"):
        return "Дом", None
    if req_ctx.forwarded and req_ctx.user_type == "owner" and ALLOW_CROSS_PROFILE:
        return requested, None
    return "", "permission_denied"


def tool_wave_status(args, req_ctx=None):
    profile = _enforce_fixed_profile(args, req_ctx)
    player_id, _ = _resolve_wave_player_target(args, req_ctx)
    params = {}
    if profile:
        params["profile"] = profile
    if player_id:
        params["player_id"] = player_id
    qs = ("?" + urllib.parse.urlencode(params)) if params else ""
    res = _wave_panel_request("GET", f"/api/wave/status{qs}")
    if res.get("success") is False:
        return res
    return {
        "success": True,
        "identity_forwarded": bool(req_ctx and req_ctx.forwarded),
        "wave": res,
    }


def tool_wave_start(args, req_ctx=None):
    profile = _enforce_fixed_profile(args, req_ctx)
    player_id, player_name = _resolve_wave_player_target(args, req_ctx)
    seed = _wave_clean_str(args.get("seed"), 160)
    mood = _wave_clean_str(args.get("mood"), 60)
    payload = {
        "profile": profile,
        "player_id": player_id,
        "player_name": player_name,
        "seed": seed,
        "mood": mood,
    }
    res = _wave_panel_request("POST", "/api/wave/start", body=payload, timeout=15)
    if res.get("success") is False:
        return res
    return {**res, "success": bool(res.get("ok")), "identity_forwarded": bool(req_ctx and req_ctx.forwarded)}


def tool_wave_feedback(args, req_ctx=None):
    profile = _enforce_fixed_profile(args, req_ctx)
    action = _wave_clean_str(args.get("action"), 20).lower()
    if action not in ALLOWED_WAVE_ACTIONS:
        return {"success": False, "error": "action must be one of: like, dislike, skip"}
    track = _wave_clean_str(args.get("track"), 160)
    artist = _wave_clean_str(args.get("artist"), 160)
    player_id, player_name = _resolve_wave_player_target(args, req_ctx)
    payload = {
        "profile": profile,
        "action": action,
        "track": track,
        "artist": artist,
        "request_id": (req_ctx.nonce if req_ctx and req_ctx.nonce else uuid.uuid4().hex),
    }
    if player_id:
        payload["player_id"] = player_id
    if player_name:
        payload["player_name"] = player_name
    res = _wave_panel_request("POST", "/api/wave/feedback", body=payload, timeout=10)
    if res.get("success") is False:
        return res
    return {**res, "success": bool(res.get("ok")), "identity_forwarded": bool(req_ctx and req_ctx.forwarded)}


def tool_wave_playlists(args, req_ctx=None):
    profile, err = _enforce_playlist_profile(args, req_ctx)
    if err:
        return {"success": False, "error": err}
    include_ma = args.get("include_ma", True)
    inc = "1" if include_ma is not False else "0"
    qs = urllib.parse.urlencode({"profile": profile, "include_ma": inc})
    res = _wave_panel_request("GET", f"/api/wave/playlists?{qs}")
    if res.get("success") is False:
        return res
    return {**res, "success": True, "identity_forwarded": bool(req_ctx and req_ctx.forwarded)}


def tool_ma_play(args, req_ctx=None):
    profile = _enforce_fixed_profile(args, req_ctx)
    player_id, player_name = _resolve_wave_player_target(args, req_ctx)
    media_type = _wave_clean_str(args.get("media_type"), 20).lower() or "auto"
    if media_type not in ("auto", "track", "artist", "album", "playlist", "radio"):
        return {"success": False, "error": "media_type must be one of: auto, track, artist, album, playlist, radio"}
    payload = {
        "profile": profile,
        "query": _wave_clean_str(args.get("query"), 160),
        "media_type": media_type,
        "uri": _wave_clean_str(args.get("uri"), 512),
        "radio_mode": bool(args.get("radio_mode", False)),
        "player_id": player_id,
        "player_name": player_name,
        "request_id": (req_ctx.nonce if req_ctx and req_ctx.nonce else uuid.uuid4().hex),
    }
    res = _wave_panel_request("POST", "/api/wave/play", body=payload, timeout=15)
    if res.get("success") is False:
        return res
    return {**res, "success": bool(res.get("ok")), "identity_forwarded": bool(req_ctx and req_ctx.forwarded)}


def tool_ma_control(args, req_ctx=None):
    action = _wave_clean_str(args.get("action"), 20).lower()
    if action not in ALLOWED_MCP_CONTROL_ACTIONS:
        return {"success": False, "error": "action must be one of: " + ", ".join(ALLOWED_MCP_CONTROL_ACTIONS)}
    profile = _enforce_fixed_profile(args, req_ctx)
    player_id, player_name = _resolve_wave_player_target(args, req_ctx)
    payload = {
        "profile": profile,
        "action": action,
        "player_id": player_id,
        "player_name": player_name,
        "request_id": (req_ctx.nonce if req_ctx and req_ctx.nonce else uuid.uuid4().hex),
    }
    raw_val = args.get("value")
    if action == "volume_set":
        if isinstance(raw_val, bool) or not isinstance(raw_val, (int, float)) or not math.isfinite(raw_val):
            return {"success": False, "error": "value for volume_set must be a finite number from 0 to 100"}
        vol = int(round(raw_val))
        if vol < 0 or vol > 100:
            return {"success": False, "error": "value for volume_set must be between 0 and 100"}
        payload["value"] = vol
    elif raw_val is not None:
        return {"success": False, "error": "value is only allowed for volume_set"}
    res = _wave_panel_request("POST", "/api/wave/control", body=payload, timeout=10)
    if res.get("success") is False:
        return res
    return {**res, "success": bool(res.get("ok")), "identity_forwarded": bool(req_ctx and req_ctx.forwarded)}


def tool_wave_play_playlist(args, req_ctx=None):
    profile, err = _enforce_playlist_profile(args, req_ctx)
    if err:
        return {"success": False, "error": err}
    player_id, player_name = _resolve_wave_player_target(args, req_ctx)
    payload = {
        "profile": profile,
        "playlist_id": _wave_clean_str(str(args.get("playlist_id") or ""), 64) if args.get("playlist_id") is not None else "",
        "uri": _wave_clean_str(args.get("uri"), 512),
        "name": _wave_clean_str(args.get("name") or args.get("query"), 128),
        "player_id": player_id,
        "player_name": player_name,
        "request_id": (req_ctx.nonce if req_ctx and req_ctx.nonce else uuid.uuid4().hex),
    }
    res = _wave_panel_request("POST", "/api/wave/play_playlist", body=payload, timeout=15)
    if res.get("success") is False:
        return res
    return {**res, "success": bool(res.get("ok")), "identity_forwarded": bool(req_ctx and req_ctx.forwarded)}


TOOLS_DEF = [
    {"name": "ha_get_skill_guide", "description": "Returns proxy usage guide", "inputSchema": {"type": "object", "properties": {"file": {"type": "string"}}}},
    {"name": "ha_search", "description": "Search exposed HA entities", "inputSchema": {"type": "object", "properties": {"domain_filter": {"type": "string"}, "query": {"type": "string"}, "limit": {"type": "integer"}, "offset": {"type": "integer"}}}},
    {"name": "ha_get_entity_exposure", "description": "Check Assist exposure for an entity", "inputSchema": {"type": "object", "properties": {"entity_id": {"type": "string"}}, "required": ["entity_id"]}},
    {"name": "ha_get_state", "description": "Read current state of an exposed entity", "inputSchema": {"type": "object", "properties": {"entity_id": {"type": "string"}}, "required": ["entity_id"]}},
    {"name": "ha_call_service", "description": "Call allowlisted light/switch/climate service", "inputSchema": {"type": "object", "properties": {"domain": {"type": "string"}, "service": {"type": "string"}, "entity_id": {"type": "string"}, "data": {"type": "object"}}, "required": ["domain", "service", "entity_id"]}},
    {"name": "wave_status", "description": "Get local My Wave status and Music Assistant state for the speaking user", "inputSchema": {"type": "object", "properties": {"profile": {"type": "string"}}}},
    {"name": "wave_start", "description": "Start personalized My Wave recommendations on Music Assistant for the speaking user (do not pass or guess profile)", "inputSchema": {"type": "object", "properties": {"seed": {"type": "string"}, "mood": {"type": "string"}, "player_name": {"type": "string"}, "query": {"type": "string"}}}},
    {"name": "wave_feedback", "description": "Record like/dislike/skip feedback for currently playing Music Assistant track for the speaking user", "inputSchema": {"type": "object", "properties": {"action": {"type": "string", "enum": ["like", "dislike", "skip"]}, "track": {"type": "string"}, "artist": {"type": "string"}}, "required": ["action"]}},
    {"name": "wave_playlists", "description": "List playlists for the speaking user (and optionally Music Assistant library playlists)", "inputSchema": {"type": "object", "properties": {"profile": {"type": "string"}, "include_ma": {"type": "boolean"}}}},
    {"name": "ma_play", "description": "Play any music (track, artist, album, playlist, radio) on Music Assistant attributed to the speaking user (do not pass or guess profile)", "inputSchema": {"type": "object", "properties": {"query": {"type": "string"}, "media_type": {"type": "string", "enum": ["auto", "track", "artist", "album", "playlist", "radio"]}, "uri": {"type": "string"}, "radio_mode": {"type": "boolean"}}}},
    {"name": "ma_control", "description": "Control active Music Assistant playback on the speaking user's speaker (next, prev, pause, resume, stop, volume_up, volume_down, volume_set)", "inputSchema": {"type": "object", "properties": {"action": {"type": "string", "enum": ["next", "prev", "pause", "resume", "stop", "volume_up", "volume_down", "volume_set"]}, "value": {"type": "number"}}, "required": ["action"]}},
    {"name": "wave_play_playlist", "description": "Play a playlist by name, playlist_id, or Music Assistant URI on Music Assistant for the speaking user", "inputSchema": {"type": "object", "properties": {"name": {"type": "string"}, "playlist_id": {"type": "string"}, "uri": {"type": "string"}, "profile": {"type": "string"}}}},
]

WAVE_TOOLS = {"ma_play", "ma_control", "wave_status", "wave_start", "wave_feedback", "wave_playlists", "wave_play_playlist"}

HANDLERS = {
    "ha_get_skill_guide": tool_get_skill_guide,
    "ha_search": tool_search,
    "ha_get_entity_exposure": tool_get_entity_exposure,
    "ha_get_state": tool_get_state,
    "ha_call_service": tool_call_service,
    "ma_play": tool_ma_play,
    "ma_control": tool_ma_control,
    "wave_status": tool_wave_status,
    "wave_start": tool_wave_start,
    "wave_feedback": tool_wave_feedback,
    "wave_playlists": tool_wave_playlists,
    "wave_play_playlist": tool_wave_play_playlist,
}


def _check_music_rate_limit(key, max_calls, window_sec=60.0):
    now = time.monotonic()
    with _music_rate_lock:
        if len(_music_rate_buckets) > _MUSIC_RATE_MAX_KEYS:
            stale = [k for k, dq in _music_rate_buckets.items() if not dq or now - dq[-1] > window_sec]
            for k in stale:
                _music_rate_buckets.pop(k, None)
            while len(_music_rate_buckets) > _MUSIC_RATE_MAX_KEYS:
                _music_rate_buckets.pop(next(iter(_music_rate_buckets)), None)
        dq = _music_rate_buckets.get(key)
        if dq is None:
            dq = deque()
            _music_rate_buckets[key] = dq
        while dq and now - dq[0] > window_sec:
            dq.popleft()
        if len(dq) >= max_calls:
            return False
        dq.append(now)
        return True


def _loads_strict_json(raw_body, max_depth=12):
    if not raw_body:
        return {}

    def _no_dup(pairs):
        out = {}
        for k, v in pairs:
            if k in out:
                raise ValueError("duplicate_json_key")
            out[k] = v
        return out

    data = json.loads(raw_body.decode("utf-8"), object_pairs_hook=_no_dup)
    if not isinstance(data, dict):
        raise ValueError("expected_json_object")

    def _check_depth(obj, d):
        if d > max_depth:
            raise ValueError("json_too_deep")
        if isinstance(obj, dict):
            for v in obj.values():
                _check_depth(v, d + 1)
        elif isinstance(obj, list):
            for v in obj:
                _check_depth(v, d + 1)

    _check_depth(data, 0)
    return data


def _wave_panel_fastpath_request(method, path, body=None, timeout=10):
    url = f"{WAVE_PANEL_URL}{path}"
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    internal_tok = _read_secret_file(INTERNAL_API_TOKEN_PATH)
    if internal_tok:
        headers["X-Internal-Token"] = internal_tok
    headers["X-Internal-Source"] = "music_fastpath"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            parsed = json.loads(raw) if raw else {}
            return resp.status, (parsed if isinstance(parsed, dict) else {"result": parsed})
    except urllib.error.HTTPError as exc:
        try:
            err_body = json.loads(exc.read().decode("utf-8"))
            if not isinstance(err_body, dict):
                err_body = {"error": f"HTTP {exc.code}"}
        except Exception:
            err_body = {"error": f"HTTP {exc.code}"}
        err_body.setdefault("ok", False)
        return int(exc.code), err_body
    except Exception as exc:
        return 503, {"ok": False, "status": "panel_unreachable", "error": f"Wave engine unreachable ({type(exc).__name__})"}


def _fastpath_speech_play(res, fallback_kind="track"):
    if not res.get("ok"):
        st = str(res.get("status") or "")
        if st == "not_found_in_ma":
            return "Не нашла это в Music Assistant."
        if st == "playlist_not_found":
            return "Не нашла такой плейлист."
        if st == "user_not_permitted":
            return "Нет доступа к Music Assistant под вашим профилем."
        return "Не удалось включить музыку в Music Assistant."
    if fallback_kind == "wave":
        return "Включаю вашу волну."
    if fallback_kind == "playlist":
        pl = res.get("playlist") or {}
        name = _wave_clean_str(pl.get("name") or "", 60)
        return f"Включаю плейлист {name}." if name else "Включаю плейлист."
    item = res.get("item") or {}
    title = _wave_clean_str(item.get("name") or item.get("track") or "", 60)
    artist = _wave_clean_str(item.get("artist") or "", 50)
    if artist and title and artist.casefold() != title.casefold():
        return f"Включаю {artist}, {title}."
    return f"Включаю {title}." if title else "Включаю."


def _fastpath_speech_zone(zone, res):
    if not res.get("ok"):
        if res.get("status") == "zone_not_found":
            return {
                "all": "Группа «Везде» не найдена в Music Assistant.",
                "floor1": "Группа для первого этажа не найдена в Music Assistant.",
                "floor2": "Группа для второго этажа не найдена в Music Assistant.",
                "local": "Эта колонка не найдена в Music Assistant.",
            }.get(zone, "Группа воспроизведения не найдена в Music Assistant.")
        return "Не удалось переключить зону воспроизведения."
    if res.get("status") == "wave_started":
        return {
            "all": "Включаю вашу волну везде.",
            "floor1": "Включаю вашу волну на первом этаже.",
            "floor2": "Включаю вашу волну на втором этаже.",
            "local": "Включаю вашу волну здесь.",
        }.get(zone, "Включаю вашу волну.")
    return {
        "all": "Играю везде.",
        "floor1": "Переключаю на первый этаж.",
        "floor2": "Переключаю на второй этаж.",
        "local": "Играю только здесь.",
    }.get(zone, "Переключила зону воспроизведения.")


def _fastpath_speech_control(action, res):
    if not res.get("ok"):
        if res.get("status") == "user_not_permitted":
            return "Нет доступа к управлению под вашим профилем."
        return "Не удалось выполнить команду воспроизведения."
    return {
        "pause": "Поставила на паузу.",
        "resume": "Продолжаю.",
        "stop": "Остановила музыку.",
        "next": "Следующий трек.",
        "prev": "Предыдущий трек.",
        "seek": "Перемотала.",
        "volume_up": "Сделала громче.",
        "volume_down": "Сделала тише.",
        "volume_set": f"Громкость {res.get('value')}." if res.get("value") is not None else "Громкость изменена.",
    }.get(action, "Готово.")


def _resolve_native_yandex_eid(speaker_entry):
    native_eid = str(speaker_entry.get("ha_entity_id") or speaker_entry.get("entity_id") or "").strip()
    if native_eid or not HA_TOKEN:
        return native_eid
    refresh_states()
    target_names = {
        str(speaker_entry.get("name") or "").strip().lower(),
        str(speaker_entry.get("ma_player_name") or "").strip().lower(),
    } - {""}
    for eid, st_obj in (_cache.get("states") or {}).items():
        if not eid.startswith("media_player.yandex_station_"):
            continue
        fname = str((st_obj.get("attributes") or {}).get("friendly_name") or "").strip().lower()
        if fname and any(fname in tn or tn in fname for tn in target_names):
            return eid
    return ""


def _stop_native_yandex_if_playing(speaker_entry):
    if not HA_TOKEN:
        return
    try:
        native_eid = _resolve_native_yandex_eid(speaker_entry)
        if not native_eid:
            return
        st_obj = ha_api("GET", f"/api/states/{urllib.parse.quote(native_eid, safe='')}")
        ha_state = str((st_obj or {}).get("state") or "").strip().lower()
        ha_src = str(((st_obj or {}).get("attributes") or {}).get("source") or "").strip().lower()
        if ha_state == "playing" and (not ha_src or ha_src == "станция"):
            ha_api("POST", "/api/services/media_player/media_stop", {"entity_id": native_eid})
            time.sleep(0.2)
    except Exception:
        pass


def _handle_music_fastpath(action, body, req_ctx, speaker_entry):
    if action not in ALLOWED_MUSIC_FASTPATH_ACTIONS:
        return 404, {"ok": False, "error": "unknown_action"}

    profile = req_ctx.profile if req_ctx.forwarded else "Дом"
    player_id = str(speaker_entry.get("ma_player_id") or "").strip()
    player_name = str(speaker_entry.get("ma_player_name") or "").strip()
    if not player_id:
        return 409, {"ok": False, "status": "no_player_mapped", "error": "Для колонки не выбран плеер Music Assistant", "speech": "Для этой колонки не выбран плеер Music Assistant."}

    raw_rid = body.get("request_id")
    if isinstance(raw_rid, str) and re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", raw_rid.strip()):
        request_id = raw_rid.strip()
    else:
        request_id = req_ctx.nonce or uuid.uuid4().hex

    if action == "status":
        qs = urllib.parse.urlencode({"profile": profile, "player_id": player_id, "probe": "1"})
        code, res = _wave_panel_fastpath_request("GET", f"/api/wave/status?{qs}", timeout=4)
        cur = res.get("current_track") or {}
        cur_pid = str(cur.get("player_id") or "").strip() if isinstance(cur, dict) else ""
        matched_cur = cur if (isinstance(cur, dict) and cur and cur_pid == player_id) else None
        state = str((matched_cur or {}).get("playback_state") or (matched_cur or {}).get("state") or "").strip().lower()
        if not state:
            for p in (res.get("players") or []):
                if isinstance(p, dict) and str(p.get("player_id") or "").strip() == player_id:
                    state = str(p.get("playback_state") or p.get("state") or "").strip().lower()
                    break

        # If native Yandex Station is actively playing in Home Assistant (e.g. "включи музыку"
        # routed to Yandex instead of MA AirPlay), prefer its live track over any stale MA session.
        native_cur = None
        try:
            native_eid = _resolve_native_yandex_eid(speaker_entry)
            if native_eid and HA_TOKEN:
                st_obj = ha_api("GET", f"/api/states/{urllib.parse.quote(native_eid, safe='')}")
                ha_state = str((st_obj or {}).get("state") or "").strip().lower()
                ha_attrs = (st_obj or {}).get("attributes") or {}
                ha_title = str(ha_attrs.get("media_title") or "").strip()
                ha_artist = str(ha_attrs.get("media_artist") or "").strip()
                ha_src = str(ha_attrs.get("source") or "").strip().lower()
                if ha_state == "playing" and ha_title and (not ha_src or ha_src == "станция"):
                    native_cur = {
                        "artist": ha_artist,
                        "track": ha_title,
                        "track_kind": "track",
                        "source": "yandex_station",
                    }
                    state = "playing"
        except Exception:
            native_cur = None

        use_cur = native_cur if native_cur is not None else matched_cur
        active = state in ("playing", "paused")
        safe_artist = re.sub(r"[\x00-\x1f\x7f<>]", "", _wave_clean_str(use_cur.get("artist"), 80)) if use_cur else ""
        safe_track = re.sub(r"[\x00-\x1f\x7f<>]", "", _wave_clean_str(use_cur.get("track"), 100)) if use_cur else ""
        if active and (safe_artist or safe_track):
            label = f"{safe_artist} — {safe_track}" if (safe_artist and safe_track) else (safe_track or safe_artist)
            speech = f"Сейчас играет: {label}." if state == "playing" else f"На паузе: {label}."
        elif state == "playing":
            speech = "Сейчас играет музыка в Music Assistant."
        elif state == "paused":
            speech = "Воспроизведение на паузе."
        else:
            speech = "Сейчас ничего не играет."
        return code, {
            "ok": bool(res.get("ok", code == 200)),
            "active": active,
            "playback_state": state or "idle",
            "ma_status": res.get("ma_status", ""),
            "current_track": {
                "artist": use_cur.get("artist", ""),
                "track": use_cur.get("track", ""),
                "track_kind": use_cur.get("track_kind", ""),
            } if use_cur else None,
            "speech": speech,
            "identity_forwarded": bool(req_ctx.forwarded),
        }

    if action == "play":
        _stop_native_yandex_if_playing(speaker_entry)
        kind = _wave_clean_str(body.get("kind"), 20).lower() or "media"
        target_player_id = player_id
        target_player_name = player_name
        raw_zone = body.get("zone")
        if raw_zone is not None and str(raw_zone).strip() != "":
            zone = _wave_clean_str(raw_zone, 20).lower()
            if zone not in ALLOWED_ZONES:
                return 400, {"ok": False, "error": "invalid_zone"}
            if zone != "local":
                zqs = urllib.parse.urlencode({"zone": zone, "player_id": player_id, "player_name": player_name})
                zcode, zres = _wave_panel_fastpath_request("GET", f"/api/wave/resolve_zone?{zqs}", timeout=5)
                if zcode != 200 or not zres.get("ok"):
                    return (404 if zres.get("status") == "zone_not_found" else zcode), {
                        **zres,
                        "ok": False,
                        "speech": _fastpath_speech_zone(zone, zres),
                        "identity_forwarded": bool(req_ctx.forwarded),
                    }
                target_player_id = str(zres.get("player_id") or target_player_id)
                target_player_name = str(zres.get("player_name") or target_player_name)
        if kind == "wave":
            payload = {
                "profile": profile,
                "player_id": target_player_id,
                "player_name": target_player_name,
                "seed": _wave_clean_str(body.get("seed"), 160),
                "mood": _wave_clean_str(body.get("mood"), 60),
            }
            code, res = _wave_panel_fastpath_request("POST", "/api/wave/start", body=payload, timeout=10)
            res["speech"] = _fastpath_speech_play(res, "wave")
            res["identity_forwarded"] = bool(req_ctx.forwarded)
            return code, res
        if kind == "playlist":
            payload = {
                "profile": profile,
                "name": _wave_clean_str(body.get("playlist_name") or body.get("name") or body.get("query"), 120),
                "player_id": target_player_id,
                "player_name": target_player_name,
                "request_id": request_id,
            }
            code, res = _wave_panel_fastpath_request("POST", "/api/wave/play_playlist", body=payload, timeout=10)
            res["speech"] = _fastpath_speech_play(res, "playlist")
            res["identity_forwarded"] = bool(req_ctx.forwarded)
            return code, res
        media_type = _wave_clean_str(body.get("media_type"), 20).lower() or "auto"
        if media_type not in ("auto", "track", "artist", "album", "playlist", "radio"):
            return 400, {"ok": False, "error": "invalid_media_type"}
        payload = {
            "profile": profile,
            "query": _wave_clean_str(body.get("query"), 160),
            "media_type": media_type,
            "radio_mode": bool(body.get("radio_mode", False)),
            "player_id": target_player_id,
            "player_name": target_player_name,
            "request_id": request_id,
        }
        code, res = _wave_panel_fastpath_request("POST", "/api/wave/play", body=payload, timeout=10)
        res["speech"] = _fastpath_speech_play(res, "media")
        res["identity_forwarded"] = bool(req_ctx.forwarded)
        return code, res

    if action == "control":
        ctrl_action = _wave_clean_str(body.get("action"), 20).lower()
        if ctrl_action not in ALLOWED_FASTPATH_CONTROL_ACTIONS:
            return 400, {"ok": False, "error": "invalid_control_action"}
        zone = ""
        if ctrl_action == "zone":
            zone = _wave_clean_str(body.get("zone") or body.get("value"), 20).lower()
            if zone not in ALLOWED_ZONES:
                return 400, {"ok": False, "error": "invalid_zone"}
        payload = {
            "profile": profile,
            "action": ctrl_action,
            "player_id": player_id,
            "player_name": player_name,
            "request_id": request_id,
        }
        if ctrl_action == "zone":
            payload["zone"] = zone
        elif "value" in body and body["value"] is not None:
            payload["value"] = body["value"]
        ctrl_timeout = 10 if ctrl_action == "zone" else 6
        code, res = _wave_panel_fastpath_request("POST", "/api/wave/control", body=payload, timeout=ctrl_timeout)
        res["speech"] = _fastpath_speech_zone(zone, res) if ctrl_action == "zone" else _fastpath_speech_control(ctrl_action, res)
        res["identity_forwarded"] = bool(req_ctx.forwarded)
        return code, res

    if action == "feedback":
        fb_action = _wave_clean_str(body.get("action"), 20).lower()
        if fb_action not in ALLOWED_WAVE_ACTIONS:
            return 400, {"ok": False, "error": "invalid_feedback_action"}
        payload = {
            "profile": profile,
            "action": fb_action,
            "player_id": player_id,
            "player_name": player_name,
            "allow_session_fallback": False,
            "wait_ma_favorite": True,
            "request_id": request_id,
        }
        code, res = _wave_panel_fastpath_request("POST", "/api/wave/feedback", body=payload, timeout=8)
        if code == 200 and res.get("ok"):
            if fb_action == "like":
                if res.get("ma_favorite_pushed") is False:
                    speech = "Сохранила лайк локально, но добавить в избранное Music Assistant не удалось."
                else:
                    speech = "Поставила лайк."
            elif fb_action == "dislike":
                ncode, nres = _wave_panel_fastpath_request(
                    "POST",
                    "/api/wave/control",
                    body={
                        "profile": profile,
                        "action": "next",
                        "player_id": player_id,
                        "player_name": player_name,
                        "request_id": f"{request_id}:skip",
                    },
                    timeout=8,
                )
                skipped = bool(ncode == 200 and nres.get("ok"))
                res["skipped"] = skipped
                speech = "Поставила дизлайк, переключаю." if skipped else "Поставила дизлайк."
            else:
                speech = "Пропустила трек."
        elif res.get("status") == "live_track_unavailable":
            speech = "Сейчас ничего не играет в Music Assistant."
        else:
            speech = "Не удалось оценить текущий трек."
        res["speech"] = speech
        res["identity_forwarded"] = bool(req_ctx.forwarded)
        return code, res

    if action == "playlist_list":
        qs = urllib.parse.urlencode({"profile": profile, "include_ma": "1"})
        code, res = _wave_panel_fastpath_request("GET", f"/api/wave/playlists?{qs}", timeout=6)
        pls = res.get("playlists") or []
        names = [_wave_clean_str(p.get("name"), 40) for p in pls if isinstance(p, dict) and p.get("name")][:8]
        if names:
            res["speech"] = "Ваши плейлисты: " + ", ".join(names) + "."
        else:
            res["speech"] = "У вас пока нет плейлистов."
        res["identity_forwarded"] = bool(req_ctx.forwarded)
        return code, res

    if action == "playlist_add":
        pl_name = _wave_clean_str(body.get("playlist_name") or body.get("name"), 120)
        safe_pl_label = re.sub(r"[\x00-\x1f\x7f<>]", "", pl_name)[:50]
        if not pl_name:
            return 400, {"ok": False, "error": "missing_playlist_name", "speech": "Назовите плейлист."}
        payload = {
            "profile": profile,
            "playlist_name": pl_name,
            "player_id": player_id,
            "player_name": player_name,
            "request_id": request_id,
            "create_if_missing": bool(body.get("create_if_missing", False)),
        }
        code, res = _wave_panel_fastpath_request("POST", "/api/wave/playlist_add", body=payload, timeout=10)
        if code == 200 and res.get("ok"):
            shown = re.sub(r"[\x00-\x1f\x7f<>]", "", _wave_clean_str(res.get("playlist_name") or pl_name, 50))
            if res.get("already_present"):
                res["speech"] = f"Этот трек уже есть в плейлисте {shown}."
            elif res.get("partial"):
                res["speech"] = f"Добавила в локальный плейлист {shown}, но синхронизировать с Music Assistant не удалось."
            else:
                res["speech"] = f"Добавила в плейлист {shown}."
        elif res.get("status") == "playlist_not_found":
            res["speech"] = f"Плейлист {safe_pl_label} не найден."
        elif res.get("status") == "uri_required":
            res["speech"] = "Не удалось добавить этот трек в плейлист Music Assistant."
        elif res.get("status") == "live_track_unavailable":
            res["speech"] = "Сейчас ничего не играет в Music Assistant."
        elif res.get("status") == "user_not_permitted":
            res["speech"] = "Нет доступа к плейлистам под вашим профилем."
        else:
            res["speech"] = "Не удалось добавить трек в плейлист."
        res["identity_forwarded"] = bool(req_ctx.forwarded)
        return code, res

    # playlist_remove (destructive: fail-closed when speaker voice is not verified/mapped!)
    if not req_ctx.forwarded:
        return 403, {
            "ok": False,
            "status": "identity_required",
            "error": "identity_required",
            "speech": "Не узнала ваш голос — не могу удалить трек из плейлиста.",
            "identity_forwarded": False,
        }
    pl_name = _wave_clean_str(body.get("playlist_name") or body.get("name"), 120)
    safe_pl_label = re.sub(r"[\x00-\x1f\x7f<>]", "", pl_name)[:50]
    if not pl_name:
        return 400, {"ok": False, "error": "missing_playlist_name", "speech": "Назовите плейлист."}
    payload = {
        "profile": profile,
        "playlist_name": pl_name,
        "player_id": player_id,
        "player_name": player_name,
        "request_id": request_id,
    }
    code, res = _wave_panel_fastpath_request("POST", "/api/wave/playlist_remove", body=payload, timeout=10)
    if code == 200 and res.get("ok"):
        shown = re.sub(r"[\x00-\x1f\x7f<>]", "", _wave_clean_str(res.get("playlist_name") or pl_name, 50))
        res["speech"] = f"Удалила трек из плейлиста {shown}."
    elif res.get("status") == "playlist_not_found":
        res["speech"] = f"Плейлист {safe_pl_label} не найден."
    elif res.get("status") == "track_not_found":
        res["speech"] = "Этого трека нет в плейлисте."
    elif res.get("status") == "live_track_unavailable":
        res["speech"] = "Сейчас ничего не играет в Music Assistant."
    else:
        res["speech"] = "Не удалось удалить трек из плейлиста."
    res["identity_forwarded"] = bool(req_ctx.forwarded)
    return code, res


class MCPHandler(BaseHTTPRequestHandler):
    timeout = 15

    def log_message(self, format, *args):
        pass

    def _send_json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/healthz":
            return self._send_json(200, {"ok": True, "read_domains": sorted(ALLOWED_READ_DOMAINS), "control_domains": sorted(ALLOWED_SERVICES.keys())})
        return self._send_json(404, {"error": "Not found"})

    def _handle_fastpath_post(self, path):
        started = time.monotonic()
        client_ip = self.client_address[0] if self.client_address else "unknown"
        if not MUSIC_FASTPATH_ENABLED:
            return self._send_json(503, {"ok": False, "status": "fastpath_disabled", "error": "fastpath_disabled"})
        m = re.fullmatch(r"/music/v1/([a-z_]+)", path)
        if not m or m.group(1) not in ALLOWED_MUSIC_FASTPATH_ACTIONS:
            return self._send_json(404, {"ok": False, "error": "Not found"})
        action = m.group(1)
        ct = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if ct != "application/json":
            return self._send_json(415, {"ok": False, "error": "unsupported_media_type"})
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return self._send_json(400, {"ok": False, "error": "invalid_content_length"})
        if length < 0 or length > MAX_MUSIC_BODY_BYTES:
            self.close_connection = True
            return self._send_json(413, {"ok": False, "error": "payload_too_large"})
        raw_body = self.rfile.read(length) if length else b""

        if not _check_music_rate_limit(f"auth:{client_ip}", 120, 60.0):
            return self._send_json(429, {"ok": False, "error": "rate_limited"})
        present = any(k.lower().startswith("x-quasar-") for k in self.headers.keys())
        if not present:
            if not _check_music_rate_limit(f"badauth:{client_ip}", 30, 60.0):
                return self._send_json(429, {"ok": False, "error": "rate_limited"})
            return self._send_json(401, {"ok": False, "error": "missing_identity_signature"})
        req_ctx, id_err = parse_identity_headers(self.headers, "POST", path, raw_body)
        if id_err is not None:
            if not _check_music_rate_limit(f"badauth:{client_ip}", 30, 60.0):
                return self._send_json(429, {"ok": False, "error": "rate_limited"})
            return self._send_json(401, {"ok": False, "error": id_err})
        if req_ctx.kill_switch:
            return self._send_json(403, {"ok": False, "error": "identity_disabled"})
        if not req_ctx.speaker_id:
            return self._send_json(401, {"ok": False, "error": "missing_speaker_id"})

        speaker_entry = _load_speaker_entry(req_ctx.speaker_id)
        if speaker_entry is None or speaker_entry.get("music_provider") != "music_assistant":
            return self._send_json(403, {"ok": False, "error": "speaker_not_allowed"})
        if MUSIC_FASTPATH_SPEAKERS and req_ctx.speaker_id not in MUSIC_FASTPATH_SPEAKERS:
            return self._send_json(403, {"ok": False, "error": "speaker_not_allowed"})

        limit = 60 if action in ("status", "control") else 30
        if not _check_music_rate_limit(f"sp:{req_ctx.speaker_id}:{action}", limit, 60.0):
            return self._send_json(429, {"ok": False, "error": "rate_limited"})
        try:
            body = _loads_strict_json(raw_body)
        except Exception:
            return self._send_json(400, {"ok": False, "error": "invalid_json"})

        code, out = _handle_music_fastpath(action, body, req_ctx, speaker_entry)
        _audit_wave_call(
            f"fastpath_{action}",
            req_ctx,
            bool(code < 400 and out.get("ok", False)),
            started,
            token_scope=out.get("token_scope", ""),
        )
        return self._send_json(code, out)

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path.rstrip("/")
        if path.startswith("/music/v1/"):
            return self._handle_fastpath_post(path)
        if not hmac.compare_digest(path.encode("utf-8", "replace"), SECRET_PATH.encode("utf-8")):
            return self._send_json(404, {"error": "Not found"})

        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return self._send_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Invalid Content-Length"}})
        if length < 0 or length > MAX_MCP_BODY_BYTES:
            return self._send_json(413, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Payload too large"}})
        raw_body = self.rfile.read(length) if length else b""
        try:
            req = json.loads(raw_body.decode("utf-8")) if raw_body else {}
        except Exception:
            return self._send_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}})

        req_ctx, id_err = parse_identity_headers(self.headers, "POST", path, raw_body)
        if id_err is not None:
            return self._send_json(401, {"jsonrpc": "2.0", "id": req.get("id") if isinstance(req, dict) else None, "error": {"code": -32001, "message": id_err}})

        rid = req.get("id")
        method = req.get("method", "")
        params = req.get("params") or {}

        if method == "initialize":
            return self._send_json(200, {
                "jsonrpc": "2.0",
                "id": rid,
                "result": {
                    "protocolVersion": params.get("protocolVersion") or "2025-03-26",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "ha-mcp-speakers", "version": "1.0.0"},
                },
            })

        if method == "notifications/initialized":
            return self._send_json(200, {"jsonrpc": "2.0", "id": rid, "result": {}})

        if method == "tools/list":
            return self._send_json(200, {"jsonrpc": "2.0", "id": rid, "result": {"tools": TOOLS_DEF}})

        if method == "tools/call":
            name = params.get("name", "")
            args = params.get("arguments") or {}
            fn = HANDLERS.get(name)
            if not fn:
                return self._send_json(200, {
                    "jsonrpc": "2.0",
                    "id": rid,
                    "result": {"isError": True, "content": [{"type": "text", "text": json.dumps({"success": False, "error": f"Unknown tool: {name}"})}]},
                })
            started = time.monotonic()
            try:
                out = fn(args, req_ctx) if name in WAVE_TOOLS else fn(args)
                if name in WAVE_TOOLS:
                    _audit_wave_call(name, req_ctx, bool(out.get("success", True)), started, token_scope=out.get("token_scope", ""))
                return self._send_json(200, {
                    "jsonrpc": "2.0",
                    "id": rid,
                    "result": {
                        "isError": False,
                        "structuredContent": out,
                        "content": [{"type": "text", "text": json.dumps(out, ensure_ascii=False)}],
                    },
                })
            except Exception as e:
                if name in WAVE_TOOLS:
                    _audit_wave_call(name, req_ctx, False, started)
                print(f"[err] {name}: {type(e).__name__}", flush=True)
                return self._send_json(200, {
                    "jsonrpc": "2.0",
                    "id": rid,
                    "result": {
                        "isError": True,
                        "content": [{"type": "text", "text": json.dumps({"success": False, "error": str(e)}, ensure_ascii=False)}],
                    },
                })

        return self._send_json(200, {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": "Method not found"}})


class BoundedHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 32


if __name__ == "__main__":
    _ensure_secret_file(IDENTITY_HMAC_KEY_PATH, 32)
    _ensure_secret_file(INTERNAL_API_TOKEN_PATH, 32)
    print(f"ha-mcp-speakers listening on 0.0.0.0:8765{SECRET_PATH} -> {HA_URL}", flush=True)
    print(f"Identity forwarding enabled: {IDENTITY_FORWARDING_ENABLED}, allow_cross_profile: {ALLOW_CROSS_PROFILE}, music_fastpath_enabled: {MUSIC_FASTPATH_ENABLED}", flush=True)
    print(f"Allowed read domains: {sorted(ALLOWED_READ_DOMAINS)}", flush=True)
    print(f"Allowed control services: { {k: sorted(v) for k, v in ALLOWED_SERVICES.items()} }", flush=True)
    BoundedHTTPServer(("0.0.0.0", 8765), MCPHandler).serve_forever()
