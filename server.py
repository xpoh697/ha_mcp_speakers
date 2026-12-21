import asyncio
import hmac
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import websockets

OPTIONS_PATH = "/data/options.json"
WAVE_PANEL_URL = os.environ.get("WAVE_PANEL_URL", "http://127.0.0.1:8099").rstrip("/")
MAX_MCP_BODY_BYTES = 131072
ALLOWED_WAVE_ACTIONS = {"like", "dislike", "skip"}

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


def tool_wave_status(args):
    profile = _wave_clean_str(args.get("profile"), 80)
    qs = f"?profile={urllib.parse.quote(profile)}" if profile else ""
    res = _wave_panel_request("GET", f"/api/wave/status{qs}")
    if res.get("success") is False:
        return res
    return {"success": True, "wave": res}


def tool_wave_start(args):
    profile = _wave_clean_str(args.get("profile"), 80) or "Дом"
    player_name = _wave_clean_str(args.get("player_name") or args.get("query"), 120)
    seed = _wave_clean_str(args.get("seed"), 160)
    mood = _wave_clean_str(args.get("mood"), 60)
    payload = {
        "profile": profile,
        "player_name": player_name,
        "seed": seed,
        "mood": mood,
    }
    res = _wave_panel_request("POST", "/api/wave/start", body=payload, timeout=15)
    if res.get("success") is False:
        return res
    return {**res, "success": bool(res.get("ok"))}


def tool_wave_feedback(args):
    profile = _wave_clean_str(args.get("profile"), 80) or "Дом"
    action = _wave_clean_str(args.get("action"), 20).lower()
    if action not in ALLOWED_WAVE_ACTIONS:
        return {"success": False, "error": "action must be one of: like, dislike, skip"}
    track = _wave_clean_str(args.get("track"), 160)
    artist = _wave_clean_str(args.get("artist"), 160)
    player_id = _wave_clean_str(args.get("player_id"), 120)
    player_name = _wave_clean_str(args.get("player_name"), 120)
    payload = {
        "profile": profile,
        "action": action,
        "track": track,
        "artist": artist,
    }
    if player_id:
        payload["player_id"] = player_id
    if player_name:
        payload["player_name"] = player_name
    res = _wave_panel_request("POST", "/api/wave/feedback", body=payload, timeout=10)
    if res.get("success") is False:
        return res
    return {**res, "success": bool(res.get("ok"))}


TOOLS_DEF = [
    {"name": "ha_get_skill_guide", "description": "Returns proxy usage guide", "inputSchema": {"type": "object", "properties": {"file": {"type": "string"}}}},
    {"name": "ha_search", "description": "Search exposed HA entities", "inputSchema": {"type": "object", "properties": {"domain_filter": {"type": "string"}, "query": {"type": "string"}, "limit": {"type": "integer"}, "offset": {"type": "integer"}}}},
    {"name": "ha_get_entity_exposure", "description": "Check Assist exposure for an entity", "inputSchema": {"type": "object", "properties": {"entity_id": {"type": "string"}}, "required": ["entity_id"]}},
    {"name": "ha_get_state", "description": "Read current state of an exposed entity", "inputSchema": {"type": "object", "properties": {"entity_id": {"type": "string"}}, "required": ["entity_id"]}},
    {"name": "ha_call_service", "description": "Call allowlisted light/switch/climate service", "inputSchema": {"type": "object", "properties": {"domain": {"type": "string"}, "service": {"type": "string"}, "entity_id": {"type": "string"}, "data": {"type": "object"}}, "required": ["domain", "service", "entity_id"]}},
    {"name": "wave_status", "description": "Get local My Wave status, profiles, and Music Assistant state", "inputSchema": {"type": "object", "properties": {"profile": {"type": "string"}}}},
    {"name": "wave_start", "description": "Start local My Wave recommendations for a family profile (defaults to Дом)", "inputSchema": {"type": "object", "properties": {"profile": {"type": "string", "default": "Дом"}, "player_name": {"type": "string"}, "query": {"type": "string"}, "seed": {"type": "string"}, "mood": {"type": "string"}}}},
    {"name": "wave_feedback", "description": "Record like/dislike/skip feedback for currently playing Music Assistant track (or specified artist/track)", "inputSchema": {"type": "object", "properties": {"profile": {"type": "string"}, "action": {"type": "string", "enum": ["like", "dislike", "skip"]}, "track": {"type": "string"}, "artist": {"type": "string"}, "player_id": {"type": "string"}, "player_name": {"type": "string"}}, "required": ["profile", "action"]}},
]

HANDLERS = {
    "ha_get_skill_guide": tool_get_skill_guide,
    "ha_search": tool_search,
    "ha_get_entity_exposure": tool_get_entity_exposure,
    "ha_get_state": tool_get_state,
    "ha_call_service": tool_call_service,
    "wave_status": tool_wave_status,
    "wave_start": tool_wave_start,
    "wave_feedback": tool_wave_feedback,
}


class MCPHandler(BaseHTTPRequestHandler):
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

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path.rstrip("/")
        if not hmac.compare_digest(path.encode("utf-8", "replace"), SECRET_PATH.encode("utf-8")):
            return self._send_json(404, {"error": "Not found"})

        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return self._send_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Invalid Content-Length"}})
        if length < 0 or length > MAX_MCP_BODY_BYTES:
            return self._send_json(413, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Payload too large"}})
        try:
            req = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        except Exception:
            return self._send_json(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}})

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
            try:
                out = fn(args)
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
                print(f"[err] {name}: {e}", flush=True)
                return self._send_json(200, {
                    "jsonrpc": "2.0",
                    "id": rid,
                    "result": {
                        "isError": True,
                        "content": [{"type": "text", "text": json.dumps({"success": False, "error": str(e)}, ensure_ascii=False)}],
                    },
                })

        return self._send_json(200, {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": "Method not found"}})


if __name__ == "__main__":
    print(f"ha-mcp-speakers listening on 0.0.0.0:8765{SECRET_PATH} -> {HA_URL}", flush=True)
    print(f"Allowed read domains: {sorted(ALLOWED_READ_DOMAINS)}", flush=True)
    print(f"Allowed control services: { {k: sorted(v) for k, v in ALLOWED_SERVICES.items()} }", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8765), MCPHandler).serve_forever()
