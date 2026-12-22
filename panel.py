import hashlib
import hmac
import ipaddress
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows local tests
    fcntl = None

from wave_engine import TrackConflictError, WaveEngine

SPEAKERS_FILE = os.environ.get("SPEAKERS_FILE", "/data/speakers.json")
DEFAULT_SPEAKERS_FILE = "/app/speakers.json"
CUSTOM_MODELS_FILE = "/data/custom_models.json"
INTERNAL_API_TOKEN_PATH = os.environ.get("INTERNAL_API_TOKEN_PATH", "/data/internal-api.token")
IDENTITY_HMAC_KEY_PATH = os.environ.get("IDENTITY_HMAC_KEY_PATH", "/data/identity-hmac.key")
IDENTITY_MAP_PATH = os.environ.get("IDENTITY_MAP_PATH", "/data/identity_map.json")
KNOWN_HOSTS_PATH = os.environ.get("SSH_KNOWN_HOSTS_PATH", "/data/known_hosts")
_INTERNAL_TOKEN_ENFORCED = False
_speakers_lock = threading.Lock()
_identity_map_lock = threading.Lock()
_speaker_sync_locks_guard = threading.Lock()
_speaker_sync_locks = {}
_MCP_USER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_SPEAKER_ID_RE = re.compile(r"^[a-z0-9_-]{1,48}$")
_HEX_SECRET_RE = re.compile(r"^[0-9a-fA-F]{32,256}$")
_SSH_HOST_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$")
_SSH_USER_RE = re.compile(r"^[a-z_][a-z0-9_-]{0,31}$")
_MAX_SSH_OUTPUT_BYTES = 262144
_RAW_BIO_KEYS = frozenset({
    "person_id", "pers_id", "yandex_uid", "scoring_user_id",
    "puid", "uid", "origin_device_id", "voiceprint",
})
ALLOWED_MUSIC_PROVIDERS = ("yandex_music", "music_assistant")
WAVE_MCP_TOOLS = ("ma_play", "ma_control", "wave_status", "wave_start", "wave_feedback", "wave_playlists", "wave_play_playlist")
_MA_PLAYER_ID_RE = re.compile(r"^[A-Za-z0-9_.:@\-]{1,128}$")
_HA_ENTITY_ID_RE = re.compile(r"^media_player\.[a-z0-9_]{1,120}$")
MA_PROMPT_START = "# <<MA_BLOCK v1>>"
MA_PROMPT_END = "# <<END_MA_BLOCK>>"
MA_CLS_START = "[MA_ROUTE_v1]"
MA_CLS_END = "[/MA_ROUTE_v1]"
MA_MUSIC_RULE_NAME = "music_assistant_provider"
MAX_BODY_BYTES = 65536
_WAVE_SEMAPHORE = threading.BoundedSemaphore(16)
_wave_engine_lock = threading.Lock()
_wave_engine = None
_rate_lock = threading.Lock()
_rate_buckets = defaultdict(deque)
_ALLOWED_EXTRA_HOSTS = {
    h.strip().lower()
    for h in os.environ.get("WAVE_ALLOWED_HOSTS", "").split(",")
    if h.strip()
}
_CLIENT_DISCONNECT_ERRORS = (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)


def _is_allowed_host(host_header):
    """Defend against DNS-rebinding: allow IP literals, localhost, .local, or configured hosts."""
    if not host_header:
        return True
    raw = str(host_header).strip()
    if raw.startswith("["):
        host = raw.split("]", 1)[0].lstrip("[")
    else:
        host = raw.split(":", 1)[0]
    host_l = host.lower()
    if host_l in _ALLOWED_EXTRA_HOSTS or host_l in ("localhost", "127.0.0.1", "::1") or host_l.endswith(".local"):
        return True
    try:
        ipaddress.ip_address(host_l)
        return True
    except ValueError:
        return False


def get_wave_engine():
    global _wave_engine
    with _wave_engine_lock:
        if _wave_engine is None:
            _wave_engine = WaveEngine()
        return _wave_engine


def _check_rate_limit(key, max_calls, window_sec=60.0):
    now = time.monotonic()
    with _rate_lock:
        if len(_rate_buckets) > 512:
            stale = [k for k, dq in _rate_buckets.items() if not dq or now - dq[-1] > window_sec]
            for k in stale:
                _rate_buckets.pop(k, None)
        q = _rate_buckets[key]
        while q and now - q[0] > window_sec:
            q.popleft()
        if len(q) >= max_calls:
            return False
        q.append(now)
        return True
if not os.path.isfile(SPEAKERS_FILE) and os.path.isfile(DEFAULT_SPEAKERS_FILE):
    import shutil
    shutil.copy2(DEFAULT_SPEAKERS_FILE, SPEAKERS_FILE)
SSH_OPTS = [
    "-o", "StrictHostKeyChecking=no",
    "-o", "UserKnownHostsFile=/dev/null",
    "-o", "ConnectTimeout=5",
    "-o", "BatchMode=yes",
    "-o", "LogLevel=ERROR",
]

PROVIDERS = [
    {"id": "openrouter", "name": "OpenRouter", "base_url": "https://openrouter.ai/api/v1", "models": [
        "@preset/yandex-station-preset",
        "deepseek/deepseek-v4.1-flash",
        "google/gemini-2.5-flash",
        "deepseek/deepseek-chat-v3.1",
        "deepseek/deepseek-r1-0528",
        "deepseek/deepseek-v4-pro",
        "openai/gpt-4o-mini"
    ]},
    {"id": "gemini", "name": "Google AI Studio (Gemini)", "base_url": "https://generativelanguage.googleapis.com/v1beta/openai", "models": [
        "gemini-2.5-flash",
        "gemini-2.5-pro",
        "gemini-2.0-flash"
    ]},
    {"id": "custom", "name": "Свой OpenAI-совместимый API", "base_url": "", "models": []}
]


def load_custom_models():
    try:
        with open(CUSTOM_MODELS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def resolve_provider_id(base_url="", provider_id=None):
    if provider_id and any(p["id"] == provider_id for p in PROVIDERS):
        return provider_id
    for p in PROVIDERS:
        if p["base_url"] and base_url and base_url.startswith(p["base_url"]):
            return p["id"]
    return "custom"


def get_providers():
    custom = load_custom_models()
    result = []
    for p in PROVIDERS:
        merged = list(p["models"])
        for m in custom.get(p["id"], []):
            if m and m not in merged:
                merged.append(m)
        result.append({**p, "models": merged})
    return result


def save_custom_model(base_url, model, provider_id=None):
    model = (model or "").strip()
    if not model:
        return
    pid = resolve_provider_id(base_url, provider_id)
    base_models = next((p["models"] for p in PROVIDERS if p["id"] == pid), [])
    if model in base_models:
        return
    custom = load_custom_models()
    lst = custom.get(pid, [])
    if model not in lst:
        lst.append(model)
        custom[pid] = lst
        with open(CUSTOM_MODELS_FILE, "w", encoding="utf-8") as f:
            json.dump(custom, f, ensure_ascii=False, indent=2)


def _ensure_internal_secret(path):
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, (secrets.token_hex(32) + "\n").encode("ascii"))
        finally:
            os.close(fd)
    except FileExistsError:
        pass


def _read_internal_token():
    try:
        with open(INTERNAL_API_TOKEN_PATH, "r", encoding="utf-8") as f:
            tok = f.read().strip()
        return tok if len(tok) >= 16 else ""
    except Exception:
        return ""


def _sanitize_prompt_label(value, max_len=64):
    s = re.sub(r"[\x00-\x1f\x7f\u2028\u2029«»]", " ", str(value or ""))
    s = re.sub(r"\s+", " ", s).strip()
    return s[:max_len]


def _strip_marked_block(text, start_marker, end_marker):
    pattern = re.compile(re.escape(start_marker) + r".*?" + re.escape(end_marker) + r"\s*", re.S)
    return pattern.sub("", str(text or "")).strip()


def _supports_identity_forwarding(version_str):
    v = str(version_str or "").strip()
    m = re.search(r"-id(\d+)(?:-[A-Za-z0-9._-]+)?$", v)
    return bool(m and int(m.group(1)) >= 3)


def apply_music_provider_to_config(cfg, music_provider, ma_player_id="", ma_player_name="", speaker_name=""):
    """Idempotently mutate a speaker quasar-bridge config.json dict for music_provider.

    Never introduces unknown top-level config.json fields so stock v0.8.2 speakers stay valid.
    """
    if music_provider not in ALLOWED_MUSIC_PROVIDERS:
        raise ValueError("Недопустимый music_provider")
    pid = str(ma_player_id or "").strip()
    if pid and not _MA_PLAYER_ID_RE.fullmatch(pid):
        raise ValueError("Некорректный ma_player_id")
    pname_safe = _sanitize_prompt_label(ma_player_name or speaker_name, 64)

    out = json.loads(json.dumps(cfg))
    prompt = _strip_marked_block(out.get("llm_system_prompt", ""), MA_PROMPT_START, MA_PROMPT_END)

    routing = out.setdefault("routing", {})
    rules = [r for r in (routing.get("rules") or []) if isinstance(r, dict) and r.get("name") != MA_MUSIC_RULE_NAME]
    classifier = routing.setdefault("classifier", {})
    cls_prompt = _strip_marked_block(classifier.get("prompt", ""), MA_CLS_START, MA_CLS_END)

    mcp_servers = (out.get("assistant_tools") or {}).get("mcp_servers") or []
    home_srv = None
    for srv in mcp_servers:
        if isinstance(srv, dict) and srv.get("name") == "home":
            home_srv = srv
            break

    if music_provider == "music_assistant":
        ma_rule = {
            "name": MA_MUSIC_RULE_NAME,
            "route": "llm",
            "match": {
                "contains_any": [
                    "включи музыку",
                    "включи песню",
                    "включи трек",
                    "включи альбом",
                    "включи плейлист",
                    "поставь музыку",
                    "поставь песню",
                    "поставь трек",
                    "мою волну",
                    "моя волна",
                    "включи волну",
                    "следующий трек",
                    "другой трек",
                    "переключи трек",
                    "нравится этот трек",
                    "лайкни трек",
                    "не нравится этот трек",
                    "дизлайк",
                    "какие у меня плейлисты",
                    "мои плейлисты",
                ]
            },
        }
        # Keep speaker_playback strictly BEFORE music_assistant_provider so stop/pause stay instant on Yandex.
        insert_idx = 0
        for idx, r in enumerate(rules):
            if r.get("name") == "speaker_playback":
                insert_idx = idx + 1
                break
        rules.insert(insert_idx, ma_rule)

        cls_clause = (
            f"{MA_CLS_START} Для запросов на запуск музыки, песен, треков, плейлистов, "
            f"«Моей волны», следующего трека, лайка или дизлайка трека выбирай llm "
            f"(кроме команд стоп/пауза/продолжить/громкость). {MA_CLS_END}"
        )
        cls_prompt = (cls_prompt + " " + cls_clause).strip() if cls_prompt else cls_clause

        target_hint = f"Текущая колонка в Music Assistant: «{pname_safe}»." if pname_safe else ""
        # Never embed real user names into llm_system_prompt; identity is enforced server-side.
        ma_prompt = (
            f"{MA_PROMPT_START}\n"
            f"Для этой колонки музыкальный провайдер — Music Assistant. {target_hint} "
            f"Для запуска любой музыки (трек, артист, альбом, плейлист, радио), рекомендаций «Моя волна» и оценок треков используй инструменты MCP: "
            f"ma_play, ma_control, wave_start, wave_playlists, wave_play_playlist, wave_feedback, wave_status. "
            f"Идентичность говорящего уже передаётся серверу автоматически — никогда не угадывай и не подставляй параметр profile "
            f"для ma_play/ma_control/wave_start/wave_feedback/wave_status. Если Music Assistant недоступен, честно сообщи об этом.\n"
            f"{MA_PROMPT_END}"
        )
        prompt = (prompt + "\n\n" + ma_prompt).strip() if prompt else ma_prompt

        if home_srv is not None:
            allowed = list(home_srv.get("allowed_tools") or [])
            for t in WAVE_MCP_TOOLS:
                if t not in allowed:
                    allowed.append(t)
            home_srv["allowed_tools"] = allowed
    else:
        if home_srv is not None and isinstance(home_srv.get("allowed_tools"), list):
            home_srv["allowed_tools"] = [t for t in home_srv["allowed_tools"] if t not in WAVE_MCP_TOOLS]

    routing["rules"] = rules
    classifier["prompt"] = cls_prompt
    out["llm_system_prompt"] = prompt
    return out


def _normalize_speaker_record(s):
    rec = dict(s)
    mp = str(rec.get("music_provider") or "yandex_music").strip()
    rec["music_provider"] = mp if mp in ALLOWED_MUSIC_PROVIDERS else "yandex_music"
    rec["ma_player_id"] = str(rec.get("ma_player_id") or "").strip()
    rec["ma_player_name"] = _sanitize_prompt_label(rec.get("ma_player_name") or "", 64)
    ha_eid = str(rec.get("ha_entity_id") or "").strip().lower()
    rec["ha_entity_id"] = ha_eid if _HA_ENTITY_ID_RE.fullmatch(ha_eid) else ""
    return rec


def load_speakers():
    try:
        with _speakers_lock:
            with open(SPEAKERS_FILE, "r", encoding="utf-8") as f:
                raw = json.load(f).get("speakers", [])
        return [_normalize_speaker_record(s) for s in raw if isinstance(s, dict) and s.get("id")]
    except Exception:
        return []


def save_speakers(speakers):
    parent = os.path.dirname(os.path.abspath(SPEAKERS_FILE))
    if parent:
        os.makedirs(parent, exist_ok=True)
    lock_path = SPEAKERS_FILE + ".lock"
    payload = json.dumps({"speakers": [_normalize_speaker_record(s) for s in speakers]}, ensure_ascii=False, indent=2) + "\n"
    with _speakers_lock:
        lock_fd = None
        try:
            if fcntl is not None:
                lock_fd = open(lock_path, "a+", encoding="utf-8")
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX)
            fd, tmp_path = tempfile.mkstemp(prefix=".speakers.", suffix=".tmp", dir=parent or ".")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as tmp:
                    tmp.write(payload)
                    tmp.flush()
                    os.fsync(tmp.fileno())
                os.replace(tmp_path, SPEAKERS_FILE)
            except Exception:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise
        finally:
            if lock_fd is not None:
                try:
                    fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
                finally:
                    lock_fd.close()


def update_speaker_fields(speaker_id, updates):
    with _speakers_lock:
        parent = os.path.dirname(os.path.abspath(SPEAKERS_FILE))
        if parent:
            os.makedirs(parent, exist_ok=True)
        lock_path = SPEAKERS_FILE + ".lock"
        lock_fd = None
        try:
            if fcntl is not None:
                lock_fd = open(lock_path, "a+", encoding="utf-8")
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX)
            try:
                with open(SPEAKERS_FILE, "r", encoding="utf-8") as f:
                    speakers = json.load(f).get("speakers", [])
            except Exception:
                speakers = []
            changed = False
            for idx, s in enumerate(speakers):
                if isinstance(s, dict) and s.get("id") == speaker_id:
                    merged = dict(s)
                    merged.update(updates)
                    speakers[idx] = _normalize_speaker_record(merged)
                    changed = True
                    break
            if not changed:
                return False
            payload = json.dumps({"speakers": speakers}, ensure_ascii=False, indent=2) + "\n"
            fd, tmp_path = tempfile.mkstemp(prefix=".speakers.", suffix=".tmp", dir=parent or ".")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as tmp:
                    tmp.write(payload)
                    tmp.flush()
                    os.fsync(tmp.fileno())
                os.replace(tmp_path, SPEAKERS_FILE)
            except Exception:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise
            return True
        finally:
            if lock_fd is not None:
                try:
                    fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
                finally:
                    lock_fd.close()


def get_speaker(speaker_id):
    for s in load_speakers():
        if s["id"] == speaker_id:
            return s
    return None


def ssh_run(speaker, cmd, stdin_data=None, timeout=15):
    args = ["ssh", *SSH_OPTS, "-p", str(speaker.get("port", 2222)), f"{speaker.get('user', 'root')}@{speaker['host']}", cmd]
    try:
        res = subprocess.run(
            args,
            input=stdin_data,
            capture_output=True,
            text=True,
            timeout=timeout,
            encoding="utf-8",
            errors="replace",
        )
        return res.returncode, res.stdout, res.stderr
    except subprocess.TimeoutExpired:
        return 124, "", "SSH timeout"
    except Exception as e:
        return 1, "", str(e)


def _get_speaker_sync_lock(speaker_id):
    with _speaker_sync_locks_guard:
        lk = _speaker_sync_locks.get(speaker_id)
        if lk is None:
            lk = threading.Lock()
            _speaker_sync_locks[speaker_id] = lk
        return lk


def _validate_ssh_target(host, port=2222, user="root"):
    h = str(host or "").strip()
    u = str(user or "root").strip()
    if not h or h.startswith("-"):
        raise ValueError("Недопустимый host")
    is_ip = False
    try:
        ipaddress.ip_address(h)
        is_ip = True
    except ValueError:
        pass
    if not is_ip and not _SSH_HOST_RE.fullmatch(h):
        raise ValueError("Недопустимый host")
    if not _SSH_USER_RE.fullmatch(u):
        raise ValueError("Недопустимый user")
    try:
        p = int(port)
    except (TypeError, ValueError):
        raise ValueError("Недопустимый port")
    if not (1 <= p <= 65535):
        raise ValueError("Порт должен быть в диапазоне 1..65535")
    return h, p, u


_warned_no_known_hosts = False


def _identity_ssh_opts():
    global _warned_no_known_hosts
    if KNOWN_HOSTS_PATH and os.path.isfile(KNOWN_HOSTS_PATH) and not os.path.islink(KNOWN_HOSTS_PATH):
        return [
            "-o", "StrictHostKeyChecking=yes",
            "-o", f"UserKnownHostsFile={KNOWN_HOSTS_PATH}",
            "-o", "ConnectTimeout=5",
            "-o", "BatchMode=yes",
            "-o", "LogLevel=ERROR",
        ]
    if not _warned_no_known_hosts:
        _warned_no_known_hosts = True
        print("[identity_warn] /data/known_hosts not found; SSH falls back to StrictHostKeyChecking=no", flush=True)
    return list(SSH_OPTS)


def _identity_ssh_run(speaker, cmd, stdin_bytes=None, timeout=20):
    try:
        host, port, user = _validate_ssh_target(
            speaker.get("host", ""),
            speaker.get("port", 2222),
            speaker.get("user", "root"),
        )
    except ValueError:
        return 2, "", "Invalid SSH target"
    args = [
        "ssh",
        *_identity_ssh_opts(),
        "-p", str(port),
        "--",
        f"{user}@{host}",
        cmd,
    ]
    try:
        res = subprocess.run(
            args,
            input=stdin_bytes,
            capture_output=True,
            timeout=timeout,
        )
        out = (res.stdout or b"")[:_MAX_SSH_OUTPUT_BYTES].decode("utf-8", errors="replace")
        err = (res.stderr or b"")[:_MAX_SSH_OUTPUT_BYTES].decode("utf-8", errors="replace")
        return res.returncode, out, err
    except subprocess.TimeoutExpired:
        return 124, "", "SSH timeout"
    except Exception as exc:
        return 1, "", type(exc).__name__


def _audit_identity_admin(event, **fields):
    safe = {"event": str(event), "ts": int(time.time())}
    for k, v in fields.items():
        if k in _RAW_BIO_KEYS or k in ("secret", "token", "hmac_key", "api_key") or k.endswith(("_secret", "_token", "_key")):
            continue
        if k == "mcp_user_id" and v is not None:
            safe["mcp_user_id_hash"] = hashlib.sha256(str(v).encode("utf-8")).hexdigest()[:8]
            continue
        if isinstance(v, (bool, int, float)):
            safe[k] = v
        elif v is None:
            safe[k] = None
        else:
            safe[k] = re.sub(r"[\x00-\x1f\x7f]", "", str(v))[:64]
    print(f"[identity_audit] {json.dumps(safe, ensure_ascii=False)}", flush=True)


def _read_hmac_key_hex():
    try:
        if os.path.islink(IDENTITY_HMAC_KEY_PATH):
            return ""
        with open(IDENTITY_HMAC_KEY_PATH, "r", encoding="utf-8") as f:
            raw = f.read(1024).strip()
        return raw if (_HEX_SECRET_RE.fullmatch(raw) and len(raw) % 2 == 0) else ""
    except Exception:
        return ""


def _load_identity_map_unlocked():
    try:
        if os.path.islink(IDENTITY_MAP_PATH):
            return {}
        with open(IDENTITY_MAP_PATH, "r", encoding="utf-8") as f:
            raw = json.load(f)
        if not isinstance(raw, dict):
            return {}
        out = {}
        for k, v in raw.items():
            if isinstance(k, str) and isinstance(v, str) and _MCP_USER_ID_RE.fullmatch(k.strip()):
                out[k.strip()] = v.strip()
        return out
    except Exception:
        return {}


def _save_identity_map_unlocked(mapping):
    if not isinstance(mapping, dict):
        raise ValueError("Ожидается объект identity_map")
    clean = {}
    for k, v in mapping.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise ValueError("Некорректная запись маппинга")
        uid = k.strip()
        prof = v.strip()
        if not _MCP_USER_ID_RE.fullmatch(uid):
            raise ValueError("Некорректный mcp_user_id (допустимы A-Za-z0-9_- длиной 1–32)")
        if not prof or len(prof) > 64:
            raise ValueError("Некорректный профиль")
        clean[uid] = prof
    payload = json.dumps(clean, ensure_ascii=False, indent=2) + "\n"
    if len(payload.encode("utf-8")) > 65536:
        raise ValueError("identity_map превышает лимит 64 КБ")
    parent = os.path.dirname(os.path.abspath(IDENTITY_MAP_PATH))
    if parent:
        os.makedirs(parent, exist_ok=True)
    if os.path.islink(IDENTITY_MAP_PATH):
        raise ValueError("Отказ записи в символическую ссылку")
    fd, tmp_path = tempfile.mkstemp(prefix=".idmap.", suffix=".tmp", dir=parent or ".")
    try:
        if os.name == "posix":
            os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as tmp:
            tmp.write(payload)
            tmp.flush()
            os.fsync(tmp.fileno())
        if os.path.islink(IDENTITY_MAP_PATH):
            raise ValueError("Отказ записи в символическую ссылку")
        os.replace(tmp_path, IDENTITY_MAP_PATH)
        if os.name == "posix":
            os.chmod(IDENTITY_MAP_PATH, 0o600)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    return dict(clean)


def load_identity_map():
    with _identity_map_lock:
        return _load_identity_map_unlocked()


def save_identity_map(mapping):
    with _identity_map_lock:
        return _save_identity_map_unlocked(mapping)


def upsert_identity_map_entry(uid, profile):
    with _identity_map_lock:
        cur = _load_identity_map_unlocked()
        cur[uid] = profile
        return _save_identity_map_unlocked(cur)


def delete_identity_map_entry(uid):
    with _identity_map_lock:
        cur = _load_identity_map_unlocked()
        if uid not in cur:
            return None
        cur.pop(uid, None)
        return _save_identity_map_unlocked(cur)


def _strip_raw_bio_from_profiles(profiles_raw):
    safe_profiles = []
    if not isinstance(profiles_raw, list):
        return safe_profiles
    for p in profiles_raw[:32]:
        if not isinstance(p, dict):
            continue
        has_bio = any(bool(str(p.get(k) or "").strip()) for k in ("person_id", "pers_id", "yandex_uid", "scoring_user_id"))
        safe_profiles.append({
            "name": _sanitize_prompt_label(p.get("name") or "", 64),
            "profile": _sanitize_prompt_label(p.get("profile") or "", 64),
            "mcp_user_id": str(p.get("mcp_user_id") or "").strip() if _MCP_USER_ID_RE.fullmatch(str(p.get("mcp_user_id") or "").strip()) else "",
            "has_biometry": has_bio,
        })
    return safe_profiles


def read_speaker_identity_safe(speaker):
    """Read bridge version and sanitized user_identity metadata from a speaker.

    Never reads runtime.env and never returns raw biometric IDs (allowlist only).
    """
    base = {
        "id": speaker["id"],
        "name": speaker.get("name", speaker["id"]),
        "host": speaker.get("host", ""),
        "port": speaker.get("port", 2222),
        "music_provider": speaker.get("music_provider", "yandex_music"),
        "online": False,
        "bridge_version": "",
        "identity_capable": False,
        "user_identity_present": False,
        "enabled": False,
        "forward_mcp_headers": False,
        "forward_mcp_servers": [],
        "mcp_identity_secret_env": "",
        "speaker_id": "",
        "profiles": [],
        "error": "",
    }
    cmd = (
        "echo '===BRIDGE_VER==='; /data/opt/quasar-bridge/app/bin/quasar-bridge -v 2>/dev/null || echo ''; "
        "echo '===USER_ID_EXISTS==='; [ -f /data/opt/quasar-bridge/user_identity.json ] && echo 'YES' || echo 'NO'; "
        "echo '===USER_ID==='; cat /data/opt/quasar-bridge/user_identity.json 2>/dev/null || echo ''"
    )
    rc, out, err = _identity_ssh_run(speaker, cmd, timeout=6)
    if rc != 0 and "===BRIDGE_VER===" not in out:
        base["error"] = "SSH недоступен"
        return base
    base["online"] = True
    try:
        after_ver = out.split("===BRIDGE_VER===", 1)[1]
        ver_raw, rest = after_ver.split("===USER_ID_EXISTS===", 1)
        exists_raw, ui_raw = rest.split("===USER_ID===", 1)
    except ValueError:
        base["error"] = "Неожиданный ответ колонки"
        return base
    bver = ver_raw.strip().splitlines()[0].strip() if ver_raw.strip() else ""
    base["bridge_version"] = _sanitize_prompt_label(bver, 64)
    base["identity_capable"] = _supports_identity_forwarding(bver)
    exists = exists_raw.strip() == "YES"
    base["user_identity_present"] = exists
    if not exists or not ui_raw.strip():
        return base
    try:
        ui = json.loads(ui_raw)
    except Exception:
        base["error"] = "user_identity.json повреждён"
        return base
    if not isinstance(ui, dict):
        base["error"] = "user_identity.json некорректен"
        return base
    raw_srvs = ui.get("forward_mcp_servers")
    safe_srvs = [str(x).strip() for x in raw_srvs if isinstance(x, str) and re.fullmatch(r"[a-z][a-z0-9_-]{0,19}", str(x).strip())] if isinstance(raw_srvs, list) else []
    raw_sid = str(ui.get("speaker_id") or "").strip()
    raw_env = str(ui.get("mcp_identity_secret_env") or "").strip()
    base["enabled"] = bool(ui.get("enabled", False))
    base["forward_mcp_headers"] = bool(ui.get("forward_mcp_headers", False))
    base["forward_mcp_servers"] = safe_srvs[:16]
    base["mcp_identity_secret_env"] = raw_env if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", raw_env) else ""
    base["speaker_id"] = raw_sid if _SPEAKER_ID_RE.fullmatch(raw_sid) else ""
    base["profiles"] = _strip_raw_bio_from_profiles(ui.get("profiles"))
    return base


def _merge_profile_mcp_ids(profiles, profile_mcp_ids):
    if not profile_mcp_ids:
        return
    if not isinstance(profile_mcp_ids, dict):
        raise ValueError("Ожидается объект profile_mcp_ids")
    clean_map = {}
    for k, v in profile_mcp_ids.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise ValueError("Некорректная запись profile_mcp_ids")
        kk = k.strip()
        vv = v.strip()
        if vv and not _MCP_USER_ID_RE.fullmatch(vv):
            raise ValueError("Некорректный mcp_user_id")
        if kk:
            clean_map[kk] = vv
    for p in profiles:
        if not isinstance(p, dict):
            continue
        pname = str(p.get("name") or "").strip()
        pprof = str(p.get("profile") or "").strip()
        puid = str(p.get("mcp_user_id") or "").strip()
        new_uid = None
        if pname and pname in clean_map:
            new_uid = clean_map[pname]
        elif pprof and pprof in clean_map:
            new_uid = clean_map[pprof]
        elif puid and puid in clean_map:
            new_uid = clean_map[puid]
        if new_uid is not None:
            if new_uid:
                p["mcp_user_id"] = new_uid
            else:
                p.pop("mcp_user_id", None)


def sync_speaker_identity(speaker, enable=True, profile_mcp_ids=None):
    """Atomically sync HMAC key (via stdin only, never argv/read-back) and toggle forward_mcp_headers.

    Preserves all raw biometric IDs intact, verifies Bridge healthy and diagnostics/api/status
    after restart, removes .id_sync.bak on success, and rolls back both files on failure.
    """
    lock = _get_speaker_sync_lock(speaker["id"])
    if not lock.acquire(blocking=False):
        return False, {"ok": False, "status": "busy", "error": "Синхронизация этой колонки уже выполняется"}
    try:
        secret_hex = ""
        if enable:
            secret_hex = _read_hmac_key_hex()
            if not secret_hex:
                return False, {"ok": False, "status": "hmac_key_missing", "error": "HMAC-ключ аддона отсутствует или некорректен"}

        rc, out, _ = _identity_ssh_run(
            speaker,
            "echo '===BRIDGE_VER==='; /data/opt/quasar-bridge/app/bin/quasar-bridge -v 2>/dev/null || echo ''; "
            "echo '===USER_ID==='; cat /data/opt/quasar-bridge/user_identity.json 2>/dev/null || echo ''",
            timeout=10,
        )
        if rc != 0 and "===BRIDGE_VER===" not in out:
            return False, {"ok": False, "status": "ssh_error", "error": "SSH недоступен"}
        try:
            ver_part, ui_raw = out.split("===BRIDGE_VER===", 1)[1].split("===USER_ID===", 1)
        except ValueError:
            return False, {"ok": False, "status": "bad_response", "error": "Неожиданный ответ колонки"}

        bver = ver_part.strip().splitlines()[0].strip() if ver_part.strip() else ""
        if enable and not _supports_identity_forwarding(bver):
            return False, {
                "ok": False,
                "status": "unsupported_version",
                "bridge_version": _sanitize_prompt_label(bver, 64),
                "error": "Требуется quasar-bridge 0.8.2-id3+",
            }
        if not ui_raw.strip():
            return False, {"ok": False, "status": "user_identity_missing", "error": "На колонке не найден user_identity.json"}
        try:
            ui = json.loads(ui_raw)
        except Exception:
            return False, {"ok": False, "status": "user_identity_invalid", "error": "user_identity.json повреждён"}
        if not isinstance(ui, dict):
            return False, {"ok": False, "status": "user_identity_invalid", "error": "user_identity.json некорректен"}

        orig_profiles = ui.get("profiles") if isinstance(ui.get("profiles"), list) else []
        raw_before = [{k: p.get(k) for k in _RAW_BIO_KEYS if isinstance(p, dict) and k in p} for p in orig_profiles]

        updated = json.loads(json.dumps(ui))
        if enable:
            updated["forward_mcp_headers"] = True
            srvs = updated.get("forward_mcp_servers")
            merged_srvs = []
            if isinstance(srvs, list):
                for sv in srvs:
                    s_clean = str(sv).strip()
                    if re.fullmatch(r"[a-z][a-z0-9_-]{0,19}", s_clean) and s_clean not in merged_srvs:
                        merged_srvs.append(s_clean)
            if "home" not in merged_srvs:
                merged_srvs.append("home")
            updated["forward_mcp_servers"] = merged_srvs
            updated["mcp_identity_secret_env"] = "QUASAR_MCP_IDENTITY_SECRET"
            existing_sid = str(updated.get("speaker_id") or "").strip()
            if not _SPEAKER_ID_RE.fullmatch(existing_sid):
                cand_sid = re.sub(r"[^a-z0-9_-]+", "-", str(speaker["id"]).lower()).strip("-")[:48]
                if not _SPEAKER_ID_RE.fullmatch(cand_sid):
                    return False, {"ok": False, "status": "invalid_speaker_id", "error": "Недопустимый speaker_id"}
                updated["speaker_id"] = cand_sid
            if profile_mcp_ids is not None:
                _merge_profile_mcp_ids(updated.setdefault("profiles", []), profile_mcp_ids)
        else:
            updated["forward_mcp_headers"] = False

        new_profiles = updated.get("profiles") if isinstance(updated.get("profiles"), list) else []
        raw_after = [{k: p.get(k) for k in _RAW_BIO_KEYS if isinstance(p, dict) and k in p} for p in new_profiles]
        if raw_before != raw_after:
            return False, {"ok": False, "status": "integrity_error", "error": "Проверка целостности биометрии не пройдена"}

        expect_fwd = "true" if enable else "false"
        new_ui_json = json.dumps(updated, ensure_ascii=False, indent=2) + "\n"
        stdin_payload = f"{secret_hex}\n{new_ui_json}".encode("utf-8")

        remote_script = (
            "set +x; set -eu; umask 077; "
            "BASE=/data/opt/quasar-bridge; "
            "[ ! -L \"$BASE/user_identity.json\" ] || { echo 'SYMLINK_REFUSED'; exit 1; }; "
            "[ ! -L \"$BASE/runtime.env\" ] || { echo 'SYMLINK_REFUSED'; exit 1; }; "
            "CR=\"$(printf '\\r')\"; "
            "UI_TMP=\"$(mktemp \"$BASE/.ui.XXXXXX\")\"; "
            "ENV_TMP=\"\"; "
            "HAD_UI=0; HAD_ENV=0; ENV_TOUCHED=0; "
            "cleanup(){ [ -n \"${UI_TMP:-}\" ] && rm -f \"$UI_TMP\"; [ -n \"${ENV_TMP:-}\" ] && rm -f \"$ENV_TMP\"; }; "
            "trap cleanup EXIT; "
            "rollback(){ "
            "  if [ \"$HAD_UI\" -eq 1 ] && [ -f \"$BASE/user_identity.json.id_sync.bak\" ]; then mv -f \"$BASE/user_identity.json.id_sync.bak\" \"$BASE/user_identity.json\"; "
            "  else rm -f \"$BASE/user_identity.json\"; fi; "
            "  if [ \"$ENV_TOUCHED\" -eq 1 ]; then "
            "    if [ \"$HAD_ENV\" -eq 1 ] && [ -f \"$BASE/runtime.env.id_sync.bak\" ]; then mv -f \"$BASE/runtime.env.id_sync.bak\" \"$BASE/runtime.env\"; "
            "    else rm -f \"$BASE/runtime.env\"; fi; "
            "  fi; "
            "  sh \"$BASE/app/control.sh\" restart >/dev/null 2>&1 || true; "
            "}; "
            "IFS= read -r SECRET; "
            "SECRET=\"${SECRET%$CR}\"; "
            "cat > \"$UI_TMP\"; "
            "[ -s \"$UI_TMP\" ] || { echo 'EMPTY_UI'; exit 1; }; "
            "chmod 0600 \"$UI_TMP\"; "
            "[ -f \"$BASE/user_identity.json\" ] && { cp -fp \"$BASE/user_identity.json\" \"$BASE/user_identity.json.id_sync.bak\"; HAD_UI=1; }; "
            "mv -f \"$UI_TMP\" \"$BASE/user_identity.json\" || { rollback; echo 'MV_UI_FAILED'; exit 1; }; "
            "UI_TMP=\"\"; "
            "if [ -n \"$SECRET\" ]; then "
            "  case \"$SECRET\" in *[!0-9a-fA-F]*) rollback; echo 'BAD_SECRET'; unset SECRET; exit 1;; esac; "
            "  [ \"${#SECRET}\" -ge 32 ] || { rollback; echo 'BAD_SECRET'; unset SECRET; exit 1; }; "
            "  ENV_TMP=\"$(mktemp \"$BASE/.env.XXXXXX\")\"; "
            "  if [ -f \"$BASE/runtime.env\" ]; then "
            "    cp -fp \"$BASE/runtime.env\" \"$BASE/runtime.env.id_sync.bak\"; HAD_ENV=1; "
            "    while IFS= read -r line || [ -n \"$line\" ]; do "
            "      line=\"${line%$CR}\"; "
            "      trimmed=\"${line#\"${line%%[![:space:]]*}\"}\"; "
            "      case \"$trimmed\" in "
            "        QUASAR_MCP_IDENTITY_SECRET=*) continue ;; "
            "        export[[:space:]]*) "
            "          rest=\"${trimmed#export}\"; "
            "          rest=\"${rest#\"${rest%%[![:space:]]*}\"}\"; "
            "          case \"$rest\" in QUASAR_MCP_IDENTITY_SECRET=*) continue ;; esac ;; "
            "      esac; "
            "      printf '%s\\n' \"$line\"; "
            "    done < \"$BASE/runtime.env\" > \"$ENV_TMP\"; "
            "  fi; "
            "  printf 'QUASAR_MCP_IDENTITY_SECRET=%s\\n' \"$SECRET\" >> \"$ENV_TMP\"; "
            "  unset SECRET; "
            "  chmod 0600 \"$ENV_TMP\"; "
            "  mv -f \"$ENV_TMP\" \"$BASE/runtime.env\" || { rollback; echo 'MV_ENV_FAILED'; exit 1; }; "
            "  ENV_TMP=\"\"; ENV_TOUCHED=1; "
            "fi; "
            "unset SECRET; "
            "RESTART_OUT=\"$(sh \"$BASE/app/control.sh\" restart 2>&1)\" || { rollback; echo 'RESTART_FAILED'; exit 1; }; "
            "printf '%s\\n' \"$RESTART_OUT\" | grep -Eq 'Bridge (started and )?healthy' || { rollback; echo 'HEALTH_FAILED'; exit 1; }; "
            "DIAG=\"\"; "
            "if command -v wget >/dev/null 2>&1; then DIAG=\"$(wget -qO- -T 5 http://127.0.0.1:2704/diagnostics/api/status 2>/dev/null || true)\"; "
            "elif command -v curl >/dev/null 2>&1; then DIAG=\"$(curl -sf --max-time 5 http://127.0.0.1:2704/diagnostics/api/status 2>/dev/null || true)\"; fi; "
            f"printf '%s' \"$DIAG\" | grep -Eq '\"forward_mcp_headers\"[[:space:]]*:[[:space:]]*{expect_fwd}([^a-z]|$)' || {{ rollback; echo 'DIAG_VERIFY_FAILED'; exit 1; }}; "
            "rm -f \"$BASE/user_identity.json.id_sync.bak\" \"$BASE/runtime.env.id_sync.bak\"; "
            "echo 'SYNC_VERIFIED'"
        )
        rc2, out2, _ = _identity_ssh_run(speaker, remote_script, stdin_bytes=stdin_payload, timeout=50)
        if rc2 != 0 or "SYNC_VERIFIED" not in out2:
            code = "sync_failed"
            for marker in ("SYMLINK_REFUSED", "MV_UI_FAILED", "MV_ENV_FAILED", "RESTART_FAILED", "HEALTH_FAILED", "DIAG_VERIFY_FAILED", "EMPTY_UI", "BAD_SECRET"):
                if marker in out2:
                    code = marker.lower()
                    break
            _audit_identity_admin("speaker_sync_failed", speaker_id=speaker["id"], enable=enable, status=code)
            return False, {"ok": False, "status": code, "error": f"Синхронизация не подтверждена (изменения откачены): {code}"}

        _audit_identity_admin("speaker_sync_ok", speaker_id=speaker["id"], enable=enable, bridge_version=bver)
        return True, {
            "ok": True,
            "status": "ok",
            "id": speaker["id"],
            "speaker_id": updated.get("speaker_id", ""),
            "bridge_version": _sanitize_prompt_label(bver, 64),
            "forward_mcp_headers": bool(enable),
            "forward_mcp_servers": list(updated.get("forward_mcp_servers") or []),
            "profiles_count": len(new_profiles),
        }
    finally:
        lock.release()


def parse_env(text):
    data = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def dump_env(data):
    lines = []
    for k, v in data.items():
        v_str = str(v).replace("\n", "").replace("\r", "")
        lines.append(f"{k}={v_str}")
    return "\n".join(lines) + "\n"


def mask_key(key):
    if not key:
        return ""
    if len(key) <= 10:
        return "***"
    return f"{key[:8]}...{key[-4:]}"


def get_speaker_state(speaker):
    cmd = (
        "sh /data/opt/quasar-bridge/app/control.sh status 2>&1 || echo 'STATUS_STOPPED'; "
        "echo '===CONFIG==='; cat /data/opt/quasar-bridge/config.json 2>/dev/null || echo '{}'; "
        "echo '===ENV==='; cat /data/opt/quasar-bridge/runtime.env 2>/dev/null || echo ''; "
        "echo '===VER==='; cat /system/vendor/quasar/version_full 2>/dev/null || echo ''; "
        "echo '===BRIDGE_VER==='; /data/opt/quasar-bridge/app/bin/quasar-bridge -v 2>/dev/null || echo ''"
    )
    rc, out, err = ssh_run(speaker, cmd, timeout=10)
    if rc != 0 and "STATUS_STOPPED" not in out:
        return {
            "online": False,
            "error": err or out or "SSH недоступен",
            "music_provider": speaker.get("music_provider", "yandex_music"),
            "ma_player_id": speaker.get("ma_player_id", ""),
            "ma_player_name": speaker.get("ma_player_name", ""),
            "ha_entity_id": speaker.get("ha_entity_id", ""),
        }

    parts = out.split("===CONFIG===")
    status_line = parts[0].strip()
    rest = parts[1] if len(parts) > 1 else "{}"
    cfg_parts = rest.split("===ENV===")
    cfg_raw = cfg_parts[0].strip()
    rest2 = cfg_parts[1] if len(cfg_parts) > 1 else ""
    env_parts = rest2.split("===VER===")
    env_raw = env_parts[0].strip()
    rest3 = env_parts[1] if len(env_parts) > 1 else ""
    ver_parts = rest3.split("===BRIDGE_VER===")
    ver = ver_parts[0].strip()
    bridge_ver = ver_parts[1].strip() if len(ver_parts) > 1 else ""

    try:
        cfg = json.loads(cfg_raw)
    except Exception:
        cfg = {}
    env = parse_env(env_raw)
    healthy = "Bridge healthy" in status_line

    # Extract explicit trigger phrases
    triggers = list(cfg.get("llm_strip_prefixes", []))
    diag = cfg.get("diagnostics", {})

    # Extract room hint if present
    prompt = cfg.get("llm_system_prompt", "")
    room_match = re.search(r"Ты находишься в комнате «([^»]+)»", prompt)
    room_name = room_match.group(1) if room_match else ""
    has_ma_rule = any(
        isinstance(r, dict) and r.get("name") == MA_MUSIC_RULE_NAME
        for r in (cfg.get("routing", {}).get("rules") or [])
    )
    music_provider = speaker.get("music_provider") or ("music_assistant" if has_ma_rule else "yandex_music")

    return {
        "online": True,
        "healthy": healthy,
        "status_text": status_line.splitlines()[-1] if status_line else "",
        "firmware": ver,
        "bridge_version": bridge_ver,
        "identity_capable": _supports_identity_forwarding(bridge_ver),
        "mode": cfg.get("mode", "hybrid"),
        "music_provider": music_provider,
        "ma_player_id": speaker.get("ma_player_id", ""),
        "ma_player_name": speaker.get("ma_player_name", ""),
        "ha_entity_id": speaker.get("ha_entity_id", ""),
        "base_url": env.get("QUASAR_LLM_BASE_URL") or cfg.get("llm_base_url", ""),
        "model": env.get("QUASAR_LLM_MODEL") or cfg.get("llm_model", ""),
        "api": env.get("QUASAR_LLM_API") or cfg.get("llm_api", "chat_completions"),
        "api_key_masked": mask_key(env.get("QUASAR_LLM_API_KEY", "")),
        "has_api_key": bool(env.get("QUASAR_LLM_API_KEY")),
        "system_prompt": prompt,
        "room_name": room_name,
        "max_output_tokens": cfg.get("llm_max_output_tokens", 1024),
        "listen_after_reply": cfg.get("listen_after_reply", True),
        "diagnostics_network": bool(diag.get("network_access", False)),
        "diagnostics_port": diag.get("port", 2704),
        "triggers": triggers,
    }


def save_speaker_config(speaker, payload):
    # Read existing config.json and runtime.env first so we preserve unknown fields
    cmd = (
        "cat /data/opt/quasar-bridge/config.json 2>/dev/null || echo '{}'; "
        "echo '===ENV==='; cat /data/opt/quasar-bridge/runtime.env 2>/dev/null || echo ''"
    )
    rc, out, err = ssh_run(speaker, cmd, timeout=10)
    if rc != 0:
        return False, f"Ошибка чтения конфига: {err or out}"

    cfg_raw, env_raw = (out.split("===ENV===", 1) + [""])[:2]
    try:
        cfg = json.loads(cfg_raw.strip())
    except Exception:
        return False, "Повреждённый config.json на колонке"
    env = parse_env(env_raw)

    mode = payload.get("mode", cfg.get("mode", "hybrid"))
    base_url = (payload.get("base_url") or "").strip()
    model = (payload.get("model") or "").strip()
    api = (payload.get("api") or "chat_completions").strip()
    api_key = (payload.get("api_key") or "").strip()
    system_prompt = payload.get("system_prompt", "")
    if "room_name" in payload:
        room_name = (payload.get("room_name") or "").strip()
        # Strip any existing room hint sentence before re-adding
        system_prompt = re.sub(
            r"Ты находишься в комнате «[^»]+»\.\s*(?:Если пользователь не назвал комнату[^.]*\.\s*)?",
            "",
            system_prompt,
        ).lstrip()
        if room_name:
            hint = (
                f"Ты находишься в комнате «{room_name}». "
                f"Если пользователь не назвал комнату (например, «включи свет», «выключи свет» или «какая температура»), "
                f"по умолчанию подразумевается комната «{room_name}». "
            )
            system_prompt = hint + system_prompt
    max_tokens = int(payload.get("max_output_tokens") or 1024)
    listen_after = bool(payload.get("listen_after_reply", True))
    diag_net = bool(payload.get("diagnostics_network", False))
    triggers = [t.strip().lower() for t in payload.get("triggers", []) if t.strip()]

    cfg["mode"] = mode
    if base_url:
        cfg["llm_base_url"] = base_url
        env["QUASAR_LLM_BASE_URL"] = base_url
    if model:
        cfg["llm_model"] = model
        env["QUASAR_LLM_MODEL"] = model
    cfg["llm_api"] = api
    env["QUASAR_LLM_API"] = api
    env["QUASAR_MODE"] = mode
    if api_key:
        env["QUASAR_LLM_API_KEY"] = api_key

    cfg["llm_system_prompt"] = system_prompt
    cfg["llm_max_output_tokens"] = max_tokens
    cfg["listen_after_reply"] = listen_after
    cfg.setdefault("diagnostics", {})["network_access"] = diag_net

    music_provider = str(payload.get("music_provider", speaker.get("music_provider", "yandex_music")) or "yandex_music").strip()
    if music_provider not in ALLOWED_MUSIC_PROVIDERS:
        return False, "Недопустимый music_provider"
    ma_player_id = str(payload.get("ma_player_id", speaker.get("ma_player_id", "")) or "").strip()
    if ma_player_id and not _MA_PLAYER_ID_RE.fullmatch(ma_player_id):
        return False, "Некорректный ma_player_id"
    ma_player_name = _sanitize_prompt_label(payload.get("ma_player_name", speaker.get("ma_player_name", "")), 64)
    ha_entity_id = str(payload.get("ha_entity_id", speaker.get("ha_entity_id", "")) or "").strip().lower()
    if ha_entity_id and not _HA_ENTITY_ID_RE.fullmatch(ha_entity_id):
        return False, "Некорректный ha_entity_id"

    if triggers:
        cfg["llm_strip_prefixes"] = triggers
        # Update explicit_llm_triggers rule while keeping other rules intact
        rules = cfg.get("routing", {}).get("rules", [])
        updated = False
        for r in rules:
            if r.get("name") in ("explicit_llm_triggers", "complex_queries"):
                r.setdefault("match", {})["contains_any"] = triggers
                updated = True
                break
        if not updated:
            rules.append({
                "name": "explicit_llm_triggers",
                "route": "llm",
                "match": {"contains_any": triggers}
            })
        cfg.setdefault("routing", {})["rules"] = rules

    cfg = apply_music_provider_to_config(
        cfg,
        music_provider=music_provider,
        ma_player_id=ma_player_id,
        ma_player_name=ma_player_name,
        speaker_name=speaker.get("name", ""),
    )

    new_cfg_json = json.dumps(cfg, ensure_ascii=False, indent=2) + "\n"
    new_env = dump_env(env)

    # Atomic remote write via temp+rename with .bak backup before mutating config.json.
    rc, _, err = ssh_run(
        speaker,
        "set -e; cp -f /data/opt/quasar-bridge/config.json /data/opt/quasar-bridge/config.json.bak; "
        "umask 077; cat > /data/opt/quasar-bridge/config.json.new; chmod 0600 /data/opt/quasar-bridge/config.json.new; "
        "mv -f /data/opt/quasar-bridge/config.json.new /data/opt/quasar-bridge/config.json",
        stdin_data=new_cfg_json,
    )
    if rc != 0:
        return False, f"Ошибка записи config.json: {err}"

    rc, _, err = ssh_run(
        speaker,
        "set -e; [ -f /data/opt/quasar-bridge/runtime.env ] && cp -f /data/opt/quasar-bridge/runtime.env /data/opt/quasar-bridge/runtime.env.bak || true; "
        "umask 077; cat > /data/opt/quasar-bridge/runtime.env.new; chmod 0600 /data/opt/quasar-bridge/runtime.env.new; "
        "mv -f /data/opt/quasar-bridge/runtime.env.new /data/opt/quasar-bridge/runtime.env",
        stdin_data=new_env,
    )
    if rc != 0:
        return False, f"Ошибка записи runtime.env: {err}"

    rc, out, err = ssh_run(
        speaker,
        "sh /data/opt/quasar-bridge/app/control.sh restart 2>&1 || "
        "(mv -f /data/opt/quasar-bridge/config.json.bak /data/opt/quasar-bridge/config.json; "
        "[ -f /data/opt/quasar-bridge/runtime.env.bak ] && mv -f /data/opt/quasar-bridge/runtime.env.bak /data/opt/quasar-bridge/runtime.env || true; "
        "sh /data/opt/quasar-bridge/app/control.sh restart >/dev/null 2>&1 || true; exit 1)",
        timeout=30,
    )
    if rc != 0:
        return False, f"Конфиг не прошёл проверку (откатили назад): {out} {err}"
    update_speaker_fields(speaker["id"], {
        "music_provider": music_provider,
        "ma_player_id": ma_player_id,
        "ma_player_name": ma_player_name,
        "ha_entity_id": ha_entity_id,
    })
    save_custom_model(base_url, model, payload.get("provider_id"))
    return True, out.strip() or "Сохранено и перезапущено"


HTML_PAGE = """<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Quasar Bridge Panel</title>
<style>
  :root {
    --bg: #0f1117; --card: #171a23; --border: #262b38; --text: #e8ecf4;
    --muted: #8b95a7; --accent: #7c5cff; --accent2: #5b8cff;
    --ok: #2ecc71; --err: #ff5d6c; --warn: #f5b942; --input: #0c0e14;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0; font-family: Inter, system-ui, -apple-system, sans-serif;
    background: var(--bg); color: var(--text); line-height: 1.45;
  }
  .wrap { max-width: 1080px; margin: 0 auto; padding: 24px 16px 60px; }
  header {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
    gap: 12px; margin-bottom: 20px; padding-bottom: 16px; border-bottom: 1px solid var(--border);
  }
  h1 { margin: 0; font-size: 20px; display: flex; align-items: center; gap: 10px; }
  .badge {
    font-size: 12px; padding: 3px 9px; border-radius: 999px; font-weight: 600;
    background: rgba(124,92,255,.18); color: #b7a4ff; border: 1px solid rgba(124,92,255,.35);
  }
  .grid { display: grid; grid-template-columns: 270px 1fr; gap: 16px; }
  @media (max-width: 820px) { .grid { grid-template-columns: 1fr; } }
  .card {
    background: var(--card); border: 1px solid var(--border);
    border-radius: 14px; padding: 16px;
  }
  .speaker-item {
    padding: 12px; border-radius: 10px; border: 1px solid var(--border);
    margin-bottom: 8px; cursor: pointer; transition: .15s; background: #131620;
  }
  .speaker-item:hover { border-color: #3d455c; }
  .speaker-item.active { border-color: var(--accent); background: rgba(124,92,255,.1); }
  .speaker-name { font-weight: 600; font-size: 14px; display: flex; justify-content: space-between; align-items: center; gap: 6px; }
  .speaker-meta { color: var(--muted); font-size: 12px; margin-top: 4px; font-family: ui-monospace, monospace; }
  .dot { width: 9px; height: 9px; border-radius: 50%; display: inline-block; flex-shrink: 0; }
  .dot.ok { background: var(--ok); box-shadow: 0 0 8px rgba(46,204,113,.6); }
  .dot.err { background: var(--err); }
  .dot.wait { background: var(--warn); }
  label { display: block; font-size: 12px; color: var(--muted); margin: 12px 0 5px; font-weight: 500; }
  input, select, textarea {
    width: 100%; background: var(--input); color: var(--text);
    border: 1px solid var(--border); border-radius: 9px; padding: 9px 11px;
    font-size: 14px; font-family: inherit; outline: none;
  }
  input:focus, select:focus, textarea:focus { border-color: var(--accent); }
  textarea { min-height: 92px; resize: vertical; }
  .row { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
  @media (max-width: 600px) { .row { grid-template-columns: 1fr; } }
  .btn-row { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 16px; }
  button, a.btn {
    border: 1px solid var(--border); background: #202534; color: var(--text);
    padding: 9px 14px; border-radius: 9px; font-size: 13px; font-weight: 600;
    cursor: pointer; text-decoration: none; display: inline-flex; align-items: center; gap: 6px;
  }
  button:hover, a.btn:hover { background: #2a3145; }
  button.primary {
    background: linear-gradient(135deg, var(--accent), var(--accent2));
    border: none; color: #fff;
  }
  button.primary:hover { filter: brightness(1.08); }
  button.danger { border-color: rgba(255,93,108,.4); color: #ff8c97; }
  .chips { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 8px; }
  .chip {
    background: #1d2230; border: 1px solid var(--border); border-radius: 999px;
    padding: 4px 10px; font-size: 12px; display: inline-flex; align-items: center; gap: 6px;
  }
  .chip span.x { cursor: pointer; color: var(--muted); font-weight: bold; }
  .chip span.x:hover { color: var(--err); }
  .toggle-line { display: flex; align-items: center; gap: 8px; margin-top: 12px; font-size: 13px; }
  .toggle-line input { width: auto; }
  .toast {
    margin-top: 12px; padding: 10px 12px; border-radius: 9px; font-size: 13px; display: none;
    white-space: pre-wrap; word-break: break-word;
  }
  .toast.ok { display: block; background: rgba(46,204,113,.12); border: 1px solid rgba(46,204,113,.35); color: #8ff0b6; }
  .toast.err { display: block; background: rgba(255,93,108,.12); border: 1px solid rgba(255,93,108,.35); color: #ffa3ac; }
  pre.logs {
    background: var(--input); border: 1px solid var(--border); border-radius: 9px;
    padding: 10px; font-size: 12px; max-height: 260px; overflow: auto;
    color: #c7d1e3; margin: 12px 0 0; white-space: pre-wrap;
  }
  .section-title { font-size: 13px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: .04em; margin: 0 0 10px; }
  .add-box { margin-top: 14px; padding-top: 14px; border-top: 1px solid var(--border); }
  .hint { font-size: 12px; color: var(--muted); margin-top: 4px; }
  .status-bar { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 12px; font-size: 13px; }
  .tabs { display: flex; gap: 8px; margin-bottom: 16px; }
  .tab-btn { background: #151822; border: 1px solid var(--border); color: var(--muted); padding: 9px 16px; border-radius: 10px; font-weight: 600; cursor: pointer; }
  .tab-btn.active { background: rgba(124,92,255,.16); border-color: var(--accent); color: #fff; }
  .wave-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
  @media (max-width: 820px) { .wave-grid { grid-template-columns: 1fr; } }
  .profile-row { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }
  .profile-btn { background: #131620; border: 1px solid var(--border); color: var(--text); padding: 7px 14px; border-radius: 999px; font-size: 13px; font-weight: 600; cursor: pointer; }
  .profile-btn.active { background: linear-gradient(135deg, var(--accent), var(--accent2)); border-color: transparent; color: #fff; }
  .now-playing { background: #12151f; border: 1px solid var(--border); border-radius: 10px; padding: 12px; margin: 12px 0; }
  .queue-box { margin-top: 14px; padding-top: 12px; border-top: 1px solid var(--border); }
  .queue-list { max-height: 280px; overflow-y: auto; display: flex; flex-direction: column; gap: 5px; margin-top: 8px; }
  .q-item { display: flex; align-items: center; gap: 8px; padding: 6px 10px; border: 1px solid var(--border); border-radius: 8px; background: #131620; font-size: 13px; }
  .q-item.clickable { cursor: pointer; }
  .q-item.clickable:hover { border-color: var(--accent); background: rgba(124,92,255,.08); }
  .q-item.current { border-color: var(--accent); background: rgba(124,92,255,.14); font-weight: 600; }
  .q-item.played { opacity: 0.55; }
  .q-pos { min-width: 24px; color: var(--muted); font-size: 12px; font-variant-numeric: tabular-nums; }
  .q-main { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .q-badge { font-size: 11px; padding: 2px 7px; border-radius: 999px; border: 1px solid var(--border); color: var(--muted); white-space: nowrap; }
  .q-badge.current { border-color: var(--accent); color: #fff; background: rgba(124,92,255,.28); }
  .pl-item { display: flex; justify-content: space-between; align-items: center; gap: 8px; padding: 8px 10px; border: 1px solid var(--border); border-radius: 9px; margin-top: 6px; background: #131620; }
  .pl-item.active { border-color: var(--accent); background: rgba(124,92,255,.1); }
  .pl-meta { font-size: 12px; color: var(--muted); }
  .status-pill { font-size: 12px; padding: 3px 9px; border-radius: 999px; border: 1px solid var(--border); background: #131620; }
  .status-pill.ok { border-color: rgba(46,204,113,.45); color: #8ff0b6; }
  .status-pill.warn { border-color: rgba(245,185,66,.45); color: #ffd479; }
  .status-pill.err { border-color: rgba(255,93,108,.45); color: #ffa3ac; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>Quasar Bridge <span class="badge">Control Panel</span></h1>
    <div style="display:flex;gap:8px;align-items:center">
      <button onclick="refreshCurrentTab()">↻ Обновить</button>
    </div>
  </header>

  <div class="tabs">
    <button class="tab-btn active" id="tabBtnSpeakers" onclick="switchTab('speakers')">Колонки</button>
    <button class="tab-btn" id="tabBtnWave" onclick="switchTab('wave')">Моя волна</button>
    <button class="tab-btn" id="tabBtnIdentity" onclick="switchTab('identity')">Идентификация</button>
  </div>

  <div id="tabSpeakers" class="grid">
    <div class="card">
      <div class="section-title">Колонки</div>
      <div id="speakerList"></div>

      <div class="add-box">
        <div class="section-title">Добавить колонку</div>
        <input id="addName" placeholder="Название (напр. Миди Гостиная)" style="margin-bottom:6px">
        <div class="row" style="gap:6px">
          <input id="addHost" placeholder="IP (192.168.100.224)">
          <input id="addPort" type="number" value="2222" placeholder="Порт">
        </div>
        <div class="btn-row" style="margin-top:8px">
          <button onclick="addSpeaker()" style="width:100%;justify-content:center">+ Добавить</button>
        </div>
      </div>
    </div>

    <div class="card" id="mainPanel">
      <div id="emptyState" style="color:var(--muted);padding:30px 0;text-align:center">Выберите колонку слева</div>
      <div id="editor" style="display:none">
        <div class="status-bar">
          <span class="dot wait" id="stDot"></span>
          <strong id="stName">—</strong>
          <span class="badge" id="stStatus">загрузка...</span>
          <span class="hint" id="stFw" style="margin:0"></span>
        </div>

        <div class="row">
          <div>
            <label>Режим работы</label>
            <select id="fMode">
              <option value="hybrid">hybrid (Алиса + ИИ)</option>
              <option value="observe">observe (только наблюдение / Алиса)</option>
            </select>
          </div>
          <div>
            <label>Провайдер (быстрый выбор)</label>
            <select id="fProvider" onchange="applyProviderPreset()"></select>
          </div>
        </div>

        <div class="row">
          <div>
            <label>Base URL (OpenAI-совместимый)</label>
            <input id="fBaseUrl" placeholder="https://openrouter.ai/api/v1">
          </div>
          <div>
            <label>Модель</label>
            <input id="fModel" list="modelSuggestions" placeholder="deepseek/deepseek-v4.1-flash">
            <datalist id="modelSuggestions"></datalist>
          </div>
        </div>

        <div class="row">
          <div>
            <label>API-ключ <span id="keyStatus" class="hint"></span></label>
            <input id="fApiKey" type="password" placeholder="Оставьте пустым, чтобы не менять">
          </div>
          <div>
            <label>Лимит токенов ответа</label>
            <input id="fMaxTokens" type="number" min="64" max="8192" value="1024">
          </div>
        </div>

        <label>Комната колонки (по умолчанию для «включи свет», «какая температура»)</label>
        <input id="fRoom" placeholder="Например: Кабинет, Гостиная, Спальня 1, Душ">

        <div class="row">
          <div>
            <label>Музыкальный провайдер</label>
            <select id="fMusicProvider" onchange="updateMusicProviderHint()">
              <option value="yandex_music">Yandex Music (облако Алисы)</option>
              <option value="music_assistant">Music Assistant (Моя волна и плейлисты)</option>
            </select>
          </div>
          <div>
            <label>Плеер Music Assistant</label>
            <select id="fMaPlayer">
              <option value="">(Авто / не выбран)</option>
            </select>
          </div>
          <div>
            <label>Сущность HA (media_player)</label>
            <select id="fHaEntity">
              <option value="">(Авто)</option>
            </select>
          </div>
        </div>
        <div class="hint" id="fMusicIdentityHint" style="margin-top:6px"></div>

        <label>Системный промпт (характер и префикс ответа)</label>
        <textarea id="fPrompt" placeholder="Ты голосовой ассистент..."></textarea>
        <div class="btn-row" style="margin-top:6px">
          <button onclick="setPrefix('На связи Дипсик.')">Префикс «На связи Дипсик.»</button>
          <button onclick="setPrefix('На связи Джемини.')">Префикс «На связи Джемини.»</button>
          <button onclick="setPrefix('')">Без префикса</button>
        </div>

        <label>Фразы активации ИИ</label>
        <div style="display:flex;gap:8px">
          <input id="newTrigger" placeholder="Например: спроси джемини" onkeydown="if(event.key==='Enter'){addTrigger();event.preventDefault();}">
          <button onclick="addTrigger()">Добавить</button>
        </div>
        <div class="chips" id="triggerChips"></div>

        <div class="toggle-line">
          <input type="checkbox" id="fListenAfter">
          <label for="fListenAfter" style="margin:0;color:var(--text)">Слушать продолжение диалога после ответа ИИ</label>
        </div>
        <div class="toggle-line">
          <input type="checkbox" id="fDiagNet">
          <label for="fDiagNet" style="margin:0;color:var(--text)">Открыть страницу диагностики (:2704) в локальной сети</label>
        </div>

        <div class="btn-row">
          <button class="primary" onclick="saveConfig()">💾 Сохранить и перезапустить</button>
          <button onclick="doAction('check-backends')">🧪 Проверить LLM</button>
          <button onclick="doAction('restart')">↻ Перезапустить мост</button>
          <button onclick="loadLogs()">📄 Логи</button>
          <a class="btn" id="diagLink" href="#" target="_blank" style="display:none">🩺 Диагностика :2704</a>
          <button class="danger" onclick="if(confirm('Удалить колонку из панели? (на самой колонке ничего не изменится)')) removeSpeaker()">Удалить из списка</button>
        </div>

        <div id="toast" class="toast"></div>
        <pre id="logsBox" class="logs" style="display:none"></pre>
      </div>
    </div>
  </div>

  <div id="tabWave" style="display:none">
    <div class="card" style="margin-bottom:16px">
      <div class="status-bar" style="justify-content:space-between">
        <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center">
          <strong style="font-size:15px">Моя волна</strong>
          <span class="status-pill" id="wMaPill">MA: проверка...</span>
          <span class="status-pill ok" id="wLfmPill">Подбор: Deezer + ListenBrainz</span>
          <span class="status-pill" id="wFavSyncPill">Избранное MA: —</span>
        </div>
        <span class="hint" id="wStatsLine" style="margin:0"></span>
      </div>

      <label>Профиль семьи</label>
      <div class="profile-row" id="wProfileRow"></div>

      <div class="row">
        <div>
          <label>Колонка / плеер Music Assistant</label>
          <select id="wPlayer" onchange="onWavePlayerChange()"></select>
        </div>
        <div>
          <label>Настроение / тег (необязательно)</label>
          <input id="wMood" placeholder="например: chill, rock, focus, energetic">
        </div>
      </div>

      <label>Seed-артист или «Артист - Трек» (необязательно)</label>
      <input id="wSeed" placeholder="например: Radiohead или Kino - Gruppa Krovi">

      <div class="now-playing">
        <div class="hint" style="margin:0">Текущий трек</div>
        <div id="wCurrentTrack" style="font-size:15px;font-weight:600;margin-top:4px">—</div>
        <div id="wCurrentMeta" class="pl-meta" style="margin-top:2px"></div>
      </div>

      <div class="btn-row">
        <button class="primary" onclick="waveStart()">▶ Запустить волну</button>
        <button onclick="waveNext()">⏭ Следующий</button>
        <button id="wLikeBtn" onclick="waveFeedback('like')">👍 Лайк</button>
        <button id="wDislikeBtn" class="danger" onclick="waveFeedback('dislike')">👎 Дизлайк</button>
        <button id="wAddPlBtn" onclick="waveAddCurrentToPlaylist()">+ В выбранный плейлист</button>
        <button id="wSyncFavBtn" onclick="waveSyncFavorites()">↻ Синхронизировать ❤️</button>
      </div>
      <div id="wToast" class="toast"></div>
      <div class="queue-box">
        <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
          <div class="hint" style="margin:0;font-weight:600;color:var(--text)">Очередь воспроизведения</div>
          <span class="hint" id="wQueueMeta" style="margin:0">—</span>
        </div>
        <div id="wQueueList" class="queue-list"></div>
      </div>
    </div>

    <div class="wave-grid">
      <div class="card">
        <div class="section-title">Локальные плейлисты</div>
        <div style="display:flex;gap:8px;margin-bottom:8px">
          <input id="wNewPlName" placeholder="Новый плейлист">
          <button onclick="waveCreatePlaylist()">Создать</button>
        </div>
        <div id="wPlaylistList"></div>
        <div id="wPlaylistItemsBox" style="margin-top:14px;display:none">
          <div class="section-title" id="wPlaylistItemsTitle">Треки</div>
          <div id="wPlaylistItems"></div>
        </div>
      </div>

      <div class="card">
        <div class="section-title">Настройки волны</div>
        <label>MA URL</label>
        <input id="wCfgMaUrl" placeholder="http://192.168.100.5:8095">
        <label>MA Token <span id="wCfgMaTokenStatus" class="hint"></span></label>
        <input id="wCfgMaToken" type="password" placeholder="Оставьте пустым, чтобы не менять">
        <div class="hint">При смене адреса/порта MA старый токен сбрасывается автоматически.</div>
        <label>Last.fm API Key <span class="hint">(необязательно; по умолчанию работают Deezer + ListenBrainz)</span> <span id="wCfgLfmStatus" class="hint"></span></label>
        <input id="wCfgLfmKey" type="password" placeholder="Можно оставить пустым — новые ключи Last.fm требуют Pro">
        <div class="hint">Без ключа автоматически используются бесплатные Deezer Public API и ListenBrainz/MusicBrainz.</div>
        <div class="row">
          <div>
            <label>Профиль для избранного MA (❤️)</label>
            <select id="wCfgFavProfile"></select>
          </div>
          <div>
            <label>Интервал синхр. MA, сек (0 = realtime)</label>
            <input id="wCfgSyncInterval" type="number" min="0" max="3600" value="300">
          </div>
        </div>
        <div class="btn-row">
          <button class="primary" onclick="waveSaveSettings()">💾 Сохранить настройки</button>
          <button onclick="waveClearToken()">Очистить MA Token</button>
          <button onclick="waveClearLfm()">Очистить Last.fm Key</button>
        </div>
      </div>
    </div>
  </div>

  <div id="tabIdentity" style="display:none">
    <div id="idToast" class="toast" style="margin-bottom:12px"></div>

    <div class="card" style="margin-bottom:16px">
      <div class="status-bar" style="justify-content:space-between">
        <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center">
          <strong style="font-size:15px">Сопоставление профилей</strong>
          <span class="status-pill" id="idHmacPill">HMAC: —</span>
          <span class="status-pill" id="idMapCountPill">Связей: 0</span>
        </div>
        <button onclick="idRefreshAll()">↻ Обновить</button>
      </div>
      <div class="hint" style="margin-bottom:10px">
        Неопознанный голос, низкая уверенность или неизвестный <code>mcp_user_id</code> всегда используют профиль <strong>«Дом»</strong>.
      </div>
      <div id="idMapList"></div>
      <div class="row" style="margin-top:12px;align-items:end">
        <div>
          <label>mcp_user_id (из колонки, A-Za-z0-9_-)</label>
          <input id="idNewUid" placeholder="например: u_vitaly">
        </div>
        <div>
          <label>Локальный профиль</label>
          <select id="idNewProfile"></select>
        </div>
      </div>
      <div class="btn-row" style="margin-top:10px">
        <button class="primary" onclick="idSaveMapEntry()">+ Сохранить связь</button>
      </div>
      <div class="add-box">
        <div class="section-title">Пользователи Music Assistant</div>
        <div id="idMaUsersBox" class="hint">Загрузка...</div>
      </div>
    </div>

    <div class="card" style="margin-bottom:16px">
      <div class="status-bar" style="justify-content:space-between">
        <strong style="font-size:15px">Колонки: ключ HMAC и проброс личности</strong>
        <button onclick="idLoadSpeakers()">↻ Опросить колонки</button>
      </div>
      <div class="hint" style="margin-bottom:10px">
        Сырые биометрические ID и HMAC-ключ не передаются в браузер. Ключ обновляется через SSH stdin.
        Синхронизация доступна только для <code>quasar-bridge 0.8.2-id3+</code>.
        Отключение проброса выключает заголовки, но оставляет HMAC-ключ на колонке для повторного включения.
      </div>
      <div id="idSpeakersList" class="hint">Нажмите «Опросить колонки» для загрузки статуса.</div>
    </div>

    <div class="card">
      <div class="status-bar" style="justify-content:space-between">
        <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center">
          <strong style="font-size:15px">Токены пользователей Music Assistant (LLAT)</strong>
          <span class="status-pill" id="idTokOriginPill">Origin: —</span>
          <span class="status-pill warn" id="idTokTlsWarn" style="display:none">HTTP без TLS</span>
        </div>
      </div>
      <div class="hint" style="margin-bottom:8px">
        Значения токенов никогда не возвращаются из сервера. Пустое поле при сохранении оставляет текущий токен без изменений.
        Origin жёстко привязан к адресу Music Assistant из вкладки «Моя волна».
      </div>
      <div id="idTokMismatchWarn" class="toast err" style="margin-bottom:10px;display:none">
        Origin в файле токенов не совпадает с текущим адресом Music Assistant — сохраните токены заново.
      </div>
      <label>Origin Music Assistant</label>
      <input id="idTokOrigin" readonly>
      <div id="idMaTokensList" style="margin-top:10px"></div>
      <div class="btn-row">
        <button class="primary" onclick="idSaveMaTokens()">💾 Сохранить токены</button>
      </div>
    </div>
  </div>
</div>

<script>
let speakers = [];
let providers = [];
let maPlayersList = [];
let currentId = null;
let currentBridgeInfo = {bridge_version: '', identity_capable: false};
let triggers = [];

function updateMusicProviderHint() {
  const mp = document.getElementById('fMusicProvider').value;
  const el = document.getElementById('fMusicIdentityHint');
  if (mp !== 'music_assistant') {
    el.textContent = 'Запросы музыки идут напрямую в облако Алисы.';
    return;
  }
  if (currentBridgeInfo.identity_capable) {
    el.textContent = `quasar-bridge ${currentBridgeInfo.bridge_version}: поддержка проброса голосовой личности активна (HMAC).`;
  } else {
    const verLabel = currentBridgeInfo.bridge_version || 'не определена';
    el.textContent = `Внимание: версия моста ${verLabel} (нужна 0.8.2-id3+ для проброса личности). Пока используется общий профиль «Дом».`;
  }
}

async function loadMaPlayersForEditor(selectedId) {
  const sel = document.getElementById('fMaPlayer');
  try {
    if (!maPlayersList.length) {
      const st = await api('/api/wave/status?probe=1');
      maPlayersList = st.players || [];
    }
  } catch (_) {}
  const opts = ['<option value="">(Авто / не выбран)</option>'];
  for (const p of maPlayersList) {
    const label = String(p.name || p.player_id || '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
    const pid = String(p.player_id || '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
    opts.push(`<option value="${pid}" data-name="${label}">${label}</option>`);
  }
  sel.innerHTML = opts.join('');
  sel.value = selectedId || '';
}

let haMediaPlayersList = [];
async function loadHaEntitiesForEditor(selectedId) {
  const sel = document.getElementById('fHaEntity');
  if (!sel) return;
  try {
    if (!haMediaPlayersList.length) {
      const res = await api('/api/ha/media_players');
      haMediaPlayersList = res.entities || [];
    }
  } catch (_) {}
  const esc = s => String(s || '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  const opts = ['<option value="">(Авто)</option>'];
  const seen = new Set(['']);
  for (const e of haMediaPlayersList) {
    const eid = String(e.entity_id || '').trim().toLowerCase();
    if (!eid || seen.has(eid)) continue;
    seen.add(eid);
    const label = e.name ? `${e.name} (${eid})` : eid;
    opts.push(`<option value="${esc(eid)}">${esc(label)}</option>`);
  }
  const cur = String(selectedId || '').trim().toLowerCase();
  if (cur && !seen.has(cur)) {
    opts.push(`<option value="${esc(cur)}">${esc(cur)}</option>`);
  }
  sel.innerHTML = opts.join('');
  sel.value = cur;
}

function toast(msg, ok=true) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.className = 'toast ' + (ok ? 'ok' : 'err');
}

function clearToast() {
  const el = document.getElementById('toast');
  el.className = 'toast';
  el.textContent = '';
}

async function api(url, opts={}) {
  const res = await fetch(url.startsWith('/') ? '.' + url : url, opts);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(data.error || ('HTTP ' + res.status));
    err.status = res.status;
    err.data = data;
    throw err;
  }
  return data;
}

async function refreshAll() {
  const data = await api('/api/speakers');
  speakers = data.speakers || [];
  providers = data.providers || [];
  fillProviders();
  renderList();
  if (!currentId && speakers.length) currentId = speakers[0].id;
  if (currentId) selectSpeaker(currentId);
}

function fillProviders() {
  const sel = document.getElementById('fProvider');
  sel.innerHTML = providers.map(p => `<option value="${p.id}">${p.name}</option>`).join('');
}

function applyProviderPreset() {
  const id = document.getElementById('fProvider').value;
  const p = providers.find(x => x.id === id);
  if (!p) return;
  if (p.base_url) document.getElementById('fBaseUrl').value = p.base_url;
  const dl = document.getElementById('modelSuggestions');
  dl.innerHTML = (p.models || []).map(m => `<option value="${m}">`).join('');
  if (p.models && p.models.length && !document.getElementById('fModel').value) {
    document.getElementById('fModel').value = p.models[0];
  }
}

function renderList() {
  const box = document.getElementById('speakerList');
  if (!speakers.length) { box.innerHTML = '<div class="hint">Нет колонок</div>'; return; }
  box.innerHTML = speakers.map(s => `
    <div class="speaker-item ${s.id === currentId ? 'active' : ''}" onclick="selectSpeaker('${s.id}')">
      <div class="speaker-name">
        <span>${s.name}</span>
        <span style="display:flex;align-items:center;gap:5px">
          <span class="status-pill" style="font-size:10px;padding:1px 6px">${s.music_provider === 'music_assistant' ? 'MA' : 'YM'}</span>
          <span class="dot ${s.id === currentId ? 'wait' : 'wait'}" id="dot-${s.id}"></span>
        </span>
      </div>
      <div class="speaker-meta">${s.host}:${s.port}</div>
    </div>
  `).join('');
}

function renderTriggers() {
  const box = document.getElementById('triggerChips');
  box.innerHTML = triggers.map((t, i) => `
    <div class="chip">${t}<span class="x" onclick="triggers.splice(${i},1);renderTriggers()">×</span></div>
  `).join('');
}

function addTrigger() {
  const inp = document.getElementById('newTrigger');
  const val = inp.value.trim().toLowerCase();
  if (val && !triggers.includes(val)) {
    triggers.push(val);
    renderTriggers();
  }
  inp.value = '';
}

function setPrefix(prefix) {
  let p = document.getElementById('fPrompt').value;
  p = p.replace(/Всегда начинай каждый свой ответ ровно с фразы: «[^»]+» и затем /g, '');
  p = p.replace(/^Ты голосовой ассистент на умной колонке\\.\\s*/i, '');
  if (prefix) {
    p = `Ты голосовой ассистент на умной колонке. Всегда начинай каждый свой ответ ровно с фразы: «${prefix}» и затем ` + (p ? p.charAt(0).toLowerCase() + p.slice(1) : 'отвечай по-русски, кратко (обычно 1–3 предложения), простым разговорным текстом без markdown, звёздочек, списков и ссылок.');
  } else {
    p = `Ты голосовой ассистент на умной колонке. ` + (p || 'Отвечай по-русски, кратко (обычно 1–3 предложения), простым разговорным текстом без markdown, звёздочек, списков и ссылок.');
  }
  document.getElementById('fPrompt').value = p;
}

async function selectSpeaker(id) {
  currentId = id;
  clearToast();
  document.getElementById('logsBox').style.display = 'none';
  renderList();
  const s = speakers.find(x => x.id === id);
  if (!s) return;
  document.getElementById('emptyState').style.display = 'none';
  document.getElementById('editor').style.display = 'block';
  document.getElementById('stName').textContent = s.name;
  document.getElementById('stStatus').textContent = 'загрузка...';
  document.getElementById('stDot').className = 'dot wait';
  document.getElementById('stFw').textContent = '';

  try {
    const st = await api('/api/speakers/' + encodeURIComponent(id) + '/state');
    if (!st.online) {
      document.getElementById('stDot').className = 'dot err';
      document.getElementById('dot-' + id).className = 'dot err';
      document.getElementById('stStatus').textContent = 'офлайн';
      toast(st.error || 'SSH недоступен', false);
      return;
    }
    document.getElementById('stDot').className = 'dot ' + (st.healthy ? 'ok' : 'err');
    document.getElementById('dot-' + id).className = 'dot ' + (st.healthy ? 'ok' : 'err');
    document.getElementById('stStatus').textContent = st.healthy ? 'работает' : 'остановлен';
    document.getElementById('stFw').textContent = st.firmware ? ('прошивка ' + st.firmware) : '';
    document.getElementById('fMode').value = st.mode || 'hybrid';
    document.getElementById('fBaseUrl').value = st.base_url || '';
    document.getElementById('fModel').value = st.model || '';
    document.getElementById('fApiKey').value = '';
    document.getElementById('keyStatus').textContent = st.has_api_key ? `(сейчас: ${st.api_key_masked})` : '(не задан)';
    document.getElementById('fMaxTokens').value = st.max_output_tokens || 1024;
    document.getElementById('fRoom').value = st.room_name || '';
    document.getElementById('fMusicProvider').value = st.music_provider || s.music_provider || 'yandex_music';
    currentBridgeInfo = {bridge_version: st.bridge_version || '', identity_capable: !!st.identity_capable};
    await loadMaPlayersForEditor(st.ma_player_id || s.ma_player_id || '');
    await loadHaEntitiesForEditor(st.ha_entity_id || s.ha_entity_id || '');
    updateMusicProviderHint();
    document.getElementById('fPrompt').value = st.system_prompt || '';
    document.getElementById('fListenAfter').checked = !!st.listen_after_reply;
    document.getElementById('fDiagNet').checked = !!st.diagnostics_network;
    triggers = st.triggers || [];
    renderTriggers();

    const p = providers.find(x => x.base_url && st.base_url && st.base_url.startsWith(x.base_url));
    document.getElementById('fProvider').value = p ? p.id : 'custom';
    const dl = document.getElementById('modelSuggestions');
    dl.innerHTML = ((p && p.models) || []).map(m => `<option value="${m}">`).join('');

    const diagLink = document.getElementById('diagLink');
    if (st.diagnostics_network) {
      diagLink.href = `http://${s.host}:${st.diagnostics_port || 2704}/diagnostics/`;
      diagLink.style.display = 'inline-flex';
    } else {
      diagLink.style.display = 'none';
    }
  } catch (e) {
    toast(e.message, false);
  }
}

async function saveConfig() {
  if (!currentId) return;
  toast('Сохраняю и перезапускаю мост...', true);
  try {
    const maSel = document.getElementById('fMaPlayer');
    const maOpt = maSel.options[maSel.selectedIndex];
    const payload = {
      provider_id: document.getElementById('fProvider').value,
      mode: document.getElementById('fMode').value,
      music_provider: document.getElementById('fMusicProvider').value,
      ma_player_id: maSel.value || '',
      ma_player_name: (maOpt && maOpt.getAttribute('data-name')) || '',
      ha_entity_id: (document.getElementById('fHaEntity') ? document.getElementById('fHaEntity').value : '') || '',
      base_url: document.getElementById('fBaseUrl').value,
      model: document.getElementById('fModel').value,
      api_key: document.getElementById('fApiKey').value,
      max_output_tokens: parseInt(document.getElementById('fMaxTokens').value || '1024', 10),
      room_name: document.getElementById('fRoom').value,
      system_prompt: document.getElementById('fPrompt').value,
      listen_after_reply: document.getElementById('fListenAfter').checked,
      diagnostics_network: document.getElementById('fDiagNet').checked,
      triggers: triggers
    };
    const res = await api('/api/speakers/' + encodeURIComponent(currentId) + '/config', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload)
    });
    toast(res.message || 'Сохранено!', true);
    try {
      const data = await api('/api/speakers');
      speakers = data.speakers || speakers;
      providers = data.providers || providers;
      renderList();
    } catch (_) {}
    selectSpeaker(currentId);
  } catch (e) {
    toast(e.message, false);
  }
}

async function doAction(action) {
  if (!currentId) return;
  toast('Выполняю ' + action + '...', true);
  try {
    const res = await api('/api/speakers/' + encodeURIComponent(currentId) + '/action', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action})
    });
    toast(res.output || 'Готово', res.ok !== false);
    if (action === 'restart') selectSpeaker(currentId);
  } catch (e) {
    toast(e.message, false);
  }
}

async function loadLogs() {
  if (!currentId) return;
  const box = document.getElementById('logsBox');
  box.style.display = 'block';
  box.textContent = 'Загрузка логов...';
  try {
    const res = await api('/api/speakers/' + encodeURIComponent(currentId) + '/logs');
    box.textContent = res.logs || '(пусто)';
    box.scrollTop = box.scrollHeight;
  } catch (e) {
    box.textContent = 'Ошибка: ' + e.message;
  }
}

async function addSpeaker() {
  const name = document.getElementById('addName').value.trim();
  const host = document.getElementById('addHost').value.trim();
  const port = parseInt(document.getElementById('addPort').value || '2222', 10);
  if (!name || !host) { toast('Укажите название и IP колонки', false); return; }
  try {
    const res = await api('/api/speakers', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({name, host, port})
    });
    document.getElementById('addName').value = '';
    document.getElementById('addHost').value = '';
    currentId = res.id;
    refreshAll();
  } catch (e) {
    toast(e.message, false);
  }
}

async function removeSpeaker() {
  if (!currentId) return;
  await api('/api/speakers/' + encodeURIComponent(currentId), {method: 'DELETE'});
  currentId = null;
  document.getElementById('editor').style.display = 'none';
  document.getElementById('emptyState').style.display = 'block';
  refreshAll();
}

refreshAll();

let activeTab = 'speakers';
let waveState = {
  profiles: [],
  players: [],
  playlists: [],
  selectedProfile: 'Дом',
  selectedPlaylistId: null,
  selectedPlayerId: '',
  currentTrack: null,
  maStatus: 'unknown',
  liveSource: 'none',
  pollTimer: null,
  pollDelay: 5000,
  refreshInFlight: false,
  refreshSeq: 0,
  abortCtrl: null,
};

function stopWavePolling() {
  if (waveState.pollTimer) {
    clearTimeout(waveState.pollTimer);
    waveState.pollTimer = null;
  }
}

function scheduleWavePolling(delayMs) {
  stopWavePolling();
  if (activeTab !== 'wave') return;
  waveState.pollDelay = delayMs;
  waveState.pollTimer = setTimeout(() => {
    waveState.pollTimer = null;
    if (activeTab !== 'wave') return;
    if (document.hidden) {
      scheduleWavePolling(5000);
      return;
    }
    waveRefreshStatus({force: false});
  }, delayMs);
}

document.addEventListener('visibilitychange', () => {
  if (!document.hidden && activeTab === 'wave') {
    waveRefreshStatus({force: false});
  }
});

function switchTab(tab) {
  activeTab = tab;
  document.getElementById('tabSpeakers').style.display = tab === 'speakers' ? 'grid' : 'none';
  document.getElementById('tabWave').style.display = tab === 'wave' ? 'block' : 'none';
  document.getElementById('tabIdentity').style.display = tab === 'identity' ? 'block' : 'none';
  document.getElementById('tabBtnSpeakers').className = 'tab-btn' + (tab === 'speakers' ? ' active' : '');
  document.getElementById('tabBtnWave').className = 'tab-btn' + (tab === 'wave' ? ' active' : '');
  document.getElementById('tabBtnIdentity').className = 'tab-btn' + (tab === 'identity' ? ' active' : '');
  if (tab === 'wave') {
    waveRefresh();
  } else {
    stopWavePolling();
    if (waveState.abortCtrl) { waveState.abortCtrl.abort(); waveState.abortCtrl = null; }
    waveState.refreshInFlight = false;
    if (tab === 'identity') {
      idRefreshAll();
    }
  }
}

function refreshCurrentTab() {
  if (activeTab === 'wave') waveRefresh();
  else if (activeTab === 'identity') idRefreshAll();
  else refreshAll();
}

let idState = {
  profiles: [],
  identityMap: {},
  maUsers: null,
  maTokens: null,
  speakers: [],
};

function idToast(msg, ok=true) {
  const el = document.getElementById('idToast');
  el.textContent = msg;
  el.className = 'toast ' + (ok ? 'ok' : 'err');
}

function idFillProfileSelect(selected) {
  const sel = document.getElementById('idNewProfile');
  clearChildren(sel);
  (idState.profiles || []).forEach(name => {
    const opt = document.createElement('option');
    opt.value = name;
    opt.textContent = name;
    sel.appendChild(opt);
  });
  if (selected && (idState.profiles || []).includes(selected)) sel.value = selected;
}

function idRenderMap() {
  const box = document.getElementById('idMapList');
  clearChildren(box);
  const entries = Object.entries(idState.identityMap || {});
  document.getElementById('idMapCountPill').textContent = `Связей: ${entries.length}`;
  if (!entries.length) {
    const h = document.createElement('div');
    h.className = 'hint';
    h.textContent = 'Связи пока не настроены — все голосовые запросы идут как «Дом».';
    box.appendChild(h);
    return;
  }
  entries.forEach(([uid, prof]) => {
    const row = document.createElement('div');
    row.className = 'pl-item';
    const txt = document.createElement('div');
    txt.style.fontSize = '13px';
    txt.textContent = `${uid} → ${prof}`;
    const del = document.createElement('button');
    del.className = 'danger';
    del.textContent = 'Удалить';
    del.style.padding = '4px 10px';
    del.addEventListener('click', () => idDeleteMapEntry(uid));
    row.appendChild(txt);
    row.appendChild(del);
    box.appendChild(row);
  });
}

function idRenderMaUsers() {
  const box = document.getElementById('idMaUsersBox');
  clearChildren(box);
  const mu = idState.maUsers || {};
  if (!mu.available) {
    box.className = 'hint';
    box.textContent = `Автозагрузка пользователей MA недоступна (${mu.status || 'не поддерживается'}) — настройте соответствие вручную по именам профилей и токенам ниже.`;
    return;
  }
  const users = mu.users || [];
  if (!users.length) {
    box.className = 'hint';
    box.textContent = 'Music Assistant вернул пустой список пользователей.';
    return;
  }
  box.className = '';
  users.forEach(u => {
    const chip = document.createElement('span');
    chip.className = 'status-pill';
    chip.style.marginRight = '6px';
    chip.style.marginBottom = '6px';
    chip.style.display = 'inline-block';
    const label = u.display_name || u.username || u.user_id || '?';
    chip.textContent = u.role ? `${label} (${u.role})` : label;
    box.appendChild(chip);
  });
}

function idRenderMaTokens() {
  const info = idState.maTokens || {};
  const originEl = document.getElementById('idTokOrigin');
  originEl.value = info.origin || '';
  const pill = document.getElementById('idTokOriginPill');
  pill.textContent = info.origin ? `Origin: ${info.origin}` : 'Origin: не задан';
  pill.className = 'status-pill ' + (info.origin_matches || info.status === 'missing' ? 'ok' : 'warn');
  document.getElementById('idTokTlsWarn').style.display = (info.origin && !info.tls_transport) ? 'inline-block' : 'none';
  document.getElementById('idTokMismatchWarn').style.display = (info.file_origin && !info.origin_matches) ? 'block' : 'none';

  const box = document.getElementById('idMaTokensList');
  clearChildren(box);
  const flags = info.configured_profiles || {};
  (idState.profiles || []).forEach(name => {
    const row = document.createElement('div');
    row.className = 'pl-item';
    row.style.flexWrap = 'wrap';
    const left = document.createElement('div');
    left.style.minWidth = '170px';
    const title = document.createElement('div');
    title.style.fontWeight = '600';
    title.style.fontSize = '13px';
    title.textContent = name === 'Дом' ? 'Дом (fallback)' : name;
    const status = document.createElement('span');
    const configured = !!flags[name];
    status.className = 'status-pill ' + (configured ? 'ok' : 'warn');
    status.style.fontSize = '11px';
    status.style.display = 'inline-block';
    status.style.marginTop = '4px';
    status.textContent = configured ? 'настроен' : 'shared_fallback';
    left.appendChild(title);
    left.appendChild(status);

    const inp = document.createElement('input');
    inp.type = 'password';
    inp.autocomplete = 'new-password';
    inp.placeholder = configured ? 'Оставьте пустым, чтобы не менять' : 'Вставьте LLAT пользователя MA';
    inp.style.flex = '1';
    inp.style.minWidth = '200px';
    inp.dataset.profile = name;
    inp.className = 'id-ma-tok-input';

    const btns = document.createElement('div');
    btns.style.display = 'flex';
    btns.style.gap = '6px';
    const testBtn = document.createElement('button');
    testBtn.textContent = 'Проверить';
    testBtn.disabled = !configured;
    testBtn.addEventListener('click', () => idTestMaToken(name));
    const delBtn = document.createElement('button');
    delBtn.className = 'danger';
    delBtn.textContent = 'Удалить';
    delBtn.disabled = !configured;
    delBtn.addEventListener('click', () => idDeleteMaToken(name));
    btns.appendChild(testBtn);
    btns.appendChild(delBtn);

    row.appendChild(left);
    row.appendChild(inp);
    row.appendChild(btns);
    box.appendChild(row);
  });
}

function idRenderSpeakers() {
  const box = document.getElementById('idSpeakersList');
  clearChildren(box);
  const list = idState.speakers || [];
  if (!list.length) {
    box.className = 'hint';
    box.textContent = 'Нет данных — нажмите «Опросить колонки».';
    return;
  }
  box.className = '';
  list.forEach(sp => {
    const card = document.createElement('div');
    card.className = 'now-playing';
    const hdr = document.createElement('div');
    hdr.className = 'status-bar';
    hdr.style.justifyContent = 'space-between';
    const left = document.createElement('div');
    left.style.display = 'flex';
    left.style.flexWrap = 'wrap';
    left.style.gap = '6px';
    left.style.alignItems = 'center';
    const nm = document.createElement('strong');
    nm.textContent = sp.name;
    left.appendChild(nm);
    const meta = document.createElement('span');
    meta.className = 'hint';
    meta.style.margin = '0';
    meta.textContent = `${sp.host}:${sp.port}`;
    left.appendChild(meta);
    const verPill = document.createElement('span');
    verPill.className = 'status-pill ' + (sp.online ? (sp.identity_capable ? 'ok' : 'warn') : 'err');
    verPill.textContent = sp.online ? (sp.bridge_version || 'версия?') : 'офлайн';
    left.appendChild(verPill);
    if (sp.online) {
      const fwdPill = document.createElement('span');
      fwdPill.className = 'status-pill ' + (sp.forward_mcp_headers ? 'ok' : '');
      fwdPill.textContent = sp.forward_mcp_headers ? 'проброс: ВКЛ' : 'проброс: ВЫКЛ';
      left.appendChild(fwdPill);
    }
    hdr.appendChild(left);
    card.appendChild(hdr);

    if (!sp.online) {
      const err = document.createElement('div');
      err.className = 'hint';
      err.textContent = sp.error || 'SSH недоступен';
      card.appendChild(err);
      box.appendChild(card);
      return;
    }

    const uidInputs = [];
    const profs = sp.profiles || [];
    if (!profs.length) {
      const h = document.createElement('div');
      h.className = 'hint';
      h.textContent = sp.user_identity_present ? 'В user_identity.json нет профилей.' : 'На колонке нет user_identity.json.';
      card.appendChild(h);
    } else {
      profs.forEach(p => {
        const pr = document.createElement('div');
        pr.className = 'pl-item';
        const plabel = document.createElement('div');
        plabel.style.fontSize = '13px';
        plabel.style.flex = '1';
        plabel.textContent = `${p.name || p.profile || 'профиль'} (${p.has_biometry ? 'биометрия есть' : 'без биометрии'})`;
        const uinp = document.createElement('input');
        uinp.placeholder = 'mcp_user_id (напр. u_vitaly)';
        uinp.value = p.mcp_user_id || '';
        uinp.style.maxWidth = '200px';
        uinp.disabled = !sp.identity_capable;
        uidInputs.push({key: p.name || p.profile || p.mcp_user_id || '', inp: uinp});
        pr.appendChild(plabel);
        pr.appendChild(uinp);
        card.appendChild(pr);
      });
    }

    const btnRow = document.createElement('div');
    btnRow.className = 'btn-row';
    btnRow.style.marginTop = '10px';
    if (sp.identity_capable && sp.user_identity_present) {
      const syncBtn = document.createElement('button');
      syncBtn.className = 'primary';
      syncBtn.textContent = 'Синхронизировать ключ и включить проброс';
      syncBtn.addEventListener('click', () => {
        const overrides = {};
        uidInputs.forEach(x => { if (x.key) overrides[x.key] = x.inp.value.trim(); });
        idSyncSpeaker(sp.id, overrides);
      });
      const disBtn = document.createElement('button');
      disBtn.className = 'danger';
      disBtn.textContent = 'Отключить проброс';
      disBtn.addEventListener('click', () => idDisableSpeaker(sp.id));
      btnRow.appendChild(syncBtn);
      btnRow.appendChild(disBtn);
    } else if (!sp.identity_capable) {
      const note = document.createElement('span');
      note.className = 'hint';
      note.textContent = 'Для синхронизации ключа обновите quasar-bridge на колонке до 0.8.2-id3+.';
      btnRow.appendChild(note);
    }
    card.appendChild(btnRow);
    box.appendChild(card);
  });
}

async function idRefreshAll() {
  try {
    const data = await api('/api/identity/overview');
    idState.profiles = data.profiles || [];
    idState.identityMap = data.identity_map || {};
    idState.maUsers = data.ma_users || {available: false, users: []};
    idState.maTokens = data.ma_tokens || {};
    const hp = document.getElementById('idHmacPill');
    hp.textContent = data.hmac_key_present ? 'HMAC: есть' : 'HMAC: отсутствует';
    hp.className = 'status-pill ' + (data.hmac_key_present ? 'ok' : 'err');
    idFillProfileSelect();
    idRenderMap();
    idRenderMaUsers();
    idRenderMaTokens();
  } catch (e) {
    idToast(e.message, false);
  }
}

async function idSaveMapEntry() {
  const uid = document.getElementById('idNewUid').value.trim();
  const prof = document.getElementById('idNewProfile').value;
  if (!uid || !prof) { idToast('Укажите mcp_user_id и профиль', false); return; }
  try {
    await api('/api/identity/map', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({mcp_user_id: uid, profile: prof})
    });
    document.getElementById('idNewUid').value = '';
    idToast('Связь сохранена', true);
    await idRefreshAll();
  } catch (e) {
    idToast(e.message, false);
  }
}

async function idDeleteMapEntry(uid) {
  try {
    await api('/api/identity/map/' + encodeURIComponent(uid), {method: 'DELETE'});
    idToast('Связь удалена', true);
    await idRefreshAll();
  } catch (e) {
    idToast(e.message, false);
  }
}

async function idLoadSpeakers() {
  try {
    idToast('Опрашиваю колонки...', true);
    const data = await api('/api/identity/speakers');
    idState.speakers = data.speakers || [];
    idRenderSpeakers();
    idToast(`Опрошено колонок: ${idState.speakers.length}`, true);
  } catch (e) {
    idToast(e.message, false);
  }
}

async function idSyncSpeaker(speakerId, profileMcpIds) {
  try {
    idToast('Синхронизирую ключ и перезапускаю мост...', true);
    await api('/api/identity/speakers/' + encodeURIComponent(speakerId) + '/sync', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({profile_mcp_ids: profileMcpIds || {}})
    });
    idToast('Ключ синхронизирован, проброс личности включён и проверен', true);
    await idLoadSpeakers();
  } catch (e) {
    idToast(e.message, false);
  }
}

async function idDisableSpeaker(speakerId) {
  try {
    idToast('Отключаю проброс личности...', true);
    await api('/api/identity/speakers/' + encodeURIComponent(speakerId) + '/disable', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({})
    });
    idToast('Проброс личности отключён и проверен', true);
    await idLoadSpeakers();
  } catch (e) {
    idToast(e.message, false);
  }
}

async function idSaveMaTokens() {
  const inputs = Array.from(document.querySelectorAll('.id-ma-tok-input'));
  const tokens = {};
  inputs.forEach(inp => {
    const val = inp.value.trim();
    if (val) tokens[inp.dataset.profile] = val;
  });
  try {
    const res = await api('/api/identity/ma_tokens', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({origin: document.getElementById('idTokOrigin').value.trim(), tokens})
    });
    inputs.forEach(inp => { inp.value = ''; });
    idState.maTokens = res;
    idRenderMaTokens();
    idToast('Токены MA сохранены', true);
  } catch (e) {
    inputs.forEach(inp => { inp.value = ''; });
    idToast(e.message, false);
  }
}

async function idDeleteMaToken(profile) {
  try {
    const res = await api('/api/identity/ma_tokens/' + encodeURIComponent(profile), {method: 'DELETE'});
    idState.maTokens = res;
    idRenderMaTokens();
    idToast(`Токен профиля «${profile}» удалён`, true);
  } catch (e) {
    idToast(e.message, false);
  }
}

async function idTestMaToken(profile) {
  try {
    idToast(`Проверяю токен «${profile}» в MA...`, true);
    const res = await api('/api/identity/ma_tokens/test', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({profile})
    });
    if (res.ok) {
      const who = res.ma_username ? ` (${res.ma_username})` : '';
      idToast(`Токен «${profile}» действителен${who}`, true);
    } else {
      idToast(`Проверка токена «${profile}»: ${res.status || 'error'}`, false);
    }
  } catch (e) {
    idToast(e.message, false);
  }
}

function wToast(msg, ok=true) {
  const el = document.getElementById('wToast');
  el.textContent = msg;
  el.className = 'toast ' + (ok ? 'ok' : 'err');
}

function clearChildren(el) {
  while (el.firstChild) el.removeChild(el.firstChild);
}

function renderWaveProfiles() {
  const box = document.getElementById('wProfileRow');
  clearChildren(box);
  const profiles = waveState.profiles || [];
  if (!profiles.some(p => p.name === waveState.selectedProfile) && profiles.length) {
    waveState.selectedProfile = profiles[0].name;
  }
  profiles.forEach(p => {
    const btn = document.createElement('button');
    btn.className = 'profile-btn' + (p.name === waveState.selectedProfile ? ' active' : '');
    btn.textContent = p.name;
    btn.addEventListener('click', () => {
      waveState.selectedProfile = p.name;
      waveState.selectedPlaylistId = null;
      renderWaveProfiles();
      renderWaveSelectedProfile(true);
      waveLoadPlaylists();
      waveLoadQueue({force: true, allowExternal: true});
    });
    box.appendChild(btn);
  });
}

function setWaveActionButtonsDisabled(disabled) {
  ['wLikeBtn', 'wDislikeBtn', 'wAddPlBtn'].forEach(id => {
    const el = document.getElementById(id);
    if (el) el.disabled = !!disabled;
  });
}

function renderWaveSelectedProfile(fillInputs = false) {
  const p = (waveState.profiles || []).find(x => x.name === waveState.selectedProfile);
  const stLine = document.getElementById('wStatsLine');
  const curTrack = document.getElementById('wCurrentTrack');
  const curMeta = document.getElementById('wCurrentMeta');
  if (!p) {
    stLine.textContent = '';
    curTrack.textContent = '—';
    curMeta.textContent = '';
    setWaveActionButtonsDisabled(false);
    return;
  }
  const s = p.stats || {};
  stLine.textContent = `Лайков: ${s.likes || 0} · Дизлайков: ${s.dislikes || 0} · Прослушано: ${s.plays || 0}`;
  const sess = p.session;
  if (fillInputs && sess) {
    if (!document.getElementById('wSeed').value && sess.seed) {
      document.getElementById('wSeed').value = sess.seed;
    }
    if (!document.getElementById('wMood').value && sess.mood) {
      document.getElementById('wMood').value = sess.mood;
    }
  }

  const ct = waveState.currentTrack;
  if (ct && ct.is_live && (ct.artist || ct.track)) {
    const titleText = (ct.artist && ct.track)
      ? `${ct.artist} — ${ct.track}`
      : (ct.track || ct.artist);
    curTrack.textContent = titleText;
    const parts = [];
    if (ct.state === 'playing') parts.push('▶ Играет');
    else if (ct.state === 'paused') parts.push('⏸ На паузе');
    else if (ct.state) parts.push(ct.state);
    if (ct.player_name) parts.push('Плеер: ' + ct.player_name);
    if (ct.track_kind === 'radio') parts.push('Радио');
    parts.push('Источник: Music Assistant');
    if (ct.selection_reason === 'active_playing_fallback' || ct.selection_reason === 'paused_fallback') {
      parts.push('(выбранная колонка не играет)');
    }
    curMeta.textContent = parts.join(' · ');
    setWaveActionButtonsDisabled(ct.track_kind === 'radio');
    return;
  }

  setWaveActionButtonsDisabled(false);
  if (sess && (sess.current_artist || sess.current_track)) {
    curTrack.textContent = `${sess.current_artist || ''} — ${sess.current_track || ''}`.trim();
    const parts = ['Последний трек волны'];
    if (waveState.maStatus === 'connected') parts.push('сейчас в MA ничего не играет');
    if (sess.player_name) parts.push('Плеер: ' + sess.player_name);
    if (sess.source) parts.push('Источник: ' + sess.source);
    if (sess.mood) parts.push('Настроение: ' + sess.mood);
    curMeta.textContent = parts.join(' · ');
  } else {
    curTrack.textContent = waveState.maStatus === 'connected'
      ? 'Сейчас в Music Assistant ничего не играет'
      : 'Трек ещё не выбран';
    curMeta.textContent = (p.top_artists && p.top_artists.length)
      ? 'Любимые: ' + p.top_artists.map(a => a.artist).join(', ')
      : '';
  }
}

function renderWavePlayers() {
  const sel = document.getElementById('wPlayer');
  const players = waveState.players || [];
  let chosen = waveState.selectedPlayerId || sel.value || '';
  const sig = players.map(p => `${p.player_id}|${p.name}|${p.available}|${p.playback_state}`).join('\\n');
  if (players.length && sel.dataset.sig === sig && sel.options.length === players.length) {
    if (chosen && players.some(p => p.player_id === chosen)) {
      sel.value = chosen;
      waveState.selectedPlayerId = chosen;
    }
    return;
  }
  sel.dataset.sig = sig;
  clearChildren(sel);
  if (!players.length) {
    const opt = document.createElement('option');
    opt.value = '';
    opt.textContent = 'Нет доступных плееров MA';
    sel.appendChild(opt);
    return;
  }
  players.forEach(p => {
    const opt = document.createElement('option');
    opt.value = p.player_id;
    let label = p.name;
    if (p.playback_state === 'playing') label = '▶ ' + label;
    else if (p.playback_state === 'paused') label = '⏸ ' + label;
    if (!p.available) label += ' (недоступен)';
    opt.textContent = label;
    sel.appendChild(opt);
  });
  if (!chosen || !players.some(p => p.player_id === chosen)) {
    const ct = waveState.currentTrack;
    const prof = (waveState.profiles || []).find(x => x.name === waveState.selectedProfile);
    const sessPid = prof && prof.session ? prof.session.player_id : '';
    if (ct && ct.is_live && ct.player_id && players.some(p => p.player_id === ct.player_id)) {
      chosen = ct.player_id;
    } else if (sessPid && players.some(p => p.player_id === sessPid)) {
      chosen = sessPid;
    } else {
      const playing = players.find(p => p.playback_state === 'playing' && p.available);
      const avail = players.find(p => p.available);
      chosen = (playing || avail || players[0]).player_id;
    }
  }
  sel.value = chosen;
  waveState.selectedPlayerId = chosen;
}

function onWavePlayerChange() {
  const sel = document.getElementById('wPlayer');
  waveState.selectedPlayerId = sel ? (sel.value || '') : '';
  waveRefreshStatus({force: true});
  waveLoadQueue({force: true, allowExternal: true});
}

function applyWaveStatus(st, fillInputs = false) {
  waveState.profiles = st.profiles || [];
  waveState.players = st.players || [];
  waveState.currentTrack = st.current_track || null;
  waveState.maStatus = st.ma_status || 'unknown';
  waveState.liveSource = st.live_source || 'none';
  updateWavePills(st);
  renderWavePlayers();
  renderWaveProfiles();
  renderWaveSelectedProfile(fillInputs);
}

function waveStatusUrl() {
  const params = new URLSearchParams();
  if (waveState.selectedProfile) params.set('profile', waveState.selectedProfile);
  if (waveState.selectedPlayerId) params.set('player_id', waveState.selectedPlayerId);
  params.set('probe', '1');
  return '/api/wave/status?' + params.toString();
}

async function waveRefreshStatus({force = false} = {}) {
  if (!force && waveState.refreshInFlight) return;
  if (waveState.abortCtrl) {
    waveState.abortCtrl.abort();
    waveState.abortCtrl = null;
    waveState.refreshInFlight = false;
  }
  const seq = ++waveState.refreshSeq;
  const ctrl = new AbortController();
  waveState.abortCtrl = ctrl;
  waveState.refreshInFlight = true;
  try {
    const st = await api(waveStatusUrl(), {signal: ctrl.signal});
    if (seq !== waveState.refreshSeq) return;
    applyWaveStatus(st, false);
    waveLoadQueue({allowExternal: false});
    scheduleWavePolling(5000);
  } catch (e) {
    if (e && e.name === 'AbortError') return;
    if (seq !== waveState.refreshSeq) return;
    const nextDelay = Math.min(60000, Math.max(15000, (waveState.pollDelay || 5000) * 3));
    scheduleWavePolling(nextDelay);
  } finally {
    if (waveState.abortCtrl === ctrl) {
      waveState.refreshInFlight = false;
      waveState.abortCtrl = null;
    }
  }
}

function updateWavePills(st) {
  const maPill = document.getElementById('wMaPill');
  if (st.ma_status === 'connected') {
    maPill.textContent = `MA: подключён (${(st.players || []).length} плееров)`;
    maPill.className = 'status-pill ok';
  } else if (st.ma_status === 'auth_required' || st.ma_status === 'token_origin_mismatch') {
    maPill.textContent = 'MA: нужен токен';
    maPill.className = 'status-pill warn';
  } else {
    maPill.textContent = `MA: ${st.ma_status || 'недоступен'}`;
    maPill.className = 'status-pill err';
  }
  const lfmPill = document.getElementById('wLfmPill');
  if (st.has_lastfm_api_key) {
    lfmPill.textContent = 'Подбор: Deezer + ListenBrainz + Last.fm';
    lfmPill.className = 'status-pill ok';
  } else {
    lfmPill.textContent = 'Подбор: Deezer + ListenBrainz (без ключей)';
    lfmPill.className = 'status-pill ok';
  }
  const favPill = document.getElementById('wFavSyncPill');
  const sync = st.ma_sync || {};
  const tgt = sync.resolved_profile || sync.target_profile || 'Дом';
  const total = sync.total_synced || 0;
  if (sync.incomplete) {
    favPill.textContent = `❤️ MA → ${tgt}: ${total} (неполная синхр.)`;
    favPill.className = 'status-pill warn';
  } else if (sync.last_error) {
    favPill.textContent = `❤️ MA → ${tgt}: ${total} (${sync.last_error})`;
    favPill.className = 'status-pill err';
  } else if (sync.last_sync_at) {
    const t = String(sync.last_sync_at).slice(11, 16);
    favPill.textContent = `❤️ MA → ${tgt}: ${total} (${t})`;
    favPill.className = 'status-pill ok';
  } else {
    favPill.textContent = `❤️ MA → ${tgt}: ${total}`;
    favPill.className = 'status-pill';
  }
}

function renderWaveFavProfiles(selected) {
  const sel = document.getElementById('wCfgFavProfile');
  clearChildren(sel);
  const profiles = waveState.profiles || [];
  profiles.forEach(p => {
    const opt = document.createElement('option');
    opt.value = p.name;
    opt.textContent = p.name;
    sel.appendChild(opt);
  });
  const exists = profiles.some(p => p.name === selected);
  sel.value = exists ? selected : (profiles[0] ? profiles[0].name : '');
}

async function waveRefresh() {
  if (waveState.abortCtrl) {
    waveState.abortCtrl.abort();
    waveState.abortCtrl = null;
    waveState.refreshInFlight = false;
  }
  const seq = ++waveState.refreshSeq;
  const ctrl = new AbortController();
  waveState.abortCtrl = ctrl;
  waveState.refreshInFlight = true;
  try {
    const [st, cfg] = await Promise.all([
      api(waveStatusUrl(), {signal: ctrl.signal}),
      api('/api/wave/settings', {signal: ctrl.signal}),
    ]);
    if (seq !== waveState.refreshSeq) return;
    applyWaveStatus(st, true);
    renderWaveFavProfiles(cfg.ma_favorite_profile || 'Дом');
    document.getElementById('wCfgMaUrl').value = cfg.ma_url || '';
    document.getElementById('wCfgMaTokenStatus').textContent = cfg.has_ma_token
      ? (cfg.ma_token_origin_matches ? '(сохранён)' : '(сброшен: сменился URL)')
      : '(не задан)';
    document.getElementById('wCfgLfmStatus').textContent = cfg.has_lastfm_api_key ? '(сохранён)' : '(не задан)';
    document.getElementById('wCfgSyncInterval').value = (cfg.ma_sync_interval_seconds ?? 300);
    await waveLoadPlaylists();
    await waveLoadQueue({force: true, allowExternal: true});
    scheduleWavePolling(5000);
  } catch (e) {
    if (e && e.name === 'AbortError') return;
    if (seq !== waveState.refreshSeq) return;
    wToast(e.message, false);
    const nextDelay = Math.min(60000, Math.max(15000, (waveState.pollDelay || 5000) * 3));
    scheduleWavePolling(nextDelay);
  } finally {
    if (waveState.abortCtrl === ctrl) {
      waveState.refreshInFlight = false;
      waveState.abortCtrl = null;
    }
  }
}

async function waveLoadQueue({force = false, allowExternal = true} = {}) {
  const listEl = document.getElementById('wQueueList');
  const metaEl = document.getElementById('wQueueMeta');
  if (!listEl || !metaEl) return;
  if (!force && waveState.queueInFlight) return;
  if (waveState.queueAbortCtrl) {
    waveState.queueAbortCtrl.abort();
    waveState.queueAbortCtrl = null;
  }
  const seq = (waveState.queueSeq || 0) + 1;
  waveState.queueSeq = seq;
  const ctrl = new AbortController();
  waveState.queueAbortCtrl = ctrl;
  waveState.queueInFlight = true;
  try {
    const params = new URLSearchParams();
    if (waveState.selectedProfile) params.set('profile', waveState.selectedProfile);
    if (waveState.selectedPlayerId) params.set('player_id', waveState.selectedPlayerId);
    params.set('limit', '25');
    params.set('recs', allowExternal ? '1' : '0');
    const data = await api('/api/wave/queue?' + params.toString(), {signal: ctrl.signal});
    if (seq !== waveState.queueSeq) return;
    const items = data.items || [];
    const srcLabel = data.source === 'ma_queue'
      ? 'Music Assistant'
      : (data.source === 'wave_local' ? 'Локальная волна' : 'Пусто');
    metaEl.textContent = items.length ? `${srcLabel} · ${items.length} треков` : srcLabel;
    clearChildren(listEl);
    if (!items.length) {
      const empty = document.createElement('div');
      empty.className = 'hint';
      empty.style.margin = '4px 0';
      empty.textContent = 'Очередь воспроизведения пуста.';
      listEl.appendChild(empty);
      return;
    }
    items.forEach(it => {
      const row = document.createElement('div');
      row.className = 'q-item' + (it.state === 'current' ? ' current' : (it.state === 'played' ? ' played' : ''));
      const pos = document.createElement('span');
      pos.className = 'q-pos';
      pos.textContent = String(it.position || '');
      const main = document.createElement('span');
      main.className = 'q-main';
      main.textContent = (it.artist && it.title && it.artist.toLowerCase() !== it.title.toLowerCase())
        ? `${it.title} — ${it.artist}`
        : (it.title || it.artist || '—');
      row.appendChild(pos);
      row.appendChild(main);
      const badge = document.createElement('span');
      badge.className = 'q-badge' + (it.state === 'current' ? ' current' : '');
      if (it.state === 'current') badge.textContent = '▶ Играет';
      else if (it.state === 'played') badge.textContent = 'Было';
      else badge.textContent = String(it.source || 'далее');
      row.appendChild(badge);
      if (data.source === 'ma_queue' && Number.isInteger(it.index) && it.index >= 0) {
        row.className += ' clickable';
        row.setAttribute('role', 'button');
        row.tabIndex = 0;
        row.title = 'Нажмите, чтобы включить этот трек из очереди Music Assistant';
        const onPick = () => wavePlayQueueIndex(it.index, it.title, it.artist);
        row.addEventListener('click', onPick);
        row.addEventListener('keydown', ev => {
          if (ev.key === 'Enter' || ev.key === ' ') {
            ev.preventDefault();
            onPick();
          }
        });
      }
      listEl.appendChild(row);
    });
  } catch (e) {
    if (e && e.name === 'AbortError') return;
    if (seq !== waveState.queueSeq) return;
    metaEl.textContent = 'Недоступно';
  } finally {
    if (waveState.queueAbortCtrl === ctrl) {
      waveState.queueAbortCtrl = null;
      waveState.queueInFlight = false;
    }
  }
}

async function wavePlayQueueIndex(index, title, artist) {
  try {
    const sel = document.getElementById('wPlayer');
    const res = await api('/api/wave/queue/play_index', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        profile: waveState.selectedProfile,
        player_id: (sel && sel.value) || waveState.selectedPlayerId || '',
        index: index,
      })
    });
    const label = (artist && title && artist.toLowerCase() !== title.toLowerCase())
      ? `${title} — ${artist}`
      : (title || artist || `#${index + 1}`);
    wToast(res.ok ? `Переключено: ${label}` : (res.error || 'Не удалось переключить трек'), !!res.ok);
    await waveRefreshStatus({force: true});
    await waveLoadQueue({force: true, allowExternal: false});
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveLoadPlaylists() {
  try {
    const data = await api('/api/wave/playlists?profile=' + encodeURIComponent(waveState.selectedProfile || ''));
    waveState.playlists = data.playlists || [];
    const box = document.getElementById('wPlaylistList');
    clearChildren(box);
    if (!waveState.playlists.length) {
      const hint = document.createElement('div');
      hint.className = 'hint';
      hint.textContent = 'Пока нет плейлистов для этого профиля';
      box.appendChild(hint);
      document.getElementById('wPlaylistItemsBox').style.display = 'none';
      return;
    }
    waveState.playlists.forEach(pl => {
      const row = document.createElement('div');
      row.className = 'pl-item' + (pl.id === waveState.selectedPlaylistId ? ' active' : '');
      const left = document.createElement('div');
      left.style.cursor = 'pointer';
      left.style.flex = '1';
      const title = document.createElement('div');
      title.style.fontWeight = '600';
      title.style.fontSize = '13px';
      title.textContent = pl.name;
      const meta = document.createElement('div');
      meta.className = 'pl-meta';
      meta.textContent = `Треков: ${pl.item_count || 0}`;
      left.appendChild(title);
      left.appendChild(meta);
      left.addEventListener('click', () => waveOpenPlaylist(pl.id, pl.name));
      const del = document.createElement('button');
      del.className = 'danger';
      del.textContent = '×';
      del.style.padding = '4px 9px';
      del.addEventListener('click', () => waveDeletePlaylist(pl.id));
      row.appendChild(left);
      row.appendChild(del);
      box.appendChild(row);
    });
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveCreatePlaylist() {
  const inp = document.getElementById('wNewPlName');
  const name = inp.value.trim();
  if (!name) { wToast('Введите название плейлиста', false); return; }
  try {
    const pl = await api('/api/wave/playlists', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({profile: waveState.selectedProfile, name})
    });
    inp.value = '';
    waveState.selectedPlaylistId = pl.id;
    await waveLoadPlaylists();
    await waveOpenPlaylist(pl.id, pl.name);
    wToast('Плейлист создан', true);
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveDeletePlaylist(id) {
  try {
    await api('/api/wave/playlists/' + encodeURIComponent(id), {method: 'DELETE'});
    if (waveState.selectedPlaylistId === id) {
      waveState.selectedPlaylistId = null;
      document.getElementById('wPlaylistItemsBox').style.display = 'none';
    }
    await waveLoadPlaylists();
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveOpenPlaylist(id, name) {
  waveState.selectedPlaylistId = id;
  await waveLoadPlaylists();
  try {
    const data = await api('/api/wave/playlists/' + encodeURIComponent(id) + '/items');
    document.getElementById('wPlaylistItemsBox').style.display = 'block';
    document.getElementById('wPlaylistItemsTitle').textContent = 'Треки: ' + (name || data.name || '');
    const box = document.getElementById('wPlaylistItems');
    clearChildren(box);
    const items = data.items || [];
    if (!items.length) {
      const hint = document.createElement('div');
      hint.className = 'hint';
      hint.textContent = 'Плейлист пуст';
      box.appendChild(hint);
      return;
    }
    items.forEach(it => {
      const row = document.createElement('div');
      row.className = 'pl-item';
      const txt = document.createElement('div');
      txt.style.fontSize = '13px';
      txt.textContent = `${it.artist} — ${it.track}`;
      const del = document.createElement('button');
      del.className = 'danger';
      del.textContent = '×';
      del.style.padding = '3px 8px';
      del.addEventListener('click', async () => {
        await api(`/api/wave/playlists/${encodeURIComponent(id)}/items/${encodeURIComponent(it.id)}`, {method: 'DELETE'});
        await waveOpenPlaylist(id, name);
        await waveLoadPlaylists();
      });
      row.appendChild(txt);
      row.appendChild(del);
      box.appendChild(row);
    });
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveAddCurrentToPlaylist() {
  if (!waveState.selectedPlaylistId) { wToast('Сначала выберите плейлист', false); return; }
  const ct = waveState.currentTrack;
  let artist = '';
  let track = '';
  let uri = '';
  let source = 'wave';
  if (ct && ct.is_live) {
    if (ct.track_kind === 'radio') {
      wToast('Радиопоток нельзя добавить как трек', false);
      return;
    }
    artist = ct.artist || '';
    track = ct.track || '';
    uri = ct.uri || '';
    source = 'music_assistant';
    if (!artist || !track) {
      wToast('Не удалось определить исполнителя текущего трека MA', false);
      return;
    }
  } else {
    const p = (waveState.profiles || []).find(x => x.name === waveState.selectedProfile);
    const sess = p && p.session;
    if (!sess || !sess.current_artist || !sess.current_track) {
      wToast('Нет текущего трека для добавления', false);
      return;
    }
    artist = sess.current_artist;
    track = sess.current_track;
    uri = sess.current_uri || '';
  }
  try {
    await api('/api/wave/playlists/' + encodeURIComponent(waveState.selectedPlaylistId) + '/items', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({artist, track, uri, source})
    });
    wToast(`Добавлено: ${artist} — ${track}`, true);
    await waveOpenPlaylist(waveState.selectedPlaylistId);
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveStart() {
  try {
    const sel = document.getElementById('wPlayer');
    const res = await api('/api/wave/start', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        profile: waveState.selectedProfile,
        player_id: sel.value || '',
        seed: document.getElementById('wSeed').value.trim(),
        mood: document.getElementById('wMood').value.trim(),
      })
    });
    const pb = res.playback || {};
    const msg = res.track
      ? `${res.track.artist} — ${res.track.track}` + (pb.ok ? ' (играет в MA)' : (pb.error ? ` [${pb.error}]` : ''))
      : (res.error || 'Не удалось выбрать трек');
    wToast(msg, !!res.ok && pb.ok !== false);
    await waveRefresh();
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveNext() {
  try {
    const sel = document.getElementById('wPlayer');
    const res = await api('/api/wave/next', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        profile: waveState.selectedProfile,
        player_id: sel.value || '',
        seed: document.getElementById('wSeed').value.trim(),
        mood: document.getElementById('wMood').value.trim(),
        skip_current: true,
      })
    });
    const pb = res.playback || {};
    const msg = res.track
      ? `Следующий: ${res.track.artist} — ${res.track.track}` + (pb.ok ? ' (играет в MA)' : (pb.error ? ` [${pb.error}]` : ''))
      : (res.error || 'Нет следующего трека');
    wToast(msg, !!res.ok && pb.ok !== false);
    await waveRefresh();
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveFeedback(action) {
  try {
    const ct = waveState.currentTrack;
    const payload = {
      profile: waveState.selectedProfile,
      action,
      mood: document.getElementById('wMood').value.trim(),
    };
    if (ct && ct.is_live) {
      if (ct.track_kind === 'radio') {
        wToast('Радиопоток нельзя оценить как трек', false);
        return;
      }
      payload.player_id = ct.player_id || '';
      if (ct.uri) payload.expected_uri = ct.uri;
      payload.allow_session_fallback = false;
    } else {
      payload.allow_session_fallback = true;
    }
    const res = await api('/api/wave/feedback', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload)
    });
    const srcNote = res.resolved_track_source === 'session_fallback' ? ' [последний трек волны]' : '';
    wToast(`${action === 'like' ? 'Лайк' : 'Дизлайк'}: ${res.artist} — ${res.track} (вес: ${res.artist_weight})${srcNote}`, true);
    await waveRefreshStatus({force: true});
  } catch (e) {
    wToast(e.message, false);
    if (e && e.status === 409) {
      await waveRefreshStatus({force: true});
    }
  }
}

async function waveSyncFavorites() {
  const btn = document.getElementById('wSyncFavBtn');
  if (btn) btn.disabled = true;
  try {
    const res = await api('/api/wave/sync_favorites', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({})
    });
    if (res.ok) {
      wToast(`Синхронизация ❤️ → ${res.target_profile}: +${res.imported || 0}, -${res.removed || 0}, всего ${res.total_synced || 0}` + (res.error ? ` (${res.error})` : ''), !res.incomplete);
    } else {
      wToast(res.error || 'Ошибка синхронизации избранного MA', false);
    }
    await waveRefresh();
  } catch (e) {
    wToast(e.message, false);
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function waveSaveSettings() {
  try {
    const rawInterval = document.getElementById('wCfgSyncInterval').value.trim();
    let syncInterval = 300;
    if (rawInterval !== '') {
      const iv = Number(rawInterval);
      if (!Number.isFinite(iv) || !Number.isInteger(iv) || iv < 0 || iv > 3600 || (iv !== 0 && iv < 30)) {
        wToast('Интервал синхр.: 0 или целое число от 30 до 3600 сек', false);
        return;
      }
      syncInterval = iv;
    }
    const payload = {
      ma_url: document.getElementById('wCfgMaUrl').value.trim(),
      ma_favorite_profile: document.getElementById('wCfgFavProfile').value,
      ma_sync_interval_seconds: syncInterval,
    };
    const tok = document.getElementById('wCfgMaToken').value.trim();
    const lfm = document.getElementById('wCfgLfmKey').value.trim();
    if (tok) payload.ma_token = tok;
    if (lfm) payload.lastfm_api_key = lfm;
    const res = await api('/api/wave/settings', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload)
    });
    document.getElementById('wCfgMaToken').value = '';
    document.getElementById('wCfgLfmKey').value = '';
    const extra = res.token_cleared_by_origin ? ' (старый MA Token сброшен из-за смены URL)' : '';
    wToast('Настройки сохранены' + extra, true);
    await waveRefresh();
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveClearToken() {
  try {
    await api('/api/wave/settings', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({clear_ma_token: true})
    });
    wToast('MA Token очищен', true);
    await waveRefresh();
  } catch (e) {
    wToast(e.message, false);
  }
}

async function waveClearLfm() {
  try {
    await api('/api/wave/settings', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({clear_lastfm_api_key: true})
    });
    wToast('Last.fm API Key очищен', true);
    await waveRefresh();
  } catch (e) {
    wToast(e.message, false);
  }
}
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def _send_bytes(self, code, body, content_type, extra_headers=None, close=False):
        try:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Cache-Control", "no-store")
            if extra_headers:
                for name, value in extra_headers.items():
                    self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            if close or self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
        except _CLIENT_DISCONNECT_ERRORS:
            self.close_connection = True
        return True

    def _json(self, code, data, close=False):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        return self._send_bytes(code, body, "application/json; charset=utf-8", close=close)

    def _html(self, code, html, close=False):
        body = html.encode("utf-8")
        return self._send_bytes(
            code,
            body,
            "text/html; charset=utf-8",
            extra_headers={
                "Content-Security-Policy": (
                    "default-src 'self'; connect-src 'self'; style-src 'unsafe-inline'; "
                    "script-src 'unsafe-inline'; img-src 'self' data:"
                ),
            },
            close=close,
        )

    def _drain_request_body(self, content_length, cap=MAX_BODY_BYTES + 65536):
        """Drain a bounded prefix so closing after 400 does not trigger TCP RST on Windows loopback."""
        remaining = min(max(int(content_length), 0), cap)
        while remaining > 0:
            try:
                chunk = self.rfile.read(min(65536, remaining))
            except OSError:
                break
            if not chunk:
                break
            remaining -= len(chunk)

    def _read_json(self, require_json_ct=False):
        raw_len = self.headers.get("Content-Length") or "0"
        try:
            length = int(raw_len)
        except ValueError:
            self.close_connection = True
            raise ValueError("Некорректный Content-Length")
        if length < 0:
            self.close_connection = True
            raise ValueError("Некорректный Content-Length")
        if require_json_ct:
            ct = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
            if ct != "application/json":
                self._drain_request_body(length)
                self.close_connection = True
                raise ValueError("Требуется Content-Type: application/json")
        if length > MAX_BODY_BYTES:
            self._drain_request_body(length)
            self.close_connection = True
            raise ValueError("Размер запроса превышает 64 KB")
        if not length:
            return {}
        data = json.loads(self.rfile.read(length).decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Ожидается JSON-объект")
        return data

    def _client_ip(self):
        return (self.client_address[0] if self.client_address else "unknown")

    def _check_mutation_origin(self):
        sfs = (self.headers.get("Sec-Fetch-Site") or "").strip().lower()
        if sfs == "cross-site":
            return False
        origin = (self.headers.get("Origin") or "").strip()
        if not origin:
            return True
        host = (self.headers.get("Host") or "").strip().lower()
        try:
            o_host = (urllib.parse.urlsplit(origin).netloc or "").strip().lower()
        except Exception:
            return False
        return bool(host and o_host and o_host == host)

    def _is_trusted_ingress_peer(self):
        ip_s = (self._client_ip() or "").strip()
        try:
            addr = ipaddress.ip_address(ip_s)
            if getattr(addr, "ipv4_mapped", None):
                addr = addr.ipv4_mapped
            return addr.is_loopback or addr in ipaddress.ip_network("172.30.32.0/23")
        except ValueError:
            return False

    def _is_authorized_mutation(self):
        if not self._check_mutation_origin():
            return False
        if not _INTERNAL_TOKEN_ENFORCED:
            return True
        if hasattr(self.headers, "get_all"):
            tok_vals = self.headers.get_all("X-Internal-Token") or []
            if len(tok_vals) > 1:
                return False
            got = tok_vals[0].strip() if tok_vals else ""
        else:
            got = (self.headers.get("X-Internal-Token") or "").strip()
        expected = _read_internal_token()
        if expected and got and hmac.compare_digest(got, expected):
            return True
        if self._is_trusted_ingress_peer() and self.headers.get("X-Ingress-Path"):
            return True
        return False

    def _validate_known_player_id(self, eng, player_id):
        pid = str(player_id or "").strip()
        if not pid:
            return True
        if not _MA_PLAYER_ID_RE.fullmatch(pid):
            return False
        known = {s.get("ma_player_id") for s in load_speakers() if s.get("ma_player_id")}
        if pid in known:
            return True
        st = eng.get_status(probe_ma=True)
        ma_ids = {p.get("player_id") for p in (st.get("players") or []) if isinstance(p, dict) and p.get("player_id")}
        return pid in ma_ids

    def _handle_wave_get(self, path, qs):
        eng = get_wave_engine()
        if path == "/api/wave/status":
            profile = (qs.get("profile") or [None])[0]
            player_id = (qs.get("player_id") or [""])[0]
            probe = (qs.get("probe") or ["1"])[0] != "0"
            return self._json(200, eng.get_status(profile=profile, probe_ma=probe, player_id=player_id))
        if path == "/api/wave/resolve_zone":
            zone = (qs.get("zone") or [""])[0]
            player_id = (qs.get("player_id") or [""])[0]
            player_name = (qs.get("player_name") or [""])[0]
            if player_id and not _MA_PLAYER_ID_RE.fullmatch(player_id.strip()):
                return self._json(400, {"error": "Недопустимый player_id"})
            return self._json(200, eng.resolve_zone_target(zone=zone, local_player_id=player_id, local_player_name=player_name))
        if path == "/api/wave/queue":
            profile = (qs.get("profile") or [None])[0]
            player_id = (qs.get("player_id") or [""])[0]
            if player_id and not _MA_PLAYER_ID_RE.fullmatch(player_id.strip()):
                return self._json(400, {"error": "Недопустимый player_id"})
            raw_lim = (qs.get("limit") or ["25"])[0]
            lim = min(50, max(1, int(raw_lim) if raw_lim.isdigit() else 25))
            allow_recs = (qs.get("recs") or ["1"])[0] != "0"
            return self._json(200, eng.get_playback_queue(profile=profile, player_id=player_id, limit=lim, allow_external_recs=allow_recs))
        if path == "/api/ha/media_players":
            tok = (os.environ.get("SUPERVISOR_TOKEN") or os.environ.get("HA_TOKEN") or "").strip()
            ha_url = (os.environ.get("HA_URL") or "http://supervisor/core").rstrip("/")
            if not tok:
                return self._json(200, {"ok": True, "entities": []})
            try:
                req = urllib.request.Request(f"{ha_url}/api/states", headers={"Authorization": f"Bearer {tok}"})
                with urllib.request.urlopen(req, timeout=5) as resp:
                    states = json.loads(resp.read().decode("utf-8"))
                ents = []
                for s_obj in (states if isinstance(states, list) else []):
                    eid = str((s_obj or {}).get("entity_id") or "").strip().lower()
                    if not eid.startswith("media_player."):
                        continue
                    fname = str(((s_obj or {}).get("attributes") or {}).get("friendly_name") or "").strip()
                    ents.append({"entity_id": eid, "name": fname})
                ents.sort(key=lambda x: (0 if "yandex_station" in x["entity_id"] else 1, x["name"].lower(), x["entity_id"]))
                return self._json(200, {"ok": True, "entities": ents})
            except Exception:
                return self._json(200, {"ok": True, "entities": []})
        if path == "/api/wave/identity_status":
            imap_count = 0
            try:
                with open(IDENTITY_MAP_PATH, "r", encoding="utf-8") as f:
                    d = json.load(f)
                if isinstance(d, dict):
                    imap_count = len(d)
            except Exception:
                imap_count = 0
            return self._json(200, {
                "hmac_key_present": os.path.isfile(IDENTITY_HMAC_KEY_PATH),
                "internal_token_enforced": bool(_INTERNAL_TOKEN_ENFORCED),
                "identity_map_count": imap_count,
                "ma_user_tokens": eng.get_ma_user_tokens_summary(),
            })
        if path == "/api/wave/profiles":
            return self._json(200, {"profiles": eng.list_profiles()})
        if path == "/api/wave/settings":
            return self._json(200, eng.get_public_settings())
        if path == "/api/wave/recommendations":
            profile = (qs.get("profile") or ["Дом"])[0]
            seed = (qs.get("seed") or [""])[0]
            mood = (qs.get("mood") or [""])[0]
            raw_lim = (qs.get("limit") or ["10"])[0]
            lim = int(raw_lim) if raw_lim.isdigit() else 10
            return self._json(200, eng.recommend_candidates(profile, seed=seed, mood=mood, limit=lim))
        if path == "/api/wave/playlists":
            profile = (qs.get("profile") or [None])[0]
            include_ma = (qs.get("include_ma") or ["0"])[0] == "1"
            if include_ma:
                return self._json(200, eng.list_all_playlists(profile=profile, include_ma=True))
            return self._json(200, {"playlists": eng.list_playlists(profile=profile)})
        m = re.fullmatch(r"/api/wave/playlists/(\d+)/items", path)
        if m:
            pl = eng.get_playlist_items(int(m.group(1)))
            if pl is None:
                return self._json(404, {"error": "Плейлист не найден"})
            return self._json(200, pl)
        return None

    def _handle_wave_post(self, path):
        ip = self._client_ip()
        eng = get_wave_engine()
        if path == "/api/wave/settings":
            if not _check_rate_limit(f"settings:{ip}", 10, 60.0):
                return self._json(429, {"error": "Слишком много запросов настроек"})
            body = self._read_json(require_json_ct=True)
            return self._json(200, eng.update_settings(body))
        if path == "/api/wave/start":
            if not _check_rate_limit(f"start:{ip}", 30, 60.0):
                return self._json(429, {"error": "Слишком много запросов запуска"})
            body = self._read_json(require_json_ct=True)
            req_pid = body.get("player_id") or ""
            if req_pid and not self._validate_known_player_id(eng, req_pid):
                return self._json(400, {"error": "Недопустимый player_id"})
            res = eng.start_or_next(
                profile=body.get("profile") or "Дом",
                player_id=req_pid,
                player_name=body.get("player_name") or body.get("query") or "",
                seed=body.get("seed") or "",
                mood=body.get("mood") or "",
                skip_current=False,
                fallback_ma_next=False,
            )
            return self._json(200, res)
        if path == "/api/wave/next":
            if not _check_rate_limit(f"start:{ip}", 30, 60.0):
                return self._json(429, {"error": "Слишком много запросов"})
            body = self._read_json(require_json_ct=True)
            req_pid = body.get("player_id") or ""
            if req_pid and not self._validate_known_player_id(eng, req_pid):
                return self._json(400, {"error": "Недопустимый player_id"})
            res = eng.start_or_next(
                profile=body.get("profile") or "Дом",
                player_id=req_pid,
                player_name=body.get("player_name") or body.get("query") or "",
                seed=body.get("seed") or "",
                mood=body.get("mood") or "",
                skip_current=bool(body.get("skip_current", True)),
                fallback_ma_next=True,
            )
            return self._json(200, res)
        if path == "/api/wave/feedback":
            if not _check_rate_limit(f"fb:{ip}", 60, 60.0):
                return self._json(429, {"error": "Слишком много оценок"})
            body = self._read_json(require_json_ct=True)
            raw_allow_fb = body.get("allow_session_fallback")
            allow_fb = None if raw_allow_fb is None else bool(raw_allow_fb)
            res = eng.record_feedback(
                profile=body.get("profile") or "Дом",
                action=body.get("action") or "",
                artist=body.get("artist") or "",
                track=body.get("track") or "",
                mood=body.get("mood") or "",
                player_id=body.get("player_id") or "",
                player_name=body.get("player_name") or "",
                expected_uri=body.get("expected_uri") or "",
                allow_session_fallback=allow_fb,
                request_id=body.get("request_id") or "",
                wait_ma_favorite=bool(body.get("wait_ma_favorite", False)),
            )
            return self._json(200, res)
        if path == "/api/wave/play":
            if not _check_rate_limit(f"play:{ip}", 30, 60.0):
                return self._json(429, {"error": "Слишком много запросов воспроизведения"})
            body = self._read_json(require_json_ct=True)
            req_pid = body.get("player_id") or ""
            if req_pid and not self._validate_known_player_id(eng, req_pid):
                return self._json(400, {"error": "Недопустимый player_id"})
            res = eng.play_media_for_profile(
                profile=body.get("profile") or "Дом",
                query=body.get("query") or "",
                media_type=body.get("media_type") or "auto",
                uri=body.get("uri") or "",
                radio_mode=bool(body.get("radio_mode", False)),
                player_id=req_pid,
                player_name=body.get("player_name") or "",
                request_id=body.get("request_id") or "",
            )
            return self._json(200, res)
        if path == "/api/wave/play_playlist":
            if not _check_rate_limit(f"play_pl:{ip}", 20, 60.0):
                return self._json(429, {"error": "Слишком много запросов плейлистов"})
            body = self._read_json(require_json_ct=True)
            req_pid = body.get("player_id") or ""
            if req_pid and not self._validate_known_player_id(eng, req_pid):
                return self._json(400, {"error": "Недопустимый player_id"})
            try:
                res = eng.play_playlist(
                    profile=body.get("profile") or "Дом",
                    playlist_id=body.get("playlist_id") or None,
                    uri=body.get("uri") or "",
                    name=body.get("name") or "",
                    player_id=req_pid,
                    player_name=body.get("player_name") or "",
                    request_id=body.get("request_id") or "",
                )
            except PermissionError:
                return self._json(403, {"error": "permission_denied"})
            return self._json(200, res)
        if path == "/api/wave/control":
            if not _check_rate_limit(f"ctrl:{ip}", 60, 60.0):
                return self._json(429, {"error": "Слишком много команд управления"})
            body = self._read_json(require_json_ct=True)
            req_pid = body.get("player_id") or ""
            if req_pid and not self._validate_known_player_id(eng, req_pid):
                return self._json(400, {"error": "Недопустимый player_id"})
            res = eng.control_playback(
                profile=body.get("profile") or "Дом",
                action=body.get("action") or "",
                value=body.get("value"),
                player_id=req_pid,
                player_name=body.get("player_name") or "",
                request_id=body.get("request_id") or "",
                zone=body.get("zone") or "",
            )
            return self._json(200, res)
        if path == "/api/wave/queue/play_index":
            if not _check_rate_limit(f"ctrl:{ip}", 60, 60.0):
                return self._json(429, {"error": "Слишком много команд управления"})
            body = self._read_json(require_json_ct=True)
            req_pid = body.get("player_id") or ""
            if req_pid and not self._validate_known_player_id(eng, req_pid):
                return self._json(400, {"error": "Недопустимый player_id"})
            if "index" not in body:
                return self._json(400, {"error": "Укажите index"})
            res = eng.play_queue_index(
                profile=body.get("profile") or "Дом",
                index=body.get("index"),
                player_id=req_pid,
                player_name=body.get("player_name") or "",
                request_id=body.get("request_id") or "",
            )
            return self._json(200, res)
        if path == "/api/wave/playlist_add":
            if not _check_rate_limit(f"pl_mut:{ip}", 30, 60.0):
                return self._json(429, {"error": "Слишком много запросов плейлистов"})
            body = self._read_json(require_json_ct=True)
            req_pid = body.get("player_id") or ""
            if req_pid and not self._validate_known_player_id(eng, req_pid):
                return self._json(400, {"error": "Недопустимый player_id"})
            res = eng.add_track_to_playlist(
                profile=body.get("profile") or "Дом",
                playlist_name=body.get("playlist_name") or body.get("name") or "",
                artist=body.get("artist") or "",
                track=body.get("track") or "",
                uri=body.get("uri") or "",
                player_id=req_pid,
                player_name=body.get("player_name") or "",
                request_id=body.get("request_id") or "",
                create_if_missing=bool(body.get("create_if_missing", False)),
            )
            return self._json(200, res)
        if path == "/api/wave/playlist_remove":
            if not _check_rate_limit(f"pl_mut:{ip}", 30, 60.0):
                return self._json(429, {"error": "Слишком много запросов плейлистов"})
            body = self._read_json(require_json_ct=True)
            req_pid = body.get("player_id") or ""
            if req_pid and not self._validate_known_player_id(eng, req_pid):
                return self._json(400, {"error": "Недопустимый player_id"})
            res = eng.remove_track_from_playlist(
                profile=body.get("profile") or "Дом",
                playlist_name=body.get("playlist_name") or body.get("name") or "",
                artist=body.get("artist") or "",
                track=body.get("track") or "",
                uri=body.get("uri") or "",
                player_id=req_pid,
                player_name=body.get("player_name") or "",
                request_id=body.get("request_id") or "",
            )
            return self._json(200, res)
        if path == "/api/wave/sync_favorites":
            if not _check_rate_limit(f"sync:{ip}", 10, 60.0):
                return self._json(429, {"error": "Слишком много запросов синхронизации"})
            self._read_json(require_json_ct=True)
            res = eng.sync_ma_favorites(trigger="manual")
            if res.get("ok"):
                http_code = 200
            elif res.get("status") == "already_running":
                http_code = 409
            else:
                http_code = 503
            return self._json(http_code, res)
        if path == "/api/wave/playlists":
            body = self._read_json(require_json_ct=True)
            res = eng.create_playlist(
                profile=body.get("profile") or "Дом",
                name=body.get("name") or "",
                description=body.get("description") or "",
            )
            return self._json(201, res)
        m = re.fullmatch(r"/api/wave/playlists/(\d+)/items", path)
        if m:
            body = self._read_json(require_json_ct=True)
            res = eng.add_playlist_item(
                playlist_id=int(m.group(1)),
                artist=body.get("artist") or "",
                track=body.get("track") or "",
                uri=body.get("uri") or "",
                source=body.get("source") or "manual",
            )
            return self._json(201, res)
        return None

    def _handle_wave_delete(self, path):
        eng = get_wave_engine()
        m = re.fullmatch(r"/api/wave/playlists/(\d+)", path)
        if m:
            ok = eng.delete_playlist(int(m.group(1)))
            return self._json(200 if ok else 404, {"ok": ok} if ok else {"error": "Плейлист не найден"})
        m = re.fullmatch(r"/api/wave/playlists/(\d+)/items/(\d+)", path)
        if m:
            ok = eng.delete_playlist_item(int(m.group(1)), int(m.group(2)))
            return self._json(200 if ok else 404, {"ok": ok} if ok else {"error": "Трек не найден"})
        return None

    def _handle_identity_get(self, path):
        eng = get_wave_engine()
        if path == "/api/identity/overview":
            profiles = [p["name"] for p in eng.list_profiles()]
            return self._json(200, {
                "profiles": profiles,
                "fallback_profile": "Дом",
                "hmac_key_present": bool(_read_hmac_key_hex()),
                "identity_map": load_identity_map(),
                "ma_users": eng.list_ma_users(),
                "ma_tokens": eng.get_ma_user_tokens_detail(),
            })
        if path == "/api/identity/speakers":
            speakers = load_speakers()
            if not speakers:
                return self._json(200, {"speakers": []})
            with ThreadPoolExecutor(max_workers=min(4, len(speakers))) as ex:
                result = list(ex.map(read_speaker_identity_safe, speakers))
            return self._json(200, {"speakers": result})
        return None

    def _handle_identity_post(self, path):
        ip = self._client_ip()
        eng = get_wave_engine()
        if path == "/api/identity/map":
            if not _check_rate_limit(f"id_map:{ip}", 30, 60.0):
                return self._json(429, {"error": "Слишком много запросов"})
            body = self._read_json(require_json_ct=True)
            uid = str(body.get("mcp_user_id") or "").strip()
            prof = str(body.get("profile") or "").strip()
            if not _MCP_USER_ID_RE.fullmatch(uid):
                return self._json(400, {"error": "Некорректный mcp_user_id"})
            valid = {p["name"].casefold(): p["name"] for p in eng.list_profiles()}
            canon = valid.get(prof.casefold())
            if not canon:
                return self._json(400, {"error": "Неизвестный профиль"})
            saved = upsert_identity_map_entry(uid, canon)
            _audit_identity_admin("identity_map_upsert", mcp_user_id=uid, profile=canon)
            return self._json(200, {"ok": True, "identity_map": saved})

        m = re.fullmatch(r"/api/identity/speakers/([^/]+)/(sync|disable)", path)
        if m:
            sid = urllib.parse.unquote(m.group(1))
            action = m.group(2)
            if not _check_rate_limit(f"id_sync:{ip}:{sid}", 6, 60.0):
                return self._json(429, {"error": "Слишком много попыток синхронизации"})
            s = get_speaker(sid)
            if not s:
                return self._json(404, {"error": "Колонка не найдена"})
            body = self._read_json(require_json_ct=True)
            overrides = body.get("profile_mcp_ids") if action == "sync" else None
            ok, res = sync_speaker_identity(s, enable=(action == "sync"), profile_mcp_ids=overrides)
            if ok:
                return self._json(200, res)
            status = res.get("status")
            code = 409 if status == "busy" else (400 if status in ("unsupported_version", "user_identity_missing", "invalid_speaker_id") else 500)
            return self._json(code, res)

        if path == "/api/identity/ma_tokens":
            if not _check_rate_limit(f"id_tok:{ip}", 20, 60.0):
                return self._json(429, {"error": "Слишком много запросов"})
            body = self._read_json(require_json_ct=True)
            tokens_in = body.get("tokens")
            origin_in = body.get("origin")
            res = eng.update_ma_user_tokens(tokens_update=tokens_in, origin=origin_in)
            _audit_identity_admin("ma_tokens_updated", count=sum(1 for v in (res.get("configured_profiles") or {}).values() if v))
            return self._json(200, res)

        if path == "/api/identity/ma_tokens/test":
            if not _check_rate_limit(f"id_tok_test:{ip}", 15, 60.0):
                return self._json(429, {"error": "Слишком много проверок"})
            body = self._read_json(require_json_ct=True)
            profile = str(body.get("profile") or "").strip()
            res = eng.test_ma_user_token(profile)
            _audit_identity_admin("ma_token_tested", profile=profile, status=res.get("status"))
            return self._json(200, res)

        return None

    def _handle_identity_delete(self, path):
        eng = get_wave_engine()
        m = re.fullmatch(r"/api/identity/map/([^/]+)", path)
        if m:
            uid = urllib.parse.unquote(m.group(1)).strip()
            if not _MCP_USER_ID_RE.fullmatch(uid):
                return self._json(400, {"error": "Некорректный mcp_user_id"})
            saved = delete_identity_map_entry(uid)
            if saved is None:
                return self._json(404, {"error": "Связь не найдена"})
            _audit_identity_admin("identity_map_delete", mcp_user_id=uid)
            return self._json(200, {"ok": True, "identity_map": saved})

        m = re.fullmatch(r"/api/identity/ma_tokens/([^/]+)", path)
        if m:
            prof = urllib.parse.unquote(m.group(1)).strip()
            valid = {p["name"].casefold(): p["name"] for p in eng.list_profiles()}
            canon = valid.get(prof.casefold())
            if not canon:
                return self._json(404, {"error": "Профиль не найден"})
            res = eng.update_ma_user_tokens(delete_profiles=[canon])
            _audit_identity_admin("ma_token_deleted", profile=canon)
            return self._json(200, res)

        return None

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)
        if path == "/" or path == "/index.html":
            return self._html(200, HTML_PAGE)

        if path.startswith("/api/identity/"):
            if not _is_allowed_host(self.headers.get("Host")):
                return self._json(421, {"error": "Misdirected Request"})
            if not self._is_authorized_mutation():
                return self._json(403, {"error": "Forbidden"})
            try:
                handled = self._handle_identity_get(path)
                if handled is not None:
                    return handled
            except Exception as exc:
                print(f"[identity GET err] {path}: {type(exc).__name__}", flush=True)
                return self._json(500, {"error": "Внутренняя ошибка идентификации"})
            return self._json(404, {"error": "Not found"})

        if path.startswith("/api/wave/") or path == "/api/ha/media_players":
            if not _is_allowed_host(self.headers.get("Host")):
                return self._json(421, {"error": "Misdirected Request"})
            if not _WAVE_SEMAPHORE.acquire(timeout=2.0):
                return self._json(503, {"error": "Сервер занят"})
            try:
                handled = self._handle_wave_get(path, qs)
                if handled is not None:
                    return handled
            except ValueError as exc:
                return self._json(400, {"error": str(exc)})
            except Exception as exc:
                print(f"[wave GET err] {path}: {type(exc).__name__}", flush=True)
                return self._json(500, {"error": "Внутренняя ошибка волны"})
            finally:
                _WAVE_SEMAPHORE.release()
            return self._json(404, {"error": "Not found"})

        if path == "/api/speakers":
            return self._json(200, {"speakers": load_speakers(), "providers": get_providers()})

        m = re.match(r"^/api/speakers/([^/]+)/state$", path)
        if m:
            s = get_speaker(urllib.parse.unquote(m.group(1)))
            if not s:
                return self._json(404, {"error": "Колонка не найдена"})
            return self._json(200, get_speaker_state(s))

        m = re.match(r"^/api/speakers/([^/]+)/logs$", path)
        if m:
            s = get_speaker(urllib.parse.unquote(m.group(1)))
            if not s:
                return self._json(404, {"error": "Колонка не найдена"})
            rc, out, err = ssh_run(s, "tail -n 120 /data/opt/quasar-bridge/service.log 2>/dev/null || echo ''")
            return self._json(200 if rc == 0 else 500, {"logs": out, "error": err})

        self._json(404, {"error": "Not found"})

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if not self._is_authorized_mutation():
            return self._json(403, {"error": "Forbidden"})
        if path.startswith("/api/identity/"):
            if not _is_allowed_host(self.headers.get("Host")):
                return self._json(421, {"error": "Misdirected Request"})
            try:
                handled = self._handle_identity_post(path)
                if handled is not None:
                    return handled
            except ValueError as exc:
                return self._json(400, {"error": str(exc)})
            except _CLIENT_DISCONNECT_ERRORS:
                self.close_connection = True
                return True
            except Exception as exc:
                print(f"[identity POST err] {path}: {type(exc).__name__}", flush=True)
                return self._json(500, {"error": "Внутренняя ошибка идентификации"})
            return self._json(404, {"error": "Not found"})
        if path.startswith("/api/wave/") or path == "/api/ha/media_players":
            if not _is_allowed_host(self.headers.get("Host")):
                return self._json(421, {"error": "Misdirected Request"})
            if not _WAVE_SEMAPHORE.acquire(timeout=2.0):
                return self._json(503, {"error": "Сервер занят"})
            try:
                handled = self._handle_wave_post(path)
                if handled is not None:
                    return handled
            except TrackConflictError as exc:
                return self._json(409, {"error": exc.message, "status": exc.status, "current_track": exc.current_track})
            except LookupError as exc:
                return self._json(404, {"error": str(exc)})
            except ValueError as exc:
                return self._json(400, {"error": str(exc)})
            except _CLIENT_DISCONNECT_ERRORS:
                self.close_connection = True
                return True
            except Exception as exc:
                print(f"[wave POST err] {path}: {type(exc).__name__}", flush=True)
                return self._json(500, {"error": "Внутренняя ошибка волны"})
            finally:
                _WAVE_SEMAPHORE.release()
            return self._json(404, {"error": "Not found"})

        if path == "/api/speakers":
            body = self._read_json()
            name = (body.get("name") or "").strip()
            host = (body.get("host") or "").strip()
            if not name or not host:
                return self._json(400, {"error": "Укажите name и host"})
            try:
                host, port, user = _validate_ssh_target(host, body.get("port") or 2222, "root")
            except ValueError as exc:
                return self._json(400, {"error": str(exc)})
            sid = re.sub(r"[^a-z0-9]+", "-", f"{host}-{port}").strip("-")
            speakers = load_speakers()
            if any(x["id"] == sid for x in speakers):
                sid = sid + "-" + str(len(speakers) + 1)
            speakers.append({"id": sid, "name": name, "host": host, "port": port, "user": user})
            save_speakers(speakers)
            return self._json(200, {"id": sid})

        m = re.match(r"^/api/speakers/([^/]+)/config$", path)
        if m:
            s = get_speaker(urllib.parse.unquote(m.group(1)))
            if not s:
                return self._json(404, {"error": "Колонка не найдена"})
            ok, msg = save_speaker_config(s, self._read_json())
            return self._json(200 if ok else 400, {"ok": ok, "message": msg, "error": None if ok else msg})

        m = re.match(r"^/api/speakers/([^/]+)/action$", path)
        if m:
            s = get_speaker(urllib.parse.unquote(m.group(1)))
            if not s:
                return self._json(404, {"error": "Колонка не найдена"})
            action = self._read_json().get("action", "")
            if action not in ("check-backends", "restart", "start", "stop", "status"):
                return self._json(400, {"error": "Неизвестное действие"})
            rc, out, err = ssh_run(s, f"sh /data/opt/quasar-bridge/app/control.sh {action} 2>&1", timeout=30)
            return self._json(200, {"ok": rc == 0, "output": (out + "\n" + err).strip()})

        self._json(404, {"error": "Not found"})

    def do_DELETE(self):
        path = urllib.parse.urlparse(self.path).path
        if not self._is_authorized_mutation():
            return self._json(403, {"error": "Forbidden"})
        if path.startswith("/api/identity/"):
            if not _is_allowed_host(self.headers.get("Host")):
                return self._json(421, {"error": "Misdirected Request"})
            try:
                handled = self._handle_identity_delete(path)
                if handled is not None:
                    return handled
            except ValueError as exc:
                return self._json(400, {"error": str(exc)})
            except Exception as exc:
                print(f"[identity DELETE err] {path}: {type(exc).__name__}", flush=True)
                return self._json(500, {"error": "Внутренняя ошибка идентификации"})
            return self._json(404, {"error": "Not found"})
        if path.startswith("/api/wave/") or path == "/api/ha/media_players":
            if not _is_allowed_host(self.headers.get("Host")):
                return self._json(421, {"error": "Misdirected Request"})
            if not _WAVE_SEMAPHORE.acquire(timeout=2.0):
                return self._json(503, {"error": "Сервер занят"})
            try:
                handled = self._handle_wave_delete(path)
                if handled is not None:
                    return handled
            except ValueError as exc:
                return self._json(400, {"error": str(exc)})
            except Exception as exc:
                print(f"[wave DELETE err] {path}: {type(exc).__name__}", flush=True)
                return self._json(500, {"error": "Внутренняя ошибка волны"})
            finally:
                _WAVE_SEMAPHORE.release()
            return self._json(404, {"error": "Not found"})
        m = re.match(r"^/api/speakers/([^/]+)$", path)
        if m:
            sid = urllib.parse.unquote(m.group(1))
            speakers = [x for x in load_speakers() if x["id"] != sid]
            save_speakers(speakers)
            return self._json(200, {"ok": True})
        self._json(404, {"error": "Not found"})


class PanelServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        if isinstance(sys.exc_info()[1], _CLIENT_DISCONNECT_ERRORS):
            return
        super().handle_error(request, client_address)


if __name__ == "__main__":
    def _on_term(_signum, _frame):
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _on_term)
    signal.signal(signal.SIGINT, _on_term)
    _ensure_internal_secret(INTERNAL_API_TOKEN_PATH)
    _INTERNAL_TOKEN_ENFORCED = True
    port = int(os.environ.get("PORT", "8099"))
    print(f"Quasar Bridge Panel listening on 0.0.0.0:{port}", flush=True)
    get_wave_engine().start_ma_sync()
    srv = PanelServer(("0.0.0.0", port), Handler)
    try:
        srv.serve_forever()
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        srv.server_close()
        if _wave_engine is not None:
            _wave_engine.close()
