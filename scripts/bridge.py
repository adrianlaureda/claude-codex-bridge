#!/usr/bin/env python3
"""Claude Code <-> Codex (ChatGPT app) bridge.

Claude side drives every Codex thread operation through Codex's own app server.
Codex side messages and manages Claude Code sessions.

A small daemon keeps one app-server connection open (no per-call startup),
stays the writer for threads it starts (so turns can be steered and stopped),
and answers the `send_to_claude` tool the moment an agent calls it. Commands
start it on demand. It listens on a unix socket readable only by this user.

Codex allows one writer per thread. Threads the ChatGPT app has open are held
by the app; `send` detects that and puts the message in the thread's queue,
which the app runs itself. `watch` reads the thread's rollout file, which Codex
writes for every thread, so it streams app-held threads too.

CLAUDE -> CODEX
  bridge.py start "prompt" --role ROLE --cwd D [--title T] [--from S] [--agent NAME] [--no-watch]
                     [--sandbox {workspace-write,read-only} | --full-access] [--no-network]
  bridge.py send <thread> "prompt" [--owner S] [--generation N] [--request-id ID] [--no-watch]
  bridge.py watch <thread> [--timeout S] [--from-start]   stream until the current turn ends
  bridge.py steer <thread> "text" [--owner S] [--generation N] [--request-id ID]
  bridge.py stop <thread> [--owner S] [--generation N] [--request-id ID]
  bridge.py owner <thread> | handoff-offer <thread> <next-owner> | handoff-accept <thread> <id>
  bridge.py request <request-id>             inspect a timed-out mutation before retrying
  bridge.py tidy [--hours 8] [--dry-run] [--quiet]
                                             archive old registered, idle bridge threads
  bridge.py keep <thread> | unkeep <thread> protect or unprotect a registered thread from tidy
  bridge.py list [--limit N] [--search TEXT] [--archived]
  bridge.py read <thread> [--turns N]
  bridge.py status <thread> [--json]         writer, queue and normalized thread state
  bridge.py finished [--unread] [--owner S] [--hours 24] [--agents-later] [--json] [--watch]
                                             last turn of each registered thread; SIN LEER = ended
                                             after the last watch/read; --watch exits on the first
                                             thread state change (works with the daemon down);
                                             --watch --unread exits as soon as something waits to be
                                             read, including turns the user ran in the ChatGPT app
  bridge.py rename <thread> "name" | archive <thread> | unarchive <thread> | fork <thread>
  bridge.py sections | move <thread> <section name or id>
  bridge.py settings <thread> [--model M] [--effort E]
  bridge.py queue <thread> [--delete ID]
  bridge.py goal <thread> ["objective"] [--clear]
  bridge.py models | mcp [server] | mcp-call <server> <tool> ['{json args}'] [--thread T]
  bridge.py rpc <method> ['{json params}']   any of the ~167 app-server methods

CODEX -> CLAUDE
  bridge.py claude-list                      live Claude Code sessions (name, status, ids)
  bridge.py to-claude --to <name|local_id> "message" [--thread T]
  bridge.py relay [--minutes 55]             run by a Claude session under Monitor; prints each
                                             inbox message as one line to deliver with SendMessage
  bridge.py claude-start "prompt" [--cwd D] [--name N] [--no-remote-control]
                                             start a visible background Claude Code session and record its URL
  bridge.py claude-started [--last N]          list recorded sessions with their current status
  bridge.py claude-read <local_id|name|sessionId> [--last N]   recent messages from its transcript

DAEMON
  bridge.py up | down | ping | version
"""
import argparse, fcntl, glob, hashlib, json, math, os, queue, re, shlex, socket, socketserver, stat, subprocess, sys, threading, time, uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

CODEX = os.environ.get("CODEX_BIN",
                       "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex")
HOME = Path(os.environ.get("CLAUDE_CODEX_BRIDGE_HOME", Path.home() / ".claude-codex-bridge"))
SOCK = HOME / "bridge.sock"
INBOX = HOME / "inbox.jsonl"
THREADS = HOME / "threads.json"
LOG = HOME / "events.jsonl"
SESSIONS = Path.home() / ".codex" / "sessions"
ARCHIVED_SESSIONS = Path.home() / ".codex" / "archived_sessions"
LOCKED = "already has an active writer"
BRIDGE_VERSION = "1.1.0"
DAEMON_CODE_HASH = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:16]
OWNER_WRITES = {"turn/start", "turn/steer", "turn/interrupt", "thread/queue/add", "bridge/app-call"}
IDEMPOTENT_WRITES = OWNER_WRITES
REQUEST_JOURNAL = HOME / "requests.json"
DEFAULT_TIDY_HOURS = 8
TIDY_HOURS_ENV = "CLAUDE_CODEX_BRIDGE_TIDY_HOURS"
TIDY_INTERVAL_SECONDS = 3600

TOOL = {
    "type": "function", "name": "send_to_claude",
    "description": ("Send a message to the Claude Code session that dispatched this task. Use it for "
                    "meaningful progress, for a question you cannot resolve yourself, and once at the end "
                    "with the result. Set `wait_for_reply: true` only when blocked pending an answer; set it false "
                    "for progress and final reports. Optional `to` names a different Claude session (name or local_ id)."),
    "inputSchema": {"type": "object", "properties": {"message": {"type": "string"}, "to": {"type": "string"},
                    "wait_for_reply": {"type": "boolean", "description": "true solo si el turno espera respuesta del orquestador"}},
                    "required": ["message"]},
}
# An agent fixing a capture glitch can raise its browser window and take over the user's screen.
# Background-only is the default; foreground needs an explicit marker. One browser per task, pages
# as tabs, a fresh context per clean visit, so a task never spawns a browser per page.
INSTRUCTIONS = ("This task was dispatched by a Claude Code session, not typed by the user. Report back with "
                "the send_to_claude tool: progress when a step finishes, a question when blocked, and the "
                "final result. If send_to_claude is missing or answers 'No handler registered', the user is running "
                "this turn from the ChatGPT app: do not retry it and never ask the user to notify Claude or to carry "
                "messages between agents. Write the full result, or your question, in your final answer: Claude is "
                "notified when the turn ends and reads it. Do not message people, purchase, or change account or security settings "
                "unless the task text says so explicitly. Never take over the user's screen: do not raise, "
                "focus or activate windows, move the pointer, or open a visible browser or app window. Browse "
                "and capture in a headless browser you start yourself (its own user-data-dir, screenshots over "
                "CDP, a hard 60 second limit per page). Run ONE browser for the whole task and open pages as tabs in it "
                "(at most 4 at once); for a clean first visit, give a tab its own browser context "
                "(Target.createBrowserContext) instead of launching another browser. Close it at the end. Foreground computer use is allowed only when the task "
                "text contains FOREGROUND AUTHORIZED; if a step seems to need it, stop and ask with "
                "send_to_claude instead. Every time you tell the user about a thread or session, give its "
                "clickable link: a Claude Code session as claude://claude.ai/epitaxy/<local_id>, a Codex "
                "thread as codex://threads/<id>. Stop and ask with send_to_claude before accepting new "
                "terms, paying, or granting account access (OAuth). Without explicit authorization in the "
                "task text, do not commit, push, merge, deploy, delete, install, change credentials, or "
                "message families or students, and do not write to Abalar, XADE, or Moodle. Keep student "
                "data inside the approved circuit and never put it in logs, commits, or published artifacts. "
                "No datos de alumnado fuera del circuito aprobado ni en logs, commits o artefactos publicados.")


def now():
    return datetime.now().strftime("%H:%M:%S")


def tidy_hours(value=None):
    """Devuelve el umbral de limpieza; la opción explícita prevalece sobre el entorno."""
    raw = value if value is not None else os.environ.get(TIDY_HOURS_ENV, DEFAULT_TIDY_HOURS)
    try:
        hours = float(raw)
    except (TypeError, ValueError):
        hours = float(DEFAULT_TIDY_HOURS)
    if not math.isfinite(hours):
        hours = float(DEFAULT_TIDY_HOURS)
    return max(0, hours)


def tidy_hours_arg(value=None):
    """Formatea el umbral para una invocación hija sin perder decimales válidos."""
    return f"{tidy_hours(value):g}"


def emit(line):
    print(line.replace("\n", " ⏎ "), flush=True)


def append(path, obj):
    """One os.write per record in append mode, so lines from concurrent processes never interleave."""
    HOME.mkdir(parents=True, exist_ok=True)
    data = (json.dumps({"at": datetime.now().isoformat(timespec="seconds"), **obj}) + "\n").encode()
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, data)
    finally:
        os.close(fd)


def tail_lines(path, limit=4_000_000):
    """Complete lines from the last `limit` bytes of a file, as bytes. Logs here reach 1.4 GB."""
    with open(path, "rb") as f:
        f.seek(0, 2)
        size = f.tell()
        base = max(0, size - limit)
        f.seek(base)
        if base:
            f.readline()
        return f.read().split(b"\n")


def load_threads():
    try:
        rows = json.loads(THREADS.read_text())
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        raise ValueError(f"threads.json no se puede leer o está corrupto: {exc}") from exc
    if not isinstance(rows, dict) or any(not isinstance(row, dict) for row in rows.values()):
        raise ValueError("threads.json debe ser un objeto JSON de registros")
    return rows


def _remaining(deadline):
    remaining = deadline - time.monotonic()
    if not math.isfinite(remaining) or remaining <= 0:
        raise TimeoutError("petición vencida; no se inicia ninguna operación")
    return remaining


def _thread_lock(deadline=None):
    HOME.mkdir(parents=True, exist_ok=True)
    fd = os.open(HOME / "threads.lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        if deadline is None:
            fcntl.flock(fd, fcntl.LOCK_EX)
        else:
            while True:
                _remaining(deadline)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    time.sleep(min(0.01, _remaining(deadline)))
        return fd
    except BaseException:
        os.close(fd)
        raise


def _write_threads(data):
    tmp = THREADS.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=1))
    tmp.replace(THREADS)


def save_thread_locked(tid, **kw):
    """Actualiza el registro cuando el llamador ya posee threads.lock."""
    d = load_threads()
    d.setdefault(tid, {}).update(kw)
    _write_threads(d)


def save_thread(tid, **kw):
    lock = _thread_lock()
    try:
        save_thread_locked(tid, **kw)
    finally:
        fcntl.flock(lock, fcntl.LOCK_UN)
        os.close(lock)


def reconcile_queue_entries(tid, consumed_ids):
    """Retira una sola vez los envíos identificados como consumidos por un turno."""
    if not consumed_ids:
        return
    lock = _thread_lock()
    try:
        d = load_threads()
        record = d.get(tid)
        if not isinstance(record, dict):
            return
        entries = list(record.get("queued_entries") or [])
        consumed = set(map(str, consumed_ids))
        remaining = [entry for entry in entries if str(entry.get("id")) not in consumed]
        entries = remaining
        record["queued_entries"] = entries
        _write_threads(d)
    finally:
        _release_thread_lock(lock)


def update_thread(tid, change, deadline=None, registry_locked=False):
    """Actualiza una lease bajo el mismo lock entre procesos que protege el registro."""
    lock = None if registry_locked else _thread_lock(deadline)
    try:
        rows = load_threads()
        row = rows.get(tid)
        if row is None:
            return None
        result = change(row)
        _write_threads(rows)
        return result
    finally:
        if lock is not None:
            fcntl.flock(lock, fcntl.LOCK_UN)
            os.close(lock)


def request_record(request_id):
    dir_fd = _private_state_dir()
    try:
        try:
            fd = _open_private_file(dir_fd, REQUEST_JOURNAL.name, os.O_RDONLY)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "r", encoding="utf-8") as journal:
            rows = json.load(journal)
    finally:
        os.close(dir_fd)
    if not isinstance(rows, dict):
        raise ValueError("requests.json no contiene un objeto JSON")
    record = rows.get(request_id)
    if record is not None and not isinstance(record, dict):
        raise ValueError("requests.json contiene un recibo inválido")
    return record


def request_fingerprint(params):
    canonical = json.dumps(params, sort_keys=True, separators=(",", ":"),
                           ensure_ascii=False, allow_nan=False).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def write_request_record(request_id, record):
    """Guarda estados mínimos y duraderos; no persiste prompts ni respuestas completas."""
    dir_fd = _private_state_dir()
    try:
        fd = _open_private_file(dir_fd, "requests.lock", os.O_RDWR | os.O_CREAT)
    except BaseException:
        os.close(dir_fd)
        raise
    temp_name = f"requests.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            try:
                journal_fd = _open_private_file(dir_fd, REQUEST_JOURNAL.name, os.O_RDONLY)
            except FileNotFoundError:
                rows = {}
            else:
                with os.fdopen(journal_fd, "r", encoding="utf-8") as journal:
                    rows = json.load(journal)
        except FileNotFoundError:
            rows = {}
        if not isinstance(rows, dict):
            raise ValueError("requests.json no contiene un objeto JSON")
        rows[request_id] = record
        temp_fd = os.open(temp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
                          0o600, dir_fd=dir_fd)
        os.fchmod(temp_fd, 0o600)
        with os.fdopen(temp_fd, "w", encoding="utf-8") as temp_file:
            json.dump(rows, temp_file, indent=1)
            temp_file.flush()
            os.fsync(temp_file.fileno())
        os.replace(temp_name, REQUEST_JOURNAL.name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        os.fsync(dir_fd)
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)
        try:
            os.unlink(temp_name, dir_fd=dir_fd)
        except FileNotFoundError:
            pass
        os.close(dir_fd)


def _private_state_dir():
    if REQUEST_JOURNAL.parent != HOME:
        raise ValueError("requests.json debe estar dentro del directorio privado del bridge")
    HOME.mkdir(parents=True, exist_ok=True, mode=0o700)
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    dir_fd = os.open(HOME, flags)
    info = os.fstat(dir_fd)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
        os.close(dir_fd)
        raise PermissionError("el directorio del bridge no es un directorio privado del usuario actual")
    os.fchmod(dir_fd, 0o700)
    return dir_fd


def _open_private_file(dir_fd, name, flags):
    flags |= getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(name, flags, 0o600, dir_fd=dir_fd)
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
        os.close(fd)
        raise PermissionError(f"{name} debe ser un archivo regular privado del usuario actual")
    os.fchmod(fd, 0o600)
    return fd


def mark_consumed(tid, turn_id=None, seen_at=None):
    """Anota qué final de turno se leyó, para que `finished` no lo dé por pendiente.

    Se guarda el turno observado (`consumed_turn`) y la hora de la observación (`seen_at`,
    tomada antes de leer), no la de esta escritura: un turno que termine entre la lectura y
    la marca sigue pendiente. La marca solo avanza (ids UUIDv7, ordenados por tiempo).
    Solo hilos registrados: un hilo ajeno al bridge no entra en threads.json por leerlo."""
    seen_at = seen_at if seen_at is not None else time.time()
    try:
        lock = _thread_lock()
    except OSError:
        return  # sin marca el vigilante avisa de más, nunca de menos
    try:
        d = load_threads()
        meta = d.get(tid)
        if meta is None:
            return
        if turn_id and str(turn_id) >= str(meta.get("consumed_turn") or ""):
            meta["consumed_turn"] = str(turn_id)
        meta["consumed_at"] = max(seen_at, meta.get("consumed_at") or 0)
        _write_threads(d)
    except OSError:
        pass
    finally:
        fcntl.flock(lock, fcntl.LOCK_UN)
        os.close(lock)


ROLLOUT_ID = re.compile(r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})(?:_\d+)?\.jsonl(?:\.zst)?$")
ROLLOUT_NAME = re.compile(r"rollout-.*?([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})(?:_\d+)?\.jsonl$")


def _birth(tid):
    """Hora de creación de un hilo: va en su id (UUIDv7). None si el id es de otro tipo."""
    digits = str(tid).replace("-", "")
    if len(digits) != 32 or digits[12] != "7":
        return None
    try:
        return int(digits[:12], 16) / 1000
    except ValueError:
        return None


def recent_rollouts(hours, now_ts, wanted=()):
    """{hilo: rollout más reciente} mirando solo las carpetas de día recientes, sin el daemon.

    `finished` lo llama un vigilante cada pocos segundos: recorrer todo ~/.codex/sessions sería caro.
    Un hilo retomado sigue escribiendo en la carpeta del día en que nació, así que para los `wanted`
    se mira también esa."""
    found = {}
    days = int(hours // 24) + 2
    stamps = [now_ts - back * 86400 for back in range(days)] + [s for s in map(_birth, wanted) if s]
    folders = list(dict.fromkeys(SESSIONS / f"{d:%Y}" / f"{d:%m}" / f"{d:%d}"
                                 for d in map(datetime.fromtimestamp, stamps)))
    # Un hilo archivado mueve su rollout a archived_sessions (plano); los .zst antiguos no casan.
    folders.append(ARCHIVED_SESSIONS)
    for folder in folders:
        try:
            names = os.listdir(folder)
        except OSError:
            continue
        for name in names:
            m = ROLLOUT_NAME.match(name)
            if not m or (wanted and m.group(1) not in wanted):
                continue
            path = str(folder / name)
            try:
                mtime = os.path.getmtime(path)
            except (FileNotFoundError, NotADirectoryError):
                # El app mueve rollouts a archived_sessions mientras este barrido enumera.
                continue
            except OSError:
                continue
            if now_ts - mtime > hours * 3600:
                continue
            if m.group(1) not in found or mtime > found[m.group(1)][1]:
                found[m.group(1)] = (path, mtime)
    return {tid: path for tid, (path, _) in found.items()}


def _epoch(stamp):
    try:
        return datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


TURN_EVENTS = (b'"task_started"', b'"task_complete"', b'"turn_aborted"', b'"task_aborted"')


def _message_client_id(item):
    """Identificador de cliente conservado al convertir una entrada de cola en UserMessage."""
    value = item.get("clientId") or item.get("client_id") or item.get("clientUserMessageId")
    return str(value) if value else None


TURN_TAIL = 2_000_000
_TURN_CACHE = {}  # ruta -> (firma del archivo y de la cola, detalles)


def _last_turn_offset(path, block=8_000_000):
    """Byte de la línea donde empieza el último turno, o None. Busca hacia atrás por bloques: un solo
    turno con capturas o audio pasa de 100 MB y no cabe en el trozo final."""
    mark = b'"task_started"'
    with open(path, "rb") as f:
        end, carry = f.seek(0, 2), b""
        while end > 0:
            start = max(0, end - block)
            f.seek(start)
            data = f.read(end - start) + carry
            hit = data.rfind(mark)
            if hit >= 0:
                newline = data.rfind(b"\n", 0, hit)
                while newline < 0 and start > 0:  # la línea empieza en un bloque anterior
                    end, start = start, max(0, start - block)
                    f.seek(start)
                    data = f.read(end - start)
                    newline = data.rfind(b"\n")
                return start + newline + 1
            carry, end = data[:len(mark) - 1], start
    return None


def _lines_from(path, offset):
    """Líneas desde un byte, una a una, sin cargar el turno entero en memoria."""
    with open(path, "rb") as f:
        f.seek(offset)
        yield from f


def turn_details(path, queue_entries=()):
    """Devuelve el estado y la hora de cambio del último turno real del rollout."""
    try:
        info = os.stat(path)
        key = (info.st_size, info.st_mtime_ns,
               tuple((str(q.get("id")), str(q.get("client_user_message_id"))) for q in queue_entries))
        cached = _TURN_CACHE.get(str(path))
        if cached and cached[0] == key:
            return dict(cached[1])
        details, saw_start = _scan_turn(tail_lines(path, limit=TURN_TAIL), queue_entries)
        if info.st_size > TURN_TAIL and details["turn_status"] in ("done", "aborted"):
            # Terminó, pero algo quedó fuera del trozo final: el envío en cola que un turno anterior ya
            # consumió o el comienzo de este. Darlo por «en marcha» hacía que nadie se enterase nunca.
            offset = None
            if len(details["consumed_queue_ids"]) < len(queue_entries):
                offset = 0
            elif not saw_start:
                offset = _last_turn_offset(path)
            if offset is not None:
                details, _ = _scan_turn(_lines_from(path, offset), queue_entries)
    except (OSError, ValueError):
        return {"turn_status": "unknown", "ended_at": None, "turn_id": None,
                "last_changed_at": None, "input_request": None, "consumed_queue_ids": [],
                "uncertain": True}
    _TURN_CACHE[str(path)] = (key, details)
    return dict(details)


def _scan_turn(lines, queue_entries=()):
    """(detalles del último turno de esas líneas, si se vio su comienzo)."""
    status, ended, turn, changed, input_request = "unknown", None, None, None, False
    consumed_queue_ids = []
    pending_entries = list(queue_entries)
    saw_task_started = False
    for raw in lines:
        if not any(k in raw for k in TURN_EVENTS + (b'"item_completed"',)):
            continue
        try:
            o = json.loads(raw)
        except ValueError:
            continue
        p = o.get("payload") or {}
        kind = p.get("type")
        if kind == "task_started":
            status, ended, turn, changed, input_request = "running", None, p.get("turn_id"), _epoch(o.get("timestamp")), False
            saw_task_started = True
        elif kind == "item_completed":
            item = p.get("item") or {}
            if item.get("type") in ("UserMessage", "userMessage"):
                client_id = _message_client_id(item)
                if client_id:
                    eligible = next((entry for entry in pending_entries
                                     if entry.get("client_user_message_id") == client_id), None)
                    if eligible is not None:
                        consumed_queue_ids.append(str(eligible.get("id")))
                        pending_entries.remove(eligible)
            elif item.get("type") == "DynamicToolCall" and item.get("tool") == "send_to_claude":
                args = item.get("arguments") or {}
                if isinstance(args, str):
                    try:
                        args = json.loads(args)
                    except ValueError:
                        args = {}
                flag = args.get("wait_for_reply")
                input_request = flag if isinstance(flag, bool) else (False if "wait_for_reply" not in args else None)
        elif kind == "task_complete":
            status, ended, turn = "done", _epoch(o.get("timestamp")), p.get("turn_id") or turn
            changed = ended
        elif kind in ("turn_aborted", "task_aborted"):
            status, ended, turn = "aborted", _epoch(o.get("timestamp")), p.get("turn_id") or turn
            changed = ended
    return {"turn_status": status, "ended_at": ended, "turn_id": turn,
            "last_changed_at": changed, "input_request": input_request,
            "consumed_queue_ids": consumed_queue_ids,
            "uncertain": False}, saw_task_started


def turn_state(path):
    """Compatibilidad: (estado, fin, turno) del último turno del rollout."""
    details = turn_details(path)
    return details["turn_status"], details["ended_at"], details["turn_id"]


def is_unread(state, ended, turn, meta):
    """Pendiente si el último turno acabó y no es el que se leyó (o, sin id, acabó tras la lectura)."""
    if state not in ("done", "aborted") or not ended:
        return False
    consumed_turn = meta.get("consumed_turn")
    if turn and consumed_turn:
        return str(turn) > str(consumed_turn)
    return ended > (meta.get("consumed_at") or 0)


def _state_label(details, meta, queued=None):
    legacy_queue_pending = bool(meta.get("queued_at") and meta.get("queued_count"))
    queue_pending = (bool(meta.get("queued_entries")) or legacy_queue_pending) if queued is None else bool(queued)
    if details.get("uncertain") or queue_pending or details["turn_status"] in ("running", "unknown"):
        return "running"
    if not details.get("last_changed_at"):
        return "running"
    if details["turn_status"] == "aborted":
        return "failed"
    if details["turn_status"] == "done":
        if details["input_request"] is None:
            return "running"
        if details["input_request"]:
            return "waiting_input"
        return "done_unread" if is_unread("done", details["ended_at"], details["turn_id"], meta) else "done_read"
    return "running"


def _api_turn_details(thread, queue_entries=()):
    turns = thread.get("turns") or []
    turn = turns[-1] if turns else {}
    raw_status = str(turn.get("status", "")).lower()
    mapped = {"inprogress": "running", "in_progress": "running", "running": "running",
              "started": "running", "failed": "aborted", "aborted": "aborted",
              "interrupted": "aborted",
              "cancelled": "aborted", "canceled": "aborted"}.get(raw_status)
    if mapped is None:
        mapped = "done" if raw_status in ("completed", "complete", "done") else "unknown"
    input_request = False
    consumed = []
    pending_entries = list(queue_entries)
    for item in turn.get("items", []):
        item_type = item.get("type")
        if item_type in ("UserMessage", "userMessage"):
            client_id = _message_client_id(item)
            if client_id:
                eligible = next((entry for entry in pending_entries
                                 if entry.get("client_user_message_id") == client_id), None)
                if eligible is not None:
                    consumed.append(str(eligible.get("id")))
                    pending_entries.remove(eligible)
        elif item_type in ("DynamicToolCall", "dynamicToolCall") and item.get("tool") == "send_to_claude":
            args = item.get("arguments") or {}
            if isinstance(args, str):
                try:
                    args = json.loads(args)
                except ValueError:
                    args = {}
            flag = args.get("wait_for_reply")
            input_request = flag if isinstance(flag, bool) else (False if "wait_for_reply" not in args else None)
    transition_key = "startedAt" if mapped == "running" else "completedAt"
    changed = _timestamp(turn.get(transition_key))
    return {"turn_status": mapped, "turn_id": turn.get("id"), "ended_at": changed if mapped != "running" else None,
            "last_changed_at": changed, "input_request": input_request,
            "consumed_queue_ids": consumed,
            "uncertain": False}, raw_status


def _snapshot_signature(thread):
    turns = thread.get("turns") or []
    if not turns:
        return None
    last = turns[-1]
    return (last.get("id"), last.get("status"), last.get("updatedAt"), last.get("completedAt"))


def _queued_ids(rows):
    ids = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        submission = row.get("queuedSubmission") or row
        identifier = submission.get("id") or submission.get("queuedSubmissionId")
        ids.append(str(identifier) if identifier is not None else json.dumps(row, sort_keys=True))
    return ids


def _iso_time(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z") if value else None


def thread_owner(meta):
    """A quién hay que avisar: a quien encargó el hilo o, tras un traspaso, a quien lo recibió."""
    owner, sender = meta.get("owner"), meta.get("from")
    return owner if (meta.get("owner_generation") or 1) > 1 else sender or owner


AGENT_GRACE = 600


def finished_threads(hours=24, owner=None, now_ts=None, agents_later=False):
    """Hilos registrados con actividad en las últimas `hours` horas y el estado de su último turno.

    `unread` es True cuando el turno terminó después de la última lectura (watch/read).
    Con `agents_later` los hilos de un subagente esperan AGENT_GRACE: si los sigue él, ya los habrá
    leído; si acabó o es Adri quien escribe en ellos desde la app, avisan igual."""
    now_ts = now_ts or time.time()
    threads = {tid: meta for tid, meta in load_threads().items()
               if not owner or thread_owner(meta) == owner}
    if not threads:
        return []
    rollouts = recent_rollouts(hours, now_ts, threads)
    rows = []
    for tid, meta in threads.items():
        path = rollouts.get(tid)
        if not path:
            continue
        try:
            activity = os.path.getmtime(path)
        except OSError:
            activity = None
        if activity is not None and now_ts - activity > hours * 3600:
            continue
        entries = meta.get("queued_entries") or []
        details = turn_details(path, entries)
        if details["uncertain"]:
            refreshed = recent_rollouts(hours, now_ts, (tid,)).get(tid)
            if refreshed and refreshed != path:
                path = refreshed
                details = turn_details(path, entries)
                try:
                    activity = os.path.getmtime(path)
                except OSError:
                    activity = None
        if agents_later and meta.get("agent") and now_ts - (details["ended_at"] or now_ts) < AGENT_GRACE:
            continue
        if details["consumed_queue_ids"]:
            reconcile_queue_entries(tid, details["consumed_queue_ids"])
            meta = load_threads().get(tid, meta)
        state = _state_label(details, meta)
        queue_times = [_timestamp(q.get("queued_at")) for q in meta.get("queued_entries", [])]
        queue_times = [stamp for stamp in queue_times if stamp is not None]
        changed_at = max([stamp for stamp in (details["last_changed_at"], *(queue_times if state == "running" else ())) if stamp is not None],
                         default=None)
        unread = ((state == "waiting_input" and is_unread("done", details["ended_at"], details["turn_id"], meta)) or
                  state == "done_unread" or
                  (state == "failed" and is_unread("aborted", details["ended_at"], details["turn_id"], meta)))
        rows.append({"thread": tid, "title": meta.get("title"), "agent": meta.get("agent"),
                     "from": meta.get("from"), "role": meta.get("role"), "state": state,
                     "last_changed_at": _iso_time(changed_at),
                     "last_changed_epoch": changed_at,
                     "turn_id": details["turn_id"], "ended_at": details["ended_at"],
                     "activity_at": activity or 0,
                     "unread": unread, "uncertain": details["uncertain"]})
    return sorted(rows, key=lambda r: r["activity_at"])


def cmd_finished(a):
    later = getattr(a, "agents_later", False)
    rows = finished_threads(a.hours, a.owner, agents_later=later)
    # Con --unread, lo que ya espera lectura se avisa al momento: si no, un turno que termina entre una
    # vigilancia y la siguiente pasaría a ser el punto de partida y no lo vería nadie.
    if getattr(a, "watch", False) and not (a.unread and any(r["unread"] for r in rows)):
        baseline = {r["thread"]: (r["state"], r.get("last_changed_at"), r.get("turn_id")) for r in rows}
        while True:
            time.sleep(getattr(a, "interval", 0.5))
            current = finished_threads(a.hours, a.owner, agents_later=later)
            changed = [r for r in current if not r.get("uncertain") and (r["thread"] not in baseline or
                       baseline[r["thread"]] != (r["state"], r.get("last_changed_at"), r.get("turn_id")))]
            if a.unread:
                changed = [r for r in changed if r["unread"]]
            if changed:
                rows = changed
                break
    if a.unread:
        rows = [r for r in rows if r["unread"]]
    if a.json:
        print(json.dumps(rows, ensure_ascii=False))
        return 0
    for r in rows:
        mark = "SIN LEER" if r["unread"] else ""
        print(f"{r['state']:<8} {mark:<8} {(r['agent'] or '-')[:20]:<20} {(r['title'] or '-')[:40]:<40} {r['thread']}")
    return 0


def normalize_cwd(value):
    """Devuelve un directorio existente, absoluto y normalizado."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("--cwd debe ser un directorio existente no vacío")
    try:
        cwd = Path(value).expanduser().resolve(strict=True)
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        raise ValueError(f"--cwd no es un directorio existente: {value!r}") from exc
    if not cwd.is_dir():
        raise ValueError(f"--cwd no es un directorio existente: {value!r}")
    return cwd


def route_model(role):
    """Resuelve provider, modelo y esfuerzo mediante el router canónico, sin fallback."""
    command = ["uv", "run", "python3", str(Path.home() / ".dotfiles/ai/scripts/model-routing.py"),
               "--role", role, "--format", "json"]
    try:
        result = subprocess.run(command, cwd=Path.home() / ".dotfiles/ai", stdin=subprocess.DEVNULL,
                                capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"fallo del router canónico: {exc}") from exc
    if result.returncode:
        detail = (result.stderr or result.stdout or "sin detalle").strip()
        raise ValueError(f"fallo del router canónico: {detail[:300]}")
    try:
        routed = json.loads(result.stdout)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ValueError("el router canónico devolvió JSON inválido") from exc
    if not isinstance(routed, dict):
        raise ValueError("el router canónico no devolvió un objeto JSON")
    if routed.get("provider") != "openai":
        raise ValueError(f"proveedor del router no permitido: {routed.get('provider')!r}")
    model, effort = routed.get("model"), routed.get("effort")
    if not isinstance(model, str) or not model.strip():
        raise ValueError("el router canónico no devolvió un modelo válido")
    if not isinstance(effort, str) or not effort.strip():
        raise ValueError("el router canónico no devolvió un esfuerzo válido")
    return {"provider": "openai", "model": model.strip(), "effort": effort.strip()}


def execution_policy(cwd, sandbox=None, full_access=False, no_network=False):
    """Construye las formas de sandbox aceptadas por thread/start y turn/start."""
    if full_access and no_network:
        raise ValueError("--no-network no es compatible con --full-access")
    if full_access:
        mode = "danger-full-access"
    else:
        mode = sandbox or "workspace-write"
    if mode == "workspace-write":
        network_access = not no_network
        return mode, network_access, {"sandbox_workspace_write.network_access": network_access}, {
            "type": "workspaceWrite", "networkAccess": network_access, "writableRoots": [str(cwd)]
        }
    if mode == "read-only":
        return mode, False, {}, {"type": "readOnly", "networkAccess": False}
    if mode == "danger-full-access":
        return mode, True, {}, {"type": "dangerFullAccess"}
    raise ValueError(f"sandbox no permitido: {mode!r}")


# ---------------------------------------------------------------- app server

def compact_error(value, limit=500):
    """Reduce un error a una línea y evita volcar datos de la petición en los logs."""
    text = str(value).strip().replace("\n", " ⏎ ")
    return (text or type(value).__name__)[:limit]


def redact_sensitive(value):
    """Redacta tokens y valores con aspecto de secreto antes de registrar texto."""
    text = str(value).replace("\n", " ⏎ ")
    text = re.sub(r"Bearer\s+\S+", "Bearer [REDACTED]", text, flags=re.IGNORECASE)
    text = re.sub(r"\bsk-[A-Za-z0-9_-]+\b", "[REDACTED]", text)
    text = re.sub(r"\b(key|token|password)\s*=\s*\S+", r"\1=[REDACTED]", text, flags=re.IGNORECASE)
    return re.sub(r"\b[A-Za-z0-9+/=_-]{24,}\b", "[REDACTED]", text)


class AppServerSendError(OSError):
    """Fallo del envío, con indicación de si llegó algún byte al proceso."""

    def __init__(self, method, cause, written=False):
        self.method = method
        self.cause = cause
        self.written = written
        super().__init__(f"{method}: app server send failed: {compact_error(cause)}")


class AppServer:
    """One JSON-RPC connection to `codex app-server` over stdio."""

    def __init__(self, on_request=None, on_note=None):
        if not os.access(CODEX, os.X_OK):
            sys.exit(f"Codex binary not found at {CODEX}. Set CODEX_BIN.")
        self.on_request, self.on_note = on_request, on_note
        self.n, self.waiting, self.wlock = 0, {}, threading.Lock()
        self.pending_archives = {}  # hilo → respuesta aún pendiente tras un timeout
        self.p, self._stderr_thread = None, None
        self._pump_done = threading.Event()
        self._stderr_state = {"lines": 0, "error": None}
        for attempt in range(2):
            proc = None
            waiting = {}
            pump_done = threading.Event()
            stderr_state = {"lines": 0, "error": None}
            try:
                proc = subprocess.Popen([CODEX, "app-server"], stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                        cwd=Path.home(), text=True, bufsize=1)
                self.p = proc
                self.waiting = waiting
                self._pump_done = pump_done
                self._stderr_state = stderr_state
                self._stderr_thread = threading.Thread(target=self._read_stderr,
                                                        args=(proc.stderr, stderr_state), daemon=True)
                self._stderr_thread.start()
                # A reader thread, not select(): select() misses lines Python already buffered.
                threading.Thread(target=self._pump, args=(proc, waiting, pump_done), daemon=True).start()
                result = self.call("initialize", {
                    "clientInfo": {"name": "claude-codex-bridge", "version": "1"},
                    "capabilities": {"experimentalApi": True},
                }, proc=proc, waiting=waiting)
                if "error" in result:
                    raise RuntimeError((result.get("error") or {}).get("message", "initialize failed"))
                self._send({"jsonrpc": "2.0", "method": "initialized"}, proc=proc)
                return
            except Exception as exc:
                self._log_start_error(exc, proc, stderr_state, self._stderr_thread, attempt + 1)
                self._wake_waiting(waiting)
                self._terminate(proc)
                if attempt:
                    raise

    def _read_stderr(self, stream, state):
        try:
            for line in stream:
                line = line.strip()
                state["lines"] += 1
                if state["error"] is None and line.startswith("Error:"):
                    state["error"] = redact_sensitive(line)
        except (OSError, ValueError):
            pass

    def _stderr_summary(self, state, thread, proc):
        if thread and proc and proc.poll() is not None:
            thread.join(timeout=0.5)
        error_line = state.get("error")
        return "Error:" if error_line else None

    def _log_start_error(self, exc, proc, stderr_state, stderr_thread, attempt):
        record = {"event": "app_server_start_error", "pid": proc.pid if proc else None,
                  "method": "initialize", "attempt": attempt,
                  "returncode": proc.poll() if proc else None,
                  "stderr_lines": stderr_state["lines"]}
        stderr_error = self._stderr_summary(stderr_state, stderr_thread, proc)
        if stderr_error:
            record["stderr_error"] = stderr_error
        append(LOG, record)
        detail = f" stderr_error={stderr_error}" if stderr_error else ""
        emit(f"app-server start error pid={record['pid']} method=initialize "
             f"returncode={record['returncode']} stderr_lines={record['stderr_lines']}{detail}")

    def _send(self, o, proc=None):
        proc = proc or self.p
        with self.wlock:
            payload = (json.dumps(o) + "\n").encode()
            sent = 0
            try:
                while sent < len(payload):
                    count = os.write(proc.stdin.fileno(), payload[sent:])
                    if not count:
                        raise BrokenPipeError("app server stdin accepted no bytes")
                    sent += count
            except (BrokenPipeError, OSError) as exc:
                raise AppServerSendError(o.get("method", "response"), exc, written=sent > 0) from exc

    def _pump(self, proc, waiting, pump_done):
        try:
            for line in proc.stdout:
                if proc is not self.p:
                    continue
                try:
                    o = json.loads(line)
                except ValueError:
                    continue
                if "id" in o and "method" not in o:
                    q = waiting.pop(o["id"], None)
                    if q:
                        q.put(o)
                elif "id" in o:
                    threading.Thread(target=self._request, args=(proc, o), daemon=True).start()
                elif self.on_note:
                    self.on_note(o)
        except (ValueError, OSError):
            pass
        finally:
            self._wake_waiting(waiting)
            pump_done.set()

    def _request(self, proc, o):
        result = self.on_request(o) if self.on_request else None
        try:
            if result is None:
                self._send({"jsonrpc": "2.0", "id": o["id"],
                            "error": {"code": -32601, "message": f"{o['method']} is not handled by the bridge"}},
                           proc=proc)
            else:
                self._send({"jsonrpc": "2.0", "id": o["id"], "result": result}, proc=proc)
        except (AppServerSendError, BrokenPipeError, OSError):
            pass

    @staticmethod
    def _wake_waiting(waiting):
        for q in list(waiting.values()):
            q.put({"error": {"message": "Codex app server exited"}})
        waiting.clear()

    @staticmethod
    def _terminate(proc):
        if not proc:
            return
        try:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=1)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
                proc.wait(timeout=0.5)
            except (OSError, subprocess.TimeoutExpired):
                pass
        except OSError:
            pass
        finally:
            AppServer._close_streams(proc)

    @staticmethod
    def _close_streams(proc):
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            try:
                if stream:
                    stream.close()
            except (OSError, ValueError):
                pass

    def call(self, method, params, timeout=60, proc=None, waiting=None):
        proc = proc or self.p
        waiting = waiting if waiting is not None else self.waiting
        tid = params.get("threadId")
        pending = self.pending_archives.get(tid)
        if method == "thread/read" and pending is not None:
            # Leer archived=False antes de que termine archive no confirma nada.
            if pending.empty():
                return {"error": {"message": "archive pendiente; no se puede conciliar todavía"}}
            self.pending_archives.pop(tid)
        with self.wlock:
            self.n += 1
            i = self.n
        q = queue.Queue()
        waiting[i] = q
        if proc.poll() is not None:
            waiting.pop(i, None)
            raise AppServerSendError(method, "process already terminated")
        try:
            self._send({"jsonrpc": "2.0", "id": i, "method": method, "params": params}, proc=proc)
        except AppServerSendError:
            waiting.pop(i, None)
            raise
        except (BrokenPipeError, OSError) as exc:
            waiting.pop(i, None)
            raise AppServerSendError(method, exc) from exc

        try:
            return q.get(timeout=timeout)
        except queue.Empty:
            error = {"message": f"{method}: no response in {timeout}s"}
            if method == "thread/archive":
                # El envío ya se completó: conservar la respuesta tardía, nunca reenviar.
                self.pending_archives[tid] = q
                error["data"] = {"archive_uncertain": True}
            else:
                waiting.pop(i, None)
            return {"error": error}

    def close(self):
        proc = self.p
        if not proc:
            return
        self._wake_waiting(self.waiting)
        self._terminate(proc)


# ---------------------------------------------------------------- daemon

def handle_tool_call(o):
    m, p = o["method"], o.get("params") or {}
    if m == "item/tool/call" and p.get("tool") == "send_to_claude":
        args = p.get("arguments") or {}
        tid = p.get("threadId")
        # Every message goes to the inbox, so it reaches Claude through the relay even when no
        # watch is running. Without `to`, it goes to the session that started the thread.
        to = args.get("to") or load_threads().get(tid, {}).get("from")
        if not to:
            return {"success": False, "contentItems": [{"type": "inputText", "text":
                    "No Claude session is attached to this thread. Name one with `to` (see bridge.py claude-list)."}]}
        append(INBOX, {"id": uuid.uuid4().hex[:8], "from_thread": tid, "to": to, "via": "tool",
                       "message": args.get("message", "")})
        return {"success": True, "contentItems": [{"type": "inputText", "text": f"Queued for Claude session {to}."}]}
    if "pproval" in m:
        append(LOG, {"event": "approval_declined", "method": m, "thread": p.get("threadId")})
        return {"decision": "decline"}
    return None


# Methods that make the connection a thread's writer. Codex holds the writer lock for as long
# as the process keeps the thread loaded, and there is no unload call. So each written thread
# gets its own short-lived worker process, closed a few seconds after its turn ends; that
# releases the lock and the ChatGPT app can open the thread again.
WRITES = {"thread/start", "thread/fork", "thread/resume", "turn/start", "turn/steer", "turn/interrupt",
          "turn/settings/update", "thread/compact/start", "thread/shellCommand", "review/start",
          "mcpServer/tool/call", "thread/inject_items", "thread/rollback", "thread/revert", "bridge/app-call"}
IDLE_CLOSE = 5


class Daemon:
    def __init__(self):
        self.started_at = datetime.now().astimezone().isoformat(timespec="seconds")
        self.request_locks = defaultdict(threading.Lock)
        self.request_locks_guard = threading.Lock()
        self.mlock = threading.Lock()
        self._main = AppServer(on_request=handle_tool_call)  # reads and management, holds no locks
        self.workers = {}                      # threadId -> AppServer
        self.running = {}                      # threadId -> active turn id
        self.done = set()                      # turn ids already completed
        self.touched = {}                      # threadId -> last use
        self.inflight = defaultdict(int)       # threadId -> calls in progress on its worker
        self.tlocks = defaultdict(threading.Lock)  # one worker start per thread at a time
        self.cycle_locks = defaultdict(threading.RLock)  # decisión de tidy y todos los RPC del hilo
        self.lock = threading.Lock()
        self._tidy_stop = threading.Event()
        self._tidy_thread = None
        threading.Thread(target=self._reap, daemon=True).start()

    @property
    def main(self):
        """Restart the read connection if its app server exited, instead of failing every read."""
        with self.mlock:
            if self._main is None or self._main.p.poll() is not None:
                append(LOG, {"event": "main_restarted"})
                self._main = AppServer(on_request=handle_tool_call)
            return self._main

    def _main_call(self, method, params, timeout):
        for attempt in range(2):
            worker = self.main
            try:
                return worker.call(method, params, timeout)
            except AppServerSendError as exc:
                with self.mlock:
                    if self._main is worker:
                        self._main = None
                worker.close()
                if exc.written:
                    raise
                if attempt:
                    raise

    def call(self, method, params=None, timeout=60):
        """Expone la interfaz de Client para el barrido en segundo plano."""
        request = dict(params or {})
        request["_timeout"] = timeout
        return self.rpc(method, request)

    def _periodic_tidy(self):
        while not self._tidy_stop.is_set():
            try:
                if os.environ.get("CLAUDE_CODEX_BRIDGE_AUTOTIDY", "1").strip() != "0":
                    result = cmd_tidy(self, argparse.Namespace(hours=tidy_hours(), dry_run=False, quiet=True), silent=True)
                    if result:
                        raise RuntimeError("el barrido terminó con errores; ver tidy_failed")
            except (Exception, SystemExit) as exc:
                append(LOG, {"event": "tidy_daemon_failed", "error": compact_error(exc)})
            if self._tidy_stop.wait(TIDY_INTERVAL_SECONDS):
                return

    def start_periodic_tidy(self):
        """Inicia la limpieza en un hilo independiente de las peticiones RPC."""
        if self._tidy_thread and self._tidy_thread.is_alive():
            return
        self._tidy_stop.clear()
        self._tidy_thread = threading.Thread(target=self._periodic_tidy, name="bridge-tidy", daemon=True)
        self._tidy_thread.start()

    def stop_periodic_tidy(self):
        self._tidy_stop.set()
        if self._tidy_thread and self._tidy_thread is not threading.current_thread():
            self._tidy_thread.join(timeout=1)

    def note(self, o):
        m, p = o.get("method"), o.get("params") or {}
        tid = p.get("threadId")
        if m == "turn/started":
            t = (p.get("turn") or {}).get("id")
            if t not in self.done:
                self.running[tid] = t
        elif m == "turn/completed":
            self.done.add((p.get("turn") or {}).get("id"))
            self.running.pop(tid, None)
            self.touched[tid] = time.time()

    def _reap(self):
        while True:
            time.sleep(1)
            with self.lock:
                for tid in list(self.workers):
                    w = self.workers[tid]
                    if w.p.poll() is not None and w._pump_done.is_set():  # EOF confirms the pump drained stdout
                        self.workers.pop(tid)
                        self.running.pop(tid, None)
                    elif (w.p.poll() is None and tid not in self.running and not self.inflight[tid]
                          and not w.pending_archives
                          and time.time() - self.touched.get(tid, 0) > IDLE_CLOSE):
                        self.workers.pop(tid).close()

    def _worker(self, tid, method):
        with self.tlocks[tid]:
            with self.lock:
                w = self.workers.get(tid)
                if w and w.p.poll() is None:
                    return w, None
            w = AppServer(on_request=handle_tool_call, on_note=self.note)
            if method != "thread/resume":
                try:
                    r = w.call("thread/resume", {"threadId": tid})
                except AppServerSendError:
                    w.close()
                    raise
                if "error" in r:
                    w.close()
                    return None, r
            with self.lock:
                self.workers[tid] = w
                self.touched[tid] = time.time()
            return w, None

    def rpc(self, method, params):
        params = dict(params)
        if method == "bridge/app-call":
            app_params = params.get("appParams")
            outer_tid = params.get("threadId")
            inner_tid = app_params.get("threadId") if isinstance(app_params, dict) else None
            if not outer_tid or not inner_tid or outer_tid != inner_tid:
                return {"error": {"message": "bridge/app-call exige el mismo threadId exterior e interior"}}
        deadline = min(params.get("_deadline", float("inf")),
                       time.monotonic() + params.get("_timeout", 60))
        _remaining(deadline)
        params["_deadline"] = deadline
        tid = params.get("threadId")
        if method in OWNER_WRITES or method == "bridge/handoff/offer":
            denied = self._check_owner(params, deadline=deadline, allow_claim=True)
            if "error" in denied:
                return denied
        registry_lock = _thread_lock(deadline) if method in (
            "bridge/tidy-archive", "bridge/owner/check", "bridge/handoff/offer", "bridge/handoff/accept") else None
        params["_registry_lock_held"] = registry_lock is not None
        try:
            if tid:
                cycle = self.cycle_locks[tid]
                if not cycle.acquire(timeout=_remaining(deadline)):
                    raise TimeoutError("petición vencida esperando cycle_lock")
                try:
                    _remaining(deadline)
                    self.inflight[tid] += 1
                    try:
                        return self._rpc(method, params)
                    finally:
                        self.inflight[tid] -= 1
                finally:
                    cycle.release()
            return self._rpc(method, params)
        finally:
            if registry_lock is not None:
                _release_thread_lock(registry_lock)

    def _rpc(self, method, params):
        params = dict(params)
        registry_lock_held = params.pop("_registry_lock_held", False)
        request_id = params.pop("_request_id", None)
        deadline = params.pop("_deadline")
        timeout = min(params.pop("_timeout", 60), _remaining(deadline))
        if method == "bridge/ping":
            return {"result": {"pid": os.getpid(), "running": self.running, "workers": list(self.workers),
                               "daemonVersion": BRIDGE_VERSION, "codeHash": DAEMON_CODE_HASH,
                               "startedAt": getattr(self, "started_at", None)}}
        if method == "bridge/version":
            return {"result": {"daemonVersion": BRIDGE_VERSION, "codeHash": DAEMON_CODE_HASH,
                               "pid": os.getpid(), "startedAt": getattr(self, "started_at", None)}}
        if method == "bridge/request/status":
            record = request_record(params.get("requestId", ""))
            if not record:
                return {"result": {"status": "unknown", "requestId": params.get("requestId")}}
            return {"result": {"requestId": params.get("requestId"), **record}}
        if method == "bridge/owner/read":
            row = load_threads().get(params.get("threadId"))
            if not row or not row.get("owner"):
                return {"error": {"message": "el hilo no tiene propietario registrado"}}
            return {"result": {"threadId": params["threadId"], "owner": row["owner"],
                               "generation": row.get("owner_generation", 1),
                               "pendingOwner": row.get("pending_owner"), "handoffId": row.get("handoff_id")}}
        if method == "bridge/owner/check":
            return self._check_owner(params, deadline=deadline, allow_claim=True,
                                      registry_locked=registry_lock_held)
        if method == "bridge/handoff/offer":
            denied = self._check_owner(params, deadline=deadline, allow_claim=False)
            if "error" in denied:
                return denied
            next_owner = params.get("nextOwner")
            if not isinstance(next_owner, str) or not next_owner.strip():
                return {"error": {"message": "nextOwner debe identificar al supervisor entrante"}}
            handoff_id = uuid.uuid4().hex
            def offer(row):
                if (params.get("owner") != row.get("owner") or
                        params.get("generation") != row.get("owner_generation")):
                    return {"error": {"message": "propietario o generación revocados; reconcilia antes de repetir"}}
                row["pending_owner"] = next_owner.strip()
                row["pending_generation"] = row.get("owner_generation", 1) + 1
                row["handoff_id"] = handoff_id
                return {"result": {"threadId": params["threadId"], "handoffId": handoff_id,
                        "owner": row["owner"], "generation": row["owner_generation"],
                        "pendingOwner": row["pending_owner"], "pendingGeneration": row["pending_generation"]}}
            result = update_thread(params["threadId"], offer, deadline=deadline,
                                   registry_locked=registry_lock_held)
            return result if result else {"error": {"message": "hilo no registrado"}}
        if method == "bridge/handoff/accept":
            accepted = {"value": None}
            def accept(row):
                if (row.get("pending_owner") != params.get("owner") or
                        row.get("handoff_id") != params.get("handoffId") or
                        row.get("owner_generation", 1) != params.get("generation")):
                    return None
                row["owner"] = row.pop("pending_owner")
                row["owner_generation"] = row.pop("pending_generation")
                row.pop("handoff_id", None)
                accepted["value"] = {"threadId": params["threadId"], "owner": row["owner"],
                                      "generation": row["owner_generation"]}
                return accepted["value"]
            result = update_thread(params.get("threadId"), accept, deadline=deadline,
                                   registry_locked=registry_lock_held)
            if not result:
                return {"error": {"message": "handoff no disponible; reconcilia el estado antes de repetir"}}
            return {"result": result}

        if method in OWNER_WRITES:
            denied = self._check_owner(params, deadline=deadline, allow_claim=False)
            if "error" in denied:
                return denied
        dispatch_params = dict(params)
        dispatch_params.pop("owner", None)
        dispatch_params.pop("generation", None)
        if method == "bridge/app-call":
            app_params = dict(dispatch_params.get("appParams") or {})
            if app_params.get("threadId") != params.get("threadId"):
                return {"error": {"message": "bridge/app-call threadId no coincide"}}
            for key in ("owner", "generation", "_request_id"):
                app_params.pop(key, None)
            dispatch_params["appParams"] = app_params
        if request_id and method in IDEMPOTENT_WRITES:
            action = method
            if method == "bridge/app-call":
                action = f"{method}:{params.get('appMethod', '')}"
            fingerprint = request_fingerprint(dispatch_params)
            with self.request_locks_guard:
                request_lock = self.request_locks[request_id]
            with request_lock:
                previous = request_record(request_id)
                if previous:
                    previous_action = previous.get("action", previous.get("method"))
                    if (previous_action != action or previous.get("threadId") != params.get("threadId") or
                            previous.get("owner") != params.get("owner") or
                            previous.get("generation") != params.get("generation")):
                        return {"error": {"message": "requestId ya pertenece a otra operación",
                                          "requestId": request_id}}
                    if previous.get("fingerprint") != fingerprint:
                        return {"error": {"message": "requestId tiene otra huella; reconcilia antes de repetir",
                                          "requestId": request_id}}
                    if previous.get("status") == "complete":
                        return previous["response"]
                    return {"error": {"message": "resultado incierto; reconcilia antes de repetir",
                                      "requestId": request_id, "status": previous.get("status")}}
                write_request_record(request_id, {"status": "started", "method": method,
                                                  "action": action, "threadId": params.get("threadId"),
                                                  "fingerprint": fingerprint,
                                                  "owner": params.get("owner"),
                                                  "generation": params.get("generation")})
                self._active_request_id = request_id
                try:
                    response = self._dispatch(method, dispatch_params, timeout, deadline)
                except Exception as exc:
                    uncertain = {"status": "uncertain", "method": method, "action": action,
                                 "threadId": params.get("threadId"), "owner": params.get("owner"),
                                 "generation": params.get("generation"), "fingerprint": fingerprint}
                    write_request_record(request_id, uncertain)
                    return {"error": {"message": f"mutación sin resultado confirmado: {exc}",
                                      "requestId": request_id, "status": "uncertain"}}
                finally:
                    self._active_request_id = None
                if "error" in response:
                    write_request_record(request_id, {"status": "uncertain", "method": method,
                                                      "action": action, "threadId": params.get("threadId"),
                                                      "fingerprint": fingerprint,
                                                      "owner": params.get("owner"),
                                                      "generation": params.get("generation")})
                    response["error"].setdefault("requestId", request_id)
                else:
                    app_method = params.get("appMethod") if method == "bridge/app-call" else method
                    result = response.get("result") or {}
                    if app_method == "turn/start":
                        receipt = {"result": {"turn": {"id": (result.get("turn") or {}).get("id")}}}
                    elif method == "thread/queue/add":
                        receipt = {"result": {"queuedSubmission": {
                            "id": (result.get("queuedSubmission") or {}).get("id")}}}
                    else:
                        receipt = {"result": {"accepted": True}}
                    write_request_record(request_id, {"status": "complete", "method": method,
                                                      "action": action, "threadId": params.get("threadId"),
                                                      "fingerprint": fingerprint,
                                                      "owner": params.get("owner"),
                                                      "generation": params.get("generation"),
                                                      "response": receipt})
                return response
        return self._dispatch(method, dispatch_params, timeout, deadline)

    def _check_owner(self, params, deadline=None, allow_claim=False, registry_locked=False):
        tid = params.get("threadId")
        row = load_threads().get(tid)
        if not row:
            owner = params.get("owner")
            if not owner:
                return {"result": {"status": "unmanaged"}}
            if not tid or not isinstance(owner, str) or not owner.strip() or params.get("generation") != 1:
                return {"error": {"message": "hilo sin lease; reclama con owner y generation 1"}}
            if not allow_claim:
                return {"error": {"message": "hilo sin lease; reconcilia antes de mutar"}}
            lock = None if registry_locked else _thread_lock(deadline)
            try:
                rows = load_threads()
                row = rows.get(tid)
                if row is None:
                    rows[tid] = {"owner": owner.strip(), "owner_generation": 1}
                    _write_threads(rows)
                    row = rows[tid]
            finally:
                if lock is not None:
                    fcntl.flock(lock, fcntl.LOCK_UN)
                    os.close(lock)
            if row.get("owner") != owner.strip() or row.get("owner_generation", 1) != 1:
                return {"error": {"message": "hilo reclamado por otro supervisor; reconcilia la lease"}}
            return {"result": {"owner": owner.strip(), "generation": 1}}
        if not row.get("owner"):
            legacy_owner = row.get("from")
            if not params.get("owner"):
                return {"result": {"status": "unmanaged"}}
            if not legacy_owner:
                return {"error": {"message": "hilo registrado sin propietario; reconcilia su origen antes de mutar"}}
            if params.get("owner") != legacy_owner or params.get("generation") != 1:
                return {"error": {"message": "la lease antigua pertenece a otro supervisor; reconcilia antes de repetir"}}
            if not allow_claim:
                return {"error": {"message": "lease heredada sin migrar; reconcilia antes de mutar"}}
            def migrate(current):
                if not current.get("owner") and current.get("from") == legacy_owner:
                    current["owner"] = legacy_owner
                    current["owner_generation"] = 1
            update_thread(tid, migrate, deadline=deadline, registry_locked=registry_locked)
            return self._check_owner(params, deadline=deadline, allow_claim=False,
                                     registry_locked=registry_locked)
        if (params.get("owner") != row.get("owner") or
                params.get("generation") != row.get("owner_generation", 1)):
            return {"error": {"message": "propietario o generación revocados; reconcilia el lease antes de repetir",
                               "owner": row.get("owner"), "generation": row.get("owner_generation", 1)}}
        return {"result": {"owner": row["owner"], "generation": row.get("owner_generation", 1)}}

    def _dispatch(self, method, params, timeout, deadline=None):
        deadline = deadline if deadline is not None else time.monotonic() + timeout
        if method == "bridge/app-call":
            app_method = params.get("appMethod")
            if app_method not in ("turn/start", "turn/steer", "turn/interrupt"):
                return {"error": {"message": "método de app no permitido"}}
            response = app_call(app_method, params.get("appParams") or {}, timeout=min(40, timeout))
            return response or {"error": {"message": "sin respuesta confirmada de la app"}}
        if method == "bridge/tidy-archive":
            status = _tidy_registered(self, params["threadId"], params["cutoff"],
                                      params.get("dryRun", False), deadline)
            return {"result": {"status": status}}
        if method == "bridge/ping":
            return {"result": {"pid": os.getpid(), "running": self.running, "workers": list(self.workers)}}
        if method == "bridge/running":
            return {"result": {"turnId": self.running.get(params.get("threadId"))}}
        if method not in WRITES:
            # A thread a worker has loaded is only visible to that worker until its rollout exists.
            w = self.workers.get(params.get("threadId")) if isinstance(params, dict) else None
            if w:
                tid = params.get("threadId")
                self.inflight[tid] += 1
                try:
                    for attempt in range(2):
                        try:
                            return w.call(method, params, timeout)
                        except AppServerSendError as exc:
                            with self.lock:
                                if self.workers.get(tid) is w:
                                    self.workers.pop(tid)
                            w.close()
                            if exc.written:
                                raise
                            if attempt:
                                raise
                            w, err = self._worker(tid, method)
                            if err:
                                return err
                finally:
                    self.inflight[tid] -= 1
                    self.touched[tid] = time.time()
            return self._main_call(method, params, timeout)
        if method in ("thread/start", "thread/fork"):
            for attempt in range(2):
                w = AppServer(on_request=handle_tool_call, on_note=self.note)
                try:
                    r = w.call(method, params, timeout)
                except AppServerSendError as exc:
                    w.close()
                    if exc.written:
                        raise
                    if attempt:
                        raise
                    continue
                tid = ((r.get("result") or {}).get("thread") or {}).get("id")
                if not tid:
                    w.close()
                    return r
                with self.lock:
                    self.workers[tid] = w
                    self.touched[tid] = time.time()
                return r
        tid = params.get("threadId")
        self.inflight[tid] += 1  # the reaper never closes a worker mid-call
        try:
            for attempt in range(2):
                w = None
                try:
                    w, err = self._worker(tid, method)
                    if err:
                        return err
                    r = w.call(method, params, timeout)
                    if method == "thread/resume" and "error" in r:
                        with self.lock:
                            if self.workers.get(tid) is w:
                                self.workers.pop(tid)
                        w.close()
                    if method == "turn/start" and "result" in r:
                        t = r["result"]["turn"]["id"]
                        if t not in self.done:  # a turn that ended before this reply must not stay "running"
                            self.running[tid] = t
                    return r
                except AppServerSendError as exc:
                    if w:
                        with self.lock:
                            if self.workers.get(tid) is w:
                                self.workers.pop(tid)
                        w.close()
                    if exc.written:
                        raise
                    if attempt:
                        raise
        finally:
            self.inflight[tid] -= 1
            self.touched[tid] = time.time()


def make_server(daemon, socket_path=None):
    class H(socketserver.StreamRequestHandler):
        def handle(self):
            req = None
            for line in self.rfile:
                try:
                    req = json.loads(line)
                    response = daemon.rpc(req["method"], req.get("params") or {})
                except Exception as exc:
                    method = req.get("method") if isinstance(req, dict) else None
                    append(LOG, {"event": "rpc_error", "pid": os.getpid(), "method": method,
                                 "error": compact_error(exc)})
                    response = {"error": {"message": f"bridge: {exc}"}}
                try:
                    self.wfile.write((json.dumps(response) + "\n").encode())
                    self.wfile.flush()
                except OSError:
                    break

    class S(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
        daemon_threads = True

    return S(str(socket_path or SOCK), H)


def serve():
    HOME.mkdir(parents=True, exist_ok=True)
    # The daemon holds this lock for its whole life. Only the holder may remove the socket, so a
    # slow daemon is never replaced by a second one that orphans its workers.
    lk = open(HOME / "daemon.lock", "w")
    try:
        fcntl.flock(lk, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        sys.exit("bridge daemon already running")
    SOCK.unlink(missing_ok=True)
    d = Daemon()
    d.start_periodic_tidy()

    class H(socketserver.StreamRequestHandler):
        def handle(self):
            req = None
            for line in self.rfile:
                try:
                    req = json.loads(line)
                    res = d.rpc(req["method"], req.get("params") or {})
                except Exception as e:  # keep the daemon up on any bad request
                    method = req.get("method") if isinstance(req, dict) else None
                    record = {"event": "rpc_error", "pid": os.getpid(), "method": method,
                              "error": compact_error(e)}
                    append(LOG, record)
                    emit(f"rpc error pid={record['pid']} method={method} error={record['error']}")
                    res = {"error": {"message": f"bridge: {e}"}}
                self.wfile.write((json.dumps(res) + "\n").encode())
                self.wfile.flush()

    class S(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
        daemon_threads = True

    old = os.umask(0o077)
    s = S(str(SOCK), H)
    os.umask(old)
    append(LOG, {"event": "daemon_up", "pid": os.getpid()})
    try:
        s.serve_forever()
    finally:
        d.stop_periodic_tidy()
        SOCK.unlink(missing_ok=True)


def ping():
    try:
        with socket.socket(socket.AF_UNIX) as c:
            c.settimeout(3)
            c.connect(str(SOCK))
            c.sendall(b'{"method":"bridge/ping"}\n')
            with c.makefile() as reader:
                return json.loads(reader.readline())["result"]
    except Exception:
        return None


def up():
    if ping():
        return
    HOME.mkdir(parents=True, exist_ok=True)
    with open(HOME / "up.lock", "w") as lk:  # two commands at once start one daemon
        fcntl.flock(lk, fcntl.LOCK_EX)
        if ping():
            return
        with open(HOME / "daemon.log", "a") as daemon_log:
            subprocess.Popen([sys.executable, os.path.abspath(__file__), "serve"], cwd=Path.home(),
                             start_new_session=True, stdin=subprocess.DEVNULL,
                             stdout=daemon_log, stderr=subprocess.STDOUT)
        for _ in range(100):
            if ping():
                return
            time.sleep(0.1)
    sys.exit("bridge daemon did not start; see ~/.claude-codex-bridge/daemon.log")


class Client:
    def __init__(self):
        up()
        self.c = socket.socket(socket.AF_UNIX)
        self.c.settimeout(5)
        self.c.connect(str(SOCK))
        self.f = self.c.makefile()
        self.response_grace = 15

    def call(self, method, params=None, timeout=60):
        params = dict(params or {})
        # El reloj monotónico es propio de cada proceso en macOS: al daemon solo
        # viaja el margen restante, nunca un instante absoluto de este proceso.
        deadline = params.pop("_deadline", None)
        if deadline is not None:
            timeout = min(timeout, _remaining(deadline))
        request_id = params.pop("_request_id", None)
        if method in IDEMPOTENT_WRITES:
            request_id = request_id or uuid.uuid4().hex
            params["_request_id"] = request_id
        if method == "thread/queue/add" and request_id:
            params["clientUserMessageId"] = uuid.uuid5(uuid.NAMESPACE_URL,
                                                        f"bridge-queue:{request_id}").hex
        params["_timeout"] = timeout
        self.c.settimeout(timeout + getattr(self, "response_grace", 15))  # un daemon bloqueado no deja colgado el comando
        try:
            self.c.sendall((json.dumps({"method": method, "params": params}) + "\n").encode())
            line = self.f.readline()
        except (socket.timeout, OSError) as e:
            error = {"message": f"bridge daemon did not answer {method}: {e}"}
            if request_id:
                error["requestId"] = request_id
            result = {"error": error}
            return result
        if line:
            return json.loads(line)
        error = {"message": "bridge daemon closed the connection"}
        if request_id:
            error["requestId"] = request_id
        return {"error": error}


def ok(r, what):
    if "error" in r:
        request_id = r["error"].get("requestId")
        suffix = f"; requestId={request_id} (reconcilia con `request {request_id}` antes de repetir)" if request_id else ""
        emit(f"FAILED: {what}: {r['error'].get('message')}{suffix}")
        sys.exit(5)
    return r.get("result")


# ---------------------------------------------------------------- rollout watch

def rollout_path(tid, wait=5, glob_ok=True):
    """The file Codex is appending to now. Long threads are split into segment files
    (rollout-...-<tid>_<segment>.jsonl), so ask the app server; guess by glob only as a fallback."""
    try:
        c = Client()
        path = ((c.call("thread/read", {"threadId": tid}, timeout=10).get("result") or {}).get("thread") or {}).get("path")
        if path and os.path.exists(path):
            return path
    except (Exception, SystemExit):
        pass
    if not glob_ok:
        return None
    end = time.time() + wait
    while True:
        hits = glob.glob(str(SESSIONS / "**" / f"rollout-*{tid}*.jsonl"), recursive=True)
        if hits:
            return max(hits, key=os.path.getmtime)
        if time.time() > end:
            return None
        time.sleep(0.2)


def watch(tid, timeout=3300, path=None, offset=None, turn_id=None, match_text=None, follow=False):
    """Stream one turn from the thread's rollout until it ends.

    Which turn: `turn_id` (from turn/start), else the first turn whose user message contains
    `match_text` (a queued send), else the first turn that starts after `offset`. `follow` means
    the turn is already running before `offset`. Other people's turns are ignored.

    Reads bytes and parses complete lines only, so a line caught mid-write is never lost. Every
    10 s of quiet it asks Codex for the current file (long threads move to new segment files), and
    after 30 s of quiet it checks that some process still holds the thread."""
    path = path or rollout_path(tid)
    if not path:
        emit(f"FAILED: no rollout file for {tid}")
        return 5
    f = open(path, "rb")
    f.seek(offset or 0)
    buf, last, candidate = b"", None, None
    started, ours = follow, turn_id
    end = time.time() + timeout
    quiet, next_check, orphan = time.time(), time.time() + 10, 0

    while time.time() < end:
        chunk = f.read(1 << 20)
        if chunk:
            quiet = time.time()
            buf += chunk
            *lines, buf = buf.split(b"\n")
            for raw in lines:
                try:
                    o = json.loads(raw)
                except ValueError:
                    continue
                p = o.get("payload") or {}
                t, tt = p.get("type"), p.get("turn_id")
                if t == "task_started":
                    if turn_id:
                        hit = tt == turn_id
                    elif match_text:
                        candidate, hit = tt, False
                    else:
                        hit = not started or ours is None
                    if hit:
                        started, ours = True, tt
                        emit(f"STARTED {now()} turn {tt}")
                    continue
                if not started and candidate and tt == candidate and t == "item_completed":
                    it = p.get("item") or {}
                    if it.get("type") == "UserMessage":
                        text = " ".join(c.get("text", "") for c in it.get("content", []) if isinstance(c, dict))
                        if match_text.strip()[:200] in text:
                            started, ours = True, candidate
                            emit(f"STARTED {now()} turn {candidate}")
                        candidate = None
                    continue
                if not started or (ours and tt and tt != ours):
                    continue
                if t == "item_completed":
                    it = p.get("item") or {}
                    if it.get("type") == "AgentMessage":
                        text = " ".join(c.get("text", "") for c in it.get("content", []) if isinstance(c, dict))
                        if text and text != last:
                            last = text
                            emit(f"AGENT: {text}")
                    elif it.get("type") == "DynamicToolCall" and it.get("tool") == "send_to_claude":
                        emit(f"CODEX: {(it.get('arguments') or {}).get('message', '')}")
                elif t == "task_complete":
                    emit(f"DONE {now()}: {p.get('last_agent_message') or ''}")
                    mark_consumed(tid, p.get("turn_id"))
                    return 0
                elif t in ("turn_aborted", "task_aborted"):
                    emit(f"FAILED {now()}: turn {p.get('reason', 'aborted')}")
                    mark_consumed(tid, p.get("turn_id"))
                    return 5
            continue
        if time.time() >= next_check:
            next_check = time.time() + 10
            cur = rollout_path(tid, wait=0, glob_ok=False)
            if cur and cur != path:
                f.close()
                f, path, buf = open(cur, "rb"), cur, b""
                continue
            if time.time() - quiet > 30:
                orphan = 0 if lock_holder(tid) else orphan + 1
                if orphan >= 2:
                    what = "the turn stopped without finishing" if started else "the message was not picked up"
                    emit(f"FAILED {now()}: no process holds {tid}; {what}. Check with: bridge.py status {tid}")
                    return 5
        time.sleep(0.2)
    emit(f"TIMEOUT: {tid} still running. Resume with: bridge.py watch {tid}")
    return 4


def file_size(path):
    return os.path.getsize(path) if path else 0


# ---------------------------------------------------------------- commands

def held_by_app(c, tid, deadline=None):
    """Resume through the daemon. Returns True when another process (the ChatGPT app) is the writer."""
    r = _tidy_call(c, "thread/resume", {"threadId": tid}, 60, deadline)
    if "error" in r:
        if LOCKED in r["error"].get("message", ""):
            return True
        raise RuntimeError(r["error"].get("message", "thread/resume falló"))
    return False


# The app route: the ChatGPT app's page reaches its own app server (the writer of every thread the
# app has open) through its preload API. With the app running on a local debugging port, a turn,
# steer or stop on an app-held thread goes through the app itself and starts at once, instead of
# waiting up to 10 s for the app's queue timer. `app-connect` relaunches the app with the port.
APP_PORT = int(os.environ.get("CODEX_CDP_PORT", "9334"))
APP_JS = Path(__file__).resolve().parent / "live" / "app.mjs"
NODE = next((p for p in (os.environ.get("NODE_BIN"), "/opt/homebrew/bin/node", "/usr/local/bin/node")
             if p and os.path.exists(p)), "node")


def app_port_up():
    import urllib.request
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{APP_PORT}/json/version", timeout=2):
            return True
    except Exception:
        return False


def app_call(method, params, timeout=40):
    """One app-server call through the ChatGPT app's page. None when the app has no debugging port."""
    if not app_port_up():
        return None
    p = subprocess.run(["perl", "-e", f"alarm {timeout}; exec @ARGV", NODE, str(APP_JS), "call", method,
                        json.dumps(params)], capture_output=True, text=True)
    if p.returncode:
        return {"error": {"message": (p.stderr.strip() or f"app route exited {p.returncode}")[:300]}}
    return json.loads(p.stdout)


def app_active_turn(tid):
    r = app_call("thread/read", {"threadId": tid, "includeTurns": True}) or {}
    turns = ((r.get("result") or {}).get("thread") or {}).get("turns") or []
    return turns[-1]["id"] if turns and turns[-1].get("status") == "inProgress" else None


def call_held(c, method, params):
    """Call through the daemon; when the ChatGPT app is the thread's writer, through the app instead."""
    r = c.call(method, params)
    if LOCKED in ((r.get("error") or {}).get("message") or ""):
        r = app_call(method, params) or r
    return r


def turn_params(tid, text, a, policy=None, allow_overrides=True):
    p = {"threadId": tid, "input": [{"type": "text", "text": text}]}
    stored = policy if policy is not None else load_threads().get(tid, {})
    if stored.get("sandbox") and stored.get("cwd"):
        _, _, _, sandbox_policy = execution_policy(
            Path(stored["cwd"]), sandbox=stored["sandbox"],
            no_network=not stored.get("network_access", True),
        )
        p["sandboxPolicy"] = sandbox_policy
    model = (getattr(a, "model", None) if allow_overrides else None) or stored.get("model")
    effort = (getattr(a, "effort", None) if allow_overrides else None) or stored.get("effort")
    if model:
        p["model"] = model
    if effort:
        p["effort"] = effort
    return p


def mutation_context(a):
    """Añade la lease y la identidad de reintento elegidas por el supervisor."""
    context = {}
    owner = (getattr(a, "owner", None) or getattr(a, "sender", None) or
             os.environ.get("CLAUDE_CODE_HOST_SESSION_ID") or os.environ.get("CLAUDE_CODE_SESSION_ID"))
    generation = getattr(a, "generation", None)
    request_id = getattr(a, "request_id", None)
    if owner:
        context["owner"] = owner
    if generation is not None:
        context["generation"] = generation
    if request_id:
        context["_request_id"] = request_id
    return context


def check_owner(c, a):
    r = c.call("bridge/owner/check", {"threadId": a.thread, **mutation_context(a)})
    if "error" in r:
        emit(f"FAILED: {r['error'].get('message')}")
        return False
    return True


def set_title(c, tid, title):
    """Name a new thread without failing the task. Right after turn/start the rollout file can still be
    empty, and Codex refuses the rename; the turn is already running, so a hard exit here ended the watch
    on a live task. Retry briefly, then warn and carry on."""
    for delay in (0, 2, 4, 8):
        time.sleep(delay)
        if "error" not in c.call("thread/name/set", {"threadId": tid, "name": title}):
            return True
    emit(f"WARN: title not set yet; the turn is running. Retry: rename {tid} \"{title}\"")
    return False


def launch_autotidy():
    """Respaldo sin daemon; con daemon vivo basta su barrido periódico."""
    if os.environ.get("CLAUDE_CODEX_BRIDGE_AUTOTIDY", "1").strip() == "0":
        return
    if ping():
        return
    try:
        subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), "tidy", "--hours", tidy_hours_arg(), "--quiet"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError as exc:
        emit(f"WARN: no se pudo lanzar autotidy: {compact_error(exc)}")


def _release_thread_lock(lock):
    fcntl.flock(lock, fcntl.LOCK_UN)
    os.close(lock)


def _clear_archived_locked(tid):
    """Reconcilia una reapertura confirmada; el llamador posee threads.lock."""
    records = load_threads()
    record = records.get(tid) if isinstance(records, dict) else None
    if isinstance(record, dict) and "archived_at" in record:
        record.pop("archived_at")
        _write_threads(records)


def _ensure_unarchived_locked(c, tid, force=False):
    """Reabre un hilo archivado antes de continuar un encargo sobre él."""
    r = c.call("thread/read", {"threadId": tid}, timeout=10)
    if "error" in r:
        ok(r, "thread/read")
    thread = (r.get("result") or {}).get("thread")
    if force or (isinstance(thread, dict) and thread.get("archived") is True):
        ok(call_held(c, "thread/unarchive", {"threadId": tid}), "thread/unarchive")
        _clear_archived_locked(tid)
        emit(f"UNARCHIVED {tid}")
    elif isinstance(thread, dict) and thread.get("archived") is False:
        _clear_archived_locked(tid)


def ensure_unarchived(c, tid):
    """Toma threads.lock y lo devuelve al llamador para cubrir el RPC siguiente."""
    lock = _thread_lock()
    try:
        _ensure_unarchived_locked(c, tid)
        return lock
    except (Exception, SystemExit):
        _release_thread_lock(lock)
        raise


def _archived_error(response):
    return "archiv" in str((response.get("error") or {}).get("message", "")).lower()


def watch_hint(owner):
    """Orden exacta que despierta a Claude cuando termine un turno, también si lo lanza Adri en la app."""
    home = os.environ.get("CLAUDE_CODEX_BRIDGE_HOME")
    # Una semana: lo que termina con el Mac apagado o la vigilancia caída sigue avisando al volver.
    command = ["/usr/bin/python3", str(Path(__file__).resolve()), "finished", "--watch", "--unread",
               "--agents-later", "--hours", "168"]
    if owner:
        command += ["--owner", owner]
    emit("AVISO: si no la tienes ya, deja esta orden en segundo plano (Bash con run_in_background). Termina "
         "cuando Codex acaba un turno o espera respuesta, también en los turnos que Adri lanza desde la app. "
         "Lee el hilo con `read` y vuelve a dejarla: " +
         (f"CLAUDE_CODEX_BRIDGE_HOME={shlex.quote(home)} " if home else "") + shlex.join(command))


def cmd_start(c, a):
    try:
        cwd = normalize_cwd(a.cwd)
        mode, network_access, config, _ = execution_policy(
            cwd, sandbox=getattr(a, "sandbox", None), full_access=getattr(a, "full_access", False),
            no_network=getattr(a, "no_network", False),
        )
        route = route_model(a.role)
    except (AttributeError, ValueError) as exc:
        emit(f"FAILED: start no autorizado: {exc}")
        return 5
    thread_params = {
        "cwd": str(cwd), "dynamicTools": [TOOL], "developerInstructions": INSTRUCTIONS,
        "sandbox": mode, "approvalPolicy": "never", "model": route["model"],
    }
    if config:
        thread_params["config"] = config
    r = ok(c.call("thread/start", thread_params), "thread/start")
    tid = r["thread"]["id"]
    owner = getattr(a, "owner", None) or a.sender
    policy = {"from": a.sender, "owner": owner, "owner_generation": getattr(a, "generation", 1),
              "agent": getattr(a, "agent", None), "title": a.title, "role": a.role,
              "cwd": str(cwd), "sandbox": mode, "network_access": network_access, "model": route["model"],
              "effort": route["effort"]}
    save_thread(tid, **policy)
    emit(f"THREAD {tid} codex://threads/{tid}")
    append(LOG, {"event": "start", "thread": tid, "from": a.sender, "title": a.title})
    turn = ok(c.call("turn/start", {**turn_params(tid, a.prompt, a, policy=policy, allow_overrides=False),
                                     **mutation_context(a)}),
              "turn/start")["turn"]["id"]
    if a.title:
        set_title(c, tid, a.title)
    move_target = a.section or os.environ.get("CLAUDE_CODEX_BRIDGE_SECTION", "").strip() or "🤖 Agentes-encargos"
    move_best_effort(c, tid, move_target)
    launch_autotidy()
    if not getattr(a, "agent", None):  # un subagente espera con `watch` en primer plano
        watch_hint(a.sender)
    if a.no_watch:
        return 0
    return watch(tid, a.timeout, offset=0, turn_id=turn)


def sent_unwatched(a):
    """Tras un envío sin esperar: recuerda la vigilancia si el hilo es de una sesión, no de un subagente."""
    meta = load_threads().get(a.thread)
    if meta and not meta.get("agent"):
        watch_hint(thread_owner(meta))
    return 0


def cmd_send(c, a):
    if not check_owner(c, a):
        return 5
    lock = ensure_unarchived(c, a.thread)
    try:
        path = rollout_path(a.thread, wait=0)
        off = file_size(path)
        if held_by_app(c, a.thread):
            if app_port_up():
                if app_active_turn(a.thread):
                    emit("FAILED: a turn is running in the ChatGPT app. Use steer to add to it, or wait.")
                    return 5
                app_params = turn_params(a.thread, a.prompt, a)
                r = c.call("bridge/app-call", {"threadId": a.thread, "appMethod": "turn/start",
                    "appParams": app_params, **mutation_context(a)})
                if r and "error" in r and _archived_error(r):
                    _ensure_unarchived_locked(c, a.thread, force=True)
                    r = c.call("bridge/app-call", {"threadId": a.thread, "appMethod": "turn/start",
                        "appParams": app_params, **mutation_context(a)})
                if r and "result" in r:
                    turn = r["result"]["turn"]["id"]
                    emit(f"SENT {now()} to {a.thread} turn {turn} (through the ChatGPT app)")
                    append(LOG, {"event": "sent_app", "thread": a.thread, "turn": turn})
                    _release_thread_lock(lock)
                    lock = None
                    return sent_unwatched(a) if a.no_watch else watch(a.thread, a.timeout, path=path, offset=off, turn_id=turn)
                error = (r or {}).get("error", {})
                request_id = error.get("requestId")
                suffix = f"; requestId={request_id} (consulta `request {request_id}` antes de repetir)" if request_id else ""
                emit(f"FAILED: app route did not confirm the mutation ({error.get('message')}); "
                     f"reconcile request status before retrying or queueing{suffix}")
                return 5
            meta = load_threads().get(a.thread, {})
            client_message_id = str(uuid.uuid4())
            intent_at = time.time()
            intent = {"id": f"client:{client_message_id}",
                      "client_user_message_id": client_message_id, "status": "pending",
                      "queued_at": intent_at}
            entries = list(meta.get("queued_entries") or []) + [intent]
            save_thread_locked(a.thread, queued_entries=entries, queued_updated_at=intent_at)
            response = c.call("thread/queue/add", {"threadId": a.thread, "clientUserMessageId": client_message_id,
                                                    "input": [{"type": "text", "text": a.prompt}],
                                                    **mutation_context(a)})
            error = response.get("error") if isinstance(response, dict) else None
            # Un código JSON-RPC confirma el rechazo; un error de transporte puede
            # llegar después de que el servidor haya aceptado y debe conservar la intención.
            if isinstance(error, dict) and isinstance(error.get("code"), int):
                current = load_threads().get(a.thread, {})
                remaining = [entry for entry in current.get("queued_entries", [])
                             if entry.get("client_user_message_id") != client_message_id]
                save_thread_locked(a.thread, queued_entries=remaining)
            r = ok(response, "thread/queue/add")
            emit(f"QUEUED {now()} {r['queuedSubmission'].get('id')}: the ChatGPT app holds this thread; "
                 "it checks its queue about every 10 s and then starts the turn")
            append(LOG, {"event": "queued", "thread": a.thread})
            meta = load_threads().get(a.thread, {})
            submission = r.get("queuedSubmission") or {}
            accepted_client_id = submission.get("clientUserMessageId") or submission.get("client_user_message_id")
            if accepted_client_id and accepted_client_id != client_message_id:
                raise RuntimeError("thread/queue/add devolvió otro clientUserMessageId; se conserva la intención pendiente")
            submission_id = submission.get("id")
            entries = list(meta.get("queued_entries") or [])
            entry = next((q for q in entries if q.get("client_user_message_id") == client_message_id), intent)
            entry.update({"id": str(submission_id or entry["id"]), "status": "accepted"})
            save_thread_locked(a.thread, queued_entries=entries, queued_updated_at=entry["queued_at"],
                               )
            _release_thread_lock(lock)
            lock = None
            return sent_unwatched(a) if a.no_watch else watch(a.thread, a.timeout, path=path, offset=off, match_text=a.prompt)
        running = c.call("bridge/running", {"threadId": a.thread}).get("result", {}).get("turnId")
        if running:
            emit(f"FAILED: a turn is running ({running}). Use steer to add to it, or wait.")
            return 5
        turn_response = c.call("turn/start", {**turn_params(a.thread, a.prompt, a), **mutation_context(a)})
        if _archived_error(turn_response):
            _ensure_unarchived_locked(c, a.thread, force=True)
            turn_response = c.call("turn/start", {**turn_params(a.thread, a.prompt, a), **mutation_context(a)})
        turn = ok(turn_response, "turn/start")["turn"]["id"]
        emit(f"SENT {now()} to {a.thread} turn {turn}")
        append(LOG, {"event": "sent", "thread": a.thread, "turn": turn})
        _release_thread_lock(lock)
        lock = None
        if a.no_watch:
            return sent_unwatched(a)
        return watch(a.thread, a.timeout, path=path, offset=off, turn_id=turn)
    finally:
        if lock is not None:
            _release_thread_lock(lock)


def cmd_watch(c, a):
    """Follow the turn that is running, or the next one if a message is waiting; otherwise
    print the last answer. --from-start replays the latest turn."""
    lock = ensure_unarchived(c, a.thread)
    _release_thread_lock(lock)
    path = rollout_path(a.thread, wait=0)
    if not path:
        emit(f"FAILED: no rollout file for {a.thread}")
        return 5
    seen_at = time.time()  # antes de leer: lo que termine después sigue pendiente
    size = file_size(path)
    lines = tail_lines(path)
    pos = size - sum(len(x) + 1 for x in lines) + 1  # byte offset of the first complete line
    start_at, ended, answer, last_turn = None, False, "", None
    for raw in lines:
        if b'"task_started"' in raw:
            start_at, ended = pos, False
        elif b'"task_complete"' in raw or b'"turn_aborted"' in raw or b'"task_aborted"' in raw:
            ended = True
            try:
                payload = json.loads(raw).get("payload") or {}
                answer = payload.get("last_agent_message") or ""
                last_turn = payload.get("turn_id") or last_turn
            except ValueError:
                pass
        pos += len(raw) + 1
    if a.from_start and start_at is not None:
        return watch(a.thread, a.timeout, path=path, offset=start_at)
    if start_at is not None and not ended:
        return watch(a.thread, a.timeout, path=path, offset=start_at)
    if start_at is None and not ended:  # the running turn began more than 4 MB ago
        return watch(a.thread, a.timeout, path=path, offset=size, follow=True)
    busy = c.call("bridge/running", {"threadId": a.thread}).get("result", {}).get("turnId")
    waiting = (c.call("thread/queue/list", {"threadId": a.thread}).get("result") or {}).get("data") or []
    if busy or waiting:
        emit(f"WAITING {now()}: " + (f"turn {busy} is starting" if busy else f"{len(waiting)} queued message(s)"))
        return watch(a.thread, a.timeout, path=path, offset=size, turn_id=busy)
    emit("IDLE: no turn running. Last answer: " + answer)
    mark_consumed(a.thread, last_turn, seen_at)
    return 0


def active_turn(c, tid):
    t = c.call("bridge/running", {"threadId": tid}).get("result", {}).get("turnId")
    if t:
        return t
    r = ok(c.call("thread/read", {"threadId": tid, "includeTurns": True}), "thread/read")
    turns = r["thread"].get("turns") or []
    return turns[-1]["id"] if turns and turns[-1].get("status") == "inProgress" else None


def app_turn_op(c, a, method, verb):
    """Steer or stop a turn the ChatGPT app is running, through the app. None when not app-held."""
    if not held_by_app(c, a.thread):
        return None
    t = app_active_turn(a.thread)
    if not t:
        emit("FAILED: no running turn in this thread (the ChatGPT app holds it)" +
             ("" if app_port_up() else "; run app-connect to steer or stop app-held turns"))
        return 5
    p = {"threadId": a.thread, "turnId": t} if method == "turn/interrupt" else \
        {"threadId": a.thread, "expectedTurnId": t, "input": [{"type": "text", "text": a.text}]}
    r = c.call("bridge/app-call", {"threadId": a.thread, "appMethod": method, "appParams": p,
                                    **mutation_context(a)})
    if not r or "error" in r:
        error = (r or {}).get("error", {})
        request_id = error.get("requestId")
        suffix = f"; requestId={request_id} (consulta `request {request_id}` antes de repetir)" if request_id else ""
        emit(f"FAILED: {method} through the app: {error.get('message')}{suffix}")
        return 5
    emit(f"{verb} {now()} turn {t} (through the ChatGPT app)")
    return 0


def cmd_steer(c, a):
    if not check_owner(c, a):
        return 5
    lock = ensure_unarchived(c, a.thread)
    try:
        r = app_turn_op(c, a, "turn/steer", "STEERED")
        if r is not None:
            return r
        t = active_turn(c, a.thread)
        if not t:
            emit("FAILED: no running turn in this thread.")
            return 5
        ok(c.call("turn/steer", {"threadId": a.thread, "expectedTurnId": t,
                                  "input": [{"type": "text", "text": a.text}], **mutation_context(a)}),
           "turn/steer")
        emit(f"STEERED {now()} turn {t}")
        return 0
    finally:
        _release_thread_lock(lock)


def cmd_stop(c, a):
    r = app_turn_op(c, a, "turn/interrupt", "STOPPED")
    if r is not None:
        return r
    t = active_turn(c, a.thread)
    if not t:
        emit("FAILED: no running turn in a thread this bridge writes.")
        return 5
    ok(c.call("turn/interrupt", {"threadId": a.thread, "turnId": t, **mutation_context(a)}), "turn/interrupt")
    emit(f"STOPPED {now()} turn {t}")
    return 0


def cmd_owner(c, a):
    r = ok(c.call("bridge/owner/read", {"threadId": a.thread}), "bridge/owner/read")
    print(json.dumps(r, ensure_ascii=False))
    return 0


def cmd_handoff_offer(c, a):
    params = {"threadId": a.thread, "nextOwner": a.next_owner, **mutation_context(a)}
    r = ok(c.call("bridge/handoff/offer", params), "bridge/handoff/offer")
    print(json.dumps(r, ensure_ascii=False))
    return 0


def cmd_handoff_accept(c, a):
    params = {"threadId": a.thread, "owner": a.owner, "generation": a.generation,
              "handoffId": a.handoff_id}
    r = ok(c.call("bridge/handoff/accept", params), "bridge/handoff/accept")
    print(json.dumps(r, ensure_ascii=False))
    return 0


def cmd_request(c, a):
    r = ok(c.call("bridge/request/status", {"requestId": a.request_id}), "bridge/request/status")
    print(json.dumps(r, ensure_ascii=False))
    return 0


def cmd_list(c, a):
    if a.search:
        r = ok(c.call("thread/search", {"searchTerm": a.search, "limit": a.limit, "archived": a.archived}), "thread/search")
    else:
        r = ok(c.call("thread/list", {"limit": a.limit, "archived": a.archived}), "thread/list")
    for t in r.get("data", []):
        t = t.get("thread", t)
        when = datetime.fromtimestamp(t.get("recencyAt") or t.get("updatedAt") or 0).strftime("%m-%d %H:%M")
        sec = (t.get("section") or {}).get("name", "-")
        name = t.get("name") or (t.get("preview") or "").splitlines()[0][:60] if (t.get("name") or t.get("preview")) else ""
        print(f"{when}  {sec[:14]:<14} {name[:60]:<60} {t['id']}")
    return 0


def _read_from_file(tid, seen_at):
    """La respuesta final, sacada del rollout, cuando Codex no puede leer el hilo. Sin esto quedaría
    sin leer para siempre y `finished --watch --unread` despertaría a Claude una y otra vez."""
    path = recent_rollouts(24 * 365, time.time(), (tid,)).get(tid) if _birth(tid) else None
    state, ended, turn = turn_state(path) if path else ("unknown", None, None)
    if state not in ("done", "aborted") or not turn:
        return False
    print(f"# {tid}: Codex no puede leer el hilo; esto sale de su archivo\n\n## turn {state}")
    for raw in _lines_from(path, _last_turn_offset(path) or 0):
        if b'"task_complete"' not in raw and b'"send_to_claude"' not in raw:
            continue
        try:
            p = json.loads(raw).get("payload") or {}
        except ValueError:
            continue
        item = p.get("item") or {}
        if p.get("type") == "task_complete":
            print("agent:", p.get("last_agent_message") or "(sin texto)")
        elif p.get("type") == "item_completed" and item.get("tool") == "send_to_claude":
            args = item.get("arguments") or {}
            print("send_to_claude:", args.get("message", "") if isinstance(args, dict) else args)
    mark_consumed(tid, turn, seen_at)
    return True


def cmd_read(c, a):
    seen_at = time.time()  # antes de leer: lo que termine después sigue pendiente
    r = (c.call("thread/read", {"threadId": a.thread, "includeTurns": True}) if c else
         {"error": {"message": "el puente no arranca"}})
    if "error" in r and _read_from_file(a.thread, seen_at):
        return 0
    r = ok(r, "thread/read")
    t = r["thread"]
    turns = t.get("turns", [])
    print(f"# {t.get('name') or a.thread}  ({len(turns)} turns)  codex://threads/{a.thread}")
    for turn in turns[-a.turns:]:
        print(f"\n## turn {turn['status']}")
        for i in turn.get("items", []):
            if i.get("type") == "userMessage":
                print("user:", " ".join(x.get("text", "") for x in i.get("content", []) if isinstance(x, dict)))
            elif i.get("type") == "agentMessage":
                print("agent:", i.get("text", ""))
            elif i.get("type") == "dynamicToolCall":
                print("send_to_claude:", (i.get("arguments") or {}).get("message", ""))
    if turns and turns[-1].get("status") != "inProgress":
        mark_consumed(a.thread, turns[-1].get("id"), seen_at)
    return 0


def lock_holder(tid):
    lock = Path.home() / ".codex" / "thread-writer-locks" / f"{tid}.lock"
    if not lock.exists():
        return None
    try:
        out = subprocess.run(["lsof", "-t", str(lock)], capture_output=True, text=True, timeout=5).stdout.split()
    except subprocess.TimeoutExpired:
        return "unknown"
    return out[0] if out else None


def writer_name(pid):
    if not pid:
        return "nobody"
    if pid == "unknown":
        return "unknown (lsof timed out)"
    ppid = subprocess.run(["ps", "-o", "ppid=", "-p", pid], capture_output=True, text=True, timeout=5).stdout.strip()
    parent = subprocess.run(["ps", "-o", "command=", "-p", ppid], capture_output=True, text=True, timeout=5).stdout
    if str((ping() or {}).get("pid")) == ppid:
        return "this bridge"
    if "/Contents/MacOS/ChatGPT" in parent:
        return "the ChatGPT app"
    return f"pid {pid} (parent: {parent.strip()[:60]})"


def cmd_status(c, a):
    who = writer_name(lock_holder(a.thread))
    if getattr(a, "json", False):
        def emit_uncertain(error):
            print(json.dumps({"thread": a.thread, "state": "running", "last_changed_at": None,
                              "turn_id": None, "turn_status": "unknown", "queued": None,
                              "unread": False, "writer": who, "error": compact_error(error)},
                             ensure_ascii=False))
            return 0

        params = {"threadId": a.thread, "includeTurns": True}
        first = c.call("thread/read", params)
        if "error" in first:
            return emit_uncertain(first["error"])
        first_thread = (first.get("result") or {}).get("thread")
        q1 = c.call("thread/queue/list", {"threadId": a.thread})
        if "error" in q1 or not isinstance(first_thread, dict):
            return emit_uncertain((q1.get("error") if "error" in q1 else "thread/read sin hilo"))
        queued1 = (q1.get("result") or {}).get("data")
        if not isinstance(queued1, list):
            return emit_uncertain("thread/queue/list sin datos")
        second = c.call("thread/read", params)
        if "error" in second:
            return emit_uncertain(second["error"])
        second_thread = (second.get("result") or {}).get("thread")
        q2 = c.call("thread/queue/list", {"threadId": a.thread})
        if "error" in q2 or not isinstance(second_thread, dict):
            return emit_uncertain((q2.get("error") if "error" in q2 else "thread/read sin hilo"))
        queued2 = (q2.get("result") or {}).get("data")
        if not isinstance(queued2, list):
            return emit_uncertain("thread/queue/list sin datos")
        ids1, ids2 = sorted(_queued_ids(queued1)), sorted(_queued_ids(queued2))
        stable = _snapshot_signature(first_thread) == _snapshot_signature(second_thread) and ids1 == ids2
        meta = load_threads().get(a.thread, {})
        details, raw_status = _api_turn_details(second_thread, meta.get("queued_entries", []))
        if stable:
            reconcile_queue_entries(a.thread, details["consumed_queue_ids"])
            meta = load_threads().get(a.thread, meta)
        legacy_queue_pending = bool(meta.get("queued_at") and meta.get("queued_count"))
        queue_pending = bool(queued2) or bool(meta.get("queued_entries")) or legacy_queue_pending
        state = _state_label(details, meta, queue_pending) if stable else "running"
        changed = details["last_changed_at"]
        if queue_pending:
            queue_times = [_timestamp(item.get("queuedAt") or item.get("createdAt"))
                           for item in queued2 if isinstance(item, dict)]
            queue_times.extend(_timestamp(item.get("queued_at")) for item in meta.get("queued_entries", []))
            if legacy_queue_pending:
                queue_times.append(_timestamp(meta.get("queued_at")))
            queue_times = [stamp for stamp in queue_times if stamp is not None]
            if meta.get("queued_updated_at"):
                queue_times.append(meta["queued_updated_at"])
            changed = max([stamp for stamp in (changed, *queue_times) if stamp is not None], default=None)
        unread = (state == "done_unread" or
                  (state == "waiting_input" and is_unread("done", details["ended_at"], details["turn_id"], meta)) or
                  (state == "failed" and is_unread("aborted", details["ended_at"], details["turn_id"], meta)))
        last_turn = ((second_thread.get("turns") or [])[-1] if second_thread.get("turns") else {})
        print(json.dumps({"thread": a.thread, "state": state, "last_changed_at": _iso_time(changed),
                          "turn_id": last_turn.get("id"), "turn_status": raw_status or None,
                          "queued": len(queued2), "unread": unread, "writer": who}, ensure_ascii=False))
        return 0
    r = ok(c.call("thread/read", {"threadId": a.thread, "includeTurns": True}), "thread/read")
    turns = r["thread"].get("turns") or []
    q = c.call("thread/queue/list", {"threadId": a.thread}).get("result", {}).get("data", [])
    print(f"writer: {who}\nlast turn: {turns[-1]['status'] if turns else 'none'}  turns: {len(turns)}\nqueued: {len(q)}")
    return 0


def sections(c):
    return ok(c.call("threadSection/list", {}), "threadSection/list").get("data", [])


def move(c, tid, sec):
    ss = sections(c)
    hit = [s for s in ss if s.get("id") == sec or s.get("name", "").lower() == sec.lower()]
    if not hit:
        emit(f"FAILED: no section {sec!r}. Have: {', '.join(s.get('name', '') for s in ss)}")
        return 5
    ok(c.call("thread/section/move", {"threadId": tid, "sectionId": hit[0]["id"]}), "thread/section/move")
    emit(f"MOVED {tid} to {hit[0].get('name')}")
    return 0


def move_best_effort(c, tid, sec):
    """Mueve un hilo de start sin convertir un fallo de organización en fallo del start."""
    try:
        r = c.call("threadSection/list", {})
        if "error" in r:
            raise RuntimeError(r["error"].get("message", "threadSection/list falló"))
        ss = (r.get("result") or {}).get("data", [])
        hit = next((s for s in ss if s.get("id") == sec or s.get("name", "").lower() == sec.lower()), None)
        if not hit:
            raise ValueError(f"no existe la sección {sec!r}")
        r = c.call("thread/section/move", {"threadId": tid, "sectionId": hit["id"]})
        if "error" in r:
            raise RuntimeError(r["error"].get("message", "thread/section/move falló"))
        emit(f"MOVED {tid} to {hit.get('name')}")
    except (Exception, SystemExit) as exc:
        emit(f"WARN: no se pudo mover {tid} a {sec!r}: {compact_error(exc)}")
    return 0


def _timestamp(value):
    """Convierte timestamps del app server, en segundos, milisegundos o ISO, a epoch."""
    if isinstance(value, (int, float)):
        value = float(value)
        return value / 1000 if value > 1_000_000_000_000 else value
    if isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
        except ValueError:
            try:
                return _timestamp(float(value))
            except ValueError:
                return None
    return None


def _thread_from_response(response):
    result = response.get("result") or {}
    thread = result.get("thread")
    return thread if isinstance(thread, dict) else None


def _thread_list(response):
    result = response.get("result") or {}
    rows = result.get("data") or []
    return [row.get("thread", row) for row in rows if isinstance(row, dict)]


def _tidy_warn(tid, message, silent):
    if not silent:
        emit(f"WARN: tidy {tid}: {message}")


def _tidy_call(c, method, params, timeout, deadline):
    if deadline is not None:
        timeout = min(timeout, _remaining(deadline))
        params = dict(params, _deadline=deadline)
    return c.call(method, params, timeout=timeout)


def _tidy_active(c, tid, thread, deadline=None):
    """Comprueba turnos activos y envíos pendientes antes de archivar."""
    running = _tidy_call(c, "bridge/running", {"threadId": tid}, 5, deadline)
    if "error" in running:
        raise RuntimeError(running["error"].get("message", "bridge/running falló"))
    if (running.get("result") or {}).get("turnId"):
        return True
    for turn in (thread or {}).get("turns") or []:
        if str(turn.get("status", "")).lower() in {"inprogress", "in_progress", "running", "started"}:
            return True
    queued = _tidy_call(c, "thread/queue/list", {"threadId": tid}, 5, deadline)
    if "error" in queued:
        raise RuntimeError(queued["error"].get("message", "thread/queue/list falló"))
    if (queued.get("result") or {}).get("data"):
        return True
    return False


def _tidy_lock():
    HOME.mkdir(parents=True, exist_ok=True)
    fd = os.open(HOME / "tidy.lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def _archived_rollout_ids(strict=False):
    """Hilos cuyo rollout ya está en archived_sessions (archivados desde la app o por otro proceso).

    El app-server del daemon puede tener el hilo en memoria y seguir diciendo archived=false;
    el disco es la fuente fiable y evita un thread/archive que fallaría con «no rollout found»."""
    try:
        names = os.listdir(ARCHIVED_SESSIONS)
    except FileNotFoundError:
        return set()  # Sin directorio de archivados todavía no hay rollouts archivados.
    except OSError:
        if strict:
            raise  # Conciliar exige verificar el disco, no asumir que está vacío.
        return set()
    ids = set()
    for name in names:
        m = ROLLOUT_ID.search(name)
        if m:
            ids.add(m.group(1))
    return ids


def _tidy_archive(c, tid, cutoff, dry_run, deadline=None):
    """Decide y archiva dentro del lock de ciclo del daemon, conservando el writer."""
    if held_by_app(c, tid, deadline):
        return "skipped"
    response = _tidy_call(c, "thread/read", {"threadId": tid, "includeTurns": True}, 10, deadline)
    if "error" in response:
        raise RuntimeError(response["error"].get("message", "thread/read falló"))
    thread = _thread_from_response(response)
    if not thread:
        raise RuntimeError("thread/read no devolvió el hilo")
    if thread.get("archived") is True or _tidy_active(c, tid, thread, deadline):
        return "skipped"
    activity = _timestamp(thread.get("recencyAt") or thread.get("updatedAt"))
    if activity is None or activity > cutoff:
        return "skipped"
    if dry_run:
        return "would_archive"
    # Nunca reenviar a la app: su writer debe impedir este archivado automático.
    response = _tidy_call(c, "thread/archive", {"threadId": tid}, 60, deadline)
    if ((response.get("error") or {}).get("data") or {}).get("archive_uncertain"):
        return "uncertain"
    if LOCKED in ((response.get("error") or {}).get("message") or ""):
        return "skipped"
    if "error" in response:
        raise RuntimeError(response["error"].get("message", "thread/archive falló"))
    return "archived"


def _reconcile_archive(c, tid, records, deadline=None, dry_run=False):
    """Conciliación bajo threads.lock; un fallo conserva la marca y no permite keep."""
    response = _tidy_call(c, "thread/read", {"threadId": tid}, 10, deadline)
    if "error" in response:
        raise RuntimeError(response["error"].get("message", "no se pudo conciliar archive"))
    thread = _thread_from_response(response)
    if not thread or not isinstance(thread.get("archived"), bool):
        raise RuntimeError("thread/read no confirmó si el hilo está archivado")
    disk_archived = tid in _archived_rollout_ids(strict=True)
    archived = thread["archived"] or disk_archived
    if not dry_run:
        record = records[tid]
        # Cualquier evidencia de archivado protege el hilo; solo el acuerdo resuelve la marca.
        if thread["archived"] == disk_archived:
            record.pop("archive_uncertain", None)
        if archived:
            record["archived_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        else:
            record.pop("archived_at", None)
        _write_threads(records)
        append(LOG, {"event": "archive_reconciled", "thread": tid, "archived": archived})
    return archived


def _tidy_registered(c, tid, cutoff, dry_run, deadline):
    """El daemon posee threads.lock y cycle_lock hasta confirmar y anotar el resultado."""
    _remaining(deadline)
    records = load_threads()
    record = records.get(tid) if isinstance(records, dict) else None
    if not isinstance(record, dict):
        return "skipped"
    if record.get("archive_uncertain"):
        archived = _reconcile_archive(c, tid, records, deadline, dry_run)
        # Este barrido solo concilia; no vuelve a enviar el archive incierto.
        return "reconciled" if archived and not dry_run else "skipped"
    if record.get("archived_at") or record.get("keep") is True:
        return "skipped"
    if tid in _archived_rollout_ids():
        _remaining(deadline)
        status = "skipped" if dry_run else "reconciled"
    else:
        status = _tidy_archive(c, tid, cutoff, dry_run, deadline)
    if status == "uncertain":
        record["archive_uncertain"] = True
        _write_threads(records)
        append(LOG, {"event": "archive_uncertain", "thread": tid})
        raise RuntimeError("archive enviado sin respuesta; pendiente de conciliación")
    if status in ("archived", "reconciled"):
        # Tras un archive confirmado se persiste incluso si su respuesta agotó el plazo.
        record["archived_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        _write_threads(records)
        append(LOG, {"event": "tidy" if status == "archived" else "tidy_reconciled", "thread": tid})
    return status


def _tidy_one(c, tid, cutoff, dry_run, silent):
    """El cliente solo solicita y muestra el resultado; no retiene threads.lock."""
    response = c.call("bridge/tidy-archive", {"threadId": tid, "cutoff": cutoff, "dryRun": dry_run},
                      timeout=180)
    if "error" in response:
        raise RuntimeError(response["error"].get("message", "bridge/tidy-archive falló"))
    status = (response.get("result") or {}).get("status")
    labels = {"archived": "ARCHIVED", "reconciled": "RECONCILED", "would_archive": "WOULD ARCHIVE"}
    if status not in (*labels, "skipped"):
        raise RuntimeError("bridge/tidy-archive no confirmó el resultado")
    if not silent and status in labels:
        print(f"{labels[status]} {tid}")
    return status


def cmd_tidy(c, a, silent=False, lock=None):
    """Archiva únicamente los hilos presentes en threads.json y que ya estén inactivos."""
    silent = silent or getattr(a, "quiet", False)
    own_lock = lock is None
    lock = lock or _tidy_lock()
    if lock is None:
        return 0
    try:
        records = load_threads()
        if not isinstance(records, dict):
            records = {}
        tids = [tid for tid, record in records.items()
                if isinstance(record, dict) and (record.get("archive_uncertain") or not record.get("archived_at"))]
        cutoff = time.time() - tidy_hours(getattr(a, "hours", None)) * 3600
        archived = skipped = failed = 0
        listed = {}
        cursor = None
        seen_cursors = set()
        while tids:
            try:
                params = {"limit": min(100, max(1, len(tids))), "archived": False}
                if cursor:
                    params["cursor"] = cursor
                response = c.call("thread/list", params, timeout=60)
                if "error" in response:
                    _tidy_warn("*", response["error"].get("message", "thread/list falló"), silent)
                    break
                page = _thread_list(response)
                listed.update({thread.get("id"): thread for thread in page if thread.get("id")})
                if len(listed) >= len(tids):
                    break
                result = response.get("result") or {}
                next_cursor = result.get("nextCursor") or response.get("nextCursor")
                if not next_cursor or next_cursor in seen_cursors:
                    break
                seen_cursors.add(next_cursor)
                cursor = next_cursor
            except Exception as exc:
                _tidy_warn("*", compact_error(exc), silent)
                break

        reconciled = 0
        for tid in tids:
            try:
                result = _tidy_one(c, tid, cutoff, a.dry_run, silent)
                if result == "archived":
                    archived += 1
                elif result == "reconciled":
                    reconciled += 1
                else:
                    skipped += 1
            except Exception as exc:
                failed += 1
                _tidy_warn(tid, compact_error(exc), silent)
                # El autotidy corre con --quiet: sin esta línea los fallos no dejan rastro.
                append(LOG, {"event": "tidy_failed", "thread": tid, "error": compact_error(exc)})
        if not silent:
            print(f"TIDY archived={archived} reconciled={reconciled} skipped={skipped} failed={failed}")
        return 1 if failed else 0
    finally:
        if own_lock:
            fcntl.flock(lock, fcntl.LOCK_UN)
            os.close(lock)


def cmd_keep(a, keep):
    lock = _thread_lock()
    try:
        records = load_threads()
        if not isinstance(records, dict) or a.thread not in records:
            emit(f"FAILED: {a.thread} no está en threads.json; no se modifica ningún hilo")
            return 5
        if records[a.thread].get("archive_uncertain"):
            try:
                _reconcile_archive(Client(), a.thread, records)
            except (Exception, SystemExit) as exc:
                emit(f"FAILED: {a.thread} archive incierto: {compact_error(exc)}")
                return 5
        if records[a.thread].get("archived_at"):
            emit(f"FAILED: {a.thread} ya está archivado; keep/unkeep no lo reabre")
            return 5
        records[a.thread]["keep"] = keep
        _write_threads(records)
    finally:
        _release_thread_lock(lock)
    emit(f"OK {'keep' if keep else 'unkeep'} {a.thread}")
    return 0


def cmd_simple(c, a):
    m = {"rename": ("thread/name/set", {"threadId": a.thread, "name": getattr(a, "name", None)}),
         "archive": ("thread/archive", {"threadId": a.thread}),
         "unarchive": ("thread/unarchive", {"threadId": a.thread}),
         "fork": ("thread/fork", {"threadId": a.thread})}[a.cmd]
    lock = _thread_lock() if a.cmd == "unarchive" else None
    try:
        r = ok(call_held(c, *m), m[0])
        if a.cmd == "unarchive":
            _clear_archived_locked(a.thread)
    finally:
        if lock is not None:
            _release_thread_lock(lock)
    new = ((r or {}).get("thread") or {}).get("id")
    if a.cmd == "fork" and new and a.thread in load_threads():
        parent = dict(load_threads()[a.thread])
        parent.pop("archived_at", None)
        parent["forked_from"] = a.thread
        save_thread(new, **parent)
    emit(f"OK {a.cmd} {a.thread}" + (f" -> {new}" if new else ""))
    return 0


def cmd_settings(c, a):
    p = {"threadId": a.thread}
    if a.model:
        p["model"] = a.model
    if a.effort:
        p["effort"] = a.effort
    ok(c.call("thread/settings/update", p), "thread/settings/update")
    emit(f"OK settings {a.thread} {a.model or ''} {a.effort or ''}")
    return 0


def cmd_queue(c, a):
    if a.delete:
        ok(c.call("thread/queue/delete", {"threadId": a.thread, "queuedSubmissionId": a.delete}), "thread/queue/delete")
        lock = _thread_lock()
        try:
            records = load_threads()
            meta = records.get(a.thread)
            if isinstance(meta, dict):
                meta["queued_entries"] = [q for q in meta.get("queued_entries", []) if q.get("id") != a.delete]
                _write_threads(records)
        finally:
            _release_thread_lock(lock)
        emit(f"OK deleted {a.delete}")
        return 0
    for q in ok(c.call("thread/queue/list", {"threadId": a.thread}), "thread/queue/list").get("data", []):
        print(json.dumps(q)[:300])
    return 0


def cmd_goal(c, a):
    if a.clear:
        r = c.call("thread/goal/clear", {"threadId": a.thread})
    elif a.objective:
        r = c.call("thread/goal/set", {"threadId": a.thread, "objective": a.objective})
    else:
        r = c.call("thread/goal/get", {"threadId": a.thread})
    print(json.dumps(ok(r, "goal"), indent=1))
    return 0


def cmd_models(c, a):
    for m in ok(c.call("model/list", {}), "model/list")["data"]:
        print(m.get("id"))
    return 0


def cmd_mcp(c, a):
    p = {"serverName": a.server} if a.server else {}
    for s in ok(c.call("mcpServerStatus/list", p), "mcpServerStatus/list").get("data", []):
        tools = list((s.get("tools") or {}).keys())
        print(f"{s['name']}  {len(tools)} tools")
        if a.server:
            for t in tools:
                print("  ", t)
    return 0


def cmd_mcp_call(c, a):
    tid = a.thread
    if not tid:  # tool calls need a loaded thread; use a scratch one
        tid = ok(c.call("thread/start", {"cwd": str(HOME), "ephemeral": True}), "thread/start")["thread"]["id"]
    else:
        held_by_app(c, tid)
    r = ok(c.call("mcpServer/tool/call", {"threadId": tid, "server": a.server, "tool": a.tool,
                                          "arguments": json.loads(a.args or "{}")}, timeout=120), "mcpServer/tool/call")
    print(json.dumps(r, indent=1)[:20000])
    return 0


def cmd_rpc(c, a):
    params = json.loads(a.params or "{}")
    reopening = a.method == "thread/unarchive" and params.get("threadId")
    lock = _thread_lock() if reopening else None
    try:
        response = c.call(a.method, params, timeout=120)
        if reopening and "result" in response and "error" not in response:
            _clear_archived_locked(params["threadId"])
    finally:
        if lock is not None:
            _release_thread_lock(lock)
    print(json.dumps(response, indent=1))
    return 0


# ---------------------------------------------------------------- codex -> claude

def claude_sessions():
    out = subprocess.run(["claude", "agents", "--json"], capture_output=True, text=True, timeout=30).stdout
    rows = []
    for d in json.loads(out or "[]"):
        rec = {}
        try:
            rec = json.loads((Path.home() / ".claude" / "sessions" / f"{d.get('pid')}.json").read_text())
        except Exception:
            pass
        rows.append({"name": d.get("name"), "status": d.get("status"), "kind": d.get("kind"),
                     "local_id": rec.get("hostSessionId"), "sessionId": d.get("sessionId"), "cwd": d.get("cwd")})
    return rows


def claude_link(r):
    """Clickable address for a Claude session. Desktop Code-tab sessions open by local_ id; background
    `claude --bg` sessions have no app page, so their bare session id is the only handle."""
    return f"claude://claude.ai/epitaxy/{r['local_id']}" if r.get("local_id") else (r.get("sessionId") or "-")


def cmd_claude_list(a):
    for r in claude_sessions():
        print(f"{r['status'] or '-':<8} {r['kind'] or '-':<12} {(r['name'] or '-')[:40]:<40} {claude_link(r)}")
    return 0


def cmd_to_claude(a):
    live = claude_sessions()
    hit = [r for r in live if a.to in (r["name"], r["local_id"], r["sessionId"])]
    if not hit:
        emit(f"FAILED: no live Claude session {a.to!r}. Live: " + ", ".join(r["name"] or "" for r in live))
        return 5
    tid = a.thread or os.environ.get("CODEX_THREAD_ID")
    mid = uuid.uuid4().hex[:8]
    append(INBOX, {"id": mid, "from_thread": tid, "to": hit[0]["local_id"] or hit[0]["sessionId"],
                   "to_name": hit[0]["name"], "message": a.message})
    if not relay_running():
        emit(f"SIN ENTREGAR {mid}: guardado para {hit[0]['name']}, pero ahora ninguna sesión de Claude escucha el "
             "buzón. No le pidas a Adri que lleve el mensaje: deja el resultado en tu respuesta final y dilo así.")
        return 6
    emit(f"QUEUED {mid} for {hit[0]['name']} {claude_link(hit[0])}; a Claude relay delivers it with SendMessage")
    return 0


def _relay_lock(name):
    HOME.mkdir(parents=True, exist_ok=True)
    return os.open(HOME / f"relay-{name}.lock", os.O_RDWR | os.O_CREAT, 0o600)


def relay_running():
    """True si algún `relay` está escuchando ahora mismo: mantiene bloqueado su relay-<nombre>.lock."""
    for path in HOME.glob("relay-*.lock"):
        try:
            fd = os.open(path, os.O_RDWR)
        except OSError:
            continue
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)  # compartido: dos consultas no se confunden
        except BlockingIOError:
            return True
        finally:
            os.close(fd)
    return False


def cmd_relay(a):
    """Tail the inbox. Each new message becomes one line for the Claude session running this under Monitor.

    The read position is saved after every line, so messages written while the relay was down
    (between expiry and re-arm) are delivered when it comes back. The first run starts at the end."""
    held = _relay_lock(a.name)
    limit = time.monotonic() + 1  # una consulta de `to-claude` lo ocupa un instante
    while True:
        try:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if time.monotonic() > limit:
                os.close(held)
                emit(f"FAILED: ya hay un relay {a.name!r} escuchando")
                return 5
            time.sleep(0.05)
    try:
        return _relay(a)
    finally:
        os.close(held)


def _relay(a):
    INBOX.touch()
    mark = HOME / f"relay-{a.name}.offset"
    size = INBOX.stat().st_size
    try:
        pos = int(mark.read_text())
        pos = pos if pos <= size else size
    except (OSError, ValueError):
        pos = size
    mark.write_text(str(pos))
    f = open(INBOX, "rb")
    f.seek(pos)
    buf, end = b"", time.time() + a.minutes * 60
    try:
        while time.time() < end:
            chunk = f.read(65536)
            if not chunk:
                time.sleep(0.2)
                continue
            buf += chunk
            *lines, buf = buf.split(b"\n")
            for raw in lines:
                pos += len(raw) + 1
                try:
                    m = json.loads(raw)
                    emit(f"RELAY {m['id']} to={m.get('to')} name={m.get('to_name') or ''} "
                         f"via={m.get('via', 'to-claude')} from=codex://threads/{m.get('from_thread')} :: {m['message']}")
                except (ValueError, KeyError):
                    emit(f"RELAY-BAD-LINE at byte {pos}: {raw[:200]!r}")
                mark.write_text(str(pos))
    finally:
        emit("RELAY-EXPIRED: re-arm the relay")
    return 0


def cmd_claude_read(a):
    """Last messages of a Claude Code session, from the tail of its transcript."""
    rec = [r for r in claude_sessions() if a.session in (r["name"], r["local_id"], r["sessionId"])]
    sid = rec[0]["sessionId"] if rec else a.session
    hits = glob.glob(str(Path.home() / ".claude" / "projects" / "*" / f"{sid}.jsonl"))
    hits = hits or glob.glob(str(Path.home() / ".claude" / "projects" / "*" / f"{a.session}*.jsonl"))
    if not hits:
        emit(f"FAILED: no transcript for {a.session}")
        return 5
    out = []
    for line in tail_lines(max(hits, key=os.path.getmtime)):
        try:
            o = json.loads(line)
        except ValueError:
            continue
        msg = o.get("message") or {}
        if o.get("type") in ("user", "assistant") and not o.get("isMeta"):
            c = msg.get("content")
            text = c if isinstance(c, str) else " ".join(x.get("text", "") for x in c or [] if isinstance(x, dict) and x.get("type") == "text")
            if text.strip():
                out.append(f"{o['type']}: {text.strip()[:1500]}")
    print("\n".join(out[-a.last:]))
    return 0


ANSI_ESCAPE = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
BACKGROUND_ID = re.compile(r"backgrounded\s*[·•]\s*([0-9a-fA-F]+)\s*[·•]", re.IGNORECASE)
REMOTE_URL = re.compile(r"https://claude\.ai/code/session_[A-Za-z0-9_-]+")
REMOTE_CONTROL_TIMEOUT = 20
REMOTE_CONTROL_POLL = 0.5


def strip_ansi(value):
    """Elimina secuencias ANSI antes de analizar la salida de la CLI."""
    return ANSI_ESCAPE.sub("", value or "")


def parse_backgrounded_id(output):
    """Devuelve el identificador corto que imprime ``claude --bg``."""
    match = BACKGROUND_ID.search(strip_ansi(output))
    return match.group(1) if match else None


def claude_agents_all():
    """Consulta todas las sesiones sin leer estado privado de Claude a mano."""
    try:
        result = subprocess.run(["claude", "agents", "--json", "--all"],
                                capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"claude agents no respondió: {exc}") from exc
    if result.returncode:
        detail = (result.stderr or result.stdout or "sin salida").strip()
        raise RuntimeError(f"claude agents falló ({result.returncode}): {detail}")
    try:
        data = json.loads(result.stdout or "[]")
    except ValueError as exc:
        raise RuntimeError(f"claude agents devolvió JSON inválido: {exc}") from exc
    if isinstance(data, dict):
        data = data.get("sessions") or data.get("data") or []
    if not isinstance(data, list):
        raise RuntimeError("claude agents no devolvió una lista de sesiones")
    return data


def session_for_short_id(rows, short_id):
    """Encuentra la fila de ``claude agents`` correspondiente al id corto."""
    return next((row for row in rows if str(row.get("id", "")) == short_id), None)


def remote_control_url(short_id, timeout=REMOTE_CONTROL_TIMEOUT):
    """Sondea los logs durante un tiempo limitado hasta que Remote Control esté activo."""
    deadline = time.monotonic() + max(0, timeout)
    while True:
        remaining = deadline - time.monotonic()
        if remaining < 0:
            return None
        try:
            result = subprocess.run(["claude", "logs", short_id], capture_output=True, text=True,
                                    timeout=max(0.1, min(5, remaining)))
            match = REMOTE_URL.search(strip_ansi((result.stdout or "") + "\n" + (result.stderr or "")))
            if match:
                return match.group(0)
        except (subprocess.TimeoutExpired, OSError):
            pass
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        time.sleep(min(REMOTE_CONTROL_POLL, remaining))


def started_log_path():
    return HOME / "claude-started.jsonl"


def append_started(record):
    """Añade un registro completo en una sola escritura, con permisos de usuario."""
    HOME.mkdir(parents=True, exist_ok=True)
    data = (json.dumps(record, ensure_ascii=False) + "\n").encode()
    fd = os.open(started_log_path(), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        written = os.write(fd, data)
        if written != len(data):
            raise OSError(f"escritura parcial de claude-started.jsonl: {written}/{len(data)} bytes")
    finally:
        os.close(fd)


def read_started():
    records = []
    try:
        lines = started_log_path().read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return records
    for line in lines:
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if isinstance(record, dict):
            records.append(record)
    return records


def claude_state(row):
    """Normaliza los estados que imprime ``claude agents`` al contrato del bridge."""
    values = {str(row.get(key, "")).lower() for key in ("status", "state")}
    if values & {"running", "active", "connecting", "working", "in_progress"}:
        return "running"
    if values & {"completed", "complete", "done", "exited", "stopped", "failed", "error"}:
        return "completed"
    return "unknown"


def session_row(record, rows):
    row = session_for_short_id(rows, str(record.get("short_id", "")))
    if row is None and record.get("session_id"):
        row = next((item for item in rows if item.get("sessionId") == record["session_id"]), None)
    return row


def session_state(record, rows):
    row = session_row(record, rows)
    return claude_state(row) if row else "unknown"


def resume_command(session_id):
    return f"claude --resume {session_id}" if session_id else "pending"


def default_claude_name(thread):
    return f"codex {datetime.now().strftime('%H:%M')} {(thread or 'none')[:4]}"


def notify_started(name, remote_url):
    """Envía una notificación opcional sin convertirla en requisito de arranque."""
    url = remote_url or "-"
    text = f"{name} · {url}"

    def apple_string(value):
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ") + '"'

    script = f"display notification {apple_string(text)} with title {apple_string('Codex → Claude')}"
    result = subprocess.run(["osascript", "-e", script], capture_output=True, text=True, timeout=10)
    if result.returncode:
        detail = (result.stderr or result.stdout or "sin detalle").strip()
        print(f"WARNING: no se pudo mostrar la notificación: {detail}", file=sys.stderr)


def cmd_claude_start(a):
    name = a.name or default_claude_name(a.thread)
    command = ["claude", "--bg", f"--name={name}"]
    if a.remote_control:
        command += [f"--remote-control={name}"]
    command += ["--", a.prompt]
    result = subprocess.run(command, cwd=a.cwd, capture_output=True, text=True, timeout=60)
    output = ((result.stdout or "") + (result.stderr or "")).strip()
    if output:
        print(output)
    if result.returncode:
        print(f"ERROR: claude --bg terminó con código {result.returncode}", file=sys.stderr)
        return result.returncode
    short_id = parse_backgrounded_id(output)
    if not short_id:
        print("ERROR: claude --bg no devolvió un id corto en una línea 'backgrounded · <id> · <name>'. "
              f"Salida: {output or '(vacía)'}", file=sys.stderr)
        return 5

    try:
        rows = claude_agents_all()
    except Exception as exc:
        rows = []
        print(f"WARNING: no se pudo resolver sessionId con claude agents: {exc}", file=sys.stderr)
    row = session_for_short_id(rows, short_id)
    session_id = row.get("sessionId") if row else None
    if not session_id:
        print(f"WARNING: claude agents no contiene todavía el id {short_id}; resume queda pendiente.", file=sys.stderr)

    url = remote_control_url(short_id) if a.remote_control else None
    if a.remote_control and not url:
        print(f"WARNING: Remote Control no publicó URL para {short_id} dentro de {REMOTE_CONTROL_TIMEOUT} s.",
              file=sys.stderr)
    record = {
        "ts": datetime.now().isoformat(timespec="seconds"),
        "short_id": short_id,
        "session_id": session_id,
        "name": name,
        "cwd": str(Path(a.cwd).resolve()),
        "from_thread": a.thread,
        "remote_url": url,
    }
    append_started(record)
    if a.notify:
        try:
            notify_started(name, url)
        except (OSError, subprocess.TimeoutExpired) as exc:
            print(f"WARNING: no se pudo mostrar la notificación: {exc}", file=sys.stderr)
    print(f"CLAUDE-STARTED {short_id} name={name} url={url or '-'} "
          f"resume=\"{resume_command(session_id)}\" from=codex://threads/{a.thread or '-'}")
    return 0


def cmd_claude_started(a):
    records = read_started()
    if a.last is not None:
        records = records[-a.last:] if a.last > 0 else []
    try:
        rows = claude_agents_all()
    except (OSError, RuntimeError) as exc:
        rows = []
        print(f"WARNING: no se pudo consultar el estado actual: {exc}", file=sys.stderr)
    for record in records:
        short_id = record.get("short_id", "-")
        url = record.get("remote_url") or "-"
        row = session_row(record, rows)
        session_id = record.get("session_id") or (row or {}).get("sessionId")
        print(f"{session_state(record, rows):<9} {record.get('name', '-')} "
              f"id={short_id} session_id={session_id or '-'} "
              f"url={url} resume=\"{resume_command(session_id)}\" "
              f"cwd={record.get('cwd', '-')}")
    return 0


def cmd_doctor(a):
    """Read-only: every app-server method and notification this file relies on, checked against the
    installed codex's schema, plus a daemon ping. Never starts the daemon or a turn. Run after every
    ChatGPT update; logic lives in doctor.py so this file stays small."""
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import doctor
    return doctor.main(["--codex", CODEX] + (["--verbose"] if a.verbose else []))


# ---------------------------------------------------------------- main

def cmd_app_connect(a):
    """Relaunch the ChatGPT app in the background with its debugging port on 127.0.0.1, so app-held
    threads take turns, steers and stops at once. Quitting ends any turn the app is running, so it
    refuses while a Codex log was written in the last minute (--force overrides)."""
    if app_port_up():
        print(json.dumps({"ok": True, "port": APP_PORT, "relaunched": False})); return 0
    busy = [p for p in glob.glob(str(SESSIONS / "**" / "*.jsonl"), recursive=True) if time.time() - os.path.getmtime(p) < 60]
    if busy and not a.force:
        print(f"REFUSED: {len(busy)} Codex thread(s) wrote in the last minute; relaunching the app would cut them. "
              "Wait, or pass --force."); return 3
    app = "ChatGPT.app/Contents/MacOS/ChatGPT"
    subprocess.run(["osascript", "-e", 'tell application "ChatGPT" to quit'], capture_output=True, timeout=20)
    for _ in range(40):
        if subprocess.run(["pgrep", "-f", app], capture_output=True).returncode:
            break
        # The app asks "Quit ChatGPT? Scheduled tasks won't run while ChatGPT is closed"; it relaunches
        # seconds later, so confirm it.
        subprocess.run(["osascript", "-e", 'tell application "System Events" to tell process "ChatGPT" to '
                        'repeat with w in windows\nif exists button "Quit" of w then click button "Quit" of w\nend repeat'],
                       capture_output=True, timeout=10)
        time.sleep(0.5)
    else:
        print("FAILED: the ChatGPT app did not quit in 20 s"); return 5
    subprocess.run(["open", "-g", "-a", "/Applications/ChatGPT.app", "--args", f"--remote-debugging-port={APP_PORT}",
                    "--remote-debugging-address=127.0.0.1"], timeout=20)
    for _ in range(60):
        if app_port_up():
            print(json.dumps({"ok": True, "port": APP_PORT, "relaunched": True})); return 0
        time.sleep(1)
    print("FAILED: the ChatGPT app did not open its debugging port in 60 s"); return 5


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    E = ["minimal", "low", "medium", "high", "xhigh"]

    p = sub.add_parser("start"); p.add_argument("prompt"); p.add_argument("--title"); p.add_argument("--section")
    p.add_argument("--role", required=True)
    p.add_argument("--cwd", required=True)
    # Dueño del hilo: sin él, nadie sabe a quién despertar cuando Codex termina.
    p.add_argument("--from", dest="sender", default=os.environ.get("CLAUDE_CODE_HOST_SESSION_ID")
                   or os.environ.get("CLAUDE_CODE_SESSION_ID"))
    p.add_argument("--owner", default=os.environ.get("CLAUDE_CODE_HOST_SESSION_ID")
                   or os.environ.get("CLAUDE_CODE_SESSION_ID"))
    p.add_argument("--generation", type=int, default=1)
    p.add_argument("--agent", default=os.environ.get("CLAUDE_CODEX_BRIDGE_AGENT"),
                   help="nombre del subagente que espera el resultado (p. ej. noche-galeria)")
    sandbox = p.add_mutually_exclusive_group()
    sandbox.add_argument("--sandbox", choices=("workspace-write", "read-only"))
    sandbox.add_argument("--full-access", action="store_true")
    p.add_argument("--no-network", action="store_true")
    p.add_argument("--timeout", type=int, default=3300)
    p.add_argument("--no-watch", action="store_true")
    p = sub.add_parser("send"); p.add_argument("thread"); p.add_argument("prompt"); p.add_argument("--model")
    p.add_argument("--effort", choices=E); p.add_argument("--timeout", type=int, default=3300)
    p.add_argument("--owner", default=os.environ.get("CLAUDE_CODE_HOST_SESSION_ID")
                   or os.environ.get("CLAUDE_CODE_SESSION_ID"))
    p.add_argument("--generation", type=int, default=1); p.add_argument("--request-id")
    p.add_argument("--no-watch", action="store_true")
    p = sub.add_parser("watch"); p.add_argument("thread"); p.add_argument("--timeout", type=int, default=3300)
    p.add_argument("--from-start", action="store_true")
    p = sub.add_parser("steer"); p.add_argument("thread"); p.add_argument("text")
    p.add_argument("--owner", default=os.environ.get("CLAUDE_CODE_HOST_SESSION_ID")
                   or os.environ.get("CLAUDE_CODE_SESSION_ID"))
    p.add_argument("--generation", type=int, default=1); p.add_argument("--request-id")
    p = sub.add_parser("stop"); p.add_argument("thread")
    p.add_argument("--owner", default=os.environ.get("CLAUDE_CODE_HOST_SESSION_ID")
                   or os.environ.get("CLAUDE_CODE_SESSION_ID"))
    p.add_argument("--generation", type=int, default=1); p.add_argument("--request-id")
    sub.add_parser("owner").add_argument("thread")
    p = sub.add_parser("handoff-offer"); p.add_argument("thread"); p.add_argument("next_owner")
    p.add_argument("--owner", required=True); p.add_argument("--generation", type=int, required=True)
    p = sub.add_parser("handoff-accept"); p.add_argument("thread"); p.add_argument("handoff_id")
    p.add_argument("--owner", required=True); p.add_argument("--generation", type=int, required=True)
    sub.add_parser("request").add_argument("request_id")
    p = sub.add_parser("tidy")
    p.add_argument("--hours", type=float, default=None,
                   help=f"horas de inactividad (por defecto {DEFAULT_TIDY_HOURS}; entorno {TIDY_HOURS_ENV})")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--quiet", action="store_true")
    p = sub.add_parser("keep"); p.add_argument("thread")
    p = sub.add_parser("unkeep"); p.add_argument("thread")
    p = sub.add_parser("list"); p.add_argument("--limit", type=int, default=25); p.add_argument("--search")
    p.add_argument("--archived", action="store_true")
    p = sub.add_parser("read"); p.add_argument("thread"); p.add_argument("--turns", type=int, default=2)
    p = sub.add_parser("status"); p.add_argument("thread"); p.add_argument("--json", action="store_true")
    p = sub.add_parser("rename"); p.add_argument("thread"); p.add_argument("name")
    for n in ("archive", "unarchive", "fork"):
        sub.add_parser(n).add_argument("thread")
    sub.add_parser("sections")
    p = sub.add_parser("move"); p.add_argument("thread"); p.add_argument("section")
    p = sub.add_parser("settings"); p.add_argument("thread"); p.add_argument("--model"); p.add_argument("--effort", choices=E)
    p = sub.add_parser("queue"); p.add_argument("thread"); p.add_argument("--delete")
    p = sub.add_parser("goal"); p.add_argument("thread"); p.add_argument("objective", nargs="?"); p.add_argument("--clear", action="store_true")
    sub.add_parser("models")
    p = sub.add_parser("mcp"); p.add_argument("server", nargs="?")
    p = sub.add_parser("mcp-call"); p.add_argument("server"); p.add_argument("tool"); p.add_argument("args", nargs="?")
    p.add_argument("--thread")
    p = sub.add_parser("rpc"); p.add_argument("method"); p.add_argument("params", nargs="?")
    sub.add_parser("claude-list")
    p = sub.add_parser("to-claude"); p.add_argument("--to", required=True); p.add_argument("message"); p.add_argument("--thread")
    p = sub.add_parser("relay"); p.add_argument("--minutes", type=int, default=55); p.add_argument("--name", default="default")
    p = sub.add_parser("claude-start"); p.add_argument("prompt"); p.add_argument("--cwd", default=str(Path.home()))
    p.add_argument("--name", default=None)
    p.add_argument("--remote-control", dest="remote_control", action="store_true", default=True)
    p.add_argument("--no-remote-control", dest="remote_control", action="store_false")
    p.add_argument("--thread", default=os.environ.get("CODEX_THREAD_ID"))
    p.add_argument("--notify", action="store_true")
    p = sub.add_parser("claude-started"); p.add_argument("--last", type=int, default=None)
    p = sub.add_parser("finished"); p.add_argument("--hours", type=float, default=24)
    p.add_argument("--owner"); p.add_argument("--unread", action="store_true"); p.add_argument("--json", action="store_true")
    p.add_argument("--watch", action="store_true", help="espera hasta que cambie el estado de cualquier hilo")
    p.add_argument("--agents-later", action="store_true",
                   help="los hilos de un subagente avisan solo si llevan 10 minutos sin leer")
    p.add_argument("--interval", type=float, default=2, help=argparse.SUPPRESS)
    p = sub.add_parser("claude-read"); p.add_argument("session"); p.add_argument("--last", type=int, default=4)
    for n in ("serve", "up", "ping", "version"):
        sub.add_parser(n)
    p = sub.add_parser("down"); p.add_argument("--force", action="store_true")
    p = sub.add_parser("app-connect"); p.add_argument("--force", action="store_true")
    sub.add_parser("doctor").add_argument("--verbose", action="store_true")
    a = ap.parse_args()
    if a.cmd == "doctor":
        return cmd_doctor(a)

    if a.cmd == "serve":
        return serve()
    if a.cmd == "up":
        up(); print(json.dumps(ping())); return 0
    if a.cmd == "ping":
        r = ping(); print(json.dumps(r) if r else "down"); return 0 if r else 1
    if a.cmd == "version":
        r = ping()
        if not r:
            print("down"); return 1
        print(json.dumps({"daemonVersion": r.get("daemonVersion"), "codeHash": r.get("codeHash"),
                          "pid": r.get("pid"),
                          "startedAt": r.get("startedAt")}, ensure_ascii=False)); return 0
    if a.cmd == "down":
        r = ping()
        # Stopping the daemon interrupts every turn it is carrying (a restart to load new
        # instructions kills a live turn). Refuse while anything runs unless forced.
        if r and (r.get("running") or r.get("workers")) and not a.force:
            print("REFUSED: turns are running: " + json.dumps({"running": r.get("running"), "workers": r.get("workers")})
                  + ". Wait for them to finish, or pass --force to interrupt them.")
            return 3
        if r:
            os.kill(r["pid"], 15)
        print("down"); return 0
    if a.cmd == "app-connect":
        return cmd_app_connect(a)
    local = {"claude-read": cmd_claude_read, "claude-list": cmd_claude_list, "to-claude": cmd_to_claude,
             "relay": cmd_relay, "claude-start": cmd_claude_start, "claude-started": cmd_claude_started,
             "finished": cmd_finished}
    if a.cmd in local:
        return local[a.cmd](a)
    if a.cmd == "keep":
        return cmd_keep(a, True)
    if a.cmd == "unkeep":
        return cmd_keep(a, False)
    if a.cmd == "tidy":
        lock = _tidy_lock()
        if lock is None:
            return 0
        try:
            return cmd_tidy(Client(), a, lock=lock)
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)
            os.close(lock)
    try:
        c = Client()
    except (OSError, SystemExit):
        if a.cmd != "read":
            raise
        c = None  # `read` sabe sacar la respuesta del archivo
    if a.cmd == "sections":
        for s in sections(c):
            print(f"{s.get('name', ''):<24} {s.get('id')}")
        return 0
    if a.cmd == "move":
        return move(c, a.thread, a.section)
    return {"start": cmd_start, "send": cmd_send, "watch": cmd_watch, "steer": cmd_steer, "stop": cmd_stop,
            "owner": cmd_owner, "handoff-offer": cmd_handoff_offer, "handoff-accept": cmd_handoff_accept,
            "request": cmd_request,
            "tidy": cmd_tidy,
            "list": cmd_list, "read": cmd_read, "status": cmd_status, "rename": cmd_simple, "archive": cmd_simple,
            "unarchive": cmd_simple, "fork": cmd_simple, "settings": cmd_settings, "queue": cmd_queue,
            "goal": cmd_goal, "models": cmd_models, "mcp": cmd_mcp, "mcp-call": cmd_mcp_call, "rpc": cmd_rpc}[a.cmd](c, a)


if __name__ == "__main__":
    sys.exit(main() or 0)
