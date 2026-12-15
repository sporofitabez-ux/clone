"""CloneCat V12 — terminal Telegram para Railway (modo 24/7).

O que este wrapper faz além de repassar prompts:
  * Retoma automática: se o servidor reiniciar (deploy, crash, watchdog) o job volta sozinho.
  * Supervisor: erros inesperados -> espera crescente + nova tentativa; falhas de mensagens -> nova passagem.
  * Watchdog: se o trabalho ficar parado sem actividade, reinicia o processo (o Railway sobe-o de novo).
  * Cartão de progresso ao vivo (uma mensagem que se edita) em vez de centenas de mensagens.
  * Comandos: /status /pausar /continuar /cancelar /logs /erros /saude /autoretomar /limpar /reiniciar /ajuda
"""
import os
import re
import sys
import json
import time
import queue
import asyncio
import builtins
import logging
import threading
import traceback
import importlib.util
from collections import deque, Counter
from logging.handlers import RotatingFileHandler
from pathlib import Path

from telegram import Update, BotCommand
from telegram.error import RetryAfter, BadRequest
from telegram.ext import Application, CommandHandler, MessageHandler, ContextTypes, filters
from telethon.sync import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError

# ----------------------------------------------------------------------------
# Configuração
# ----------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
SCRIPT_PATH = BASE_DIR / "clonecat_forum_comentarios_v11.py"
_vol = os.getenv("RAILWAY_VOLUME_MOUNT_PATH", "").strip()
DATA_DIR = Path(os.getenv("CLONECAT_DATA_DIR") or _vol or ("/data" if Path("/data").is_dir() else BASE_DIR / "railway_data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
HAS_VOLUME = bool(_vol) or os.path.ismount(str(DATA_DIR))
os.environ["CLONECAT_DATA_DIR"] = str(DATA_DIR)      # o motor usa a mesma pasta
os.environ["CLONECAT_HEADLESS"] = "1"                # sem ASCII art no Telegram

OWNER_FILE = DATA_DIR / "owner.json"
STATE_FILE = DATA_DIR / "job.json"
BOT_LOG = DATA_DIR / "bot.log"
RUN_LOG = DATA_DIR / "run.log"
ERR_LOG = DATA_DIR / "erros.log"
TEMP_DIR = DATA_DIR / "temp_media"

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
WATCHDOG_MINUTES = int(os.getenv("WATCHDOG_MINUTES", "25"))
AUTOSTART_DELAY = int(os.getenv("AUTOSTART_DELAY", "25"))   # evita 2 containers com a mesma sessão num deploy
MAX_PASSES = int(os.getenv("MAX_PASSES", "3"))
MAX_CRASHES = int(os.getenv("MAX_CRASHES", "12"))
INPUT_TIMEOUT = 6 * 3600
CARD_INTERVAL = 20
BOOT_TS = time.time()

if not BOT_TOKEN:
    raise RuntimeError("A variável BOT_TOKEN não foi configurada no Railway.")


def setup_logging():
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    root.addHandler(sh)
    fh = RotatingFileHandler(BOT_LOG, maxBytes=2_000_000, backupCount=2, encoding="utf-8")
    fh.setFormatter(fmt)
    root.addHandler(fh)
    # httpx regista o URL (com o token do bot) a cada pedido: silenciar.
    for noisy in ("httpx", "httpcore", "telegram.ext", "telethon"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


setup_logging()
log = logging.getLogger("bot")
runlog = logging.getLogger("run")
runlog.propagate = False
_rh = RotatingFileHandler(RUN_LOG, maxBytes=3_000_000, backupCount=2, encoding="utf-8")
_rh.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
runlog.addHandler(_rh)
runlog.setLevel(logging.INFO)


# ----------------------------------------------------------------------------
# Utilitários
# ----------------------------------------------------------------------------
def clean_text(value: str) -> str:
    value = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", str(value))
    return value.replace("\r", "\n").strip()


def atomic_write_json(path: Path, obj):
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


_state_lock = threading.Lock()


def load_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_state(**changes):
    with _state_lock:
        st = load_state()
        st.update(changes)
        try:
            atomic_write_json(STATE_FILE, st)
        except Exception:
            log.exception("Falha a gravar job.json")


def fmt_td(seconds) -> str:
    seconds = int(max(0, seconds))
    d, r = divmod(seconds, 86400)
    h, r = divmod(r, 3600)
    m, s = divmod(r, 60)
    if d:
        return f"{d}d {h}h"
    if h:
        return f"{h}h {m:02d}m"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"


def fmt_bytes(n) -> str:
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.1f}{unit}" if unit != "B" else f"{int(n)}B"
        n /= 1024


def progress_bar(pct: float, width: int = 12) -> str:
    filled = int(round(width * max(0.0, min(100.0, pct)) / 100))
    return "▓" * filled + "░" * (width - filled)


def tail(path: Path, n: int = 40, max_bytes: int = 80_000) -> str:
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - max_bytes))
            data = f.read().decode("utf-8", "replace")
        return "\n".join(data.splitlines()[-n:])
    except FileNotFoundError:
        return ""


def rss_bytes() -> int:
    try:
        for line in open("/proc/self/status"):
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except Exception:
        pass
    return 0


def cgroup_mem_limit():
    for p in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            v = open(p).read().strip()
            if v.isdigit() and int(v) < 1 << 50:
                return int(v)
        except Exception:
            continue
    return None


def dir_size(path: Path) -> int:
    total = 0
    try:
        for p in path.iterdir():
            if p.is_file():
                total += p.stat().st_size
    except FileNotFoundError:
        pass
    return total


# ----------------------------------------------------------------------------
# Dono do bot
# ----------------------------------------------------------------------------
def read_owner():
    try:
        return int(json.loads(OWNER_FILE.read_text()).get("telegram_user_id"))
    except Exception:
        return None


def claim_owner(user_id):
    if OWNER_FILE.exists():
        return read_owner() == user_id
    try:
        atomic_write_json(OWNER_FILE, {"telegram_user_id": user_id, "claimed_at": int(time.time())})
    except Exception:
        return read_owner() == user_id
    return True


# ----------------------------------------------------------------------------
# Saída para o Telegram (com limite de ritmo, agregação e filtro)
# ----------------------------------------------------------------------------
# Linhas rotineiras: só vão para o ficheiro de log.
DROP_RE = re.compile(r"^Consultando mensagens|^\[bg\]|Baixando|Enviando msg|enviada \(|^\s*\[reply\]")
# Durante a clonagem só estas linhas chegam ao Telegram.
KEEP_RE = re.compile(r"FloodWait|⏳|⚠️|❌|💾|Interrompido|concluíd|Resumo|Mensagens clonadas|Lote:|"
                     r"Total a processar|Retomando|Destino|Origem|Progresso salvo|\[lote\]|Lote não aplicado|Modo lote|\[V12")
# Erros/recuperações frequentes: agrupados num resumo por minuto.
AGG_RE = re.compile(r"Erro|erro|Falha|falhou|🔄|🔌")


class Outbox:
    def __init__(self):
        self.lines = deque(maxlen=800)
        self.lock = threading.Lock()
        self.bot = None
        self.loop = None
        self.chat_id = None
        self.agg_count = 0
        self.agg_last = ""
        self.last_agg_flush = time.time()
        self.phase_getter = lambda: "setup"

    def bind(self, bot, loop):
        self.bot, self.loop = bot, loop

    def feed(self, text: str):
        for raw in str(text).split("\n"):
            self._line(raw)

    def _line(self, raw: str):
        line = clean_text(raw)
        if not line:
            return
        runlog.info(line)
        if DROP_RE.search(line):
            return
        if self.phase_getter() == "cloning":
            if KEEP_RE.search(line):
                pass
            elif AGG_RE.search(line):
                with self.lock:
                    self.agg_count += 1
                    self.agg_last = line[:220]
                return
            else:
                return
        self.say(line[:3500])

    def say(self, text: str):
        """Envia sempre (ignora o filtro)."""
        with self.lock:
            self.lines.append(text)

    def take(self):
        with self.lock:
            if not self.lines:
                return None
            out, size = [], 0
            while self.lines and size + len(self.lines[0]) < 3800:
                item = self.lines.popleft()
                out.append(item)
                size += len(item) + 1
            if not out:                       # linha única enorme
                out.append(self.lines.popleft()[:3800])
            return "\n".join(out)

    def put_back(self, text: str):
        with self.lock:
            self.lines.appendleft(text)

    def flush_aggregate(self):
        if time.time() - self.last_agg_flush < 60:
            return
        self.last_agg_flush = time.time()
        with self.lock:
            n, last = self.agg_count, self.agg_last
            self.agg_count, self.agg_last = 0, ""
        if n:
            self.say(f"⚠️ {n} erros/recuperações no último minuto (já tratados). Último: {last}")


OUT = Outbox()


async def outbox_loop():
    while True:
        await asyncio.sleep(1.5)
        try:
            OUT.flush_aggregate()
            if OUT.bot is None or OUT.chat_id is None:
                continue
            batch = OUT.take()
            if not batch:
                continue
            for attempt in range(3):
                try:
                    await OUT.bot.send_message(chat_id=OUT.chat_id, text=batch)
                    break
                except RetryAfter as e:
                    await asyncio.sleep(float(e.retry_after) + 1)
                except Exception:
                    log.exception("Falha a enviar mensagem ao Telegram")
                    await asyncio.sleep(3)
            else:
                OUT.put_back(batch)
        except Exception:
            log.exception("outbox_loop")


# ----------------------------------------------------------------------------
# Estado do job
# ----------------------------------------------------------------------------
class InputTimeout(Exception):
    pass


class ConfigError(Exception):
    pass


class Job:
    def __init__(self, chat_id: int, auto: bool):
        self.chat_id = chat_id
        self.auto = auto
        self.answers = queue.Queue()
        self.cancel = threading.Event()
        self.pause = threading.Event()
        self.user_cancelled = False
        self.waiting_input = False
        self.started = time.time()
        self.restarts = 0
        self.crashes = 0
        self.passes = 0
        self.backoff_until = 0.0
        self.final_text = ""
        self.thread = None


JOB = None
JOB_LOCK = threading.Lock()
MODULE = None
SHUTTING_DOWN = False
CARD = {"chat_id": None, "message_id": None, "last_text": ""}
RATE = deque(maxlen=120)          # (t, enviadas+falhadas)
LAST_FINAL = {"text": None}
SENSITIVE = re.compile(r"api|hash|senha|password|c[oó]digo|telefone|phone|token", re.I)


def module_status() -> dict:
    return MODULE.STATUS if MODULE is not None else {}


OUT.phase_getter = lambda: module_status().get("phase", "setup")


def get_module():
    global MODULE
    if MODULE is None:
        if not SCRIPT_PATH.exists():
            raise FileNotFoundError(f"Não encontrei o script: {SCRIPT_PATH}")
        spec = importlib.util.spec_from_file_location("clonecat_engine", SCRIPT_PATH)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        MODULE = mod
    return MODULE


def load_string_session():
    """Valida a sessão guardada nas variáveis secretas (gerada localmente no Termux)."""
    api_id_text = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    session_string = os.getenv("STRING_SESSION", "").strip()
    missing = [n for n, v in (("API_ID", api_id_text), ("API_HASH", api_hash), ("STRING_SESSION", session_string)) if not v]
    if missing:
        raise ConfigError("Faltam variáveis secretas no Railway: " + ", ".join(missing))
    try:
        api_id = int(api_id_text)
    except ValueError:
        raise ConfigError("A variável API_ID deve conter um número inteiro.")
    client = TelegramClient(StringSession(session_string), api_id, api_hash, connection_retries=5, request_retries=5)
    try:
        client.connect()
        if not client.is_user_authorized():
            raise ConfigError("STRING_SESSION não está autorizada ou foi revogada. Gera uma nova sessão localmente.")
    finally:
        client.disconnect()
    return api_id, api_hash, session_string


def interruptible_sleep(job: Job, seconds: float):
    end = time.time() + seconds
    while time.time() < end:
        if job.cancel.is_set():
            return
        time.sleep(1)


def run_job(job: Job):
    global JOB
    old_input, old_print = builtins.input, builtins.print
    worker = threading.get_ident()
    state_answers = dict(load_state().get("answers", {}))
    asked = Counter()

    def routed_print(*args, **kwargs):
        if threading.get_ident() != worker:
            return old_print(*args, **kwargs)
        sep = kwargs.get("sep", " ")
        end = kwargs.get("end", "\n")
        OUT.feed(sep.join(str(a) for a in args) + end)

    def bot_input(prompt=""):
        text = clean_text(str(prompt)) or "Responde à pergunta seguinte:"
        key = re.sub(r"\s+", " ", text).strip()
        low = key.lower()
        if job.auto:
            if "retomar" in low and "(s/n)" in low:
                runlog.info("[auto] %s -> s", key)
                return "s"
            asked[key] += 1
            saved = state_answers.get(key)
            if saved is not None and asked[key] <= 2 and not SENSITIVE.search(low):
                runlog.info("[auto] %s -> %s", key, saved)
                return saved
            OUT.say("⚠️ Preciso da tua resposta para continuar:")
        if job.cancel.is_set():
            raise KeyboardInterrupt
        job.waiting_input = True
        OUT.say(text[:3900])
        try:
            answer = job.answers.get(timeout=INPUT_TIMEOUT)
        except queue.Empty:
            raise InputTimeout("Tempo de espera pela tua resposta esgotado.")
        finally:
            job.waiting_input = False
        if answer is None:
            job.cancel.set()
            raise KeyboardInterrupt
        answer = str(answer).strip()
        if not SENSITIVE.search(low):
            state_answers[key] = answer
            save_state(answers=state_answers)
        return answer

    builtins.input = bot_input
    builtins.print = routed_print
    try:
        supervise(job)
    except BaseException:
        log.exception("Erro no supervisor")
        OUT.say("❌ Erro interno no supervisor. Vê /logs. Envia /start para tentar de novo.")
    finally:
        builtins.input = old_input
        builtins.print = old_print
        for key in ("CLONECAT_API_ID", "CLONECAT_API_HASH", "CLONECAT_SESSION_STRING"):
            os.environ.pop(key, None)
        with JOB_LOCK:
            if JOB is job:
                JOB = None
        LAST_FINAL["text"] = job.final_text or "🏁 Execução terminada."
        if not SHUTTING_DOWN:
            OUT.say("O terminal está livre. Envia /start para iniciar outra operação.")


def supervise(job: Job):
    try:
        mod = get_module()
    except Exception as exc:
        job.final_text = f"❌ Não consegui carregar o motor: {exc}"
        OUT.say(job.final_text)
        save_state(active=False)
        return
    mod.CANCEL_EVENT = job.cancel
    mod.PAUSE_EVENT = job.pause

    attempt = 0
    while True:
        attempt += 1
        if attempt > 1:
            job.auto = True
            job.restarts += 1
        cloned_before = mod.STATUS.get("cloned", 0)
        try:
            api_id, api_hash, session = load_string_session()
            os.environ["CLONECAT_API_ID"] = str(api_id)
            os.environ["CLONECAT_API_HASH"] = api_hash
            os.environ["CLONECAT_SESSION_STRING"] = session
            mod.STATUS.update(phase="setup", last_activity=time.time(), flood_until=0.0)
            if attempt == 1 and not job.auto:
                OUT.say("✅ Conta autenticada. CloneCat V12 iniciado.")
            result = mod.main()
        except KeyboardInterrupt:
            result = {"status": "cancelled"}
        except ConfigError as exc:
            job.final_text = f"❌ Configuração: {exc}"
            OUT.say(job.final_text)
            save_state(active=False)
            return
        except mod.FatalSessionError as exc:
            job.final_text = f"❌ A sessão do Telegram deixou de ser válida ({exc}). Gera uma nova STRING_SESSION e actualiza a variável no Railway."
            OUT.say(job.final_text)
            save_state(active=False)
            return
        except InputTimeout as exc:
            job.final_text = f"⌛ {exc} O progresso ficou guardado. Envia /start para continuar."
            OUT.say(job.final_text)
            save_state(active=False)
            return
        except FloodWaitError as exc:        # não conta como falha: só esperar
            wait = exc.seconds + 5
            mod.antiflood.remember_flood(mod.FLOOD_FILE, exc.seconds)
            OUT.say(f"⏳ FloodWait do Telegram: a retomar sozinho em {fmt_td(wait)}.")
            job.backoff_until = time.time() + wait
            interruptible_sleep(job, wait)
            job.backoff_until = 0
            if not job.cancel.is_set():
                continue
            result = {"status": "cancelled"}
        except BaseException as exc:         # inclui SystemExit (exit() do motor)
            if job.cancel.is_set():
                result = {"status": "cancelled"}
            else:
                progressed = mod.STATUS.get("cloned", 0) > cloned_before
                job.crashes = 1 if progressed else job.crashes + 1
                runlog.error("Crash:\n%s", traceback.format_exc())
                log.error("Crash no motor: %s: %s", type(exc).__name__, exc)
                if job.crashes > MAX_CRASHES:
                    job.final_text = (f"⛔ Desisti após {MAX_CRASHES} falhas seguidas sem progresso "
                                      f"(último erro: {type(exc).__name__}: {exc}). O progresso ficou guardado — /start para retomar.")
                    OUT.say(job.final_text)
                    save_state(active=False)
                    return
                delay = min(30 * 2 ** (job.crashes - 1), 600)
                OUT.say(f"❌ Erro: {type(exc).__name__}: {exc}\n"
                        f"🔁 Nova tentativa em {fmt_td(delay)} ({job.crashes}/{MAX_CRASHES}). O progresso está guardado.")
                job.backoff_until = time.time() + delay
                interruptible_sleep(job, delay)
                job.backoff_until = 0
                if job.cancel.is_set():
                    result = {"status": "cancelled"}
                else:
                    continue

        status = (result or {}).get("status", "done")
        if status == "cancelled":
            if SHUTTING_DOWN and not job.user_cancelled:
                job.final_text = "♻️ Reinício do servidor — a clonagem retoma sozinha."
                return                               # mantém active=True
            job.final_text = "⏹️ Operação cancelada. O progresso ficou guardado (/start para retomar)."
            OUT.say(job.final_text)
            save_state(active=False)
            return

        run_failed = (result or {}).get("run_failed", 0)
        if run_failed and job.passes < MAX_PASSES:
            job.passes += 1
            OUT.say(f"🔁 {run_failed} mensagens falharam — nova passagem {job.passes}/{MAX_PASSES} "
                    f"com referências renovadas.")
            interruptible_sleep(job, 30)
            if job.cancel.is_set():
                if SHUTTING_DOWN and not job.user_cancelled:
                    job.final_text = "♻️ Reinício do servidor — a clonagem retoma sozinha."
                else:
                    job.final_text = "⏹️ Operação cancelada. O progresso ficou guardado (/start para retomar)."
                    save_state(active=False)
                return
            job.crashes = 0
            continue

        r = result or {}
        extra = f"\n⚠️ Ainda com falhas: {run_failed}" if run_failed else ""
        job.final_text = (f"🏁 Clonagem concluída.\n✅ Clonadas: {r.get('cloned', '?')} · "
                          f"⏭️ Puladas: {r.get('skipped', '?')}{extra}")
        OUT.say(job.final_text)
        save_state(active=False)
        return


def start_job(chat_id: int, auto: bool):
    global JOB
    with JOB_LOCK:
        if JOB is not None:
            return None
        job = Job(chat_id, auto)
        JOB = job
    OUT.chat_id = chat_id
    CARD.update(chat_id=None, message_id=None, last_text="")
    LAST_FINAL["text"] = None
    RATE.clear()
    if not auto:
        save_state(active=True, chat_id=chat_id, answers={}, started_at=int(time.time()))
    else:
        save_state(active=True, chat_id=chat_id)
    job.thread = threading.Thread(target=run_job, args=(job,), daemon=True, name="clonecat-job")
    job.thread.start()
    return job


# ----------------------------------------------------------------------------
# Cartão de estado
# ----------------------------------------------------------------------------
def sample_rate(st: dict):
    value = st.get("cloned", 0) + st.get("run_failed", 0)
    if RATE and value < RATE[-1][1]:
        RATE.clear()
    RATE.append((time.time(), value))


def current_rate() -> float:
    """mensagens por segundo na última janela (~10 min)."""
    if len(RATE) < 2:
        return 0.0
    now = time.time()
    window = [(t, v) for t, v in RATE if now - t <= 600] or list(RATE)
    (t0, v0), (t1, v1) = window[0], window[-1]
    return (v1 - v0) / (t1 - t0) if t1 > t0 else 0.0


def build_status(job: Job) -> str:
    st = module_status()
    now = time.time()
    phase = st.get("phase", "setup")
    total, done = st.get("total", 0), st.get("done", 0)
    pct = (done / total * 100) if total else 0.0
    rate = current_rate()
    remaining = max(0, total - done)
    eta = fmt_td(remaining / rate) if rate > 0 and remaining else "—"

    if job.waiting_input:
        state = "⌨️ À espera da tua resposta"
    elif job.pause.is_set():
        state = "⏸️ Em pausa (/continuar)"
    elif job.backoff_until > now:
        state = f"🔁 A recuperar de um erro — retoma em {fmt_td(job.backoff_until - now)}"
    elif st.get("flood_until", 0) > now:
        state = f"⏳ FloodWait — mais {fmt_td(st['flood_until'] - now)}"
    elif phase == "cloning":
        state = "▶️ A clonar"
    else:
        state = f"🔧 {phase}"

    lines = [f"📊 CloneCat — {st.get('title') or 'a preparar'}"]
    if total:
        lines.append(f"{progress_bar(pct)} {pct:.1f}% ({done}/{total})")
    lines.append(f"✅ {st.get('cloned', 0)}   ⚠️ {st.get('failed', 0)}   ⏭️ {st.get('skipped', 0)}")
    if phase == "cloning":
        lines.append(f"⚡ {rate * 60:.1f} msg/min · ⏱️ ETA {eta}")
    lines.append(state)
    cur = st.get("current")
    if cur and phase == "cloning":
        lines.append(f"📎 {str(cur)[:90]}")
    lines.append(f"🕐 a correr há {fmt_td(now - job.started)} · reinícios {job.restarts} · "
                 f"passagens {job.passes}/{MAX_PASSES}")
    if st.get("batch_on") or st.get("batches"):
        lines.append(f"📦 lote: {'ativo' if st.get('batch_on') else 'desligado'} · até {st.get('batch_size', 0)} msgs · "
                     f"{st.get('batches', 0)} lotes ({st.get('batch_sent', 0)} msgs)")
    if st.get("batch_quota"):
        blk = st.get("batch_blocked_until", 0) - now
        lines.append(f"🛡️ antiflood {st.get('batch_level', '')}: limite {st.get('batch_quota')}/h · usadas {st.get('batch_used', 0)} · "
                     + (f"lote em pausa {fmt_td(blk)} (a clonar 1 a 1)" if blk > 0 else "lote livre"))
    lines.append(f"🔄 refs renovadas {st.get('refreshes', 0)} · reconexões {st.get('reconnects', 0)}")
    if st.get("last_error"):
        lines.append(f"🩺 último erro de rede: {str(st['last_error'])[:80]}")
    return "\n".join(lines)


async def edit_card(bot, text: str):
    if CARD["chat_id"] is None:
        return
    if text == CARD["last_text"]:
        return
    try:
        if CARD["message_id"] is None:
            msg = await bot.send_message(chat_id=CARD["chat_id"], text=text)
            CARD["message_id"] = msg.message_id
        else:
            await bot.edit_message_text(chat_id=CARD["chat_id"], message_id=CARD["message_id"], text=text)
        CARD["last_text"] = text
    except BadRequest as e:
        if "not modified" in str(e).lower():
            CARD["last_text"] = text
        else:                                   # mensagem apagada pelo utilizador, etc.
            CARD["message_id"] = None
    except RetryAfter as e:
        await asyncio.sleep(float(e.retry_after) + 1)
    except Exception:
        log.exception("edit_card")


async def status_loop(app: Application):
    while True:
        await asyncio.sleep(CARD_INTERVAL)
        try:
            job = JOB
            if job is None:
                if CARD["message_id"] is not None and LAST_FINAL["text"]:
                    await edit_card(app.bot, LAST_FINAL["text"])
                    CARD.update(chat_id=None, message_id=None, last_text="")
                continue
            st = module_status()
            sample_rate(st)
            if CARD["chat_id"] is None and st.get("phase") == "cloning":
                CARD["chat_id"] = job.chat_id          # o cartão só aparece quando a clonagem começa
            await edit_card(app.bot, build_status(job))
        except Exception:
            log.exception("status_loop")


# ----------------------------------------------------------------------------
# Watchdog: se nada avança, reinicia o processo (o Railway volta a levantá-lo)
# ----------------------------------------------------------------------------
def watchdog():
    last_beat = time.time()
    while True:
        time.sleep(30)
        try:
            job = JOB
            st = module_status()
            if time.time() - last_beat > 300:
                last_beat = time.time()
                if job is not None:
                    log.info("heartbeat: fase=%s feito=%s/%s enviadas=%s falhas=%s rss=%s",
                             st.get("phase"), st.get("done"), st.get("total"), st.get("cloned"),
                             st.get("run_failed"), fmt_bytes(rss_bytes()))
            if job is None or job.thread is None or not job.thread.is_alive():
                continue
            now = time.time()
            if job.waiting_input or job.pause.is_set() or job.backoff_until > now or job.cancel.is_set():
                continue
            if st.get("flood_until", 0) + 120 > now:
                continue
            idle = now - st.get("last_activity", now)
            limit = WATCHDOG_MINUTES * 60 if st.get("phase") == "cloning" else max(90 * 60, WATCHDOG_MINUTES * 60)
            if idle > limit:
                log.error("WATCHDOG: %s sem actividade há %s — a reiniciar o processo", st.get("phase"), fmt_td(idle))
                runlog.error("WATCHDOG: sem actividade há %s — reinício forçado", fmt_td(idle))
                try:
                    if OUT.bot and OUT.loop and OUT.chat_id:
                        fut = asyncio.run_coroutine_threadsafe(
                            OUT.bot.send_message(
                                chat_id=OUT.chat_id,
                                text=f"🐕 Watchdog: sem actividade há {fmt_td(idle)}. A reiniciar o serviço — retoma sozinho."),
                            OUT.loop)
                        fut.result(timeout=10)
                except Exception:
                    pass
                os._exit(3)
        except Exception:
            log.exception("watchdog")


# ----------------------------------------------------------------------------
# Handlers
# ----------------------------------------------------------------------------
HELP_TEXT = (
    "🤖 CloneCat V12 — terminal Railway\n\n"
    "/start — iniciar uma clonagem (ou ver o estado)\n"
    "/status — cartão de progresso ao vivo\n"
    "/pausar · /continuar — pausar e continuar\n"
    "/cancelar — parar (o progresso fica guardado)\n"
    "/logs [n|ficheiro] — últimas linhas / ficheiros de log\n"
    "/erros — últimos erros registados\n"
    "/saude — memória, disco, uptime, volume\n"
    "/autoretomar on|off — retomar sozinho após reinício\n"
    "/limpar — apagar temporários (só com o job parado)\n"
    "/reiniciar sim — reinicia o serviço (o job retoma sozinho)\n\n"
    "⚠️ Nunca envies a StringSession, API Hash ou códigos neste chat."
)

COMMANDS = [
    BotCommand("start", "Iniciar / ver estado"),
    BotCommand("status", "Progresso ao vivo"),
    BotCommand("pausar", "Pausar a clonagem"),
    BotCommand("continuar", "Continuar após pausa"),
    BotCommand("cancelar", "Cancelar (guarda progresso)"),
    BotCommand("logs", "Ver logs"),
    BotCommand("erros", "Ver últimos erros"),
    BotCommand("saude", "Memória, disco e uptime"),
    BotCommand("autoretomar", "Retoma automática on/off"),
    BotCommand("limpar", "Limpar temporários"),
    BotCommand("reiniciar", "Reiniciar o serviço"),
    BotCommand("ajuda", "Lista de comandos"),
]


async def guard(update: Update) -> bool:
    msg = update.effective_message
    if update.effective_chat is None or update.effective_chat.type != "private":
        if msg:
            await msg.reply_text("Por segurança, usa o bot numa conversa privada.")
        return False
    owner = read_owner()
    if owner is None:
        await msg.reply_text("Envia /start primeiro para associar este bot a ti.")
        return False
    if owner != update.effective_user.id:
        await msg.reply_text("⛔ Este bot já está associado ao seu proprietário. Acesso recusado.")
        return False
    return True


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private":
        await update.effective_message.reply_text("Por segurança, usa o bot numa conversa privada.")
        return
    user_id = update.effective_user.id
    if not claim_owner(user_id):
        await update.effective_message.reply_text("⛔ Este bot já está associado ao seu proprietário. Acesso recusado.")
        return
    chat_id = update.effective_chat.id
    if JOB is not None:
        await update.effective_message.reply_text("Já existe uma operação em andamento.\n\n" + build_status(JOB) +
                                                  "\n\nUsa /status, /pausar ou /cancelar.")
        return
    warn = "" if HAS_VOLUME else ("\n\n⚠️ Não detecto um Volume do Railway. Sem Volume, o progresso e o dono do bot "
                                  "perdem-se em cada reinício. Cria um Volume e monta-o em /data.")
    await update.effective_message.reply_text(HELP_TEXT + warn)
    start_job(chat_id, auto=False)


async def ajuda(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if await guard(update):
        await update.effective_message.reply_text(HELP_TEXT)


async def receive_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private":
        return
    if not await guard(update):
        return
    job = JOB
    if job is None:
        await update.effective_message.reply_text("Envia /start para abrir o terminal do CloneCat.")
        return
    if not job.waiting_input:
        await update.effective_message.reply_text("ℹ️ Não estou à espera de nenhuma resposta agora. Usa /status.")
        return
    value = update.effective_message.text or ""
    try:
        await update.effective_message.delete()
    except Exception:
        pass
    job.answers.put(value)


async def cancelar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    job = JOB
    if job is None:
        await update.effective_message.reply_text("Não há nenhuma operação ativa.")
        return
    job.user_cancelled = True
    job.pause.clear()
    job.cancel.set()
    job.answers.put(None)
    save_state(active=False)
    await update.effective_message.reply_text("Pedido de cancelamento recebido. A operação vai parar no próximo ponto seguro.")


async def status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    job = JOB
    if job is None:
        st = load_state()
        extra = "\n🔁 Retoma automática: " + ("ligada" if st.get("autoresume", True) else "desligada")
        await update.effective_message.reply_text("⚪ CloneCat está parado. Envia /start para iniciar." + extra)
        return
    sample_rate(module_status())
    msg = await update.effective_message.reply_text(build_status(job))
    CARD.update(chat_id=msg.chat_id, message_id=msg.message_id, last_text=msg.text)


async def pausar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    if JOB is None:
        await update.effective_message.reply_text("Não há nenhuma operação ativa.")
        return
    JOB.pause.set()
    await update.effective_message.reply_text("⏸️ Pausa pedida — para no fim da mensagem actual. /continuar para seguir.")


async def continuar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    if JOB is None:
        await update.effective_message.reply_text("Não há nenhuma operação ativa.")
        return
    JOB.pause.clear()
    await update.effective_message.reply_text("▶️ A continuar.")


async def logs(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    arg = (context.args[0].lower() if context.args else "")
    if arg in ("ficheiro", "file", "full"):
        sent = False
        for p in (RUN_LOG, ERR_LOG, BOT_LOG):
            if p.exists() and p.stat().st_size:
                with open(p, "rb") as f:
                    await update.effective_message.reply_document(f, filename=p.name)
                sent = True
        if not sent:
            await update.effective_message.reply_text("Ainda não há logs.")
        return
    n = int(arg) if arg.isdigit() else 30
    text = tail(RUN_LOG, min(n, 100))
    await update.effective_message.reply_text(("📜 Últimas linhas:\n" + text)[-3900:] if text else "Ainda não há logs.")


async def erros(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    text = tail(ERR_LOG, 15)
    await update.effective_message.reply_text(("🩺 Últimos erros:\n" + text)[-3900:] if text else "✅ Sem erros registados.")


async def saude(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    import shutil
    du = shutil.disk_usage(DATA_DIR)
    limit = cgroup_mem_limit()
    mem = fmt_bytes(rss_bytes()) + (f" / {fmt_bytes(limit)}" if limit else "")
    st = load_state()
    job = JOB
    lines = [
        "🩺 Saúde do serviço",
        f"⏱️ Uptime do processo: {fmt_td(time.time() - BOOT_TS)}",
        f"🧠 Memória: {mem}",
        f"💾 Disco ({DATA_DIR}): {fmt_bytes(du.free)} livres de {fmt_bytes(du.total)} · temporários {fmt_bytes(dir_size(TEMP_DIR))}",
        "📦 Volume: " + ("OK" if HAS_VOLUME else "⚠️ NÃO detectado — o progresso perde-se em reinícios"),
        f"🔁 Retoma automática: {'ligada' if st.get('autoresume', True) else 'desligada'}",
        f"🐕 Watchdog: {WATCHDOG_MINUTES} min sem actividade",
        f"🧵 Job: {'activo' if job else 'parado'}" + (f" · crashes {job.crashes} · passagens {job.passes}" if job else ""),
    ]
    err = module_status().get("last_error")
    if err:
        lines.append(f"🩺 Último erro de rede: {err[:120]}")
    await update.effective_message.reply_text("\n".join(lines))


async def autoretomar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    arg = (context.args[0].lower() if context.args else "")
    if arg not in ("on", "off"):
        cur = load_state().get("autoresume", True)
        await update.effective_message.reply_text(f"Retoma automática: {'ligada' if cur else 'desligada'}.\nUsa /autoretomar on ou off.")
        return
    save_state(autoresume=(arg == "on"))
    await update.effective_message.reply_text(f"🔁 Retoma automática {'ligada' if arg == 'on' else 'desligada'}.")


async def limpar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    if JOB is not None:
        await update.effective_message.reply_text("Há um job activo — pára-o primeiro com /cancelar.")
        return
    freed, count = 0, 0
    if TEMP_DIR.exists():
        for p in TEMP_DIR.iterdir():
            try:
                if p.is_file():
                    freed += p.stat().st_size
                    p.unlink()
                    count += 1
            except OSError:
                pass
    await update.effective_message.reply_text(f"🧹 {count} ficheiros apagados ({fmt_bytes(freed)}).")


async def reiniciar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    if not context.args or context.args[0].lower() != "sim":
        await update.effective_message.reply_text("Isto reinicia o serviço. Se houver clonagem activa, retoma sozinha.\nConfirma com: /reiniciar sim")
        return
    await update.effective_message.reply_text("♻️ A reiniciar…")
    asyncio.get_running_loop().call_later(2, os._exit, 1)


async def on_error(update, context: ContextTypes.DEFAULT_TYPE):
    log.error("Erro no handler do bot: %s", context.error)


# ----------------------------------------------------------------------------
# Arranque / paragem
# ----------------------------------------------------------------------------
async def boot_sequence(app: Application):
    st = load_state()
    owner = read_owner()
    now = time.time()
    boots = [t for t in st.get("boots", []) if now - t < 900] + [now]
    save_state(boots=boots[-6:])
    if not owner or not st.get("active") or not st.get("autoresume", True):
        return
    OUT.chat_id = owner
    if len(boots) >= 5:
        save_state(active=False)
        OUT.say("⛔ 5 arranques em menos de 15 min — desactivei a retoma automática para não entrar em ciclo. "
                "Vê /logs e envia /start quando estiver resolvido.")
        return
    warn = "" if HAS_VOLUME else "\n⚠️ Sem Volume o progresso pode ter-se perdido."
    OUT.say(f"♻️ O servidor (re)iniciou. A retomar a clonagem sozinho em {AUTOSTART_DELAY}s…{warn}")
    await asyncio.sleep(AUTOSTART_DELAY)
    if JOB is None:
        start_job(owner, auto=True)


async def post_init(app: Application):
    OUT.bind(app.bot, asyncio.get_running_loop())
    app.bot_data["tasks"] = [asyncio.create_task(outbox_loop()),
                             asyncio.create_task(status_loop(app)),
                             asyncio.create_task(boot_sequence(app))]
    try:
        await app.bot.set_my_commands(COMMANDS)
    except Exception:
        log.exception("set_my_commands")
    threading.Thread(target=watchdog, daemon=True, name="watchdog").start()
    log.info("CloneCat Railway bot iniciado. Dados em %s (volume=%s)", DATA_DIR, HAS_VOLUME)


async def post_shutdown(app: Application):
    """SIGTERM do Railway (deploy/reinício): pede ao job para gravar o progresso e sair."""
    global SHUTTING_DOWN
    SHUTTING_DOWN = True
    job = JOB
    if job is not None:
        job.cancel.set()
        job.answers.put(None)
        if job.thread is not None:
            await asyncio.get_running_loop().run_in_executor(None, job.thread.join, 8)


def main():
    if not SCRIPT_PATH.exists():
        raise FileNotFoundError(f"Não encontrei o script: {SCRIPT_PATH}")
    app = (Application.builder().token(BOT_TOKEN)
           .post_init(post_init).post_shutdown(post_shutdown)
           .get_updates_read_timeout(30).build())
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("ajuda", ajuda))
    app.add_handler(CommandHandler(["cancelar", "cancel"], cancelar))
    app.add_handler(CommandHandler("status", status))
    app.add_handler(CommandHandler("pausar", pausar))
    app.add_handler(CommandHandler("continuar", continuar))
    app.add_handler(CommandHandler("logs", logs))
    app.add_handler(CommandHandler("erros", erros))
    app.add_handler(CommandHandler("saude", saude))
    app.add_handler(CommandHandler("autoretomar", autoretomar))
    app.add_handler(CommandHandler("limpar", limpar))
    app.add_handler(CommandHandler("reiniciar", reiniciar))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, receive_text))
    app.add_error_handler(on_error)
    app.run_polling(drop_pending_updates=True, bootstrap_retries=-1)


if __name__ == "__main__":
    main()
