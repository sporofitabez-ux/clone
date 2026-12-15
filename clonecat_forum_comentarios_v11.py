import os
import json
import logging
import re
import shutil
import subprocess
import time
import random
import asyncio
import threading
from logging.handlers import RotatingFileHandler
from concurrent.futures import ThreadPoolExecutor
from telethon.sync import TelegramClient
from telethon import utils
from telethon.sessions import StringSession
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import ExportChatInviteRequest, GetFullChatRequest, GetForumTopicsRequest, GetRepliesRequest, GetDiscussionMessageRequest, SearchRequest
from telethon.tl.functions.messages import SendMessageRequest, SendMediaRequest, ForwardMessagesRequest, CreateForumTopicRequest
from telethon.helpers import generate_random_long
from telethon.tl.types import (InputReplyToMessage, UpdateMessageID, UpdateNewMessage,
                               UpdateNewChannelMessage, MessageMediaWebPage)
from telethon.errors.rpcerrorlist import FloodWaitError, RPCError, ChatAdminRequiredError
from telethon.errors import (FileReferenceExpiredError, FileReferenceEmptyError, FileReferenceInvalidError,
                             ServerError, TimedOutError, AuthKeyUnregisteredError, AuthKeyDuplicatedError,
                             SessionRevokedError, SessionExpiredError, UserDeactivatedError,
                             UserDeactivatedBanError)
from telethon.tl.types import MessageService, Channel, Chat, InputMessagesFilterEmpty
from colorama import Fore, Style, init

# Inicializa cores no terminal
init(autoreset=True)

# Diretório de dados. No Railway, montar um Volume em /data para preservar
# resume e mídias temporárias entre reinicializações.
DATA_DIR = os.getenv("CLONECAT_DATA_DIR") or ("/data" if os.path.isdir("/data") else os.getcwd())
os.makedirs(DATA_DIR, exist_ok=True)
_root_logger = logging.getLogger()
if not any(getattr(h, "_clonecat", False) for h in _root_logger.handlers):
    _eh = RotatingFileHandler(os.path.join(DATA_DIR, "erros.log"), maxBytes=3_000_000, backupCount=2, encoding="utf-8")
    _eh.setLevel(logging.WARNING)
    _eh.setFormatter(logging.Formatter("%(asctime)s - %(message)s"))
    _eh._clonecat = True
    _root_logger.addHandler(_eh)
    if _root_logger.level == logging.NOTSET or _root_logger.level > logging.WARNING:
        _root_logger.setLevel(logging.WARNING)
TEMP_DIR = os.path.join(DATA_DIR, "temp_media")
os.makedirs(TEMP_DIR, exist_ok=True)

import antiflood

FLOOD_FILE = os.path.join(DATA_DIR, "flood.json")   # sobrevive a reinícios

# Arquivo de retomada (resume)
RESUME_FILE = os.path.join(DATA_DIR, "resume_forum.json")

# Intervalo entre envios (em segundos) - ajustado para nao disparar flood
MEDIA_DELAY = float(os.getenv("CLONECAT_MEDIA_DELAY", "0.8"))   # s entre mídias (antes 2.0)
TEXT_DELAY = float(os.getenv("CLONECAT_TEXT_DELAY", "0.3"))     # s entre textos (antes 0.5)


# ============================================================
# ENCAMINHAMENTO EM LOTE (V12)
# Usa messages.forwardMessages com drop_author=True (= "encaminhar sem autor"
# do Telegram nativo): até 100 mensagens por pedido, sem cabeçalho
# "Encaminhado de". Tudo ajustável por variáveis de ambiente no Railway.
# ============================================================
BATCH_FORWARD = os.getenv("CLONECAT_BATCH_FORWARD", "1").strip().lower() not in ("0", "false", "no", "off")
BATCH_SIZE = max(10, min(100, int(os.getenv("CLONECAT_BATCH_SIZE", "100"))))      # máx. do Telegram = 100
BATCH_MIN_SIZE = max(5, min(BATCH_SIZE, int(os.getenv("CLONECAT_BATCH_MIN_SIZE", "10"))))
BATCH_DELAY = float(os.getenv("CLONECAT_BATCH_DELAY", "5"))                       # pausa entre lotes (s)
FWD_QUOTA = float(os.getenv("CLONECAT_FWD_QUOTA_HOUR", "3000"))        # msgs/h inicial (aprende sozinho)
FWD_QUOTA_MIN = float(os.getenv("CLONECAT_FWD_QUOTA_MIN", "600"))
FWD_QUOTA_MAX = float(os.getenv("CLONECAT_FWD_QUOTA_MAX", "20000"))
FWD_WINDOW = float(os.getenv("CLONECAT_FWD_WINDOW", "3600"))
BATCH_PROBE_SIZE = 3          # 1.º lote pequeno: confirma que cai dentro do tópico
BATCH_KEEP_REPLIES = os.getenv("CLONECAT_BATCH_KEEP_REPLIES", "1").strip().lower() not in ("0", "false", "no", "off")


# ============================================================
# ROBUSTEZ + ESTADO PARTILHADO COM O BOT (V11)
# ============================================================
CANCEL_EVENT = None      # threading.Event definido pelo bot (cancelar)
PAUSE_EVENT = None       # threading.Event definido pelo bot (pausar)
STATUS = {
    "phase": "idle", "title": "", "total": 0, "done": 0, "cloned": 0, "failed": 0,
    "skipped": 0, "run_failed": 0, "current": "", "last_activity": time.time(),
    "flood_until": 0.0, "paused": False, "started_at": None, "last_error": "",
    "refreshes": 0, "reconnects": 0,
    "batch_on": False, "batch_size": 0, "batches": 0, "batch_sent": 0,
}
_HOOK = [None]
THROTTLE = 1.0
FAIL_BREAKER = int(os.getenv("CLONECAT_FAIL_BREAKER", "15"))
FFMPEG_TIMEOUT = int(os.getenv("CLONECAT_FFMPEG_TIMEOUT", "1800"))
REFRESH_EVERY_N = int(os.getenv("CLONECAT_REFRESH_N", "50"))
REFRESH_MAX_AGE = int(os.getenv("CLONECAT_REFRESH_MAX_AGE", "900"))   # 15 min
MAX_SEND_ATTEMPTS = 6
_real_sleep = time.sleep

class FatalSessionError(Exception):
    """Sessão revogada/desativada: não adianta tentar de novo."""

class BreakerTripped(Exception):
    """Demasiadas falhas seguidas: aborta a execução (o bot retoma com referências novas)."""

FATAL_AUTH_ERRORS = (AuthKeyUnregisteredError, SessionRevokedError, SessionExpiredError,
                     UserDeactivatedError, UserDeactivatedBanError)
FILE_REF_ERRORS = (FileReferenceExpiredError, FileReferenceEmptyError, FileReferenceInvalidError)
NET_ERRORS = (ConnectionError, TimeoutError, asyncio.TimeoutError)


def _heartbeat(**kw):
    STATUS.update(kw)
    STATUS["last_activity"] = time.time()


def _check_cancel():
    if CANCEL_EVENT is not None and CANCEL_EVENT.is_set():
        raise KeyboardInterrupt


def _wait_if_paused():
    if PAUSE_EVENT is None or not PAUSE_EVENT.is_set():
        return
    STATUS["paused"] = True
    try:
        while PAUSE_EVENT.is_set():
            _check_cancel()
            _real_sleep(1)
    finally:
        STATUS["paused"] = False
        STATUS["last_activity"] = time.time()


def _sleep(seconds, flood=False):
    """Sleep que reage a /cancelar e avisa o watchdog quando é um FloodWait."""
    seconds = max(0.0, float(seconds))
    end = time.time() + seconds
    if flood:
        STATUS["flood_until"] = end
    while True:
        _check_cancel()
        left = end - time.time()
        if left <= 0:
            break
        _real_sleep(min(1.0, left))


def _delay(is_media):
    """Atraso entre envios, com 'throttle' adaptativo que sobe após FloodWait e desce devagar."""
    global THROTTLE
    THROTTLE = max(1.0, THROTTLE * 0.995)
    base = MEDIA_DELAY if is_media else TEXT_DELAY
    return base * THROTTLE * random.uniform(0.9, 1.25)


GATE = [None]   # Budget do encaminhamento: orçamento ÚNICO para lote e envio 1 a 1
SEND_LABELS = ("send_text", "upload")


def _flood_src(err):
    req = getattr(err, "request", None)
    return type(req).__name__ if req is not None else "?"


def _gate():
    """Todo envio ao destino (1 a 1) passa aqui: respeita cooldown, janelas e ritmo do orçamento."""
    if GATE[0] is not None:
        GATE[0].single_gate(_sleep)


def _on_flood(seconds, kind="send", err=None):
    """kind='send' (escrita no destino) ensina o orçamento e bloqueia lote + 1 a 1;
    'read'/'other' (leitura, download) só esperam."""
    global THROTTLE
    antiflood.remember_flood(FLOOD_FILE, seconds)
    THROTTLE = min(THROTTLE * 1.5, 6.0)
    if kind == "send" and GATE[0] is not None:
        GATE[0].on_flood(seconds)
    wait = seconds + random.uniform(1, 3)
    src = f" [{_flood_src(err)}]" if err is not None else ""
    print(f"  ⏳ FloodWait {seconds}s{src} ({kind}) — a aguardar (ritmo x{THROTTLE:.1f})")
    _sleep(wait, flood=True)


def _ensure_connected(client):
    for n in range(1, 8):
        _check_cancel()
        try:
            if not client.is_connected():
                STATUS["reconnects"] = STATUS.get("reconnects", 0) + 1
                client.connect()
            return
        except FATAL_AUTH_ERRORS as e:
            raise FatalSessionError(f"{type(e).__name__}: {e}") from e
        except Exception as e:
            logging.warning(f"reconexão {n}/7 falhou: {e}")
            _sleep(min(5 * n, 60))
    raise ConnectionError("Sem ligação ao Telegram após várias tentativas")


def _call_with_retries(client, fn, label="", attempts=8):
    """Executa fn() tratando FloodWait, falhas de rede e erros 5xx. Erros de
    referência de ficheiro e outros RPC sobem para quem chamou decidir."""
    last = None
    for n in range(1, attempts + 1):
        _check_cancel()
        if label in SEND_LABELS:
            _gate()
        try:
            return fn()
        except FloodWaitError as e:
            last = e
            _on_flood(e.seconds, kind="send" if label in SEND_LABELS else "other", err=e)
        except FILE_REF_ERRORS:
            raise
        except FATAL_AUTH_ERRORS as e:
            raise FatalSessionError(f"{type(e).__name__}: {e}") from e
        except AuthKeyDuplicatedError as e:
            last = e
            print("  🔌 Sessão em uso noutro sítio (AuthKeyDuplicated) — a esperar 60s")
            _sleep(60)
        except (ServerError, TimedOutError) as e:
            last = e
            _sleep(min(10 * n, 120))
        except RPCError:
            raise
        except NET_ERRORS as e:
            last = e
            STATUS["last_error"] = f"{type(e).__name__}: {e}"
            print(f"  🔌 Ligação instável ({type(e).__name__}) em {label}; a reconectar...")
            _sleep(min(5 * n, 60))
            _ensure_connected(client)
    raise last if last else RuntimeError(f"{label}: sem sucesso")


# Leitura: 100 msgs por pedido (máximo do Telegram), com ritmo adaptativo.
READ_PACER = antiflood.Pacer(base=float(os.getenv("CLONECAT_READ_DELAY", "0.6")),
                             floor=float(os.getenv("CLONECAT_READ_MIN_DELAY", "0.35")))
_READ_CACHE = {}   # {(chat, tópico): {"msgs": {id: msg}, "offset": int, "complete": bool}}


def _read_page(client, chat, **kw):
    """Um único pedido de histórico, respeitando o ritmo e o FloodWait."""
    while True:
        _check_cancel()
        _wait_if_paused()
        READ_PACER.wait(_sleep)
        try:
            page = client.get_messages(chat, limit=100, **kw)
            READ_PACER.success()
            return page
        except FloodWaitError as e:
            READ_PACER.flood()
            _on_flood(e.seconds, kind="read", err=e)
        except FATAL_AUTH_ERRORS as e:
            raise FatalSessionError(f"{type(e).__name__}: {e}") from e
        except (ServerError, TimedOutError):
            _sleep(10)
        except NET_ERRORS:
            _sleep(10)
            _ensure_connected(client)


def _read_all_messages(client, chat, topic=None):
    """Lê o histórico (ou um tópico). O que já foi lido fica em memória: se houver
    erro e o supervisor repetir a execução, continua de onde parou.
    Devolve da mais recente para a mais antiga."""
    key = (str(chat), topic)
    cache = _READ_CACHE.setdefault(key, {"msgs": {}, "offset": 0, "complete": False})
    extra = {"reply_to": int(topic)} if topic else {}
    msgs = cache["msgs"]

    def progress():
        _heartbeat(current=f"a ler histórico: {len(msgs)} msgs")
        if msgs and len(msgs) % 2000 < 100:
            print(f"  ⏳ Leitura: {len(msgs)} msgs (intervalo {READ_PACER.interval:.2f}s)")

    if cache["complete"] and msgs:      # só busca o que entrou depois
        newest, offset = max(msgs), 0
        while True:
            page = _read_page(client, chat, offset_id=offset, min_id=newest, **extra)
            if not page:
                break
            msgs.update((m.id, m) for m in page)
            offset = min(m.id for m in page)
            progress()

    while not cache["complete"]:
        page = _read_page(client, chat, offset_id=cache["offset"], **extra)
        if not page:
            cache["complete"] = True
            break
        msgs.update((m.id, m) for m in page)
        lowest = min(m.id for m in page)
        if cache["offset"] and lowest >= cache["offset"]:
            cache["complete"] = True
            break
        cache["offset"] = lowest
        progress()

    return [msgs[i] for i in sorted(msgs, reverse=True)]


def _purge_temp(max_age=0):
    try:
        for name in os.listdir(TEMP_DIR):
            p = os.path.join(TEMP_DIR, name)
            try:
                if os.path.isfile(p) and (max_age == 0 or time.time() - os.path.getmtime(p) > max_age):
                    os.remove(p)
            except OSError:
                pass
    except FileNotFoundError:
        pass


def _ensure_disk_space(needed_bytes):
    need = int(needed_bytes * 2.5) + 300 * 1024 * 1024
    if shutil.disk_usage(TEMP_DIR).free >= need:
        return
    _purge_temp(max_age=3600)
    free = shutil.disk_usage(TEMP_DIR).free
    if free < need:
        raise OSError(f"Sem espaço em disco (livre {free // (1024*1024)}MB, preciso ~{need // (1024*1024)}MB)")


def _atomic_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f)
        f.flush()
        os.fsync(f.fileno())
    if os.path.exists(path):
        try:
            shutil.copy2(path, path + ".bak")
        except OSError:
            pass
    os.replace(tmp, path)


def _read_resume_file():
    for p in (RESUME_FILE, RESUME_FILE + ".bak"):
        if os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception as e:
                logging.error(f"resume ilegível ({p}): {e}")
    return {}


# ============================================================
# V12: ENCAMINHAMENTO EM LOTE (sem autor) PARA DENTRO DOS COMENTÁRIOS
# ============================================================
class BatchUnavailable(Exception):
    """O lote não pôde ser feito (nada ficou enviado). O chamador usa o envio 1 a 1."""
    def __init__(self, reason, protected=False, flood=False):
        super().__init__(reason)
        self.reason = reason
        self.protected = protected
        self.flood = flood      # pausa temporária (FloodWait/quota): NÃO desliga o modo lote


def _extract_forwarded(result, random_ids):
    """Devolve, na ordem de random_ids, a mensagem criada no destino (ou None)."""
    updates = getattr(result, "updates", None) or []
    id_by_rand = {u.random_id: u.id for u in updates if isinstance(u, UpdateMessageID)}
    msgs = {}
    for u in updates:
        if isinstance(u, (UpdateNewMessage, UpdateNewChannelMessage)):
            m = getattr(u, "message", None)
            if m is not None and getattr(m, "id", None) is not None:
                msgs[m.id] = m
    if all(r in id_by_rand for r in random_ids):
        return [msgs.get(id_by_rand[r]) for r in random_ids]
    # sem UpdateMessageID: a ordem de criação segue a ordem do pedido
    ordered = [msgs[k] for k in sorted(msgs)]
    if len(ordered) == len(random_ids):
        return ordered
    return [None] * len(random_ids)


def _in_thread(sent_msg, anchor):
    rt = getattr(sent_msg, "reply_to", None)
    return rt is not None and anchor in (getattr(rt, "reply_to_top_id", None),
                                         getattr(rt, "reply_to_msg_id", None))


class BatchForwarder:
    """Encaminha até 100 mensagens por pedido, com ritmo adaptativo.

    - O pedido usa random_id fixo: se o Telegram já processou e a resposta se
      perdeu, o reenvio NÃO duplica mensagens.
    - O 1.º lote é pequeno e verifica se as mensagens caíram dentro do
      comentário (reply_to == âncora). Se não, apaga-as e tenta outra variante;
      se nenhuma servir, desliga o modo lote e o script volta ao envio 1 a 1.
    - FloodWait → respeita a espera, reduz o tamanho do lote e aumenta o ritmo
      de espera; depois de vários lotes limpos volta a subir devagar.
    """
    VARIANTS = ("top_msg_id", "reply_to", "reply_to_simples")

    def __init__(self, client, origin_chat, destination_chat):
        self.client = client
        self.origin_chat = origin_chat
        self.destination_chat = destination_chat
        self.enabled = BATCH_FORWARD
        self.size = BATCH_SIZE
        self.variant = 0
        self.verified = False
        self.clean_streak = 0
        self.rpc_fails = 0
        self.sent_total = 0
        self.batches = 0
        self._origin = None
        self._dest = None
        self.budget = antiflood.Budget(os.path.join(DATA_DIR, "fwd_budget.json"),
                                       FWD_QUOTA, FWD_QUOTA_MIN, FWD_QUOTA_MAX, FWD_WINDOW)
        self._publish()

    def _publish(self):
        STATUS.update(batch_quota=int(self.budget.quota), batch_used=self.budget.used(),
                      batch_blocked_until=self.budget.blocked_until, batch_level=self.budget.level)

    def ready(self):
        """True se o lote pode sair agora (sem bloqueio, dentro da quota e do ritmo)."""
        if not self.enabled:
            return False
        # Falta pouco para a próxima vaga? Espera: o lote tem prioridade sobre o 1 a 1
        left = self.budget.next_ok - time.time()
        if 0 < left <= 5 and time.time() >= self.budget.blocked_until:
            _sleep(left)
        ok = self.budget.can_send(min(BATCH_MIN_SIZE, self.chunk_size()))
        self._publish()
        return ok

    def chunk_size(self):
        return self.size if self.verified else min(BATCH_PROBE_SIZE, self.size)

    def pause(self):
        # THROTTLE sobe depois de FloodWait (ver _on_flood) e desce devagar.
        return BATCH_DELAY * THROTTLE * random.uniform(0.9, 1.3)

    def _build(self, ids, rnd, anchor):
        kw = dict(from_peer=self._origin, id=ids, to_peer=self._dest, drop_author=True, random_id=rnd)
        v = self.VARIANTS[self.variant]
        if v == "top_msg_id":
            kw["top_msg_id"] = anchor
        elif v == "reply_to":
            kw["reply_to"] = InputReplyToMessage(reply_to_msg_id=anchor, top_msg_id=anchor)
        else:
            kw["reply_to"] = InputReplyToMessage(reply_to_msg_id=anchor)
        return ForwardMessagesRequest(**kw)

    @property
    def variant_name(self):
        return self.VARIANTS[self.variant]

    def _verify(self, sent, anchor):
        """True = caiu no comentário; False = caiu solta no grupo; None = não deu para confirmar.
        O cabeçalho reply_to pode vir vazio na resposta do Telegram, por isso confirma
        também pedindo a mensagem e a própria thread de comentários."""
        ids = [m.id for m in sent if m is not None]
        if not ids:
            return None
        first = next(m for m in sent if m is not None)
        if _in_thread(first, anchor):
            return True
        try:
            got = self.client.get_messages(self.destination_chat, ids=ids[:1])
            got = got[0] if isinstance(got, list) else got
            if got is not None and _in_thread(got, anchor):
                return True
            thread = self.client.get_messages(self.destination_chat, reply_to=anchor,
                                              limit=max(len(ids) + 10, 20))
            if any(t.id in set(ids) for t in thread):
                return True
            return False
        except Exception as e:
            print(f"  [lote] não consegui confirmar a thread: {type(e).__name__}: {e}")
            return None

    def _send(self, req, attempts=8):
        for n in range(1, attempts + 1):
            _check_cancel()
            try:
                return self.client(req)
            except FloodWaitError as e:
                # Não dorme: bloqueia só o encaminhamento em lote e deixa o envio 1 a 1 seguir.
                self.size = max(BATCH_MIN_SIZE, self.size // 2)
                self.clean_streak = 0
                q = self.budget.on_flood(e.seconds)
                self._publish()
                print(f"  ⏳ FloodWait {e.seconds}s [{_flood_src(e)}] no lote — tudo em pausa até ao fim do "
                      f"cooldown (lote e 1 a 1); perfil {self.budget.level}, limite {q}/h")
                raise BatchUnavailable("flood", flood=True)
            except FATAL_AUTH_ERRORS as e:
                raise FatalSessionError(f"{type(e).__name__}: {e}") from e
            except AuthKeyDuplicatedError:
                print("  🔌 Sessão em uso noutro sítio — a esperar 60s")
                _sleep(60)
            except (ServerError, TimedOutError):
                _sleep(min(10 * n, 90))
            except RPCError as e:
                up = str(e).upper()
                if any(k in up for k in ("FORWARDS_RESTRICTED", "PROTECTED", "NOFORWARDS")):
                    raise BatchUnavailable("chat de origem protegido contra encaminhamento", protected=True)
                print(f"  [lote] variante '{self.variant_name}' recusada: {type(e).__name__}: {e}")
                if "TOP_MSG" in up or "REPLY" in up:
                    raise BatchUnavailable("variant:" + str(e))
                raise BatchUnavailable(f"{type(e).__name__}: {e}")
            except NET_ERRORS as e:
                STATUS["last_error"] = f"{type(e).__name__}: {e}"
                print(f"  🔌 Ligação instável ({type(e).__name__}) no lote; a reconectar...")
                _sleep(min(5 * n, 60))
                _ensure_connected(self.client)
        raise BatchUnavailable("sem sucesso após várias tentativas")

    def _delete_strays(self, sent):
        ids = [m.id for m in sent if m is not None]
        if ids:
            try:
                self.client.delete_messages(self.destination_chat, ids)
            except Exception as e:
                logging.error(f"Não consegui apagar mensagens fora do comentário {ids[:3]}...: {e}")

    def disable(self, why):
        if self.enabled:
            print(f"  ℹ️ Modo lote desligado ({why}) — a continuar mensagem a mensagem.")
        self.enabled = False
        STATUS["batch_on"] = False

    def forward(self, ids, anchor):
        """Encaminha 1 lote. Devolve lista (mesma ordem de ids) de Message ou None.
        Levanta BatchUnavailable se nada foi enviado."""
        if self._origin is None:
            try:
                self._origin = self.client.get_input_entity(self.origin_chat)
                self._dest = self.client.get_input_entity(self.destination_chat)
            except Exception as e:
                self.disable(f"entidade não encontrada: {type(e).__name__}: {e}")
                raise BatchUnavailable(f"entidade não encontrada: {e}")
        if not self.budget.can_send(1):
            raise BatchUnavailable("quota", flood=True)
        while True:
            rnd = [generate_random_long() for _ in ids]
            req = self._build(ids, rnd, anchor)
            try:
                result = self._send(req)
            except BatchUnavailable as e:
                if e.flood:
                    raise
                if e.reason.startswith("variant:") and self.variant + 1 < len(self.VARIANTS):
                    self.variant += 1
                    continue
                if e.protected:
                    raise
                self.rpc_fails += 1
                if self.rpc_fails >= 3 or not self.verified:
                    self.disable(e.reason.replace("variant:", ""))
                raise
            sent = _extract_forwarded(result, rnd)
            ok = True if self.verified else self._verify(sent, anchor)
            if ok is None and not self.verified:
                print("  [lote] aviso: não foi possível confirmar que o lote caiu nos comentários.")
            if ok is False:
                print(f"  [lote] variante '{self.variant_name}': mensagens caíram FORA do tópico — a apagar.")
                self._delete_strays(sent)
                if self.variant + 1 < len(self.VARIANTS):
                    self.variant += 1
                    continue
                self.disable("o Telegram não colocou o lote dentro do tópico")
                raise BatchUnavailable("lote fora do comentário")
            if not self.verified:
                print(f"  [lote] confirmado: encaminhamento em lote funciona (variante '{self.variant_name}').")
            self.verified = True
            self.rpc_fails = 0
            self.batches += 1
            self.sent_total += len(ids)
            self.clean_streak += 1
            if self.clean_streak >= 5 and self.size < BATCH_SIZE:
                self.size = min(BATCH_SIZE, self.size + 10)
                self.clean_streak = 0
            self.budget.record(len(ids), self.pause())
            STATUS.update(batch_on=True, batch_size=self.size, batches=self.batches, batch_sent=self.sent_total)
            self._publish()
            return sent


class tqdm:
    """Substituto leve do tqdm: guarda o progresso em STATUS para o bot mostrar."""
    def __init__(self, total=0, initial=0, desc="", **kw):
        self.total, self.n, self.desc = total, initial, desc
        _heartbeat(total=total, done=initial)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def update(self, n=1):
        self.n += n
        _heartbeat(done=self.n, total=self.total)
        if _HOOK[0]:
            _HOOK[0]()

    def set_description(self, desc, *a, **k):
        self.desc = desc
        _heartbeat(current=str(desc))

    @staticmethod
    def write(msg, *a, **k):
        print(msg)


# Formata bytes para exibicao humana
def fmt_size(b):
    if b >= 1024 * 1024:
        return f"{b / (1024 * 1024):.1f}MB"
    return f"{b / 1024:.0f}KB"

# Função para exibir ASCII Art
def print_ascii_art():
    ascii_art = rf"""{Fore.GREEN}
  ______  __        ______   .__   __.  _______   ______      ___      .___________.
 /      ||  |      /  __  \  |  \ |  | |   ____| /      |    /   \     |           |
|  ,----'|  |     |  |  |  | |   \|  | |  |__   |  ,----'   /  ^  \    `---|  |----`
|  |     |  |     |  |  |  | |  . `  | |   __|  |  |       /  /_\  \       |  |     
|  `----.|  `----.|  `--'  | |  |\   | |  |____ |  `----. /  _____  \      |  |     
 \______||_______| \______/  |__| \__| |_______| \______|/__/     \__\     |__|     
    """
    print(ascii_art + Style.RESET_ALL)

# Função para coletar ou carregar API ID e Hash
def get_api_credentials():
    """Obtém credenciais entregues pelo bot ou usa o modo local tradicional."""
    env_api_id = os.getenv("CLONECAT_API_ID", "").strip()
    env_api_hash = os.getenv("CLONECAT_API_HASH", "").strip()
    if env_api_id and env_api_hash:
        return int(env_api_id), env_api_hash

    config_path = "config.json"
    if os.path.exists(config_path):
        with open(config_path, "r", encoding="utf-8") as file:
            credentials = json.load(file)
            return credentials["api_id"], credentials["api_hash"]

    api_id = input("Digite seu API ID: ").strip()
    api_hash = input("Digite seu API Hash: ").strip()
    if not api_id or not api_hash:
        raise RuntimeError("API ID ou API Hash inválidos!")
    with open(config_path, "w", encoding="utf-8") as file:
        json.dump({"api_id": int(api_id), "api_hash": api_hash}, file)
    return int(api_id), api_hash

# ============================================================
# Retomada (resume): salva e carrega progresso
# ============================================================

def save_resume(data):
    """Salva estado da clonagem para retomada futura."""
    try:
        all_resumes = {}
        if os.path.exists(RESUME_FILE):
            all_resumes = _read_resume_file()
        all_resumes[str(data["origin_chat"])] = {
            "destination_chat": data["destination_chat"],
            "chat_type": data["chat_type"],
            "origin_title": data.get("origin_title", ""),
            "source_topic_id": data.get("source_topic_id"),
            "source_topic_title": data.get("source_topic_title", ""),
            "source_topic_anchor": data.get("source_topic_anchor"),
            "topic_map": {str(k): v for k, v in data.get("topic_map", {}).items()},
            "cloned_msg_ids": sorted(data.get("cloned_msg_ids", [])),
            "total_msgs": data.get("total_msgs", 0),
            "skipped_count": data.get("skipped_count", 0),
            "cloned_count": data.get("cloned_count", 0),
            "failed_count": data.get("failed_count", 0),
            "content_types": data.get("content_types", []),
            "destination_topic_title": data.get("destination_topic_title", ""),
            "destination_mode": data.get("destination_mode", "forum_topic"),
            "destination_post_id": data.get("destination_post_id"),
        }
        _atomic_json(RESUME_FILE, all_resumes)
    except Exception as e:
        tqdm.write(f"  ⚠ Erro ao salvar resume: {e}")
        logging.error(f"Erro ao salvar resume: {e}")

def load_resume(origin_chat):
    """Carrega estado salvo para o chat de origem, ou None se não existir."""
    if not os.path.exists(RESUME_FILE):
        return None
    try:
        all_resumes = _read_resume_file()
        key = str(origin_chat)
        if key not in all_resumes:
            return None
        data = all_resumes[key]
        data["origin_chat"] = origin_chat
        data["topic_map"] = {int(k): v for k, v in data.get("topic_map", {}).items()}
        data["cloned_msg_ids"] = set(data.get("cloned_msg_ids", []))
        return data
    except Exception as e:
        print(f"  ⚠ Erro ao carregar resume: {e}")
        return None

def delete_resume(origin_chat):
    """Remove o resume de um chat específico."""
    if not os.path.exists(RESUME_FILE):
        return
    try:
        all_resumes = _read_resume_file()
        all_resumes.pop(str(origin_chat), None)
        _atomic_json(RESUME_FILE, all_resumes)
    except Exception:
        pass

# ============================================================
# SEÇÃO 1: Detecção do tipo de chat de origem
# ============================================================

def get_chat_info(client, chat_id):
    """Detecta tipo do chat (canal, grupo, supergrupo, forum), proteção e atributos."""
    try:
        entity = _call_with_retries(client, lambda: client.get_entity(chat_id), "get_entity")
    except (KeyboardInterrupt, FloodWaitError, FatalSessionError):
        raise
    except Exception as e:
        print(f"\n❌ Não foi possível acessar o chat {chat_id}")
        print(f"Detalhes: {e}")
        exit()

    info = {
        "entity": entity,
        "title": getattr(entity, 'title', None) or getattr(entity, 'first_name', ''),
        "id": entity.id,
        "is_protected": False,
        "is_forum": False,
        "type": "channel",
        "type_label": "Canal",
    }

    if isinstance(entity, Chat):
        info["type"] = "group"
        info["type_label"] = "Grupo Comum"
        try:
            full = client(GetFullChatRequest(chat_id=entity.id))
            fc = full.full_chat
            if hasattr(fc, 'noforwards') and fc.noforwards:
                info["is_protected"] = True
        except Exception:
            pass
    elif isinstance(entity, Channel):
        if getattr(entity, 'megagroup', False):
            if getattr(entity, 'forum', False):
                info["type"] = "forum"
                info["type_label"] = "Supergrupo com Tópicos (Fórum)"
                info["is_forum"] = True
            else:
                info["type"] = "supergroup"
                info["type_label"] = "Supergrupo"
        else:
            info["type"] = "channel"
            info["type_label"] = "Canal"

        try:
            full = _call_with_retries(client, lambda: client(GetFullChannelRequest(entity)), "full_channel")
            fc = full.full_chat
            if hasattr(fc, 'noforwards') and fc.noforwards:
                info["is_protected"] = True
            if hasattr(fc, 'restricted') and fc.restricted:
                info["is_protected"] = True
            if hasattr(fc, 'protected') and fc.protected:
                info["is_protected"] = True
        except Exception:
            pass

    print(f"\n{Fore.CYAN}Chat detectado: {info['title']}{Style.RESET_ALL}")
    print(f"  Tipo: {info['type_label']}")
    print(f"  ID: {info['id']}")
    if info["is_protected"]:
        print(f"  {Fore.YELLOW}Proteção de conteúdo: ATIVADA{Style.RESET_ALL}")
    else:
        print(f"  Proteção de conteúdo: desativada")
    if info["is_forum"]:
        print(f"  Tópicos: SIM")

    return info

# ============================================================
# SEÇÃO 2: Seleção do canal e da publicação de destino
# ============================================================

def select_destination_post_comments(client):
    """Seleciona um canal, uma publicação existente e resolve a mensagem-espelho
    no grupo de discussão. O pipeline envia tudo como comentários dessa publicação.

    Retorna:
        discussion_chat_id: ID do supergrupo de discussão vinculado ao canal
        topic_map: {0: discussion_root_message_id}
        selected_title: título da publicação escolhida
        post_id: ID da publicação original no canal
    """
    print(f"\n{Fore.CYAN}=== Destino: comentários de uma publicação ==={Style.RESET_ALL}")
    print("Informe o ID do CANAL de destino (não o grupo de discussão).")
    raw_id = input("ID numérico do canal: ").strip()
    try:
        channel_id = int(raw_id)
        channel = client.get_entity(channel_id)
    except Exception as e:
        print(f"{Fore.RED}Não foi possível acessar o canal: {e}{Style.RESET_ALL}")
        return select_destination_post_comments(client)

    if not isinstance(channel, Channel) or getattr(channel, "megagroup", False):
        print(f"{Fore.RED}O destino precisa ser um canal de transmissão, não um grupo.{Style.RESET_ALL}")
        return select_destination_post_comments(client)

    print(f"\n{Fore.GREEN}Canal encontrado: {getattr(channel, 'title', channel_id)}{Style.RESET_ALL}")
    print("\nPublicações recentes:")
    recent = []
    try:
        for msg in client.iter_messages(channel, limit=20):
            if msg and not isinstance(msg, MessageService):
                recent.append(msg)
        recent.reverse()
    except Exception as e:
        print(f"{Fore.YELLOW}Não foi possível listar publicações recentes: {e}{Style.RESET_ALL}")

    if recent:
        for msg in recent:
            preview = re.sub(r"\s+", " ", (msg.message or "[sem texto]"))
            if len(preview) > 90:
                preview = preview[:87] + "..."
            print(f"  ID {msg.id}: {preview}")
    else:
        print("  (não foi possível obter a lista; ainda pode informar o ID manualmente)")

    while True:
        raw_post = input("\nID da publicação onde serão colocados os comentários: ").strip()
        try:
            post_id = int(raw_post)
            if post_id <= 0:
                raise ValueError
            post = client.get_messages(channel, ids=post_id)
            if not post:
                print(f"{Fore.YELLOW}Publicação não encontrada nesse canal. Tente novamente.{Style.RESET_ALL}")
                continue
            break
        except ValueError:
            print(f"{Fore.YELLOW}Informe um ID numérico válido.{Style.RESET_ALL}")
        except Exception as e:
            print(f"{Fore.RED}Erro ao validar publicação: {e}{Style.RESET_ALL}")

    try:
        discussion = client(GetDiscussionMessageRequest(peer=channel, msg_id=post_id))
        discussion_messages = list(getattr(discussion, "messages", []) or [])
        discussion_chats = list(getattr(discussion, "chats", []) or [])
        if not discussion_messages:
            raise RuntimeError("Telegram não devolveu a mensagem correspondente no grupo de discussão.")

        # A resposta inclui a mensagem encaminhada/espelho dentro do grupo de discussão.
        root_message = None
        discussion_entity = None
        for candidate in discussion_messages:
            peer = getattr(candidate, "peer_id", None)
            peer_channel_id = getattr(peer, "channel_id", None)
            if peer_channel_id is not None:
                match = next((c for c in discussion_chats
                              if getattr(c, "id", None) == peer_channel_id), None)
                if match is not None and getattr(match, "megagroup", False):
                    root_message = candidate
                    discussion_entity = match
                    break

        if root_message is None or discussion_entity is None:
            # Em respostas normais, o primeiro par message/chat representa o grupo vinculado.
            for candidate in discussion_messages:
                peer = getattr(candidate, "peer_id", None)
                peer_channel_id = getattr(peer, "channel_id", None)
                match = next((c for c in discussion_chats
                              if getattr(c, "id", None) == peer_channel_id), None)
                if match is not None and getattr(match, "megagroup", False):
                    root_message, discussion_entity = candidate, match
                    break

        if root_message is None or discussion_entity is None:
            raise RuntimeError("Não foi possível identificar o grupo de discussão vinculado.")

        discussion_chat_id = utils.get_peer_id(discussion_entity)
        discussion_root_id = root_message.id
        # Confirma que a mensagem-espelho ainda existe e pode ser respondida.
        check = client.get_messages(discussion_entity, ids=discussion_root_id)
        if not check:
            raise RuntimeError("A mensagem-espelho da publicação não está acessível no grupo de discussão.")

    except FloodWaitError as e:
        print(f"{Fore.YELLOW}FloodWait: aguardando {e.seconds}s...{Style.RESET_ALL}")
        _sleep(e.seconds, flood=True)
        return select_destination_post_comments(client)
    except Exception as e:
        print(f"{Fore.RED}Não foi possível abrir os comentários desta publicação.{Style.RESET_ALL}")
        print(f"Detalhes: {e}")
        print("Confirme se o canal tem um grupo de discussão vinculado e se os comentários estão disponíveis.")
        return select_destination_post_comments(client)

    post_text = re.sub(r"\s+", " ", post.message or "[publicação sem texto]")
    if len(post_text) > 70:
        post_text = post_text[:67] + "..."
    selected_title = f"Comentários da publicação {post_id}: {post_text}"

    print(f"\n{Fore.GREEN}Destino de comentários confirmado!{Style.RESET_ALL}")
    print(f"  Canal: {getattr(channel, 'title', channel_id)} (ID: {channel.id})")
    print(f"  Grupo de discussão: {getattr(discussion_entity, 'title', discussion_chat_id)}")
    print(f"  Publicação: {post_id}")
    print(f"  Mensagem-espelho/âncora: {discussion_root_id}")
    print("  Todas as mensagens serão enviadas como respostas nesta conversa de comentários.")

    return discussion_chat_id, {0: discussion_root_id}, selected_title, post_id


def _forum_dest_entity(client, raw):
    raw = raw.strip()
    cands = [int(raw)]
    if not raw.startswith("-"):
        cands.append(int(f"-100{raw}"))
    last = None
    for c in cands:
        try:
            return _call_with_retries(client, lambda: client.get_entity(c), "get_entity")
        except FloodWaitError:
            raise
        except Exception as e:
            last = e
    raise last


def select_destination_forum_topic(client, suggested_title=""):
    """Seleciona um grupo organizado em tópicos e um tópico (existente ou novo).

    Retorna: (chat_id, {0: topic_id}, titulo_do_topico, None)
    O topic_id é o ID da mensagem-raiz do tópico: serve de reply_to (envio 1 a 1)
    e de top_msg_id (encaminhamento em lote).
    """
    print(f"\n{Fore.CYAN}=== Destino: grupo com tópicos ==={Style.RESET_ALL}")
    while True:
        raw = input("ID numérico do grupo de destino (com tópicos ativados): ").strip()
        try:
            entity = _forum_dest_entity(client, raw)
        except Exception as e:
            print(f"{Fore.RED}Não foi possível acessar o grupo: {e}{Style.RESET_ALL}")
            continue
        if not (isinstance(entity, Channel) and getattr(entity, "megagroup", False)):
            print(f"{Fore.RED}O destino precisa ser um supergrupo, não um canal ou chat comum.{Style.RESET_ALL}")
            continue
        if not getattr(entity, "forum", False):
            print(f"{Fore.RED}Este grupo não tem os Tópicos ativados (Editar grupo → Tópicos).{Style.RESET_ALL}")
            continue
        break

    chat_id = utils.get_peer_id(entity)
    print(f"\n{Fore.GREEN}Grupo encontrado: {getattr(entity, 'title', chat_id)} (ID: {chat_id}){Style.RESET_ALL}")

    topics = []
    try:
        result = _call_with_retries(client, lambda: client(GetForumTopicsRequest(
            peer=entity, offset_date=0, offset_id=0, offset_topic=0, limit=100)), "topics")
        for t in (getattr(result, "topics", []) or []):
            tid = getattr(t, "id", None)
            title = getattr(t, "title", None)
            if tid and title and tid != 1:
                topics.append((tid, title))
    except Exception as e:
        print(f"{Fore.YELLOW}Não consegui listar os tópicos: {e}{Style.RESET_ALL}")

    print("\nTópicos existentes:")
    print("  0 - [CRIAR NOVO TÓPICO]")
    for n, (tid, title) in enumerate(topics, 1):
        print(f"  {n} - {title} (ID: {tid})")

    while True:
        choice = input(f"\nEscolha o tópico de destino (0-{len(topics)}): ").strip()
        if not choice.isdigit() or not (0 <= int(choice) <= len(topics)):
            print(f"{Fore.YELLOW}Opção inválida.{Style.RESET_ALL}")
            continue
        choice = int(choice)
        break

    if choice > 0:
        topic_id, topic_title = topics[choice - 1]
        print(f"\n{Fore.GREEN}Tópico de destino: {topic_title} (ID: {topic_id}){Style.RESET_ALL}")
        return chat_id, {0: topic_id}, topic_title, None

    while True:
        name = input(f"Nome do novo tópico [{suggested_title or 'Clone'}]: ").strip() or suggested_title or "Clone"
        try:
            res = _call_with_retries(
                client, lambda: client(CreateForumTopicRequest(
                    peer=entity, title=name[:128], random_id=generate_random_long())), "create_topic")
            topic_id = None
            for u in (getattr(res, "updates", []) or []):
                m = getattr(u, "message", None)
                if m is not None and isinstance(m, MessageService):
                    topic_id = m.id
                    break
            if topic_id is None:
                for u in (getattr(res, "updates", []) or []):
                    if isinstance(u, UpdateMessageID):
                        topic_id = u.id
                        break
            if topic_id is None:
                raise RuntimeError("o Telegram não devolveu o ID do novo tópico")
            print(f"\n{Fore.GREEN}Tópico criado: {name} (ID: {topic_id}){Style.RESET_ALL}")
            return chat_id, {0: topic_id}, name, None
        except Exception as e:
            print(f"{Fore.RED}Não foi possível criar o tópico (precisa de permissão de gerir tópicos): {e}{Style.RESET_ALL}")


# ============================================================
# SEÇÃO 3: Compatibilidade de retomada
# ============================================================

def validate_saved_destination(client, destination_chat):
    """Valida se o destino salvo continua sendo um supergrupo de discussão."""
    try:
        entity = client.get_entity(int(destination_chat))
        if isinstance(entity, Channel) and getattr(entity, "megagroup", False) and getattr(entity, "forum", False):
            return utils.get_peer_id(entity)
    except Exception:
        pass
    return None


# ============================================================
# SEÇÃO 4: Busca de menu (mensagem fixada/pinada)
# ============================================================

def get_menu_from_chat(client, chat_id, chat_info):
    """Busca mensagem fixada ou palavras-chave de menu no chat de origem."""
    try:
        if chat_info["type"] in ("channel", "supergroup", "forum"):
            full_channel = client(GetFullChannelRequest(chat_id))
            pinned_msg_id = getattr(full_channel.full_chat, 'pinned_msg_id', None)
        elif chat_info["type"] == "group":
            try:
                full_chat = client(GetFullChatRequest(chat_id=chat_info["entity"].id))
                pinned_msg_id = getattr(full_chat.full_chat, 'pinned_msg_id', None)
            except Exception:
                pinned_msg_id = None
        else:
            pinned_msg_id = None

        if pinned_msg_id:
            pinned_msg = client.get_messages(chat_id, ids=pinned_msg_id)
            if pinned_msg and (pinned_msg.text or pinned_msg.message):
                return (pinned_msg.text or pinned_msg.message, pinned_msg.id)

        keywords = ["menu", "navegação", "clique aqui", "#", "conteúdo"]
        for message in client.iter_messages(chat_id, limit=10):
            content = (message.text or message.message or "").lower()
            if any(kw in content for kw in keywords):
                if len(content) > 100 or content.count("#") > 3 or content.count("http") > 2:
                    return (message.text or message.message, message.id)
        return (None, None)
    except Exception as e:
        logging.error(f"Erro ao buscar menu: {e}")
        return (None, None)


# ============================================================
# SEÇÃO 4.5: Seleção do tópico de origem
# ============================================================

def select_source_topic(client, chat_info):
    """Lista os tópicos do Fórum de origem e permite escolher apenas um."""
    origin_entity = chat_info["entity"]
    print(f"\n{Fore.CYAN}=== Tópico de origem ==={Style.RESET_ALL}")
    print("O chat de origem é um Fórum/Tópicos.")
    print("Selecione apenas o tópico que deseja clonar.")

    try:
        result = client(GetForumTopicsRequest(
            peer=origin_entity,
            offset_date=0,
            offset_id=0,
            offset_topic=0,
            limit=100
        ))
        topics = list(getattr(result, "topics", []) or [])
    except FloodWaitError as e:
        print(f"{Fore.YELLOW}FloodWait: aguardando {e.seconds}s...{Style.RESET_ALL}")
        _sleep(e.seconds, flood=True)
        return select_source_topic(client, chat_info)
    except Exception as e:
        print(f"{Fore.RED}Não foi possível ler os tópicos da origem: {e}{Style.RESET_ALL}")
        logging.error(f"Erro ao listar tópicos da origem {chat_info['id']}: {e}")
        return None, None, None

    valid_topics = []
    for topic in topics:
        if getattr(topic, "id", None) is None:
            continue
        if topic.__class__.__name__ == "ForumTopicDeleted":
            continue
        valid_topics.append(topic)

    if not valid_topics:
        print(f"{Fore.RED}Nenhum tópico foi encontrado na origem.{Style.RESET_ALL}")
        return None, None, None

    print(f"\n{Fore.CYAN}Tópicos disponíveis na origem:{Style.RESET_ALL}")
    for number, topic in enumerate(valid_topics, 1):
        topic_id = getattr(topic, "id", 0)
        title = getattr(topic, "title", None) or (
            "Geral" if topic_id == 1 else f"Tópico {topic_id}"
        )
        closed = getattr(topic, "closed", False)
        status = " [FECHADO]" if closed else ""
        print(f"  {number} - {title}{status} (ID: {topic_id})")

    while True:
        choice = input(
            f"\nEscolha o tópico de origem (1-{len(valid_topics)}): "
        ).strip()
        try:
            index = int(choice) - 1
            if 0 <= index < len(valid_topics):
                break
        except ValueError:
            pass
        print(f"{Fore.YELLOW}Opção inválida. Escolha um número da lista.{Style.RESET_ALL}")

    selected = valid_topics[index]
    selected_id = getattr(selected, "id", 0)
    selected_title = getattr(selected, "title", None) or (
        "Geral" if selected_id == 1 else f"Tópico {selected_id}"
    )

    # IMPORTANTE:
    # No objeto ForumTopic, `id` é o ID da thread/tópico e é esse ID que
    # deve ser usado para messages.getReplies / top_msg_id.
    # `top_message` NÃO é a âncora da thread: ele é o ID da ÚLTIMA
    # mensagem enviada no tópico.
    if selected_id == 1:
        source_topic_anchor = None
    else:
        source_topic_anchor = selected_id

    print(f"\n{Fore.GREEN}Tópico de origem selecionado!{Style.RESET_ALL}")
    print(f"  Tópico: {selected_title}")
    print(f"  Topic ID: {selected_id}")
    print(f"  ID da thread: {source_topic_anchor}")

    return selected_id, selected_title, source_topic_anchor

# ============================================================
# SEÇÃO 5: Verificação de proteção de conteúdo
# ============================================================

def is_content_protected(client, chat_id):
    """Verifica se o chat possui proteção de conteúdo ativada."""
    try:
        info = get_chat_info(client, chat_id)
        return info["is_protected"]
    except Exception as e:
        logging.error(f"Erro ao verificar proteção de conteúdo: {e}")
        return False

# ============================================================
# SEÇÃO 6: Menu de seleção de tipo de conteúdo
# ============================================================

def select_content_type():
    print("\nO que deseja clonar?\n")
    print("1 - Todas as Mensagens")
    print("2 - Apenas Imagens")
    print("3 - Apenas Vídeos")
    print("4 - Apenas Áudios")
    print("5 - Apenas Documentos")
    print("6 - Apenas Texto")
    print("7 - Apenas Stickers")
    print("8 - Tudo (Mensagens, Imagens, Vídeos, Áudios, Stickers, Documentos...)")
    choice = input("\nEscolha uma opção (1-8): ").strip()
    if choice == "1":
        return ["text", "photo", "video", "audio", "document", "sticker"]
    elif choice == "2":
        return ["photo"]
    elif choice == "3":
        return ["video"]
    elif choice == "4":
        return ["audio"]
    elif choice == "5":
        return ["document"]
    elif choice == "6":
        return ["text"]
    elif choice == "7":
        return ["sticker"]
    elif choice == "8":
        return ["text", "photo", "video", "audio", "document", "sticker"]
    else:
        print("Escolha inválida! Tente novamente.")
        return select_content_type()

# ============================================================
# SEÇÃO 7: Função principal de clonagem
# ============================================================

def main():
    if not os.getenv("CLONECAT_HEADLESS"):
        print_ascii_art()
    print("[V12] destino: grupo com tópicos + encaminhamento em lote")
    print("\nIniciando a clonagem de mensagens...\n")
    STATUS.update(phase="setup", total=0, done=0, cloned=0, failed=0, skipped=0, run_failed=0,
                  current="", flood_until=0.0, paused=False, started_at=time.time(), last_error="")
    _heartbeat()

    # Coleta de credenciais
    api_id, api_hash = get_api_credentials()

    # Em modo Railway, a sessão é criada pelo bot e fica apenas em memória.
    # No modo local, mantém compatibilidade com session.txt e login tradicional.
    session_file = os.path.join(DATA_DIR, "session.txt")
    external_session = os.getenv("CLONECAT_SESSION_STRING", "").strip()
    if external_session:
        session_str = external_session
    elif os.path.exists(session_file):
        with open(session_file, encoding="utf-8") as f:
            session_str = f.read().strip()
    else:
        session_str = ""

    _left = antiflood.pending_until(FLOOD_FILE) - time.time()
    if _left > 0:
        print(f"  ⏳ FloodWait anterior ainda ativo: a esperar {int(_left)}s antes de ligar")
        _sleep(_left + 2, flood=True)

    client = TelegramClient(StringSession(session_str), api_id, api_hash,
                            connection_retries=-1, retry_delay=3, auto_reconnect=True,
                            request_retries=8, flood_sleep_threshold=int(os.getenv("CLONECAT_FLOOD_SLEEP_THRESHOLD", "10")),
                            timeout=30)
    if external_session:
        client.connect()
        if not client.is_user_authorized():
            client.disconnect()
            raise RuntimeError("A sessão recebida pelo bot não está autorizada. Faça login novamente.")
    else:
        client.start()
        session_str = client.session.save()
        with open(session_file, "w", encoding="utf-8") as f:
            f.write(session_str)
    print("Conexão estabelecida com sucesso.")
    _purge_temp()
    _heartbeat()

    executor = ThreadPoolExecutor(max_workers=1)

    # Entrada de dados
    origin_chat = input("Digite o ID do chat de origem (ID numérico): ").strip()
    try:
        origin_chat = int(origin_chat)
    except ValueError:
        print("O ID do chat de origem deve ser um número inteiro.")
        exit()

    # ================================================================
    # PASSO 1: Detecta tipo do chat, proteção e atributos
    # ================================================================
    chat_info = get_chat_info(client, origin_chat)
    STATUS["title"] = chat_info["title"]

    if chat_info["is_protected"]:
        print(f"\n{Fore.YELLOW}Atenção: proteção de conteúdo detectada no chat de origem.")
        print("Mídias serão baixadas localmente e reenviadas. Caso o download falhe, apenas o texto será clonado.{Style.RESET_ALL}")

    # ================================================================
    # PASSO 1.5: Verifica se há retomada (resume) salva
    # ================================================================
    resume_data = load_resume(origin_chat)
    resuming = False
    if resume_data:
        print(f"\n{Fore.CYAN}Retomada encontrada para este chat:{Style.RESET_ALL}")
        print(f"  Destino: {resume_data['destination_chat']}")
        print(f"  Já clonadas: {len(resume_data['cloned_msg_ids'])} de {resume_data['total_msgs']} msgs")
        resp = input("\nRetomar de onde parou? (s/n): ").strip().lower()

        if resp == "s":
            # Resumes antigos das V2-V5 podem não conter source_topic_id.
            # Se for um Fórum, não podemos misturar esse destino antigo com
            # uma nova seleção de tópico de origem.
            legacy_resume = resume_data.get("destination_mode") != "forum_topic"

            if legacy_resume:
                print(f"\n{Fore.YELLOW}Resume antigo/incompatível detectado (modo Fórum antigo).{Style.RESET_ALL}")
                print("O destino antigo (comentários) NÃO será reutilizado; selecione o grupo com tópicos.")
                print("Iniciando nova clonagem para escolher origem e destino corretamente.")
                delete_resume(origin_chat)
                resume_data = None
                resuming = False
            else:
                resuming = True
                destination_chat = resume_data["destination_chat"]

                # Garante que a entidade de destino está no cache da sessão.
                try:
                    client.get_entity(destination_chat)
                except Exception:
                    try:
                        client.get_entity(int(f"-100{destination_chat}"))
                        destination_chat = int(f"-100{destination_chat}")
                    except Exception:
                        print(
                            f"  {Fore.YELLOW}Aviso: não foi possível acessar "
                            f"o destino {destination_chat}{Style.RESET_ALL}"
                        )

                topic_map = resume_data.get("topic_map", {})
                content_types = resume_data.get("content_types", [])

                if content_types:
                    print(f"  Tipos de conteúdo: {content_types}")
                else:
                    content_types = []

                print(f"\n{Fore.GREEN}Retomando clonagem...{Style.RESET_ALL}")
        else:
            delete_resume(origin_chat)
            resume_data = None
            print("Iniciando nova clonagem.")

    # ================================================================
    # PASSO 2: Escolhe o canal e uma publicação com comentários habilitados
    # ================================================================
    selected_topic_title = ""
    destination_post_id = None
    if not resuming:
        destination_chat, topic_map, selected_topic_title, destination_post_id = select_destination_forum_topic(client, chat_info["title"])
    else:
        saved_destination = validate_saved_destination(client, destination_chat)
        if saved_destination is None or 0 not in topic_map or not topic_map.get(0):
            print(f"\n{Fore.YELLOW}O destino salvo no resume não é um grupo com tópicos válido.{Style.RESET_ALL}")
            print("Vamos selecionar novamente o grupo e o tópico.")
            destination_chat, topic_map, selected_topic_title, destination_post_id = select_destination_forum_topic(client, chat_info["title"])
        else:
            destination_chat = saved_destination
            destination_post_id = resume_data.get("destination_post_id")
            topic_anchor = topic_map.get(0)
            # Verifica que a âncora original continua acessível no grupo vinculado.
            if not client.get_messages(destination_chat, ids=topic_anchor):
                print(f"{Fore.YELLOW}O tópico de destino não existe mais. Selecione outro destino.{Style.RESET_ALL}")
                destination_chat, topic_map, selected_topic_title, destination_post_id = select_destination_forum_topic(client, chat_info["title"])
            else:
                print(f"\n{Fore.GREEN}Destino carregado do resume: grupo {destination_chat}{Style.RESET_ALL}")
                print(f"  Tópico de destino (ID): {topic_anchor}")
                selected_topic_title = resume_data.get("destination_topic_title", "")

    # ================================================================
    # PASSO 3: Seleciona tipo de conteúdo
    # ================================================================
    if not resuming:
        content_types = select_content_type()

    # ================================================================
    # PASSO 5: Obtém histórico de mensagens
    # ================================================================
    # Fóruns: primeiro lista os tópicos e só depois lê somente a thread
    # escolhida. Isso evita baixar/percorrer o histórico inteiro.
    source_topic_id = None
    source_topic_title = ""
    source_topic_anchor = None

    def _save_choices():
        # Guarda destino/tópico ANTES da leitura: um reinício a meio não volta
        # a perguntar nem cria um tópico duplicado.
        if resume_data:
            return
        save_resume({
            "origin_chat": origin_chat, "destination_chat": destination_chat,
            "chat_type": chat_info["type"], "origin_title": chat_info["title"],
            "source_topic_id": source_topic_id, "source_topic_title": source_topic_title,
            "source_topic_anchor": source_topic_anchor, "topic_map": topic_map,
            "cloned_msg_ids": set(), "content_types": content_types,
            "destination_topic_title": selected_topic_title,
            "destination_mode": "forum_topic", "destination_post_id": destination_post_id,
        })

    if chat_info["is_forum"]:
        if resuming and resume_data and resume_data.get("source_topic_id") is not None:
            source_topic_id = resume_data.get("source_topic_id")
            source_topic_title = resume_data.get("source_topic_title", "")
            # Compatibilidade com resumes da V2/V3/V4/V5:
            # versões anteriores guardavam `top_message` (última mensagem)
            # como se fosse a thread ID. Para Fórum, a thread ID é o próprio
            # source_topic_id.
            source_topic_anchor = source_topic_id if source_topic_id != 1 else None
            print(f"\n{Fore.GREEN}Tópico de origem carregado do resume:{Style.RESET_ALL}")
            print(f"  Tópico: {source_topic_title or source_topic_id}")
            print(f"  Topic ID: {source_topic_id}")
            print(f"  Âncora: {source_topic_anchor}")
        else:
            source_topic_id, source_topic_title, source_topic_anchor = select_source_topic(
                client, chat_info
            )
            if source_topic_id is None:
                print(f"{Fore.RED}Não foi possível selecionar o tópico de origem.{Style.RESET_ALL}")
                client.disconnect()
                executor.shutdown(wait=False)
                return

        _save_choices()
        print(f"\nObtendo histórico apenas do tópico '{source_topic_title}'...")
        if source_topic_id == 1:
            # O tópico Geral é o único que não usa uma âncora de reply.
            # Filtramos as mensagens sem reply_to_top_id.
            all_messages = _read_all_messages(client, origin_chat)
            messages = []
            for m in all_messages:
                if isinstance(m, MessageService):
                    continue
                rt = getattr(m, "reply_to", None)
                top_id = getattr(rt, "reply_to_top_id", None) if rt else None
                if rt is None or top_id is None:
                    messages.append(m)
        else:
            # A thread é identificada por source_topic_id (não por top_message).
            messages = [m for m in _read_all_messages(client, origin_chat, int(source_topic_id))
                        if not isinstance(m, MessageService)]
            messages.sort(key=lambda m: m.id)

        print(f"Total de mensagens encontradas no tópico: {len(messages)}")
        total_messages = len(messages)

        if source_topic_id != 1:
            tqdm.write(
                f"  Leitura seletiva ativa → tópico '{source_topic_title}' "
                f"(ID {source_topic_id}, thread_id {source_topic_anchor})"
            )
    else:
        # Grupos comuns, supergrupos e canais continuam exatamente no fluxo
        # anterior: histórico completo.
        _save_choices()
        print("\nObtendo histórico de mensagens...")
        messages = _read_all_messages(client, origin_chat)
        print(f"Total de mensagens encontradas: {len(messages)}")
        total_messages = len(messages)

    # Para Fórum, não procuramos menu no histórico inteiro, porque isso
    # quebraria a leitura seletiva. Para os demais chats, mantém o comportamento.
    if chat_info["is_forum"]:
        menu, menu_id = (None, None)
    else:
        menu, menu_id = get_menu_from_chat(client, origin_chat, chat_info)

    # ================================================================
    # PASSO 6: Pipeline de clonagem
    # ================================================================

    # Contadores + estado
    if resuming and resume_data:
        cloned_ids = resume_data.get("cloned_msg_ids", set())
        cloned_count = resume_data.get("cloned_count", 0)
        skipped_count = resume_data.get("skipped_count", 0)
        failed_count = resume_data.get("failed_count", 0)
    else:
        cloned_ids = set()
        cloned_count = 0
        skipped_count = 0
        failed_count = 0
    chat_protected = chat_info["is_protected"]
    msg_id_map = {}  # {source_msg_id: dest_msg_id} para preservar reply chain

    ext_map = {"photo": ".jpg", "video": ".mp4", "audio": ".ogg", "document": "", "sticker": ".webp"}

    def _get_msg_text(msg):
        value = (getattr(msg, 'text', None) or
                 getattr(msg, 'message', None) or
                 getattr(msg, 'caption', None) or "")
        if not isinstance(value, str):
            value = str(value)
        # Remove caracteres que podem fazer o Telegram rejeitar o texto
        # como UTF-8 inválido (ex.: surrogates vindos de mensagens antigas).
        try:
            value = value.encode('utf-8', errors='replace').decode('utf-8')
        except Exception:
            value = str(value).encode('utf-8', errors='replace').decode('utf-8')
        value = value.replace('\x00', '')
        return value

    def _has_media(msg, ct):
        return (("photo" in ct and msg.photo) or
                ("video" in ct and msg.video) or
                ("audio" in ct and msg.audio) or
                ("document" in ct and msg.document) or
                ("sticker" in ct and msg.sticker))

    def _get_media(msg, ct):
        if "photo" in ct and msg.photo:
            return "photo", msg.photo
        if "video" in ct and msg.video:
            return "video", msg.video
        if "audio" in ct and msg.audio:
            return "audio", msg.audio
        if "document" in ct and msg.document:
            return "document", msg.document
        if "sticker" in ct and msg.sticker:
            return "sticker", msg.sticker
        return None, None

    def _resolve_reply_target(msg, topic_map, msg_id_map):
        """Determina o reply_to correto para preservar tópicos e reply chain."""
        reply_to = None
        reply_info = getattr(msg, 'reply_to', None)

        if reply_info is None:
            return None

        reply_to_top_id = getattr(reply_info, 'reply_to_top_id', None)
        reply_to_msg_id = getattr(reply_info, 'reply_to_msg_id', None)

        # Se a mensagem responde a outra mensagem clonada, usa o ID mapeado
        if reply_to_msg_id and reply_to_msg_id in msg_id_map:
            return msg_id_map[reply_to_msg_id]

        # Se pertence a um tópico, usa o ID do tópico no destino
        if reply_to_top_id and reply_to_top_id in topic_map:
            return topic_map[reply_to_top_id]

        # Se responde a uma mensagem não clonada mas tem tópico, usa o tópico
        if reply_to_msg_id and reply_to_top_id and reply_to_top_id in topic_map:
            return topic_map[reply_to_top_id]

        return None

    # Pre-filtra mensagens nao-servico preservando a ordem cronologica.
    # IMPORTANTE: no Fórum, quando selecionamos um tópico específico, a lista
    # `messages` já foi ordenada por ID crescente (primeira -> última).
    # Portanto NÃO devemos usar reversed(), senão a clonagem começa pela última.
    # Para grupos/canais normais, iter_messages continua vindo do mais recente
    # para o mais antigo, então mantemos reversed() nesse fluxo.
    if chat_info["is_forum"] and source_topic_id not in (None, 1):
        ordered = [m for m in messages if not isinstance(m, MessageService)]
    else:
        ordered = [m for m in reversed(messages) if not isinstance(m, MessageService)]
    skipped_count = total_messages - len(ordered)

    # O destino desta versão possui UMA única publicação com comentários escolhida pelo usuário.
    # Para um Fórum de origem, `messages` já contém somente o tópico selecionado,
    # então não precisamos mais varrer/dividir o histórico inteiro.
    batches = []
    if 0 in topic_map:
        dest_topic_anchor = topic_map[0]
        batches = [(
            "Origem: " + (
                source_topic_title if chat_info["is_forum"] else chat_info["title"]
            ),
            dest_topic_anchor,
            ordered
        )]
        tqdm.write(
            f"  lote único → tópico '{selected_topic_title or 'destino'}' "
            f"(reply_to={dest_topic_anchor}): {len(ordered)} msgs"
        )
    elif chat_info["is_forum"] and topic_map:
        topic_buckets = {}  # {source_topic_id: [msgs]}
        general_msgs = []
        for m in ordered:
            rt = getattr(m, 'reply_to', None)
            if rt is None:
                general_msgs.append(m)
                continue
            tid = getattr(rt, 'reply_to_top_id', None)
            mid = getattr(rt, 'reply_to_msg_id', None)
            # Alguns foruns usam reply_to_top_id, outros reply_to_msg_id
            # como identificador do topico
            matched = False
            if tid and tid in topic_map:
                topic_buckets.setdefault(tid, []).append(m)
                matched = True
            elif mid and mid in topic_map:
                topic_buckets.setdefault(mid, []).append(m)
                matched = True
            if not matched:
                general_msgs.append(m)

        if general_msgs:
            batches.append(("comentários", None, general_msgs))
            tqdm.write(f"  lote Geral: {len(general_msgs)} msgs (sem reply_to)")
        for tid in topic_map:
            if tid == 1:
                continue
            msgs = topic_buckets.get(tid, [])
            dest_target = topic_map[tid]
            batches.append((f"topic_{tid}", dest_target, msgs))
            tqdm.write(f"  lote topico {tid} → reply_to={dest_target}: {len(msgs)} msgs")
    else:
        batches = [(None, None, ordered)]

    total_msgs_to_process = sum(len(b[2]) for b in batches)
    tqdm.write(f"Total a processar: {total_msgs_to_process} msgs em {len(batches)} lote(s)")

    # Pipeline: future da proxima midia sendo baixada em background
    next_dl_future = None
    next_dl_info = None   # (filepath, media_type, text, msg_id)

    consecutive_failures = 0
    breaker_trips = 0
    succ_since_trip = 0
    run_failed = 0
    prefetched = set()
    STATUS.update(phase="cloning", total=total_messages, run_failed=0)
    _heartbeat()

    with tqdm(total=total_messages, desc="Clonando", bar_format="{l_bar}{bar} {n_fmt}/{total_fmt}",
              colour="magenta", initial=skipped_count) as progress:

        # ================================================================
        # Helper: salva progresso para retomada (debounced a cada 20 msgs)
        # ================================================================
        _save_counter = [0]
        _last_save = [time.time()]

        def _save_resume_progress():
            nonlocal cloned_count, skipped_count, failed_count
            _save_counter[0] += 1
            _note_success()
            _publish_status()
            if _save_counter[0] % 20 == 0 or (time.time() - _last_save[0]) > 30:
                _last_save[0] = time.time()
                resume_info = {
                    "origin_chat": origin_chat,
                    "destination_chat": destination_chat,
                    "chat_type": chat_info["type"],
                    "origin_title": chat_info["title"],
                    "source_topic_id": source_topic_id,
                    "source_topic_title": source_topic_title,
                    "source_topic_anchor": source_topic_anchor,
                    "topic_map": topic_map,
                    "cloned_msg_ids": cloned_ids,
                    "total_msgs": total_messages,
                    "skipped_count": skipped_count,
                    "cloned_count": cloned_count,
                    "failed_count": failed_count,
                    "content_types": content_types,
                    "destination_topic_title": selected_topic_title,
                    "destination_mode": "forum_topic",
                    "destination_post_id": destination_post_id,
                }
                save_resume(resume_info)

        def _save_resume_now():
            """Força save imediato (usado no fim de cada lote)."""
            resume_info = {
                "origin_chat": origin_chat,
                "destination_chat": destination_chat,
                "chat_type": chat_info["type"],
                "origin_title": chat_info["title"],
                "source_topic_id": source_topic_id,
                "source_topic_title": source_topic_title,
                "source_topic_anchor": source_topic_anchor,
                "topic_map": topic_map,
                "cloned_msg_ids": cloned_ids,
                "total_msgs": total_messages,
                "skipped_count": skipped_count,
                "cloned_count": cloned_count,
                "failed_count": failed_count,
                "content_types": content_types,
                "destination_topic_title": selected_topic_title,
                "destination_mode": "forum_topic",
                "destination_post_id": destination_post_id,
            }
            save_resume(resume_info)

        # ================================================================
        # Funções internas do pipeline
        # ================================================================

        def _send_text(msg_id, text, reply_to=None):
            nonlocal cloned_count
            kwargs = {}
            if reply_to is not None:
                kwargs["reply_to"] = reply_to
            chunks = [text[k:k + 4000] for k in range(0, len(text), 4000)] or [text]
            first_id = None
            for chunk in chunks:
                sent = _call_with_retries(
                    client, lambda c=chunk: client.send_message(destination_chat, c, **kwargs), "send_text")
                if first_id is None and sent:
                    first_id = sent.id
            cloned_ids.add(msg_id)
            cloned_count += 1
            _save_resume_progress()
            return first_id

        def _ffmpeg_to_streaming(input_path, output_path, msg_id, duration=None):
            if not os.path.exists(input_path):
                return False

            if not shutil.which("ffmpeg"):
                tqdm.write(f"  FFmpeg nao encontrado, enviando video original msg {msg_id}")
                return False

            tqdm.write(f"  Processando video msg {msg_id} (ffmpeg)...")

            cmd = [
                "ffmpeg", "-y", "-i", input_path,
                "-c:v", "libx264", "-profile:v", "baseline", "-level", "3.0",
                "-pix_fmt", "yuv420p",
                "-vf", "scale='min(1280,iw)':'min(720,ih)':force_original_aspect_ratio=decrease",
                "-r", "30",
                "-crf", "23", "-preset", "fast",
                "-c:a", "aac", "-b:a", "128k", "-ac", "2",
                "-movflags", "+faststart",
                output_path
            ]

            proc = None
            try:
                proc = subprocess.Popen(cmd, stderr=subprocess.PIPE,
                                        universal_newlines=True, bufsize=1)
            except FileNotFoundError:
                tqdm.write(f"  FFmpeg nao encontrado, enviando original msg {msg_id}")
                return False
            killer = threading.Timer(FFMPEG_TIMEOUT, proc.kill)
            killer.daemon = True
            killer.start()
            time_pattern = re.compile(r"time=(\d+):(\d+):(\d+\.\d+)")

            total_sec = None
            if duration is not None:
                total_sec = duration

            for line in proc.stderr:
                match = time_pattern.search(line)
                if match:
                    h, m, s = int(match.group(1)), int(match.group(2)), float(match.group(3))
                    current_sec = h * 3600 + m * 60 + s
                    if total_sec is None:
                        total_sec = current_sec
                    pct = (current_sec / total_sec * 100) if total_sec > 0 else 0
                    progress.set_description(
                        f"Msg {msg_id} ffmpeg {pct:.0f}%"
                    )

            proc.wait()
            killer.cancel()
            if proc.returncode != 0:
                tqdm.write(f"  FFmpeg falhou na msg {msg_id}, enviando original")
                return False
            return True

        def _download_sync(client_instance, media_obj, filepath, msg_id, media_type):
            dl_start = time.time()

            def dl_cb(current, total):
                elapsed = time.time() - dl_start or 0.001
                speed = current / elapsed
                pct = current / total * 100 if total else 0
                progress.set_description(
                    f"Msg {msg_id} {pct:.0f}% ({fmt_size(current)}/{fmt_size(total)})"
                    f" {fmt_size(speed)}/s"
                )

            client_instance.download_media(media_obj, file=filepath,
                                           progress_callback=dl_cb)

        def _upload(path, media_type, text, msg_id, reply_to=None):
            nonlocal cloned_count
            if not os.path.exists(path):
                return None
            file_sz = fmt_size(os.path.getsize(path))
            tqdm.write(f"  Enviando msg {msg_id} ({file_sz})...")

            up_start = time.time()

            def up_cb(current, total):
                elapsed = time.time() - up_start or 0.001
                speed = current / elapsed
                pct = current / total * 100 if total else 0
                progress.set_description(
                    f"Msg {msg_id} {pct:.0f}% ({fmt_size(current)}/{fmt_size(total)})"
                    f" {fmt_size(speed)}/s"
                )

            kwargs = {"caption": text, "progress_callback": up_cb} if text else {"progress_callback": up_cb}
            if media_type == "video":
                kwargs["supports_streaming"] = True
            if reply_to is not None:
                kwargs["reply_to"] = reply_to
            sent = _call_with_retries(
                client, lambda: client.send_file(destination_chat, path, **kwargs), "upload", attempts=6)
            cloned_ids.add(msg_id)
            cloned_count += 1
            _save_resume_progress()
            tqdm.write(f"  Msg {msg_id} enviada ({file_sz})")
            return sent.id if sent else None

        def _send_anonymous(msg, reply_to=None):
            """Envia mensagem anonimamente (sem forward) reaproveitando referência da mídia."""
            kwargs = {}
            if reply_to is not None:
                kwargs["reply_to"] = reply_to
            text_content = _get_msg_text(msg)

            try:
                if msg.photo and "photo" in content_types:
                    kwargs["caption"] = text_content
                    sent = client.send_file(destination_chat, msg.photo, **kwargs)
                elif msg.document and _has_media(msg, content_types):
                    kwargs["caption"] = text_content
                    if msg.video:
                        kwargs["supports_streaming"] = True
                    sent = client.send_file(destination_chat, msg.document, **kwargs)
                elif text_content:
                    sent = client.send_message(destination_chat, text_content, **kwargs)
                else:
                    return None

                if sent:
                    nonlocal cloned_count
                    cloned_ids.add(msg.id)
                    cloned_count += 1
                    _save_resume_progress()
                    return sent.id
            except RPCError as e:
                err = str(e).lower()
                if "protected" in err or "restricted" in err or "noforwards" in err:
                    nonlocal chat_protected
                    chat_protected = True
                    tqdm.write(f"  Msg {msg.id}: proteção detectada no envio, baixando midia localmente")
                else:
                    raise
            except FloodWaitError:
                raise
            except Exception:
                raise
            return None

        # ================================================================
        # V11: renovação de referências, retries, disjuntor de falhas
        # ================================================================
        def _publish_status():
            STATUS.update(cloned=cloned_count, failed=failed_count, skipped=skipped_count,
                          run_failed=run_failed, last_activity=time.time())

        _HOOK[0] = _publish_status

        def _note_success():
            nonlocal consecutive_failures, breaker_trips, succ_since_trip
            consecutive_failures = 0
            succ_since_trip += 1
            if succ_since_trip >= 50:
                breaker_trips = 0

        def _note_failure(msg_id):
            nonlocal consecutive_failures, breaker_trips, succ_since_trip, run_failed
            run_failed += 1
            consecutive_failures += 1
            succ_since_trip = 0
            _publish_status()
            if consecutive_failures >= FAIL_BREAKER:
                breaker_trips += 1
                _save_resume_now()
                if breaker_trips > 3:
                    raise BreakerTripped(f"{FAIL_BREAKER} falhas seguidas repetidas {breaker_trips}x — a reiniciar a execução")
                wait = 60 * breaker_trips
                print(f"  ⚠️ {FAIL_BREAKER} falhas seguidas — pausa de {wait}s, reconexão e renovação de referências ({breaker_trips}/3)")
                _ensure_connected(client)
                _sleep(wait)
                _rf["ts"] = 0
                consecutive_failures = 0

        def _fetch_messages(ids):
            """Pede as mensagens outra vez ao Telegram: devolve objetos com referências de ficheiro NOVAS."""
            try:
                res = _call_with_retries(
                    client, lambda: client.get_messages(origin_chat, ids=list(ids)), "get_messages", attempts=5)
            except FatalSessionError:
                raise
            except Exception as e:
                logging.error(f"Falha ao renovar mensagens {list(ids)[:3]}...: {e}")
                return []
            if res is None:
                return []
            if not isinstance(res, list):
                res = [res]
            return [m for m in res if m is not None]

        _rf = {"ts": time.time()}

        def _needs_refresh(i):
            return i % REFRESH_EVERY_N == 0 or (time.time() - _rf["ts"]) > REFRESH_MAX_AGE

        def _refresh_window(msgs, i):
            _rf["ts"] = time.time()
            window = msgs[i:i + REFRESH_EVERY_N]
            ids = [m.id for m in window if m.id not in cloned_ids and getattr(m, "media", None)]
            if not ids:
                return
            by_id = {m.id: m for m in _fetch_messages(ids)}
            for k in range(i, min(i + REFRESH_EVERY_N, len(msgs))):
                fresh = by_id.get(msgs[k].id)
                if fresh is not None:
                    msgs[k] = fresh
            STATUS["refreshes"] = STATUS.get("refreshes", 0) + 1

        def _download_robust(media_obj, filepath, msg_id, media_type):
            if msg_id in prefetched and os.path.exists(filepath):
                expected = getattr(media_obj, "size", None)
                if not expected or os.path.getsize(filepath) >= expected:
                    prefetched.discard(msg_id)
                    tqdm.write(f"  Msg {msg_id}: já descarregada em segundo plano")
                    return
            _ensure_disk_space(getattr(media_obj, "size", 0) or 0)
            for _ in range(3):
                try:
                    _call_with_retries(
                        client, lambda: _download_sync(client, media_obj, filepath, msg_id, media_type),
                        "download", attempts=4)
                    return
                except FILE_REF_ERRORS:
                    fresh = _fetch_messages([msg_id])
                    if not fresh:
                        raise
                    _, new_obj = _get_media(fresh[0], content_types)
                    if new_obj is None:
                        raise
                    media_obj = new_obj
            raise RuntimeError("Falha a descarregar mesmo após renovar referências")

        def _send_anonymous_safe(message, reply_to):
            """Devolve (resultado, id). resultado: ok | skipped | protected | fallback | failed"""
            msg = message
            ref_fixes = 0
            for attempt in range(1, MAX_SEND_ATTEMPTS + 1):
                _check_cancel()
                _gate()
                try:
                    sid = _send_anonymous(msg, reply_to)
                    if sid is not None:
                        return "ok", sid
                    return ("protected" if chat_protected else "skipped"), None
                except FloodWaitError as e:
                    _on_flood(e.seconds, kind="send", err=e)
                except FILE_REF_ERRORS:
                    ref_fixes += 1
                    if ref_fixes > 2:
                        return "fallback", None
                    tqdm.write(f"  🔄 Msg {msg.id}: referência de ficheiro expirada — a renovar ({ref_fixes}/2)")
                    fresh = _fetch_messages([msg.id])
                    if not fresh:
                        return "fallback", None
                    msg = fresh[0]
                except FATAL_AUTH_ERRORS as e:
                    raise FatalSessionError(f"{type(e).__name__}: {e}") from e
                except AuthKeyDuplicatedError:
                    print("  🔌 Sessão em uso noutro sítio — a esperar 60s")
                    _sleep(60)
                except (ServerError, TimedOutError):
                    _sleep(min(10 * attempt, 90))
                except RPCError as e:
                    up = str(e).upper()
                    anchor = topic_map.get(0)
                    if ("MESSAGE_ID_INVALID" in up or "REPLY" in up) and anchor and reply_to != anchor:
                        tqdm.write(f"  Msg {msg.id}: resposta inválida, a usar a âncora dos comentários")
                        reply_to = anchor
                        continue
                    tqdm.write(f"  Erro RPC msg {msg.id}: {e}")
                    logging.error(f"Erro RPC msg {msg.id}: {e}")
                    return "failed", None
                except NET_ERRORS as e:
                    STATUS["last_error"] = f"{type(e).__name__}: {e}"
                    tqdm.write(f"  🔌 Ligação instável ({type(e).__name__}); a reconectar...")
                    _sleep(min(5 * attempt, 60))
                    _ensure_connected(client)
            return "failed", None

        # ================================================================
        # V12: lote de até 100 msgs (encaminhar sem autor) para os comentários
        # ================================================================
        bf = BatchForwarder(client, origin_chat, destination_chat)
        GATE[0] = bf.budget      # a partir daqui o 1 a 1 usa o mesmo orçamento do lote
        STATUS.update(batch_on=bf.enabled, batch_size=bf.size, batches=0, batch_sent=0)
        print(f"[V12] ritmo: mídia {MEDIA_DELAY}s, texto {TEXT_DELAY}s (abranda sozinho após FloodWait)")
        if bf.enabled:
            print(f"[V12-LOTE] modo lote EXPERIMENTAL ativo (até {BATCH_SIZE} msgs/lote)")
        if bf.enabled and chat_protected:
            print("[V12-LOTE] origem com conteúdo PROTEGIDO: o Telegram proíbe encaminhar — "
                  "vai usar download + reenvio (1 a 1).")
        _dbg_left = [6]

        def _why_not(m):
            if m.id in cloned_ids:
                return "já clonada"
            if not _batchable(m):
                return "sem texto, ou mídia de tipo não escolhido"
            return "resposta a msg já clonada (mantém o reply)"
        batch_no_try = [0]   # índice (no lote atual) até onde não vale a pena tentar de novo

        def _batchable(m):
            mt, mo = _get_media(m, content_types)
            if mo is not None:
                return True
            media = getattr(m, "media", None)
            if media is not None and not isinstance(media, MessageMediaWebPage):
                return False   # mídia de tipo não escolhido/enquete/etc.: segue o fluxo normal
            return bool(_get_msg_text(m).strip())

        def _real_reply_target(m):
            rt = getattr(m, "reply_to", None)
            tid = getattr(rt, "reply_to_msg_id", None) if rt else None
            if not tid:
                return None
            if getattr(rt, "forum_topic", False) and getattr(rt, "reply_to_top_id", None) is None:
                return None    # mensagem simples dentro de um tópico, não é resposta
            if source_topic_id is not None and tid == source_topic_id:
                return None
            return tid

        def _trim_album(chunk, nxt):
            """Não corta um álbum ao meio entre dois lotes."""
            gid = getattr(chunk[-1], "grouped_id", None)
            if not gid or not nxt or getattr(nxt[0], "grouped_id", None) != gid:
                return chunk
            k = len(chunk)
            while k > 0 and getattr(chunk[k - 1], "grouped_id", None) == gid:
                k -= 1
            return chunk[:k] if k > 0 else chunk

        def _forward_run(msgs, start, anchor):
            """Encaminha o trecho contíguo elegível a partir de `start`.
            Devolve o índice seguinte ao último encaminhado (== start se nada foi feito)."""
            nonlocal cloned_count, chat_protected
            run, run_ids, j = [], set(), start
            while j < len(msgs):
                m = msgs[j]
                if m.id in cloned_ids or not _batchable(m):
                    break
                tgt = _real_reply_target(m)
                if BATCH_KEEP_REPLIES and tgt and (tgt in msg_id_map or tgt in run_ids):
                    break      # resposta a uma msg clonada: vai 1 a 1 para manter o reply
                run.append(m)
                run_ids.add(m.id)
                j += 1
            if len(run) < 2:
                if _dbg_left[0] > 0:
                    _dbg_left[0] -= 1
                    tqdm.write(f"  [lote] msg {msgs[start].id} vai 1 a 1: {_why_not(msgs[start])}")
                batch_no_try[0] = start + max(1, len(run))
                return start
            pos = 0
            retry_later = False
            while pos < len(run):
                _check_cancel()
                _wait_if_paused()
                if not bf.ready():
                    retry_later = True      # sem quota/ritmo agora: o resto vai 1 a 1 e o lote volta depois
                    break
                n = min(bf.chunk_size(), bf.budget.allowance())
                chunk = _trim_album(run[pos:pos + n], run[pos + n:pos + n + 1])
                try:
                    sent = bf.forward([m.id for m in chunk], anchor)
                except BatchUnavailable as e:
                    if e.protected:
                        chat_protected = True
                    retry_later = e.flood
                    if not e.flood:
                        tqdm.write(f"  Lote não aplicado ({e.reason}); segue 1 a 1.")
                    break
                for m, sm in zip(chunk, sent):
                    cloned_ids.add(m.id)
                    cloned_count += 1
                    if sm is not None:
                        msg_id_map[m.id] = sm.id
                pos += len(chunk)
                progress.update(len(chunk))
                _save_resume_progress()
                _save_resume_now()      # guarda logo: evita duplicar lotes se o container reiniciar
                tqdm.write(f"  📦 Lote de {len(chunk)} msgs encaminhado ({bf.sent_total} no total, lote={bf.size}, "
                           f"quota {int(bf.budget.quota)}/h)")
            if pos < len(run) and not retry_later:
                batch_no_try[0] = start + len(run)
            return start + pos

        # ================================================================
        # LOOP PRINCIPAL: processa por lotes (topicos)
        # ================================================================

        try:
            for batch_name, batch_reply_to, batch_msgs in batches:
                if batch_name:
                    tqdm.write(f"\n--- Lote: {batch_name} (reply_to={batch_reply_to}) ---")

                batch_skip_until = 0
                batch_no_try[0] = 0
                for i, message in enumerate(batch_msgs):
                    _check_cancel()
                    _wait_if_paused()
                    if i < batch_skip_until:
                        continue      # já encaminhada em lote
                    msg_id = message.id

                    # Pula mensagem ja clonada (retomada)
                    if msg_id in cloned_ids:
                        progress.update(1)
                        continue

                    # V12: tenta encaminhar em lote (até 100) antes do envio 1 a 1
                    if bf.enabled and not chat_protected and i >= batch_no_try[0] and bf.ready():
                        _anchor = batch_reply_to if batch_reply_to is not None else topic_map.get(0)
                        if _anchor is not None:
                            _nxt = _forward_run(batch_msgs, i, _anchor)
                            if _nxt > i:
                                batch_skip_until = _nxt
                                continue

                    if _needs_refresh(i):
                        _refresh_window(batch_msgs, i)
                        message = batch_msgs[i]
                    msg_id = message.id

                    temp_filepath = None
                    ffmpeg_out = None
                    text_content = _get_msg_text(message)

                    # Usa a publicação como âncora dos comentários e preserva replies internos
                    # quando a mensagem de origem responde a outra já clonada.
                    if batch_reply_to is not None:
                        reply_to = batch_reply_to
                        rt = getattr(message, 'reply_to', None)
                        reply_msg_id = getattr(rt, 'reply_to_msg_id', None) if rt else None
                        if reply_msg_id and reply_msg_id in msg_id_map:
                            reply_to = msg_id_map[reply_msg_id]
                            tqdm.write(f"  [reply] msg {msg_id} responde a {reply_msg_id} → reply_to={reply_to}")
                    else:
                        # No modo comentários, nenhuma mensagem pode sair solta no grupo.
                        reply_to = topic_map.get(0)

                    try:
                        media_type, media_obj = None, None
                        if "photo" in content_types and message.photo:
                            media_type, media_obj = "photo", message.photo
                        elif "video" in content_types and message.video:
                            media_type, media_obj = "video", message.video
                        elif "audio" in content_types and message.audio:
                            media_type, media_obj = "audio", message.audio
                        elif "document" in content_types and message.document:
                            media_type, media_obj = "document", message.document
                        elif "sticker" in content_types and message.sticker:
                            media_type, media_obj = "sticker", message.sticker

                        # Mensagens de criação/serviço de tópico podem aparecer
                        # no resultado de messages.search mesmo sem texto ou mídia.
                        # Nunca tente enviar uma mensagem vazia: SendMessageRequest
                        # retorna "Empty or invalid UTF-8-message was sent".
                        if not text_content.strip() and not media_obj:
                            skipped_count += 1
                            tqdm.write(f"  Msg {msg_id}: sem texto/mídia, ignorada.")
                            progress.update(1)
                            continue

                        # ----------------------------------------------------------
                        # ESTRATÉGIA A: Chat NÃO protegido → envio anônimo (rápido)
                        # V11: com renovação de referências; se falhar, cai para
                        # download+reupload SÓ desta mensagem (sem marcar o chat como protegido)
                        # ----------------------------------------------------------
                        if not chat_protected:
                            outcome, sent_id = _send_anonymous_safe(message, reply_to)
                            if outcome == "fallback":
                                tqdm.write(f"  Msg {msg_id}: a descarregar e reenviar (alternativa)")
                            elif outcome != "protected":
                                if outcome == "ok":
                                    msg_id_map[msg_id] = sent_id
                                    if media_obj is not None:
                                        _pf = os.path.join(TEMP_DIR, f"{origin_chat}_{msg_id}{ext_map.get(media_type, '')}")
                                        prefetched.discard(msg_id)
                                        if os.path.exists(_pf):
                                            os.remove(_pf)
                                    _sleep(_delay(bool(media_obj)))
                                elif outcome == "skipped":
                                    skipped_count += 1
                                else:
                                    failed_count += 1
                                    _note_failure(msg_id)
                                progress.update(1)
                                continue

                        # ----------------------------------------------------------
                        # ESTRATÉGIA B: Chat protegido → download + reupload
                        # ----------------------------------------------------------

                        if media_obj is not None:
                            ext = ext_map.get(media_type, "")
                            filename = f"{origin_chat}_{msg_id}{ext}"
                            temp_filepath = os.path.join(TEMP_DIR, filename)

                            tqdm.write(f"  Baixando msg {msg_id} ({media_type})...")

                            try:
                                _download_robust(media_obj, temp_filepath, msg_id, media_type)
                            except FloodWaitError as e:
                                tqdm.write(f"  FloodWait {e.seconds}s download msg {msg_id}")
                                _sleep(e.seconds, flood=True)
                                try:
                                    _download_robust(media_obj, temp_filepath, msg_id, media_type)
                                except Exception:
                                    failed_count += 1
                                    _note_failure(msg_id)
                                    if text_content:
                                        tqdm.write(f"  Falha download, enviando texto msg {msg_id}")
                                        sent_id = _send_text(msg_id, text_content, reply_to)
                                        if sent_id:
                                            msg_id_map[msg_id] = sent_id
                                    else:
                                        skipped_count += 1
                                    progress.update(1)
                                    if temp_filepath and os.path.exists(temp_filepath):
                                        os.remove(temp_filepath)
                                    continue
                            except Exception as dl_err:
                                err = str(dl_err).lower()
                                if "protected" in err or "restricted" in err or "noforwards" in err:
                                    chat_protected = True
                                    tqdm.write(f"  Download msg {msg_id} bloqueado (protegido)")
                                else:
                                    tqdm.write(f"  Erro download msg {msg_id}: {dl_err}")
                                    logging.error(f"Erro download msg {msg_id}: {dl_err}")

                                if media_type == "sticker":
                                    skipped_count += 1
                                elif text_content:
                                    sent_id = _send_text(msg_id, text_content, reply_to)
                                    if sent_id:
                                        msg_id_map[msg_id] = sent_id
                                    tqdm.write(f"  Texto msg {msg_id} enviado (fallback)")
                                else:
                                    skipped_count += 1
                                progress.update(1)
                                if temp_filepath and os.path.exists(temp_filepath):
                                    os.remove(temp_filepath)
                                continue

                            # -- FFMPEG: otimiza video para streaming --
                            upload_path = temp_filepath
                            ffmpeg_out = None
                            if media_type == "video" and os.path.exists(temp_filepath):
                                ffmpeg_out = temp_filepath + ".stream.mp4"
                                if _ffmpeg_to_streaming(temp_filepath, ffmpeg_out, msg_id):
                                    upload_path = ffmpeg_out
                                else:
                                    if os.path.exists(ffmpeg_out):
                                        os.remove(ffmpeg_out)
                                    ffmpeg_out = None

                            # -- PIPELINE: sobe a midia atual enquanto baixa a proxima em background --
                            next_media_idx = None
                            for j in range(i + 1, len(batch_msgs)):
                                nm = batch_msgs[j]
                                if _has_media(nm, content_types):
                                    next_media_idx = j
                                    break

                            if next_media_idx is not None:
                                nm = batch_msgs[next_media_idx]
                                nm_text = _get_msg_text(nm)
                                nm_mt, nm_mo = _get_media(nm, content_types)
                                nm_ext = ext_map.get(nm_mt, "")
                                nm_fp = os.path.join(TEMP_DIR, f"{origin_chat}_{nm.id}{nm_ext}")

                                tqdm.write(f"  [bg] Baixando proxima msg {nm.id} ({nm_mt})...")

                                def _bg_download(mo=nm_mo, fp=nm_fp, mid=nm.id, mt=nm_mt,
                                                 ss=session_str, aid=api_id, ah=api_hash):
                                    import asyncio
                                    loop = asyncio.new_event_loop()
                                    asyncio.set_event_loop(loop)
                                    bg = TelegramClient(StringSession(ss), aid, ah)
                                    bg.connect()
                                    try:
                                        _download_sync(bg, mo, fp, mid, mt)
                                    finally:
                                        bg.disconnect()
                                        loop.close()

                                next_dl_future = executor.submit(_bg_download)
                                next_dl_info = (nm_fp, nm_mt, nm_text, nm.id)

                            sent_id = _upload(upload_path, media_type, text_content, msg_id, reply_to)
                            if sent_id:
                                msg_id_map[msg_id] = sent_id
                                os.remove(upload_path)
                                _sleep(_delay(True))
                            if ffmpeg_out and os.path.exists(ffmpeg_out):
                                os.remove(ffmpeg_out)
                            progress.update(1)

                            # Aguarda o download em background da proxima midia
                            if next_dl_future is not None:
                                try:
                                    next_dl_future.result(timeout=1800)
                                    if next_dl_info:
                                        prefetched.add(next_dl_info[3])
                                except Exception as bg_err:
                                    tqdm.write(f"  Erro download bg: {bg_err}")
                                    if next_dl_info:
                                        fp = next_dl_info[0]
                                        if fp and os.path.exists(fp):
                                            os.remove(fp)
                                finally:
                                    next_dl_future = None
                                    next_dl_info = None

                        elif text_content:
                            sent_id = _send_text(msg_id, text_content, reply_to)
                            if sent_id:
                                msg_id_map[msg_id] = sent_id
                            progress.update(1)
                            _sleep(_delay(False))
                        else:
                            skipped_count += 1
                            progress.update(1)

                    except FloodWaitError as e:
                        _on_flood(e.seconds, kind="send", err=e)
                        failed_count += 1
                        _note_failure(msg_id)
                        progress.update(1)
                    except RPCError as e:
                        if isinstance(e, FATAL_AUTH_ERRORS):
                            raise FatalSessionError(f"{type(e).__name__}: {e}") from e
                        err = str(e).lower()
                        if "protected" in err or "restricted" in err or "noforwards" in err:
                            chat_protected = True
                            if text_content:
                                try:
                                    sent_id = _send_text(msg_id, text_content, reply_to)
                                    if sent_id:
                                        msg_id_map[msg_id] = sent_id
                                    tqdm.write(f"  Msg {msg_id}: midia protegida, texto enviado")
                                except Exception:
                                    failed_count += 1
                                    _note_failure(msg_id)
                            else:
                                skipped_count += 1
                        else:
                            tqdm.write(f"  Erro RPC msg {msg_id}: {e}")
                            logging.error(f"Erro RPC msg {msg_id}: {e}")
                            failed_count += 1
                            _note_failure(msg_id)
                        progress.update(1)
                    except Exception as e:
                        if isinstance(e, (FatalSessionError, BreakerTripped)):
                            raise
                        tqdm.write(f"  Erro msg {msg_id}: {e}")
                        logging.error(f"Erro inesperado msg {msg_id}: {e}")
                        failed_count += 1
                        _note_failure(msg_id)
                        progress.update(1)
                    finally:
                        if temp_filepath and os.path.exists(temp_filepath):
                            os.remove(temp_filepath)
                        if ffmpeg_out and os.path.exists(ffmpeg_out):
                            os.remove(ffmpeg_out)

        except KeyboardInterrupt:
            tqdm.write(f"\n{Fore.YELLOW}Interrompido pelo usuario.{Style.RESET_ALL}")
            save_resume({
                "origin_chat": origin_chat,
                "destination_chat": destination_chat,
                "chat_type": chat_info["type"],
                "origin_title": chat_info["title"],
                "source_topic_id": source_topic_id,
                "source_topic_title": source_topic_title,
                "source_topic_anchor": source_topic_anchor,
                "topic_map": topic_map,
                "cloned_msg_ids": cloned_ids,
                "total_msgs": total_messages,
                "skipped_count": skipped_count,
                "cloned_count": cloned_count,
                "failed_count": failed_count,
                "content_types": content_types,
                "destination_topic_title": selected_topic_title,
                "destination_mode": "forum_topic",
                "destination_post_id": destination_post_id,
            })
            print(f"\n{Fore.CYAN}Progresso salvo. Para retomar, execute novamente.{Style.RESET_ALL}")
            print(f"  Mensagens clonadas: {cloned_count}")
            print(f"  Falhas: {failed_count}")
            STATUS["phase"] = "finished"
            client.disconnect()
            executor.shutdown(wait=False)
            return {"status": "cancelled", "cloned": cloned_count, "failed": failed_count,
                    "run_failed": run_failed, "skipped": skipped_count, "total": total_messages}
        except Exception:
            # Qualquer erro inesperado: guarda o progresso e desliga limpo antes de subir ao supervisor.
            try:
                _save_resume_now()
            except Exception:
                pass
            try:
                client.disconnect()
            except Exception:
                pass
            executor.shutdown(wait=False)
            raise

    # ================================================================
    # PASSO 7: Resumo final e menu
    STATUS["phase"] = "finishing"
    # ================================================================

    # Salva estado final antes do menu
    save_resume({
        "origin_chat": origin_chat,
        "destination_chat": destination_chat,
        "chat_type": chat_info["type"],
        "origin_title": chat_info["title"],
        "source_topic_id": source_topic_id,
        "source_topic_title": source_topic_title,
        "source_topic_anchor": source_topic_anchor,
        "topic_map": topic_map,
        "cloned_msg_ids": cloned_ids,
        "total_msgs": total_messages,
        "skipped_count": skipped_count,
        "cloned_count": cloned_count,
        "failed_count": failed_count,
        "content_types": content_types,
        "destination_topic_title": selected_topic_title,
        "destination_mode": "forum_topic",
        "destination_post_id": destination_post_id,
    })

    if chat_protected:
        print(f"\n{Fore.YELLOW}Atenção: o chat de origem possui proteção de conteúdo ativada.")
        print("Apenas textos e legendas foram clonados. Mídias não puderam ser baixadas.{Style.RESET_ALL}")

    if menu and (menu_id not in cloned_ids):
        print("\nAdicionando menu ao tópico de destino...")
        menu_kwargs = {}
        if topic_map.get(0):
            menu_kwargs["reply_to"] = topic_map[0]
        client.send_message(destination_chat, menu, **menu_kwargs)
        cloned_ids.add(menu_id)
        cloned_count += 1
        print("Menu adicionado com sucesso!")
    elif menu:
        print("Menu já estava entre as mensagens clonadas, não foi adicionado novamente.")
    else:
        print("Nenhum menu encontrado para adicionar ao chat clonado.")

    # Resumo final
    if failed_count > 0:
        print(f"\n{Fore.YELLOW}Clonagem concluída com falhas.{Style.RESET_ALL}\n")
    elif cloned_count == 0:
        print(f"\n{Fore.YELLOW}Nenhuma mensagem foi clonada.{Style.RESET_ALL}\n")
    else:
        print(f"\n{Fore.GREEN}Clonagem concluída com sucesso!{Style.RESET_ALL}\n")
    print(f"  Mensagens clonadas: {cloned_count}")
    print(f"  Mensagens puladas (serviço/sem conteúdo): {skipped_count}")
    if failed_count > 0:
        print(f"  {Fore.RED}Mensagens com falha: {failed_count}{Style.RESET_ALL}")
        print(f"  {Fore.YELLOW}A clonagem NÃO foi considerada totalmente concluída.{Style.RESET_ALL}")
    if msg_id_map:
        print(f"  Replies preservados: {len(msg_id_map)}")
    if bf.batches:
        print(f"  Encaminhadas em lote: {bf.sent_total} msgs em {bf.batches} lote(s)")
    print(f"\nID do Destino: {destination_chat}")
    try:
        dest_entity_final = client.get_entity(destination_chat)
        dest_title_final = getattr(dest_entity_final, "title", str(destination_chat))
    except Exception:
        dest_title_final = str(destination_chat)
    print(f"Nome do destino: {dest_title_final}")
    print(f"Tópico de destino: {selected_topic_title or 'destino'}")
    print(f"Origem: {chat_info['title']} ({chat_info['type_label']})")

    # Clone completo — mantém resume para futuras execuções incrementais
    print(f"\n{Fore.CYAN}Estado salvo. Execute novamente para clonar apenas novas mensagens.{Style.RESET_ALL}")

    # Cleanup
    if not run_failed:
        _READ_CACHE.clear()
    client.disconnect()
    executor.shutdown(wait=False)
    STATUS["phase"] = "finished"
    return {"status": "done", "cloned": cloned_count, "failed": failed_count,
            "run_failed": run_failed, "skipped": skipped_count, "total": total_messages}

# Inicia o script
if __name__ == "__main__":
    main()
