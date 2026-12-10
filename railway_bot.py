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
from pathlib import Path
from concurrent.futures import TimeoutError as FutureTimeout

from telegram import Update
from telegram.ext import Application, CommandHandler, MessageHandler, ContextTypes, filters
from telethon.sync import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError
from tqdm import tqdm as real_tqdm

BASE_DIR = Path(__file__).resolve().parent
SCRIPT_PATH = BASE_DIR / "clonecat_forum_comentarios_v10.py"
DATA_DIR = Path("/data") if Path("/data").is_dir() else (BASE_DIR / "railway_data")
DATA_DIR.mkdir(parents=True, exist_ok=True)
OWNER_FILE = DATA_DIR / "owner.json"
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()

ACTIVE = {}
ACTIVE_LOCK = threading.Lock()

if not BOT_TOKEN:
    raise RuntimeError("A variável BOT_TOKEN não foi configurada no Railway.")


def clean_text(value: str) -> str:
    value = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", value)
    value = value.replace("\r", "\n")
    return value.strip()


class TelegramStream:
    """Redireciona prints do CloneCat para mensagens do Telegram."""
    def __init__(self, bot, chat_id, loop):
        self.bot = bot
        self.chat_id = chat_id
        self.loop = loop
        self.buffer = ""
        self.lock = threading.Lock()

    def writable(self):
        return True

    def write(self, data):
        if not data:
            return 0
        with self.lock:
            self.buffer += str(data)
            while "\n" in self.buffer:
                line, self.buffer = self.buffer.split("\n", 1)
                self._emit(line)
        return len(data)

    def flush(self):
        with self.lock:
            if self.buffer.strip():
                self._emit(self.buffer)
            self.buffer = ""

    def _emit(self, line):
        line = clean_text(line)
        if not line:
            return
        # Evita despejar barras de progresso e mensagens excessivamente longas.
        if len(line) > 3500:
            line = line[:3450] + " … [texto reduzido]"
        future = asyncio.run_coroutine_threadsafe(
            self.bot.send_message(chat_id=self.chat_id, text=line), self.loop
        )
        try:
            future.result(timeout=25)
        except Exception:
            logging.exception("Falha ao enviar saída do CloneCat para o Telegram")


def bot_input_factory(bot, chat_id, loop, answers, cancel_event):
    def bot_input(prompt=""):
        prompt = clean_text(str(prompt)) or "Responde à pergunta seguinte:"
        future = asyncio.run_coroutine_threadsafe(
            bot.send_message(chat_id=chat_id, text=prompt[:3900]), loop
        )
        future.result(timeout=30)
        try:
            answer = answers.get(timeout=900)
        except queue.Empty:
            raise TimeoutError("Tempo de espera esgotado. Envia /start para iniciar novamente.")
        if answer is None:
            cancel_event.set()
            raise KeyboardInterrupt
        return str(answer).strip()
    return bot_input


def login_from_chat(bot, chat_id, loop, answers, cancel_event):
    ask = bot_input_factory(bot, chat_id, loop, answers, cancel_event)
    api_id_text = ask("🔐 Configuração da conta Telegram\n\nEnvia o teu API ID:")
    api_hash = ask("Agora envia o teu API Hash:")
    phone = ask("Envia o número de telefone da conta, incluindo o indicativo (ex.: +258...):")
    try:
        api_id = int(api_id_text)
    except ValueError:
        raise ValueError("API ID inválido. Deve ser um número inteiro.")
    if not api_hash or not phone:
        raise ValueError("API Hash ou número de telefone vazio.")

    client = TelegramClient(StringSession(), api_id, api_hash,
                            connection_retries=5, request_retries=5)
    try:
        client.connect()
        if not client.is_user_authorized():
            sent = client.send_code_request(phone)
            code = ask("📩 Envia o código de autenticação recebido no Telegram/SMS. Não partilhes esse código com mais ninguém:")
            try:
                client.sign_in(phone=phone, code=code, phone_code_hash=sent.phone_code_hash)
            except SessionPasswordNeededError:
                password = ask("🔒 A verificação em duas etapas está ativa. Envia a palavra-passe da tua conta:")
                client.sign_in(password=password)
        if not client.is_user_authorized():
            raise RuntimeError("Não foi possível autenticar a conta Telegram.")
        session_string = client.session.save()
        return api_id, api_hash, session_string
    finally:
        client.disconnect()


def run_clonecat(bot, chat_id, loop, answers, cancel_event):
    old_input = builtins.input
    old_print = builtins.print
    stream = TelegramStream(bot, chat_id, loop)
    worker_ident = threading.get_ident()
    try:
        builtins.input = bot_input_factory(bot, chat_id, loop, answers, cancel_event)

        def routed_print(*args, **kwargs):
            if threading.get_ident() != worker_ident:
                return old_print(*args, **kwargs)
            sep = kwargs.get("sep", " ")
            end = kwargs.get("end", "\n")
            stream.write(sep.join(str(arg) for arg in args) + end)

        builtins.print = routed_print
        api_id, api_hash, session_string = login_from_chat(bot, chat_id, loop, answers, cancel_event)
        os.environ["CLONECAT_API_ID"] = str(api_id)
        os.environ["CLONECAT_API_HASH"] = api_hash
        os.environ["CLONECAT_SESSION_STRING"] = session_string

        import importlib.util
        spec = importlib.util.spec_from_file_location("clonecat_v10", SCRIPT_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.CANCEL_EVENT = cancel_event

        def quiet_tqdm(*args, **kwargs):
            kwargs["disable"] = True
            return real_tqdm(*args, **kwargs)
        quiet_tqdm.write = lambda message, *a, **k: stream.write(str(message) + "\n")
        module.tqdm = quiet_tqdm

        stream.write("\n✅ Conta autenticada. CloneCat V10 iniciado.\n")
        module.main()
        stream.write("\n🏁 Execução do CloneCat terminada.\n")
    except KeyboardInterrupt:
        stream.write("\n⏹️ Operação cancelada. Se a clonagem já tinha começado, o progresso foi salvo quando possível.\n")
    except BaseException as exc:
        stream.write(f"\n❌ Erro: {type(exc).__name__}: {exc}\n")
        logging.error("Erro no job do utilizador %s: %s\n%s", chat_id, exc, traceback.format_exc())
    finally:
        stream.flush()
        builtins.input = old_input
        builtins.print = old_print
        for key in ("CLONECAT_API_ID", "CLONECAT_API_HASH", "CLONECAT_SESSION_STRING"):
            os.environ.pop(key, None)
        with ACTIVE_LOCK:
            ACTIVE.pop(chat_id, None)
        asyncio.run_coroutine_threadsafe(
            bot.send_message(chat_id=chat_id, text="O terminal está livre. Envia /start para iniciar outra operação."),
            loop
        )


def read_owner():
    if not OWNER_FILE.exists():
        return None
    try:
        return int(json.loads(OWNER_FILE.read_text()).get("telegram_user_id"))
    except Exception:
        return None


def claim_owner(user_id):
    if OWNER_FILE.exists():
        return read_owner() == user_id
    tmp = OWNER_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps({"telegram_user_id": user_id, "claimed_at": int(time.time())}))
    try:
        tmp.replace(OWNER_FILE)
    except Exception:
        return read_owner() == user_id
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
    with ACTIVE_LOCK:
        if chat_id in ACTIVE:
            await update.effective_message.reply_text("Já existe uma operação em andamento. Responde à pergunta atual ou envia /cancel.")
            return
        answers = queue.Queue()
        cancel_event = threading.Event()
        ACTIVE[chat_id] = {"queue": answers, "cancel": cancel_event}
    loop = asyncio.get_running_loop()
    await update.effective_message.reply_text(
        "🤖 CloneCat V10 — Terminal Railway\n\n"
        "Vou pedir as credenciais e depois conduzir a clonagem passo a passo.\n"
        "As mensagens que enviares serão apagadas pelo bot quando forem recebidas, sempre que o Telegram permitir.\n\n"
        "⚠️ Usa apenas o teu próprio bot privado. API Hash, códigos, palavra-passe e sessão são credenciais sensíveis."
    )
    thread = threading.Thread(target=run_clonecat,
                              args=(context.bot, chat_id, loop, answers, cancel_event),
                              daemon=True)
    thread.start()


async def receive_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private":
        return
    chat_id = update.effective_chat.id
    with ACTIVE_LOCK:
        job = ACTIVE.get(chat_id)
    if not job:
        await update.effective_message.reply_text("Envia /start para abrir o terminal do CloneCat.")
        return
    value = update.effective_message.text or ""
    try:
        await update.effective_message.delete()
    except Exception:
        pass
    job["queue"].put(value)


async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    with ACTIVE_LOCK:
        job = ACTIVE.get(chat_id)
    if not job:
        await update.effective_message.reply_text("Não há nenhuma operação ativa.")
        return
    job["cancel"].set()
    job["queue"].put(None)
    await update.effective_message.reply_text("Pedido de cancelamento recebido. A operação vai parar no próximo ponto seguro.")


async def status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    with ACTIVE_LOCK:
        active = update.effective_chat.id in ACTIVE
    await update.effective_message.reply_text("🟢 CloneCat em execução." if active else "⚪ CloneCat está parado. Envia /start para iniciar.")


def main():
    if not SCRIPT_PATH.exists():
        raise FileNotFoundError(f"Não encontrei o script: {SCRIPT_PATH}")
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("cancel", cancel))
    app.add_handler(CommandHandler("status", status))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, receive_text))
    print("CloneCat Railway bot iniciado. A aguardar mensagens...")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
