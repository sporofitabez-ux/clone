#!/usr/bin/env python3
"""Catálogo Telegraph de TÓPICOS de um grupo-fórum, controlado por um bot do Telegram.

Lê APENAS o tópico escolhido no /add (link do tópico). Esse tópico tem várias séries,
animes, etc., cada um começado por uma imagem com legenda. Os outros tópicos não são lidos.

Os links apontam sempre para a mensagem da IMAGEM COM LEGENDA. Sem ela, não entra (/semcapa).

Uso:   python catalogo_topicos.py [--configurar | --refazer | --apagar]
Dependência: pip install telethon
Usa config e estado próprios: o catálogo antigo (comentários) não é tocado.
"""
import os
import re
import json
import time
import sys
import queue
import signal
import hashlib
import argparse
import threading
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, deque
from difflib import SequenceMatcher
from datetime import datetime
from pathlib import Path

BASE = Path(__file__).resolve().parent
# Na cloud (Railway): DATA_DIR ou o volume montado guardam config, estado e sessão (o disco normal é apagado a cada deploy)
DATA = Path(os.environ.get("DATA_DIR") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH") or BASE)
DATA.mkdir(parents=True, exist_ok=True)
CONFIG_FILE = DATA / "catalogo_topicos_config.json"
STATE_FILE = DATA / "catalogo_topicos_state.json"
SESSION_FILE = str(DATA / "catalogo_session")
MAX_PAGE_BYTES = 40_000
FILES_PER_BLOCK = 8                  # nomes de ficheiros guardados por ficha (para confirmar o título)
MESES = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho",
         "agosto", "setembro", "outubro", "novembro", "dezembro"]

DEFAULT_CONFIG = {
    "api_id": 0, "api_hash": "",
    "bot_token": "", "owner_id": 0,      # owner_id 0 = o primeiro a enviar /start
    "channel": "",                       # canal por omissão
    "catalog_title": "Catálogo", "author_name": "", "cover_url": "",
    "folder_emoji": "📁", "poll_minutes": 5,
    "bot_username": "", "new_count": 40, "public_search": False,        # username do bot (auto) e nº de novidades por categoria,
    "categories": [],                    # {"name","emoji","topic_id","channel","episodic"}
    "aliases": {}, "ignore_titles": [], "extra_noise": [],
}


# ----------------------------------------------------------------------------
# Utilitários
# ----------------------------------------------------------------------------
def load_json(path, default):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json(path, obj):
    tmp = Path(str(path) + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(path)


def fmt_td(seconds):
    seconds = int(max(0, seconds))
    h, r = divmod(seconds, 3600)
    m, s = divmod(r, 60)
    return f"{h}h {m:02d}m" if h else (f"{m}m {s:02d}s" if m else f"{s}s")


def bar(pct, width=12):
    n = int(round(width * max(0.0, min(100.0, pct)) / 100))
    return "▓" * n + "░" * (width - n)


def pt_date(d=None):
    d = d or datetime.now()
    return f"{d.day} de {MESES[d.month - 1]} de {d.year}"


def norm(s):
    s = unicodedata.normalize("NFKD", s)
    return "".join(c for c in s if not unicodedata.combining(c)).casefold()


def title_key(title):
    return re.sub(r"[^a-z0-9]+", " ", norm(title)).strip()


def slug(name):
    return re.sub(r"[^a-z0-9]+", "-", norm(name)).strip("-") or "cat"


# ----------------------------------------------------------------------------
# Limpeza de títulos
# ----------------------------------------------------------------------------
EXT_RE = re.compile(r"\.(mkv|mp4|avi|mov|webm|m4v|ts|flv|wmv|mp3|flac|m4a|ogg|srt|ass|zip|rar|7z|pdf|epub|cbz|cbr|apk|iso)$", re.I)
EMOJI_RE = re.compile("[\U0001F000-\U0001FAFF\u2600-\u27BF\u2B00-\u2BFF\uFE0F\u200d]+")
URL_RE = re.compile(r"https?://\S+|t\.me/\S+|@\w+|\b[\w-]+\.(?:com|net|org|info|tv|xyz|cc|app)\b", re.I)
# a partir de um marcador de temporada/episódio/volume já não é título
MARK_RE = re.compile(
    r"(?<![a-z\d])s(?:e|eason)?\s?\d{1,2}\s?[ex]\s?\d{1,3}(?!\d)"          # S02E03, SE02E01, S02 E03
    r"|(?<!\d)\d{1,2}\s?[ex]\s?\d{2,3}(?!\d)"                               # 04E15, 1x05 (mesmo colado: Ghosts04E04)
    r"|\b(?:s\d{1,2}|e\d{1,3}|ep\.?\s*\d+|epis[oó]dios?\s*\d+|cap[ií]tulos?\s*\d+|cap\.?\s*\d+|"
    r"temporadas?\s*\d*|seasons?\s*\d*|\d+\s*(?:st|nd|rd|th|ª|º)\s*(?:season|temporada)|vol(?:ume)?\.?\s*\d+|partes?\s*\d+)\b", re.I)
NOISE_RE = re.compile(
    r"\b(?:\d{3,4}p|\d+x\d+|4k|uhd|fhd|web[- ]?dl|webrip|blu[- ]?ray|bdrip|brrip|hdtv|hdrip|remux|"
    r"x26[45]|h\.?26[45]|hevc|avc|aac|flac|ac3|dual|dublado|legendados?|legendas?|ptbr|pt-br|oficial|completo|ovas?|"
    r"convert\s*video\s*online)\b", re.I)
GENERIC_NAME = re.compile(r"^-?\d+[_-]\d+(\.\w+)?$|^(video|file|document|audio|vid|doc)[_ -]?\d*(\.\w+)?$", re.I)
LABEL_RE = re.compile(r"^\W*(?:t[ií]tulo|title|nome|name|s[eé]rie|anime|filme|mang[aá]|obra)\s*[:：\-–]\s*(.+)$", re.I)


def beautify(t):
    t = t.strip()
    return t.title() if t and (t.islower() or t.isupper()) else t


def file_title(raw, episodic=True, extra=(), tail=True):
    """Texto/nome de ficheiro -> título limpo (sem episódio, temporada, qualidade, @canal, emojis...)."""
    s = EXT_RE.sub("", (raw or "").strip())
    s = URL_RE.sub(" ", s)
    s = EMOJI_RE.sub(" ", s)
    s = re.sub(r"~\d+", " ", s)                                     # nomes curtos do Windows (Gobots~1)
    s = re.sub(r"[_.]+", " ", s)
    s = re.sub(r"\[[^\]]*\]|\([^)]*\)|\{[^}]*\}", " ", s)
    cut = False
    if episodic:
        s = s.strip()
        m = MARK_RE.search(s)
        if m and m.start() == 0 and re.search(r"\d", m.group(0)):
            return ""                                   # "Episódio 04 - Nome do ep.": aqui não há nome de série
        if m and m.start() > 0:
            s, cut = s[:m.start()], True
    s = re.sub(r"(?<=\d)\s+final\b|\bfinal\s*$", " ", s, flags=re.I)
    s = NOISE_RE.sub(" ", s)
    for w in extra or ():
        s = re.sub(rf"\b{re.escape(str(w))}\b", " ", s, flags=re.I)
    s = re.sub(r"\s+by\s+\S+\s*$", " ", s, flags=re.I)               # "... By KirogaHBS"
    s = re.sub(r"\s+", " ", s).strip(" -–—:|")
    if episodic and " - " in s:
        head, tail_s = s.split(" - ", 1)
        if re.match(r"\d", tail_s) or not re.search(r"[^\W\d_]{3,}", tail_s):
            s, cut = head, True
    toks = s.split()
    while toks and not toks[-1].strip("-–—:|"):
        toks.pop()
    while toks and not toks[0].strip("-–—:|"):
        toks.pop(0)
    if episodic and tail and not cut and len(toks) > 1 and re.fullmatch(r"\d{1,4}", toks[-1]):
        toks.pop()
    if not episodic and len(toks) > 1 and re.fullmatch(r"(19\d\d|20[0-3]\d)", toks[-1]):
        toks.pop()
        while toks and not toks[-1].strip("-–—:|"):
            toks.pop()
    return beautify(" ".join(toks))[:80]


def caption_title(caption, episodic=True, extra=()):
    """Título a partir da legenda da imagem: linha 'Título: X' ou a 1.ª linha."""
    lines = [re.sub(r"[*_`~]", "", l).strip() for l in (caption or "").splitlines()]
    lines = [l for l in lines if l]
    if not lines:
        return ""
    pick = lines[0]
    for l in lines[:8]:
        m = LABEL_RE.match(l)
        if m:
            pick = m.group(1)
            break
    t = file_title(pick, episodic, extra, tail=False)
    return t if len(title_key(t)) >= 2 else ""


def source_name(m):
    """Nome do ficheiro; se for genérico (clone em chats protegidos grava 123_456.mkv), usa a legenda."""
    f = getattr(m, "file", None)
    name = getattr(f, "name", None) if f else None
    if name and not GENERIC_NAME.match(name):
        return name
    cap = (getattr(m, "message", "") or "").strip()
    return next((l for l in cap.splitlines() if l.strip()), None)


def has_file(m):
    return bool(getattr(m, "document", None) or getattr(m, "video", None) or getattr(m, "audio", None))


def is_image(m):
    if getattr(m, "photo", None):
        return True
    doc = getattr(m, "document", None)
    mime = getattr(doc, "mime_type", "") or ""
    return mime.startswith("image/") and not getattr(m, "sticker", None)


def _glued(k):
    """'ghosts02' -> 'ghosts' (só para comparar; episódios colados ao nome)."""
    return re.sub(r"(?<=[a-z])\d+\b", "", k)


def _same_word(a, b):
    return a == b or (min(len(a), len(b)) >= 4 and SequenceMatcher(None, a, b).ratio() >= 0.7)   # tolera erros de escrita


def agrees(a, b):
    ka, kb = _glued(title_key(a)), _glued(title_key(b))
    if not ka or not kb:
        return False
    if ka.startswith(kb) or kb.startswith(ka):
        return True
    wa = [w for w in ka.split() if len(w) >= 3]
    wb = [w for w in kb.split() if len(w) >= 3]
    if not wa or not wb:
        return False
    small, big = (wa, wb) if len(wa) <= len(wb) else (wb, wa)
    hits = sum(1 for w in small if any(_same_word(w, x) for x in big))
    return hits / len(small) > 0.5


def consensus_title(titles, with_support=False):
    """Título mais comum entre os primeiros ficheiros (ignora dígitos colados e ficheiros fora do padrão)."""
    titles = [t for t in titles if t]
    if not titles:
        return ("", 0) if with_support else ""
    cleaned = [re.sub(r"(?<=[^\W\d_])\d+$", "", t.strip()) or t for t in titles]
    cnt = Counter(title_key(t) for t in cleaned)
    best, n = cnt.most_common(1)[0]
    if len(cnt) == 1 or n >= max(2, len(cleaned) // 2 + 1):
        res = (next(t for t in cleaned if title_key(t) == best), n)
    else:
        lcp = os.path.commonprefix([t.casefold() for t in cleaned]).rstrip(" -–—:|_0123456789")
        res = (cleaned[0][:len(lcp)].strip(), n) if len(lcp) >= 3 else (cleaned[0], 1)
    return res if with_support else res[0]


def block_title(b):
    """A legenda da capa manda; os primeiros ficheiros confirmam ou (com 2+ a concordar) corrigem."""
    tc = b.get("cap", "")
    tf, n = consensus_title(b.get("ft", []), with_support=True)
    if tc and tf:
        return tc if (agrees(tc, tf) or n < 2) else tf
    return tc or tf


# ----------------------------------------------------------------------------
# Estado por categoria + leitura incremental
# ----------------------------------------------------------------------------
def new_cat_state():
    return {"last_id": 0, "scanned": 0, "total": 0, "verified": False, "blocks": [], "pending_photo": None,
            "dirty": False, "items_hash": "", "date_text": ""}


def _new_block(poster_id, cap, first_file=None):
    return {"poster_id": poster_id, "cap": cap, "first_file": first_file, "ft": [], "count": 0}


def ingest(cs, m, episodic, extra):
    """Processa UMA mensagem do tópico. Devolve True se mudou o catálogo.
    Só blocos com CAPA (imagem) viram entradas; ficheiros sem capa ficam em blocos 'órfãos' (não publicados)."""
    blocks = cs["blocks"]
    cur = blocks[-1] if blocks else None
    if is_image(m):
        cap = caption_title(getattr(m, "message", ""), episodic, extra)
        if not cap:                                                  # sem legenda: nunca serve de destino
            return False
        if cur and cur["poster_id"] is not None and title_key(cap) == title_key(block_title(cur)):
            return False                                             # outra imagem da mesma série
        blocks.append(_new_block(m.id, cap))
        return True
    if not has_file(m):
        return False
    name = source_name(m)
    ft = file_title(name, episodic, extra) if name else ""
    ft = ft if len(title_key(ft)) >= 2 else ""
    ref = block_title(cur) if cur else ""
    if cur is not None and ft and ref and not agrees(ft, ref) and (cur["poster_id"] is None or cur["count"] >= 2):
        cur = _new_block(None, "", m.id)                             # outra série SEM capa: não entra
        blocks.append(cur)
    elif cur is None:
        cur = _new_block(None, "", m.id)
        blocks.append(cur)
    if cur["first_file"] is None:
        cur["first_file"] = m.id
    if ft and len(cur["ft"]) < FILES_PER_BLOCK:
        cur["ft"].append(ft)
    cur["count"] += 1
    return True


def effective_items(cs, cfg):
    """Entradas do catálogo = séries/filmes com CAPA. Nunca episódios, nunca ficheiros."""
    aliases = {title_key(k): v for k, v in cfg.get("aliases", {}).items()}
    ignore = {title_key(x) for x in cfg.get("ignore_titles", [])}
    merged = {}
    found = []                                                       # (título, msg, tópico, nº ficheiros)
    last = len(cs["blocks"]) - 1
    for i, b in enumerate(cs["blocks"]):
        if b["poster_id"] is None or (b["count"] == 0 and i < last):
            continue
        found.append((block_title(b), b["poster_id"], cs.get("topic_id", 0), b["count"]))
    for title, msg_id, tid, count in found:
        if not title:
            continue
        key = title_key(title)
        if key in aliases:
            title = aliases[key]
            key = title_key(title)
        if not key or key in ignore:
            continue
        e = merged.get(key)
        if e is None:
            merged[key] = {"title": title, "link_id": msg_id, "topic_id": tid, "count": count}
        else:
            e["count"] += count
            if msg_id < e["link_id"]:
                e["link_id"], e["topic_id"] = msg_id, tid
    return list(merged.values())


def unlinked(cs):
    """O que ficou de fora: ficheiros sem capa e capas sem título identificável."""
    out = []
    for b in cs["blocks"]:
        t = block_title(b)
        if b["poster_id"] is None:
            out.append({"title": t or "(nome de episódio)", "count": b["count"], "why": "sem capa"})
        elif not t:
            out.append({"title": f"capa na msg {b['poster_id']}", "count": b["count"], "why": "capa sem título"})
    return out


# ----------------------------------------------------------------------------
# Telegraph
# ----------------------------------------------------------------------------
def tg_api(method, **params):
    data = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None}).encode()
    last = None
    for attempt in range(1, 7):
        try:
            req = urllib.request.Request(f"https://api.telegra.ph/{method}", data=data)
            with urllib.request.urlopen(req, timeout=40) as r:
                res = json.loads(r.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as e:
            last = e
            time.sleep(min(5 * attempt, 60))
            continue
        if res.get("ok"):
            return res["result"]
        err = str(res.get("error", ""))
        if err.startswith("FLOOD_WAIT_"):
            time.sleep(int(err.rsplit("_", 1)[-1]) + 1)
            continue
        raise RuntimeError(f"Telegraph {method}: {err}")
    raise RuntimeError(f"Telegraph indisponível ({last})")


def el(tag, *children):
    return {"tag": tag, "children": list(children)}


def link(href, text):
    return {"tag": "a", "attrs": {"href": href}, "children": [text]}


BR = {"tag": "br"}


def topnav(paths, base="https://telegra.ph/"):
    """Barra de 'abas' no topo de todas as páginas."""
    return el("p", link(base + paths["root"], "🏠 Início"), " · ",
              link(base + paths["search"], "🔍 Pesquisar"), " · ",
              link(base + paths["new"], "🆕 Novidades"))


def letter_of(title):
    c = norm(title)[:1]
    return c.upper() if "a" <= c <= "z" else "#"


def letter_order(l):
    return (0, "") if l == "#" else (1, l)


def message_link(entity, topic_id, msg_id):
    """Link directo para a mensagem dentro do tópico (?single = essa imagem, mesmo num álbum)."""
    username = getattr(entity, "username", None)
    if not username:
        usernames = getattr(entity, "usernames", None) or []
        username = next((u.username for u in usernames if u.active), None)
    base = f"https://t.me/{username}" if username else f"https://t.me/c/{entity.id}"
    return f"{base}/{topic_id}/{msg_id}?single"


def chunk_entries(entries):
    parts, cur, size = [], [], 0
    for e in entries:
        s = len(json.dumps(e, ensure_ascii=False).encode("utf-8")) + 20
        if cur and size + s > MAX_PAGE_BYTES:
            parts.append(cur)
            cur, size = [], 0
        cur.append(e)
        size += s
    if cur:
        parts.append(cur)
    return parts


def page_key(sl, letter, n):
    return f"{sl}:{letter}-{n}"


def plan_category(items, entity, cat, cfg):
    emoji = cfg.get("folder_emoji", "📁")
    groups = {}
    for it in items:
        groups.setdefault(letter_of(it["title"]), []).append(it)
    plan = {}
    for L, lst in groups.items():
        lst.sort(key=lambda i: (norm(i["title"]), i["link_id"]))
        entries = [[f"{emoji} ", el("em", link(message_link(entity, it["topic_id"], it["link_id"]), it["title"])), BR]
                   for it in lst]
        plan[L] = chunk_entries(entries)
    return groups, plan, sorted(plan, key=letter_order)


def render_category(cat, sl, groups, plan, letters, paths, cfg, date_text):
    base = "https://telegra.ph/"
    head = f"{cat.get('emoji', '')} {cat['name']}".strip()
    by = f"{date_text} by {cfg['author_name']}" if cfg.get("author_name") else date_text
    total = sum(len(v) for v in groups.values())
    pages = {}
    nav = []
    for i, L in enumerate(letters):
        if i:
            nav.append(" – ")
        nav.append(el("strong", link(base + paths[page_key(sl, L, 1)], L)))
    pages[f"{sl}:index"] = (f"{cfg['catalog_title']} - {cat['name']}", [
        topnav(paths), el("h3", head), el("p", *nav),
        el("p", f"{total} títulos · atualizado em {date_text}")])
    for L in letters:
        parts = plan[L]
        for n, entries in enumerate(parts, 1):
            flat = [node for e in entries for node in e]
            body = [el("p", link(base + paths[f"{sl}:index"], f"⬅️ {cat['name']}")), topnav(paths),
                    el("h3", f"══════ « {L} » ══════"),
                    el("p", f"{by} · {len(groups[L])} títulos"), el("p", *flat)]
            if len(parts) > 1:
                pn = ["Páginas: "]
                for k in range(1, len(parts) + 1):
                    if k > 1:
                        pn.append(" · ")
                    pn.append(el("strong", str(k)) if k == n else link(base + paths[page_key(sl, L, k)], str(k)))
                body.append(el("p", *pn))
            suffix = f" ({n})" if len(parts) > 1 else ""
            pages[page_key(sl, L, n)] = (f"{cfg['catalog_title']} - {cat['name']} - {L}{suffix}", body)
    return pages


def render_root(cfg, summaries, paths):
    base = "https://telegra.ph/"
    nodes = []
    if cfg.get("cover_url"):
        nodes.append(el("figure", {"tag": "img", "attrs": {"src": cfg["cover_url"]}}))
    nodes.append(el("h3", cfg["catalog_title"]))
    nodes.append(el("p", link(base + paths["search"], "🔍 Pesquisar"), " · ", link(base + paths["new"], "🆕 Novidades")))
    lines = []
    for s in summaries:
        if s["emoji"]:
            lines.append(f"{s['emoji']} ")
        lines += [el("em", link(base + paths[f"{s['slug']}:index"], s["name"])), f" ({s['total']})", BR]
    nodes.append(el("p", *(lines or ["Ainda sem conteúdo."])))
    return cfg["catalog_title"], nodes


def render_search(cfg, cat_info, paths):
    base = "https://telegra.ph/"
    bot = cfg.get("bot_username") if cfg.get("public_search") else ""
    how = [el("strong", "Como pesquisar:"), BR]
    if bot:
        how += ["• Abre o bot ", link(f"https://t.me/{bot}", f"@{bot}"), " e escreve o nome (ex.: naruto).", BR,
                f"• Em qualquer conversa escreve @{bot} e o nome: os resultados aparecem na hora.", BR]
    how += ["• Nesta página: pesquisa do navegador (Ctrl+F ou «Localizar na página»).", BR,
            "• Ou salta direto para a letra:"]
    nodes = [topnav(paths), el("h3", "🔍 Pesquisar"), el("p", *how)]
    for c in cat_info:
        nav = []
        for i, L in enumerate(c["letters"]):
            if i:
                nav.append(" – ")
            nav.append(el("strong", link(base + paths[page_key(c["slug"], L, 1)], L)))
        nodes.append(el("h4", f"{c['emoji']} {c['name']} ({c['total']})".strip()))
        nodes.append(el("p", *nav))
    return f"{cfg['catalog_title']} - Pesquisar", nodes


def render_new(cfg, recents, paths):
    emoji = cfg.get("folder_emoji", "📁")
    nodes = [topnav(paths), el("h3", "🆕 Novidades")]
    for cat, items, entity in recents:
        top = sorted(items, key=lambda i: i["link_id"], reverse=True)[:max(1, int(cfg.get("new_count", 40)))]
        flat = []
        for it in top:
            flat += [f"{emoji} ", el("em", link(message_link(entity, it["topic_id"], it["link_id"]), it["title"])), BR]
        nodes.append(el("h4", f"{cat.get('emoji', '')} {cat['name']}".strip()))
        nodes.append(el("p", *flat))
    return f"{cfg['catalog_title']} - Novidades", nodes


class Publisher:
    def __init__(self, cfg, state):
        self.cfg, self.state = cfg, state
        self.pages = state.setdefault("pages", {})
        if not state.get("token"):
            acc = tg_api("createAccount", short_name=(cfg["catalog_title"] or "Catalogo")[:32],
                         author_name=cfg.get("author_name") or None)
            state["token"] = acc["access_token"]
            save_json(STATE_FILE, state)
        self.token = state["token"]
        self.edited = 0

    WORKERS = 6

    def ensure_many(self, keys):
        from concurrent.futures import ThreadPoolExecutor
        missing = [k for k in keys if k not in self.pages]
        if not missing:
            return

        def make(_k):
            return tg_api("createPage", access_token=self.token, title=self.cfg["catalog_title"],
                          author_name=self.cfg.get("author_name") or None,
                          content=json.dumps([el("p", "A preparar…")], ensure_ascii=False))["path"]
        with ThreadPoolExecutor(self.WORKERS) as ex:
            for k, path in zip(missing, ex.map(make, missing)):
                self.pages[k] = {"path": path, "hash": ""}
        save_json(STATE_FILE, self.state)

    def sync_many(self, items):
        from concurrent.futures import ThreadPoolExecutor
        todo = []
        for key, title, nodes in items:
            content = json.dumps(nodes, ensure_ascii=False)
            h = hashlib.sha1((title + content).encode("utf-8")).hexdigest()
            if self.pages[key]["hash"] != h:
                todo.append((key, title, content, h))
        if not todo:
            return

        def edit(t):
            key, title, content, h = t
            tg_api("editPage", access_token=self.token, path=self.pages[key]["path"], title=title[:256],
                   author_name=self.cfg.get("author_name") or None, content=content)
            return key, h
        try:
            with ThreadPoolExecutor(self.WORKERS) as ex:
                for key, h in ex.map(edit, todo):
                    self.pages[key]["hash"] = h
                    self.edited += 1
        finally:
            save_json(STATE_FILE, self.state)

    def ensure(self, key):
        if key not in self.pages:
            res = tg_api("createPage", access_token=self.token, title=self.cfg["catalog_title"],
                         author_name=self.cfg.get("author_name") or None,
                         content=json.dumps([el("p", "A preparar…")], ensure_ascii=False))
            self.pages[key] = {"path": res["path"], "hash": ""}
            save_json(STATE_FILE, self.state)
        return self.pages[key]["path"]

    def sync(self, key, title, nodes):
        content = json.dumps(nodes, ensure_ascii=False)
        h = hashlib.sha1((title + content).encode("utf-8")).hexdigest()
        if self.pages[key]["hash"] == h:
            return
        tg_api("editPage", access_token=self.token, path=self.pages[key]["path"], title=title[:256],
               author_name=self.cfg.get("author_name") or None, content=content)
        self.pages[key]["hash"] = h
        self.edited += 1
        save_json(STATE_FILE, self.state)


def publish_all(cfg, state, entities):
    pub = Publisher(cfg, state)
    root_path = pub.ensure("root")
    search_path = pub.ensure("search")
    new_path = pub.ensure("new")
    summaries, recents, cat_info = [], [], []
    for cat in list(cfg["categories"]):
        sl = slug(cat["name"])
        cs = state["cats"].get(sl)
        if not cs or sl not in entities:
            continue
        items = effective_items(cs, cfg)
        if not items:
            continue
        ih = hashlib.sha1(json.dumps(sorted((i["title"], i["topic_id"], i["link_id"]) for i in items)).encode()).hexdigest()
        if cs.get("items_hash") != ih or not cs.get("date_text"):
            cs["items_hash"], cs["date_text"] = ih, pt_date()
        groups, plan, letters = plan_category(items, entities[sl], cat, cfg)
        keys = [f"{sl}:index"] + [page_key(sl, L, n) for L in letters for n in range(1, len(plan[L]) + 1)]
        pub.ensure_many(keys)
        paths = {k: pub.pages[k]["path"] for k in keys}
        paths.update(root=root_path, search=search_path, new=new_path)
        pub.sync_many([(k, t, n) for k, (t, n) in
                       render_category(cat, sl, groups, plan, letters, paths, cfg, cs["date_text"]).items()])
        cs["dirty"] = False
        summaries.append({"slug": sl, "name": cat["name"], "emoji": cat.get("emoji", ""), "total": len(items)})
        recents.append((cat, items, entities[sl]))
        cat_info.append({"slug": sl, "name": cat["name"], "emoji": cat.get("emoji", ""), "total": len(items), "letters": letters})
    if summaries:
        allp = {k: v["path"] for k, v in pub.pages.items()}
        pub.sync_many([("root", *render_root(cfg, summaries, allp)),
                       ("search", *render_search(cfg, cat_info, allp)),
                       ("new", *render_new(cfg, recents, allp))])
    save_json(STATE_FILE, state)
    return "https://telegra.ph/" + root_path, pub.edited, summaries


def wipe_catalog(state, log=print):
    """O Telegraph não permite apagar páginas: esvazia todas (ficam 'removidas') e recomeça do zero."""
    token, pages, n = state.get("token"), state.get("pages", {}), 0
    if token:
        for key, p in list(pages.items()):
            try:
                tg_api("editPage", access_token=token, path=p["path"], title="Catálogo removido",
                       content=json.dumps([el("p", "Esta página foi removida.")], ensure_ascii=False))
                n += 1
            except Exception as e:
                log(f"não consegui esvaziar {key}: {e}")
    state["pages"], state["cats"] = {}, {}
    save_json(STATE_FILE, state)
    return n


# ----------------------------------------------------------------------------
# Bot API (só biblioteca padrão)
# ----------------------------------------------------------------------------
class BotError(Exception):
    pass


class Bot:
    def __init__(self, token):
        self.base = f"https://api.telegram.org/bot{token}/"
        self.offset = 0

    def call(self, method, timeout=35, **params):
        data = json.dumps(params).encode()
        for attempt in range(2):
            req = urllib.request.Request(self.base + method, data=data, headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    res = json.loads(r.read())
            except urllib.error.HTTPError as e:
                try:
                    res = json.loads(e.read())
                except Exception:
                    raise BotError(f"HTTP {e.code}")
            if res.get("ok"):
                return res["result"]
            if res.get("error_code") == 429 and attempt == 0:
                time.sleep(res.get("parameters", {}).get("retry_after", 3) + 1)
                continue
            raise BotError(res.get("description", "erro"))

    def send(self, chat_id, text):
        mid = None
        for i in range(0, max(len(text), 1), 3900):
            r = self.call("sendMessage", chat_id=chat_id, text=text[i:i + 3900], disable_web_page_preview=True)
            mid = mid or r["message_id"]
        return mid

    def edit(self, chat_id, message_id, text):
        try:
            self.call("editMessageText", chat_id=chat_id, message_id=message_id, text=text[:3900],
                      disable_web_page_preview=True)
        except BotError as e:
            if "not modified" not in str(e).lower():
                raise

    def updates(self):
        res = self.call("getUpdates", timeout=40, offset=self.offset, allowed_updates=["message", "inline_query"])
        for u in res:
            self.offset = max(self.offset, u["update_id"] + 1)
        return res


HELP = (
    "📚 Catálogo Telegraph — controlo\n\n"
    "/status — progresso ao vivo (barra por categoria)\n"
    "/add — adicionar categoria (guiado)\n"
    "/categorias — listar · /remover N\n"
    "/titulos N [letra] — ver títulos de uma categoria\n"
    "/alias Antigo = Novo — juntar/renomear título\n"
    "/ignorar Título — esconder título\n"
    "/refazer N — reler os tópicos do zero\n"
    "/agora — verificar já · /pausar · /continuar\n"
    "/semcapa — ficheiros que ficaram de fora (sem capa)\n"
    "/buscar nome — pesquisar (ou só escrever o nome; qualquer pessoa pode)\n"
    "/links — endereços do Telegraph\n"
    "/apagar sim — esvazia o catálogo e recomeça\n"
    "/titulo · /autor · /capa · /canal · /intervalo — definições\n"
    "/logs — últimas linhas · /cancelar — anula o /add\n\n"
    "No /add envia o link do tópico a catalogar."
)

SETTERS = {"titulo": ("catalog_title", str, "Título da página inicial"), "autor": ("author_name", str, "Autor"),
           "capa": ("cover_url", str, "URL da capa"), "canal": ("channel", str, "Canal por omissão"),
           "intervalo": ("poll_minutes", int, "Intervalo (min)")}


def parse_topic_ref(text):
    """'45' | t.me/grupo/45[/900] | t.me/c/1234/45[/900] -> (grupo|None, topic_id)."""
    t = text.strip()
    channel, topic = None, None
    m = re.search(r"t\.me/c/(\d+)/(\d+)", t)
    if m:
        channel, topic = int(f"-100{m.group(1)}"), int(m.group(2))
    else:
        m = re.search(r"t\.me/([A-Za-z0-9_]{4,})/(\d+)", t)
        if m:
            channel, topic = "@" + m.group(1), int(m.group(2))
        elif re.fullmatch(r"\d+", t):
            topic = int(t)
    if topic is None:
        raise ValueError("Envia o link do tópico ou o seu ID.")
    if topic <= 1:
        raise ValueError("O tópico Geral não é suportado. Escolhe outro tópico.")
    return channel, topic


# ----------------------------------------------------------------------------
# Aplicação: motor (thread principal) + bot (thread)
# ----------------------------------------------------------------------------
class Catalogo:
    def __init__(self, cfg, state, bot, client=None):
        self.cfg, self.state, self.bot, self.client = cfg, state, bot, client
        self.lock = threading.RLock()
        self.wake = threading.Event()
        self.paused = threading.Event()
        self.tasks = queue.Queue()
        self.entities = {}
        self.convo = {}
        self.card = {"chat_id": None, "message_id": None, "text": ""}
        self.logbuf = deque(maxlen=120)
        self.alert_ts = {}
        self.last_notify = 0.0
        self.root_url = ""
        self.prog = {"phase": "idle", "cat": "", "cats": {}, "next_run": time.time(), "last_run": 0, "error": ""}
        state.setdefault("cats", {})
        state.setdefault("pages", {})
        if state.get("layout") != 2:                       # versão com abas: republica tudo uma vez
            for cs in state["cats"].values():
                cs["dirty"] = True
            state["layout"] = 2

    # ---------- utilidades ----------
    def say(self, msg):
        line = f"{datetime.now().strftime('%H:%M:%S')} {msg}"
        print(line)
        self.logbuf.append(line)

    def notify(self, text, key=None, every=0):
        owner = self.cfg.get("owner_id")
        if not owner or self.bot is None:
            return
        if key and time.time() - self.alert_ts.get(key, 0) < every:
            return
        if key:
            self.alert_ts[key] = time.time()
        try:
            self.bot.send(owner, text)
        except Exception as e:
            self.say(f"(bot) falha a enviar: {e}")

    def save_cfg(self):
        with self.lock:
            save_json(CONFIG_FILE, self.cfg)

    def cat_by_index(self, arg):
        try:
            i = int(arg.strip()) - 1
            if 0 <= i < len(self.cfg["categories"]):
                return self.cfg["categories"][i]
        except ValueError:
            pass
        return None

    # ---------- motor ----------
    def entity_for(self, cat):
        channel = str(cat.get("channel") or self.cfg["channel"]).strip()
        if not channel:
            raise ValueError("sem canal definido (usa /canal @teucanal)")
        if channel not in self.entities:
            target = int(channel) if re.fullmatch(r"-?\d+", channel) else channel
            try:
                self.entities[channel] = self.client.get_entity(target)
            except ValueError:
                self.client.get_dialogs()
                self.entities[channel] = self.client.get_entity(target)
        return self.entities[channel]

    def process_tasks(self):
        while True:
            try:
                kind, arg = self.tasks.get_nowait()
            except queue.Empty:
                return
            if kind == "refazer":
                self.state["cats"].pop(arg, None)
                self.prog["cats"].pop(arg, None)
            elif kind == "wipe":
                n = wipe_catalog(self.state, self.say)
                self.prog["cats"].clear()
                self.root_url = ""
                self.notify(f"🗑️ Catálogo antigo apagado: {n} páginas esvaziadas. A recriar do zero…")
            elif kind == "dirty_all":
                for cs in self.state["cats"].values():
                    cs["dirty"] = True

    def poll_category(self, cat, cs, entity):
        if not getattr(entity, "forum", False):
            raise ValueError("este chat não é um grupo com tópicos")
        return self.poll_topic(cat, cs, entity, int(cat["topic_id"]))

    def poll_topic(self, cat, cs, entity, tid):
        from telethon.errors import FloodWaitError
        episodic = cat.get("episodic", True)
        extra = self.cfg.get("extra_noise", [])
        cs["topic_id"] = tid
        cs["total"] = self.client.get_messages(entity, reply_to=tid, limit=0).total
        if not cs["verified"]:
            cs["verified"] = True
            self.notify(f"✅ {cat['name']}: tópico {tid} · {cs['total']} mensagens.")
        seen = 0
        while True:
            try:
                for m in self.client.iter_messages(entity, reply_to=tid, reverse=True, min_id=cs["last_id"], wait_time=0):
                    if m.id <= cs["last_id"]:
                        continue
                    cs["last_id"] = m.id
                    cs["scanned"] += 1
                    seen += 1
                    if ingest(cs, m, episodic, extra):
                        cs["dirty"] = True
                    if seen % 25 == 0:
                        self.update_prog(cat, cs)
                    if seen % 500 == 0:
                        save_json(STATE_FILE, self.state)
                    if self.paused.is_set():
                        break
                break
            except FloodWaitError as e:
                self.say(f"FloodWait {e.seconds}s a ler o tópico")
                time.sleep(e.seconds + 1)
            except (ConnectionError, TimeoutError):
                time.sleep(10)
        self.update_prog(cat, cs)
        return seen

    def update_prog(self, cat, cs):
        sl = slug(cat["name"])
        self.prog["cats"][sl] = {"scanned": cs["scanned"], "total": cs.get("total", 0),
                                 "titles": len(effective_items(cs, self.cfg)),
                                 "orphans": len(unlinked(cs))}

    def run_cycle(self):
        self.process_tasks()
        cats = list(self.cfg["categories"])
        self.prog["phase"] = "lendo"
        for cat in cats:
            if self.paused.is_set():
                break
            sl = slug(cat["name"])
            cs = self.state["cats"].setdefault(sl, new_cat_state())
            self.prog["cat"] = cat["name"]
            try:
                entity = self.entity_for(cat)
                seen = self.poll_category(cat, cs, entity)
                self.entities[sl] = entity
            except Exception as e:
                self.say(f"[{cat['name']}] erro: {type(e).__name__}: {e}")
                self.prog["error"] = f"{cat['name']}: {e}"
                self.notify(f"⚠️ {cat['name']}: {type(e).__name__}: {e}\n(confirma o grupo e o tópico)",
                            key=f"err-{sl}", every=1800)
                continue
            save_json(STATE_FILE, self.state)
            self.say(f"{cat['name']}: +{seen} mensagens · {self.prog['cats'][sl]['titles']} títulos")
        if any(cs.get("dirty") for cs in self.state["cats"].values()) or "root" not in self.state["pages"]:
            if any(effective_items(cs, self.cfg) for cs in self.state["cats"].values()):
                self.prog["phase"] = "publicando"
                try:
                    url, edited, summaries = publish_all(self.cfg, self.state, self.entities)
                    self.root_url = url
                    self.say(f"Telegraph: {edited} páginas actualizadas → {url}")
                    if edited:
                        self.notify(f"✅ Catálogo atualizado ({edited} páginas)\n{url}", key="pub", every=600)
                except Exception as e:
                    self.say(f"Telegraph: {type(e).__name__}: {e}")
                    self.notify(f"⚠️ Telegraph: {type(e).__name__}: {e}", key="tgerr", every=900)
        self.prog.update(phase="idle", last_run=time.time(),
                         next_run=time.time() + max(1, int(self.cfg["poll_minutes"])) * 60)

    def engine_loop(self):
        if not self.root_url and "root" in self.state["pages"]:
            self.root_url = "https://telegra.ph/" + self.state["pages"]["root"]["path"]
        while True:
            try:
                if self.paused.is_set():
                    self.prog["phase"] = "idle"
                else:
                    self.run_cycle()
            except KeyboardInterrupt:
                raise
            except Exception as e:
                self.say(f"ciclo falhou: {type(e).__name__}: {e}")
                self.prog.update(phase="idle", next_run=time.time() + 60)
                self.notify(f"⚠️ Erro no motor: {type(e).__name__}: {e}", key="engine", every=900)
            wait = max(5, self.prog["next_run"] - time.time()) if not self.paused.is_set() else 3600
            self.wake.wait(timeout=wait)
            self.wake.clear()

    # ---------- estado visual ----------
    def build_status(self):
        P, now = self.prog, time.time()
        if self.paused.is_set():
            head = "⏸️ Em pausa (/continuar)"
        elif P["phase"] == "lendo":
            head = f"▶️ A ler — {P['cat']}"
        elif P["phase"] == "publicando":
            head = "📤 A publicar no Telegraph…"
        else:
            head = f"✅ Em dia · próxima verificação em {fmt_td(P['next_run'] - now)}"
        lines = ["📚 Catálogo Telegraph — Termux", head, ""]
        for i, cat in enumerate(self.cfg["categories"], 1):
            pc = P["cats"].get(slug(cat["name"]))
            label = f"{i}. {cat.get('emoji', '')} {cat['name']}".replace("  ", " ")
            if not pc:
                lines.append(f"{label}: à espera…")
                continue
            total, scanned = pc["total"], pc["scanned"]
            if total and scanned < total:
                lines.append(f"{label}\n   {bar(scanned * 100 / total)} {scanned * 100 / total:.0f}% ({scanned}/{total}) · {pc['titles']} títulos")
            else:
                lines.append(f"{label}\n   ✅ em dia ({scanned} lidos) · {pc['titles']} títulos")
            if pc.get("orphans"):
                lines.append(f"   ⚠️ há conteúdo sem imagem com legenda (/semcapa)")
        if self.root_url:
            lines += ["", f"🌐 {self.root_url}"]
        if P.get("last_run"):
            lines.append(f"🕐 última verificação há {fmt_td(now - P['last_run'])}")
        if P.get("error"):
            lines.append(f"⚠️ {P['error'][:100]}")
        return "\n".join(lines)

    def card_loop(self):
        while True:
            time.sleep(8)
            try:
                c = self.card
                if c["chat_id"] is None:
                    continue
                text = self.build_status()
                if text != c["text"]:
                    self.bot.edit(c["chat_id"], c["message_id"], text)
                    c["text"] = text
            except Exception as e:
                if "message to edit not found" in str(e).lower():
                    self.card["chat_id"] = None

    # ---------- bot ----------
    def bot_loop(self):
        try:
            self.bot.call("setMyCommands", commands=[
                {"command": c, "description": d} for c, d in [
                    ("status", "Progresso ao vivo"), ("add", "Adicionar categoria"), ("categorias", "Listar categorias"),
                    ("buscar", "Pesquisar por nome"), ("titulos", "Ver títulos"), ("alias", "Juntar/renomear título"), ("agora", "Verificar já"),
                    ("links", "Endereços do Telegraph"), ("pausar", "Pausar"), ("continuar", "Continuar"),
                    ("ajuda", "Ajuda")]])
        except Exception:
            pass
        while True:
            try:
                for u in self.bot.updates():
                    iq = u.get("inline_query")
                    if iq:
                        try:
                            self.answer_inline(iq)
                        except Exception as e:
                            self.say(f"(bot) erro inline: {type(e).__name__}: {e}")
                        continue
                    msg = u.get("message")
                    if msg and msg.get("text"):
                        try:
                            self.handle_message(msg)
                        except Exception as e:
                            self.say(f"(bot) erro no comando: {type(e).__name__}: {e}")
                            self.reply(msg["chat"]["id"], f"⚠️ Erro: {e}")
            except Exception as e:
                self.say(f"(bot) rede: {e}")
                time.sleep(5)

    def _records(self):
        for cat in list(self.cfg["categories"]):
            sl = slug(cat["name"])
            cs, ent = self.state["cats"].get(sl), self.entities.get(sl)
            if not cs or ent is None:
                continue
            for it in effective_items(cs, self.cfg):
                yield cat, it, {"title": it["title"], "cat": cat["name"], "emoji": cat.get("emoji", ""),
                                "url": message_link(ent, it["topic_id"], it["link_id"])}

    def search(self, q, limit=30):
        toks = title_key(q).split()
        if not toks:
            return []
        hits, fuzzy = [], []
        for _cat, it, rec in list(self._records()):
            k = title_key(it["title"])
            words = k.split()
            if all(t in k for t in toks):
                hits.append(((0 if k.startswith(toks[0]) else 1, k), rec))
            elif any(len(t) >= 4 and _same_word(t, w) for t in toks for w in words):
                fuzzy.append(((2, k), rec))
        return [r for _, r in sorted(hits or fuzzy, key=lambda x: x[0])][:limit]

    def recent(self, limit=20):
        recs = [(it["link_id"], rec) for _c, it, rec in self._records()]
        return [r for _, r in sorted(recs, key=lambda x: x[0], reverse=True)[:limit]]

    def do_search(self, chat_id, q):
        q = (q or "").strip()
        if not q:
            self.reply(chat_id, "Escreve o nome do anime, mangá ou manhwa. Ex.: /buscar naruto")
            return
        res = self.search(q)
        if not res:
            self.reply(chat_id, f"Nada encontrado para «{q}». Tenta com menos palavras ou outra grafia.")
            return
        lines = [f"{r['emoji']} {r['title']} — {r['cat']}\n{r['url']}".strip() for r in res]
        self.reply(chat_id, f"🔍 {len(res)} resultado(s) para «{q}»:\n\n" + "\n\n".join(lines))

    def answer_inline(self, iq):
        if not self.cfg.get("public_search") and iq.get("from", {}).get("id") != self.cfg.get("owner_id"):
            return
        q = iq.get("query", "")
        res = self.search(q, 50) if q.strip() else self.recent(20)
        results = [{"type": "article", "id": hashlib.md5(r["url"].encode()).hexdigest(),
                    "title": f"{r['emoji']} {r['title']}".strip(), "description": r["cat"],
                    "input_message_content": {"message_text": f"{r['emoji']} {r['title']} — {r['cat']}\n{r['url']}".strip(),
                                              "disable_web_page_preview": True}} for r in res]
        self.bot.call("answerInlineQuery", inline_query_id=iq["id"], results=results, cache_time=30, is_personal=False)

    def reply(self, chat_id, text):
        try:
            self.bot.send(chat_id, text)
        except Exception as e:
            self.say(f"(bot) falha a responder: {e}")

    def handle_message(self, msg):
        chat_id, user_id = msg["chat"]["id"], msg["from"]["id"]
        text = msg["text"].strip()
        if msg["chat"].get("type") != "private":
            return
        owner = self.cfg.get("owner_id") or 0
        if not owner:
            if text.startswith("/start"):
                self.cfg["owner_id"] = user_id
                self.save_cfg()
                self.reply(chat_id, "👋 Pronto, este bot ficou associado a ti.\n\n" + HELP)
            else:
                self.reply(chat_id, "Envia /start para associar este bot a ti.")
            return
        if user_id != owner and not self.cfg.get("public_search"):
            self.reply(chat_id, "⛔ Acesso recusado.")
            return
        if user_id != owner:                                  # pesquisa pública ligada: o resto é só do dono
            if text.startswith("/start"):
                self.reply(chat_id, "👋 Escreve o nome de um anime, mangá ou manhwa para pesquisar.")
            elif text.startswith("/"):
                cmd, _, arg = text[1:].partition(" ")
                if cmd.split("@")[0].lower() in ("buscar", "pesquisar"):
                    self.do_search(chat_id, arg)
                else:
                    self.reply(chat_id, "⛔ Só podes pesquisar: escreve o nome do título.")
            else:
                self.do_search(chat_id, text)
            return
        if text.startswith("/"):
            cmd, _, arg = text[1:].partition(" ")
            cmd = cmd.split("@")[0].lower()
            self.run_command(chat_id, cmd, arg.strip())
        elif chat_id in self.convo:
            self.convo_step(chat_id, text)
        else:
            self.do_search(chat_id, text)

    def run_command(self, chat_id, cmd, arg):
        if cmd in ("start", "ajuda", "help"):
            self.reply(chat_id, HELP)
        elif cmd in ("buscar", "pesquisar"):
            self.do_search(chat_id, arg)
        elif cmd == "cancelar":
            self.convo.pop(chat_id, None)
            self.reply(chat_id, "Cancelado.")
        elif cmd == "status":
            mid = self.bot.send(chat_id, self.build_status())
            self.card.update(chat_id=chat_id, message_id=mid, text=self.build_status())
        elif cmd == "add":
            self.convo[chat_id] = {"step": "name", "data": {}}
            self.reply(chat_id, "➕ Nova categoria.\n1/4 — Nome? (ex.: Animes, Séries, Filmes, Mangás)\n(/cancelar para sair)")
        elif cmd == "categorias":
            if not self.cfg["categories"]:
                self.reply(chat_id, "Ainda não há categorias. Usa /add.")
                return
            out = []
            for i, c in enumerate(self.cfg["categories"], 1):
                kind = "episódios" if c.get("episodic", True) else "ficheiros únicos"
                out.append(f"{i}. {c.get('emoji', '')} {c['name']} — tópico {c['topic_id']} · {c.get('channel') or self.cfg['channel'] or '?'} · {kind}")
            self.reply(chat_id, "\n".join(out))
        elif cmd == "remover":
            cat = self.cat_by_index(arg)
            if not cat:
                self.reply(chat_id, "Usa /remover N (número da lista em /categorias).")
                return
            with self.lock:
                self.cfg["categories"].remove(cat)
            self.save_cfg()
            self.tasks.put(("dirty_all", None))
            self.reply(chat_id, f"🗑️ Removida: {cat['name']} (as páginas já publicadas ficam no Telegraph).")
        elif cmd == "titulos":
            self.cmd_titulos(chat_id, arg)
        elif cmd == "alias":
            m = re.split(r"\s*(?:=|>|->)\s*", arg, maxsplit=1)
            if len(m) != 2 or not m[0] or not m[1]:
                self.reply(chat_id, "Usa: /alias Título errado = Título certo")
                return
            self.cfg["aliases"][m[0]] = m[1]
            self.save_cfg()
            self.tasks.put(("dirty_all", None))
            self.wake.set()
            self.reply(chat_id, f"🔀 «{m[0]}» → «{m[1]}». Atualizo o Telegraph já.")
        elif cmd == "ignorar":
            if not arg:
                self.reply(chat_id, "Usa: /ignorar Título")
                return
            self.cfg["ignore_titles"].append(arg)
            self.save_cfg()
            self.tasks.put(("dirty_all", None))
            self.wake.set()
            self.reply(chat_id, f"🙈 «{arg}» escondido do catálogo.")
        elif cmd == "refazer":
            cat = self.cat_by_index(arg)
            if not cat:
                self.reply(chat_id, "Usa /refazer N (número da lista em /categorias).")
                return
            self.tasks.put(("refazer", slug(cat["name"])))
            self.wake.set()
            self.reply(chat_id, f"🔄 A reler os tópicos de {cat['name']} do zero. Vê /status.")
        elif cmd == "semcapa":
            out = []
            for c in self.cfg["categories"]:
                cs = self.state["cats"].get(slug(c["name"]))
                for u in (unlinked(cs) if cs else []):
                    out.append(f"• {c['name']}: {u['title']} — {u['why']}")
            self.reply(chat_id, ("Ficaram de fora do catálogo (precisam de imagem com legenda):\n" + "\n".join(out[:60]))
                       if out else "✅ Nada ficou de fora.")
        elif cmd == "apagar":
            if arg.lower() != "sim":
                self.reply(chat_id, "⚠️ Isto esvazia TODAS as páginas do catálogo no Telegraph (não dá para as apagar de vez) "
                                    "e recria tudo do zero. Confirma com: /apagar sim")
                return
            self.tasks.put(("wipe", None))
            self.wake.set()
            self.reply(chat_id, "🗑️ A apagar o catálogo…")
        elif cmd == "agora":
            self.wake.set()
            self.reply(chat_id, "🔎 A verificar agora…")
        elif cmd == "pausar":
            self.paused.set()
            self.reply(chat_id, "⏸️ Pausado.")
        elif cmd == "continuar":
            self.paused.clear()
            self.wake.set()
            self.reply(chat_id, "▶️ A continuar.")
        elif cmd == "links":
            base = "https://telegra.ph/"
            out = [f"🏠 {base + self.state['pages']['root']['path']}"] if "root" in self.state["pages"] else ["Ainda não publicado."]
            for c in self.cfg["categories"]:
                k = f"{slug(c['name'])}:index"
                if k in self.state["pages"]:
                    out.append(f"{c.get('emoji', '')} {c['name']}: {base + self.state['pages'][k]['path']}")
            self.reply(chat_id, "\n".join(out))
        elif cmd in SETTERS:
            key, typ, label = SETTERS[cmd]
            if not arg:
                self.reply(chat_id, f"{label}: {self.cfg.get(key) or '(vazio)'}\nPara mudar: /{cmd} valor")
                return
            try:
                self.cfg[key] = typ(arg)
            except ValueError:
                self.reply(chat_id, "Valor inválido.")
                return
            self.save_cfg()
            self.tasks.put(("dirty_all", None))
            self.wake.set()
            self.reply(chat_id, f"✅ {label} actualizado.")
        elif cmd == "logs":
            self.reply(chat_id, "\n".join(list(self.logbuf)[-25:]) or "Sem logs ainda.")
        else:
            self.reply(chat_id, "Comando desconhecido. /ajuda")

    def cmd_titulos(self, chat_id, arg):
        parts = arg.split()
        cat = self.cat_by_index(parts[0]) if parts else None
        if not cat:
            self.reply(chat_id, "Usa /titulos N [letra] (N = número em /categorias).")
            return
        cs = self.state["cats"].get(slug(cat["name"]))
        items = effective_items(cs, self.cfg) if cs else []
        if len(parts) > 1:
            items = [i for i in items if letter_of(i["title"]) == parts[1].upper()]
        items.sort(key=lambda i: norm(i["title"]))
        if not items:
            self.reply(chat_id, "Nada encontrado ainda.")
            return
        lines = [f"🖼️ {i['title']}" + (f" ({i['count']})" if i['count'] else "") for i in items[:80]]
        more = f"\n… e mais {len(items) - 80} (usa a letra: /titulos {parts[0]} A)" if len(items) > 80 else ""
        self.reply(chat_id, f"{cat['name']} — {len(items)} títulos \n\n" + "\n".join(lines) + more)

    def convo_step(self, chat_id, text):
        c = self.convo[chat_id]
        d, step = c["data"], c["step"]
        if step == "name":
            d["name"] = text[:40]
            c["step"] = "emoji"
            self.reply(chat_id, "2/4 — Emoji? (ou - para nenhum)")
        elif step == "emoji":
            d["emoji"] = "" if text == "-" else text[:4]
            c["step"] = "post"
            self.reply(chat_id, "3/4 — Link do TÓPICO (t.me/c/123/45).")
        elif step == "post":
            try:
                channel, topic_id = parse_topic_ref(text)
            except ValueError as e:
                self.reply(chat_id, str(e))
                return
            d["topic_id"] = topic_id
            if channel:
                d["channel"] = str(channel)
                c["step"] = "episodic"
                self.reply(chat_id, "4/4 — Tem episódios/capítulos?\ns = séries, animes, mangás · n = filmes")
            else:
                c["step"] = "channel"
                self.reply(chat_id, "Qual é o grupo? (@usuario, link ou ID -100…)" +
                           (f"\nou - para usar o canal por omissão ({self.cfg['channel']})" if self.cfg["channel"] else ""))
        elif step == "channel":
            if text == "-":
                if not self.cfg["channel"]:
                    self.reply(chat_id, "Ainda não há grupo por omissão. Envia o @usuario ou ID do grupo.")
                    return
                d["channel"] = ""
            else:
                m = re.search(r"t\.me/([A-Za-z0-9_]{4,})", text)
                d["channel"] = ("@" + m.group(1)) if m else text
            c["step"] = "episodic"
            self.reply(chat_id, "4/4 — Tem episódios/capítulos?\ns = séries, animes, mangás · n = filmes")
        elif step == "episodic":
            d["episodic"] = text.lower().startswith("s")
            self.convo.pop(chat_id, None)
            with self.lock:
                self.cfg["categories"].append({"name": d["name"], "emoji": d["emoji"], "topic_id": d["topic_id"],
                                               "channel": d.get("channel", ""), "episodic": d["episodic"]})
            self.save_cfg()
            self.wake.set()
            self.reply(chat_id, f"✅ {d['emoji']} {d['name']} adicionada (tópico {d['topic_id']}).\nA ler… vê o progresso em /status.")


# ----------------------------------------------------------------------------
# Arranque
# ----------------------------------------------------------------------------
def ask(prompt, default=""):
    v = input(f"{prompt}" + (f" [{default}]" if default else "") + ": ").strip()
    return v or default


def configure(existing=None):
    cfg = dict(DEFAULT_CONFIG)
    cfg.update(existing or {})
    print("\n=== Configuração (só a 1.ª vez; o resto faz-se no bot) ===")
    cfg["api_id"] = int(ask("API ID", str(cfg["api_id"] or "")))
    cfg["api_hash"] = ask("API Hash", cfg["api_hash"])
    cfg["bot_token"] = ask("Token do bot (criado no @BotFather)", cfg["bot_token"])
    cfg["owner_id"] = int(ask("O teu ID de utilizador do Telegram (Enter = o 1.º que enviar /start)", str(cfg["owner_id"] or "0")) or 0)
    cfg["channel"] = ask("Grupo por omissão (@username, link ou ID; pode ficar vazio)", cfg["channel"])
    cfg["catalog_title"] = ask("Título do catálogo", cfg["catalog_title"] if cfg["catalog_title"] != "Catálogo" else "Animes | Mangás 308")
    if not cfg["categories"]:
        print("\n--- Os 3 tópicos principais (cola o link de uma mensagem de cada tópico, ex.: t.me/c/123/45) ---")
        for name, emoji in (("Animes", "🎌"), ("Mangás", "📚"), ("Manhwas", "📖")):
            while True:
                try:
                    channel, topic_id = parse_topic_ref(ask(f"Link do tópico de {name}"))
                    break
                except ValueError as e:
                    print(e)
            cfg["categories"].append({"name": name, "emoji": emoji, "topic_id": topic_id,
                                      "channel": str(channel) if channel else "", "episodic": True})
    save_json(CONFIG_FILE, cfg)
    return cfg


def apply_env(cfg):
    """Variáveis de ambiente (Railway) têm prioridade sobre o ficheiro de configuração."""
    out = dict(cfg or {})
    for var, (key, conv) in {"API_ID": ("api_id", int), "API_HASH": ("api_hash", str), "BOT_TOKEN": ("bot_token", str),
                             "OWNER_ID": ("owner_id", int), "CHANNEL": ("channel", str),
                             "CATALOG_TITLE": ("catalog_title", str)}.items():
        v = os.environ.get(var, "").strip()
        if v:
            out[key] = conv(v)
    return out if (cfg is not None or out) else None


def setup_loop():
    import asyncio                                   # Python 3.14 já não cria o event loop sozinho
    try:
        asyncio.get_event_loop()
    except RuntimeError:
        asyncio.set_event_loop(asyncio.new_event_loop())


def main():
    ap = argparse.ArgumentParser(description="Catálogo Telegraph controlado por bot (Termux / Railway)")
    ap.add_argument("--string-session", action="store_true", help="faz um login novo e imprime a sessão para a variável TELETHON_SESSION")
    ap.add_argument("--configurar", action="store_true")
    ap.add_argument("--refazer", action="store_true", help="apaga a cache e relê os tópicos do zero")
    ap.add_argument("--apagar", action="store_true", help="esvazia o catálogo publicado e recomeça do zero")
    args = ap.parse_args()

    if args.string_session:
        base = apply_env(load_json(CONFIG_FILE, None)) or {}
        api_id = int(base.get("api_id") or ask("API ID"))
        api_hash = base.get("api_hash") or ask("API Hash")
        setup_loop()
        from telethon.sync import TelegramClient
        from telethon.sessions import StringSession
        with TelegramClient(StringSession(), api_id, api_hash) as c:
            print("\nTELETHON_SESSION=" + c.session.save())
            print("(Guarda como variável no Railway. Dá acesso total à tua conta: não a partilhes.)")
        return

    cfg = load_json(CONFIG_FILE, None)
    if cfg is None and os.environ.get("CONFIG_JSON"):          # 1.º arranque na cloud: usa a config colada na variável
        cfg = json.loads(os.environ["CONFIG_JSON"])
    cfg = apply_env(cfg)
    if cfg is None or args.configurar or not (cfg.get("api_id") and cfg.get("api_hash") and cfg.get("bot_token")):
        if not sys.stdin.isatty():
            sys.exit("Faltam variáveis: API_ID, API_HASH, BOT_TOKEN (e CONFIG_JSON com os tópicos no 1.º arranque).")
        cfg = configure(cfg)
    save_json(CONFIG_FILE, cfg)
    for k, v in DEFAULT_CONFIG.items():
        cfg.setdefault(k, v)
    state = load_json(STATE_FILE, {})
    if args.refazer:
        state.pop("cats", None)
    if args.apagar:
        print("A esvaziar o catálogo antigo no Telegraph…")
        print(f"   {wipe_catalog(state)} páginas esvaziadas.")

    setup_loop()
    from telethon.sync import TelegramClient
    from telethon.sessions import StringSession
    sess = os.environ.get("TELETHON_SESSION", "").strip()
    client = TelegramClient(StringSession(sess) if sess else SESSION_FILE, int(cfg["api_id"]), cfg["api_hash"],
                            flood_sleep_threshold=120, connection_retries=-1, retry_delay=3, auto_reconnect=True)
    client.connect()
    if not client.is_user_authorized() and not sys.stdin.isatty():
        sys.exit("Sessão inválida ou em falta: gera com  python catalogo_topicos.py --string-session  e guarda em TELETHON_SESSION.")
    client.start()                                   # login próprio (telefone + código) na 1.ª vez, se for interativo
    signal.signal(signal.SIGTERM, lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))
    bot = Bot(cfg["bot_token"])
    try:
        uname = bot.call("getMe").get("username", "")
        if uname and uname != cfg.get("bot_username"):
            cfg["bot_username"] = uname
            save_json(CONFIG_FILE, cfg)
            state["layout"] = 0                              # força republicar com o link do bot
    except Exception as e:
        print(f"(aviso) getMe falhou: {e}")
    app = Catalogo(cfg, state, bot, client)
    threading.Thread(target=app.bot_loop, daemon=True, name="bot").start()
    threading.Thread(target=app.card_loop, daemon=True, name="card").start()
    app.say("Pronto. Abre o teu bot no Telegram e envia /start" + ("" if not cfg["owner_id"] else " (ou /status)."))
    app.notify("🟢 Catálogo iniciado. /status mostra o progresso.")
    try:
        app.engine_loop()
    except KeyboardInterrupt:
        print("\nTerminado. (O progresso fica guardado.)")
    finally:
        save_json(STATE_FILE, state)
        client.disconnect()


if __name__ == "__main__":
    main()
