"""Controlo central de ritmo: intervalo adaptativo + bloqueio persistido em disco."""
import json
import os
import time


class Pacer:
    """Intervalo entre pedidos: duplica após FloodWait, desce 15% a cada 20 sucessos."""

    def __init__(self, base, floor, ceiling=10.0):
        self.floor, self.ceiling = floor, max(ceiling, base)
        self.interval = max(base, floor)
        self.ok_streak = 0
        self.last = 0.0

    def wait(self, sleep):
        left = self.last + self.interval - time.time()
        if left > 0:
            sleep(left)
        self.last = time.time()

    def success(self):
        self.ok_streak += 1
        if self.ok_streak >= 20:
            self.interval = max(self.floor, self.interval * 0.85)
            self.ok_streak = 0

    def flood(self):
        self.interval = min(self.ceiling, self.interval * 2)
        self.ok_streak = 0


def remember_flood(path, seconds):
    try:
        until = max(time.time() + seconds, pending_until(path))
        with open(path + ".tmp", "w") as f:
            json.dump({"until": until}, f)
        os.replace(path + ".tmp", path)
    except OSError:
        pass


def pending_until(path):
    try:
        with open(path) as f:
            return float(json.load(f)["until"])
    except (OSError, ValueError, KeyError, TypeError):
        return 0.0


WINDOWS = (300, 900, 3600)
LEVELS = ("NORMAL", "CAUTELA", "RESTRITO")
LEVEL_MULT = {"NORMAL": 1.0, "CAUTELA": 0.7, "RESTRITO": 0.5}


class Budget:
    """Antiflood do encaminhamento em lote: 3 janelas móveis (5, 15 e 60 min).

    Em cada janela limita mensagens E pedidos (lotes). Um FloodWait real:
      - aprende os limites (80% do volume visto em cada janela);
      - sobe o perfil NORMAL -> CAUTELA -> RESTRITO e bloqueia só o lote pelo tempo pedido;
    Horas sem flood relaxam os limites aprendidos (+10%) e descem o perfil.
    O envio é distribuído de forma uniforme (sem rajadas "100 msgs -> pausa"), e o
    estado fica em disco para sobreviver a reinícios.
    """

    def __init__(self, path, quota, floor, ceiling, window=3600, clock=time.time):
        self.path, self.clock = path, clock
        hour = min(max(float(quota), float(floor)), float(ceiling))
        self.hour_floor, self.hour_ceiling = float(floor), float(ceiling)
        scale = hour / 3000.0
        # limites-base do perfil NORMAL: (mensagens, pedidos) por janela
        self.base = {300: (hour * 0.20, max(6, 10 * scale)),
                     900: (hour * 0.50, max(12, 25 * scale)),
                     3600: (hour, max(30, 60 * scale))}
        self.floors = {300: (max(60, self.hour_floor * 0.2), 3),
                       900: (max(150, self.hour_floor * 0.5), 6),
                       3600: (self.hour_floor, 15)}
        self.level = "NORMAL"
        self.learned = {}          # {janela: [msgs, pedidos]}
        self.events = []           # [ts, n_msgs]   (lotes)
        self.singles = []          # [ts, n_msgs]   (envios 1 a 1, agrupados em blocos de 5 s)
        self.blocked_until = 0.0
        self.next_ok = 0.0
        self.last_flood = 0.0
        self.changed = self.clock()
        self.ok_msgs = 0
        self.ok_batches = 0
        self._load()

    # ---------- persistência ----------
    def _load(self):
        try:
            with open(self.path) as f:
                d = json.load(f)
            self.level = d.get("level", "NORMAL") if d.get("level") in LEVELS else "NORMAL"
            self.learned = {int(k): [float(v[0]), float(v[1])] for k, v in d.get("learned", {}).items()}
            self.events = [[float(t), int(n)] for t, n in d.get("events", [])]
            self.singles = [[float(t), int(n)] for t, n in d.get("singles", [])]
            self.blocked_until = float(d.get("blocked_until", 0))
            self.last_flood = float(d.get("last_flood", 0))
            self.changed = float(d.get("changed", self.changed))
            self.ok_msgs = int(d.get("ok_msgs", 0))
            self.ok_batches = int(d.get("ok_batches", 0))
        except (OSError, ValueError, TypeError, KeyError, IndexError):
            pass

    def _save(self):
        try:
            with open(self.path + ".tmp", "w") as f:
                json.dump({"level": self.level, "learned": {str(k): v for k, v in self.learned.items()},
                           "events": self.events, "singles": self.singles, "blocked_until": self.blocked_until,
                           "last_flood": self.last_flood, "changed": self.changed,
                           "ok_msgs": self.ok_msgs, "ok_batches": self.ok_batches}, f)
            os.replace(self.path + ".tmp", self.path)
        except OSError:
            pass

    # ---------- medição ----------
    def _trim(self):
        cutoff = self.clock() - WINDOWS[-1]
        self.events = [e for e in self.events if e[0] > cutoff]
        self.singles = [e for e in self.singles if e[0] > cutoff]

    def _usage(self, window):
        cutoff = self.clock() - window
        ev = [e for e in self.events if e[0] > cutoff]
        # envios 1 a 1 contam como mensagens (mas não como pedidos de lote)
        singles = sum(n for t, n in self.singles if t > cutoff)
        return sum(n for _, n in ev) + singles, len(ev)

    def limits(self, window):
        """(mensagens, pedidos) efetivos na janela, para o perfil atual + o que foi aprendido."""
        m, r = self.base[window]
        mult = LEVEL_MULT[self.level]
        m, r = m * mult, r * mult
        if window in self.learned:
            m, r = min(m, self.learned[window][0]), min(r, self.learned[window][1])
        fm, fr = self.floors[window]
        return max(fm, m), max(fr, r)

    @property
    def quota(self):
        return self.limits(3600)[0]

    def used(self):
        self._trim()
        return self._usage(3600)[0]

    def allowance(self):
        self._trim()
        room = []
        for w in WINDOWS:
            lm, _ = self.limits(w)
            room.append(lm - self._usage(w)[0])
        return max(0, int(min(room)))

    def can_send(self, n):
        now = self.clock()
        self._recover(now)
        if now < self.blocked_until or now < self.next_ok:
            return False
        self._trim()
        for w in WINDOWS:
            lm, lr = self.limits(w)
            um, ur = self._usage(w)
            if um + n > lm or ur + 1 > lr:
                return False
        return True

    def _free_at(self, window, need):
        """Instante em que a janela liberta `need` mensagens."""
        now = self.clock()
        items = sorted((t, n) for t, n in self.events + self.singles if t > now - window)
        freed = 0
        for t, n in items:
            freed += n
            if freed >= need:
                return t + window
        return now + window

    def single_gate(self, sleep):
        """Porta do envio 1 a 1: partilha o MESMO orçamento e o mesmo ritmo do lote.

        Espera (1) o bloqueio de um FloodWait, (2) folga em todas as janelas e (3) a próxima
        vaga do ritmo uniforme; depois reserva a vaga e conta a mensagem.
        `sleep(segundos, flood_flag)` deve ser interrompível (cancelar/watchdog)."""
        import random
        while True:
            now = self.clock()
            self._recover(now)
            if now < self.blocked_until:
                sleep(min(self.blocked_until - now, 30.0), True)
                continue
            self._trim()
            wait = self.next_ok - now
            for w in WINDOWS:
                lm, _ = self.limits(w)
                um, _ = self._usage(w)
                if um + 1 > lm:
                    wait = max(wait, self._free_at(w, um + 1 - lm) - now)
            if wait <= 0:
                break
            sleep(min(wait, 30.0), wait > 5)
        now = self.clock()
        self.next_ok = max(self.next_ok, now) + random.uniform(1.0, 1.2) * 3600.0 / max(1.0, self.quota)
        if self.singles and now - self.singles[-1][0] < 5:
            self.singles[-1][1] += 1
        else:
            self.singles.append([now, 1])
        self.ok_msgs += 1
        if now - getattr(self, "_single_saved", 0.0) >= 15:
            self._single_saved = now
            self._save()

    # ---------- eventos ----------
    def record(self, n, pause=0.0):
        now = self.clock()
        self.events.append([now, n])
        self.ok_msgs += n
        self.ok_batches += 1
        lm, lr = self.limits(3600)
        # ritmo uniforme: respeita tanto o limite de mensagens como o de pedidos
        self.next_ok = now + max(pause, n * 3600.0 / lm, 3600.0 / lr)
        self._save()

    def on_flood(self, seconds):
        import random
        now = self.clock()
        self._trim()
        for w in WINDOWS:
            um, ur = self._usage(w)
            cm, cr = self.limits(w)
            fm, fr = self.floors[w]
            if um > 0:
                cm = min(cm, max(fm, um * 0.8))
            if ur > 0:
                cr = min(cr, max(fr, ur * 0.8))
            self.learned[w] = [cm, cr]
        i = LEVELS.index(self.level)
        self.level = LEVELS[min(i + 1, len(LEVELS) - 1)]
        self.last_flood = now
        self.blocked_until = now + seconds + random.uniform(30, 90)
        self.changed = now
        self.ok_msgs = self.ok_batches = 0
        self._save()
        return int(self.quota)

    def _recover(self, now):
        if self.last_flood <= 0 or now < self.blocked_until:
            return
        since = now - self.last_flood
        moved = False
        if self.level == "RESTRITO" and since >= 7200 and self.ok_batches >= 20 and self.ok_msgs >= 2000:
            self.level, moved = "CAUTELA", True
        elif self.level == "CAUTELA" and since >= 14400 and self.ok_batches >= 40 and self.ok_msgs >= 4000:
            self.level, moved = "NORMAL", True
        if moved:
            self.ok_msgs = self.ok_batches = 0
        # a cada 2 h estáveis, os limites aprendidos relaxam 5% (ou 15% ao descer de perfil)
        if moved or (now - self.changed >= 7200 and since >= 7200 and self.learned):
            f = 1.15 if moved else 1.05
            for w in list(self.learned):
                bm, br = self.base[w]
                m, r = self.learned[w][0] * f, self.learned[w][1] * f
                if m >= bm and r >= br:
                    del self.learned[w]
                else:
                    self.learned[w] = [m, r]
            self.changed = now
            self._save()
