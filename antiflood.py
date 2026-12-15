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


class Budget:
    """Quota de mensagens encaminhadas por janela móvel (padrão 1 h), guardada em disco.

    - Distribui o envio de forma uniforme (quota/janela) em vez de rajadas.
    - Num FloodWait aprende: nova quota = 80% do que foi enviado na janela.
    - Sobe 10% por janela limpa (até ao teto) para ir testando o limite real.
    """

    def __init__(self, path, quota, floor, ceiling, window=3600):
        self.path, self.floor, self.ceiling, self.window = path, float(floor), float(ceiling), float(window)
        self.quota = min(max(float(quota), self.floor), self.ceiling)
        self.events, self.blocked_until, self.next_ok = [], 0.0, 0.0
        self.changed = time.time()
        try:
            with open(path) as f:
                d = json.load(f)
            self.quota = min(max(float(d.get("quota", self.quota)), self.floor), self.ceiling)
            self.events = [[float(t), int(n)] for t, n in d.get("events", [])]
            self.blocked_until = float(d.get("blocked_until", 0))
            self.changed = float(d.get("changed", self.changed))
        except (OSError, ValueError, TypeError):
            pass

    def _save(self):
        try:
            with open(self.path + ".tmp", "w") as f:
                json.dump({"quota": self.quota, "events": self.events,
                           "blocked_until": self.blocked_until, "changed": self.changed}, f)
            os.replace(self.path + ".tmp", self.path)
        except OSError:
            pass

    def used(self):
        cutoff = time.time() - self.window
        self.events = [e for e in self.events if e[0] > cutoff]
        return sum(n for _, n in self.events)

    def allowance(self):
        return max(0, int(self.quota - self.used()))

    def can_send(self, n):
        now = time.time()
        if now > self.blocked_until and now - self.changed > self.window and self.quota < self.ceiling:
            self.quota = min(self.ceiling, self.quota * 1.1)
            self.changed = now
            self._save()
        return now >= self.blocked_until and now >= self.next_ok and self.allowance() >= n

    def record(self, n, pause=0.0):
        now = time.time()
        self.events.append([now, n])
        self.next_ok = now + max(pause, n * self.window / self.quota)
        self._save()

    def on_flood(self, seconds):
        import random
        used = self.used()
        base = min(self.quota, used) if used > 0 else self.quota
        self.quota = max(self.floor, base * 0.8)
        self.blocked_until = time.time() + seconds + random.uniform(30, 90)
        self.changed = time.time()
        self._save()
        return int(self.quota)
