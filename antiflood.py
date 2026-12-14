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
