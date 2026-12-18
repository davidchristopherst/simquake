"""Separate random streams, all derived from one seed.

Everything that needs randomness (each network link, each host, the scheduler) gets
its own stream. With one shared generator, taking out a single fault would shift
every random draw after it and change the whole run, and shrinking would never work.
With separate streams, a change mostly affects only what it touches.
"""

from __future__ import annotations

import hashlib
import random

# Bound before environment.py patches the random module.
_Random = random.Random


def derive_seed(seed: int, *labels: object) -> int:
    text = "\x1f".join([str(seed), *(str(label) for label in labels)])
    return int.from_bytes(hashlib.blake2b(text.encode(), digest_size=8).digest(), "big")


def stream(seed: int, *labels: object) -> random.Random:
    return _Random(derive_seed(seed, *labels))
