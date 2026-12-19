"""Bridge to the compiled C++20 retry_engine binary with deterministic Python fallback."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
from typing import Dict


_DEFAULT_BIN = Path(__file__).resolve().parents[2] / "engine" / "build" / "retry_engine"


def _resolve_engine_bin() -> Path:
    return Path(os.environ.get("RELAYDESK_ENGINE_BIN", str(_DEFAULT_BIN)))


def _fnv1a_64_py(text: str) -> int:
    h = 14695981039346656037
    for b in text.encode("utf-8"):
        h ^= b
        h = (h * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return h


def _splitmix64_py(seed: int) -> int:
    z = (seed + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
    return z ^ (z >> 31)


def plan_retry(
    idempotency_key: str,
    attempt: int,
    *,
    base_ms: int = 100,
    cap_ms: int = 10000,
    shards: int = 8,
) -> Dict[str, object]:
    """Compute shard id and full-jitter exponential backoff via C++20 engine when available."""
    engine_bin = _resolve_engine_bin()
    if engine_bin.is_file() and os.access(engine_bin, os.X_OK):
        proc = subprocess.run(
            [
                str(engine_bin),
                "--plan",
                idempotency_key,
                str(max(0, attempt)),
                str(max(1, base_ms)),
                str(max(1, cap_ms)),
                str(max(1, shards)),
            ],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            data = json.loads(proc.stdout.strip())
            data["engine"] = "cpp20"
            return data

    h = _fnv1a_64_py(idempotency_key)
    ceil_ms = min(cap_ms, base_ms << min(attempt, 20))
    seed = h ^ ((attempt * 0x517CC1B727220A95) & 0xFFFFFFFFFFFFFFFF)
    delay = _splitmix64_py(seed) % (ceil_ms + 1)
    return {
        "shard": h % max(1, shards),
        "hash": str(h),
        "delay_ms": int(delay),
        "engine": "python-fallback",
    }
