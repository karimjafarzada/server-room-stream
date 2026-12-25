import math
import os
from dataclasses import dataclass
from pathlib import Path

from stream.windows import Policy

STUDENT_ID = "2026200605"
POLICY = Policy.for_student(STUDENT_ID)
PARTITIONS = 3
TOPIC = "server-room-temperature-v1"
GROUP = "temperature-windows-v1"
BROKER = os.getenv("BROKER", "kafka:9092")
DATA = Path(os.getenv("DATA_DIR", "/data"))
REPLAY = DATA / "replay.jsonl"


@dataclass(frozen=True)
class Source:
    seed: int = 42
    ticks: int = 720
    late_pct: int = 5
    bad_pct: int = 1

    def __post_init__(self):
        if self.ticks < 200 or self.ticks % 2:
            raise ValueError("TICKS must be even and at least 200")
        if min(self.late_pct, self.bad_pct) < 0 or self.late_pct + self.bad_pct > 40:
            raise ValueError("LATE_PCT and BAD_PCT must be nonnegative and sum to at most 40")

    @classmethod
    def from_env(cls):
        return cls(*(int(os.getenv(key, default)) for key, default in (
            ("SEED", cls.seed), ("TICKS", cls.ticks),
            ("LATE_PCT", cls.late_pct), ("BAD_PCT", cls.bad_pct)
        )))

    @property
    def profile(self):
        return (f"v1:{self.seed}:{self.ticks}:{self.late_pct}:{self.bad_pct}:"
                f"{POLICY.width}:{POLICY.allowance}")


def replay_speed() -> float:
    value = float(os.getenv("SPEED", "300"))
    if not math.isfinite(value) or value < 0:
        raise ValueError("SPEED must be finite and nonnegative")
    return value
