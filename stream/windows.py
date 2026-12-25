"""Pure event-time rules. All timestamps and durations are whole seconds."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Policy:
    width: int
    allowance: int

    @classmethod
    def for_student(cls, student_id: str):
        if not (student_id.isascii() and student_id.isdecimal()):
            raise ValueError("Student ID must consist of digits")
        return cls(*((30, 10), (60, 30), (120, 60))[int(student_id) % 3])

    def window_start(self, timestamp: int) -> int:
        return timestamp - timestamp % self.width

    def is_closed(self, start: int, max_seen: int | None) -> bool:
        # The watermark belongs to this sensor only. At equality the window is closed.
        return max_seen is not None and max_seen - self.allowance >= start + self.width


@dataclass
class Stats:
    count: int = 0
    total: int = 0

    def add(self, temperature: int) -> None:
        self.count += 1
        self.total += temperature

    @property
    def average(self) -> float:
        return self.total / self.count


class Windows:
    """Accumulate only the deltas for previously unseen events in one transaction."""

    def __init__(self, policy: Policy, clocks: dict[str, int]):
        self.policy = policy
        self.clocks = clocks.copy()
        self.deltas: dict[tuple[str, int], Stats] = {}

    def add(self, sensor: str, timestamp: int, temperature: int) -> bool:
        start = self.policy.window_start(timestamp)
        maximum = self.clocks.get(sensor)
        if self.policy.is_closed(start, maximum):
            return False
        self.clocks[sensor] = timestamp if maximum is None else max(maximum, timestamp)
        self.deltas.setdefault((sensor, start), Stats()).add(temperature)
        return True
