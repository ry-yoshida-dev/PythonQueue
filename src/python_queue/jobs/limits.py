MAX_STORED_INTEGER: int = 2**63 - 1
"""Largest integer every store can keep: the largest signed 64-bit one."""

MAX_PRIORITY: int = MAX_STORED_INTEGER
"""Highest priority of a job."""

MIN_PRIORITY: int = -(2**63)
"""Lowest priority of a job."""

MAX_DELAY_SECONDS: float = 315_360_000.0
"""Longest wait before a job starts or is retried: ten years of 365 days."""
