"""Single source of truth for date split boundaries and discrete indicator periods."""

DATA_START: str = "2020-01-01"
TRAIN_START: str = "2020-07-01"
BLIND_START: str = "2025-01-01"
PERIODS: tuple[int, ...] = (6, 12, 24, 48, 60, 120, 240)
