from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from functools import wraps
import time
from typing import ParamSpec, TypeVar

P = ParamSpec("P")
R = TypeVar("R")


# 1. REUSABLE DECORATOR: Logs calls and measures execution time
def log_and_time(func: Callable[P, R]) -> Callable[P, R]:
    @wraps(func)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        start = time.perf_counter()
        result = func(*args, **kwargs)
        elapsed = time.perf_counter() - start
        print(f"[LOG] {func.__name__} finished in {elapsed:.6f}s")
        return result

    return wrapper


# 2. CUSTOM CONTEXT MANAGER: Tracks resource setup, active state, and cleanup
class BatchSession:
    def __init__(self, session_name: str) -> None:
        self.session_name = session_name
        self.active = False
        self.closed = False
        self.processed_count = 0

    def __enter__(self) -> "BatchSession":
        self.active = True
        print(f"[SESSION START] {self.session_name}")
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> bool:
        self.active = False
        self.closed = True
        print(f"[SESSION END] {self.session_name} (items processed: {self.processed_count})")
        return False  # Do not suppress exceptions


@contextmanager
def managed_batch(session_name: str) -> Iterator[BatchSession]:
    session = BatchSession(session_name)
    session.__enter__()
    try:
        yield session
    finally:
        session.__exit__(None, None, None)


# 3. GENERATOR-BASED DATA PROCESSOR: Streams, cleans, filters, and transforms records lazily
def stream_valid_amounts(raw_records: Iterable[dict[str, object]]) -> Iterator[float]:
    for record in raw_records:
        status = str(record.get("status", "")).lower()
        amount = record.get("amount")
        if status == "paid" and isinstance(amount, int | float) and amount > 0:
            yield round(float(amount), 2)


def apply_tax(amounts: Iterable[float], tax_rate: float = 0.1) -> Iterator[float]:
    for amount in amounts:
        yield round(amount * (1.0 + tax_rate), 2)


@log_and_time
def run_pipeline(
    raw_records: Iterable[dict[str, object]],
    session_name: str = "daily-sales",
    tax_rate: float = 0.1,
) -> list[float]:
    results: list[float] = []
    with BatchSession(session_name) as session:
        valid_stream = stream_valid_amounts(raw_records)
        taxed_stream = apply_tax(valid_stream, tax_rate=tax_rate)
        for final_amount in taxed_stream:
            session.processed_count += 1
            results.append(final_amount)
    return results


if __name__ == "__main__":
    sample_data: list[dict[str, object]] = [
        {"id": 1, "status": "paid", "amount": 100.0},
        {"id": 2, "status": "pending", "amount": 50.0},
        {"id": 3, "status": "paid", "amount": -10.0},
        {"id": 4, "status": "paid", "amount": 40.0},
    ]
    output = run_pipeline(sample_data, session_name="demo-batch", tax_rate=0.1)
    print("Processed totals:", output)