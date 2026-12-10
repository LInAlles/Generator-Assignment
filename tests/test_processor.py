import types
import pytest

from app.processor import (
    BatchSession,
    apply_tax,
    log_and_time,
    managed_batch,
    run_pipeline,
    stream_valid_amounts,
)


def test_generator_is_lazy_and_filters_records() -> None:
    records: list[dict[str, object]] = [
        {"status": "paid", "amount": 20},
        {"status": "cancelled", "amount": 99},
        {"status": "paid", "amount": -5},
        {"status": "paid", "amount": 10.5},
    ]
    gen = stream_valid_amounts(records)
    assert isinstance(gen, types.GeneratorType)
    assert list(gen) == [20.0, 10.5]


def test_apply_tax_generator() -> None:
    taxed = list(apply_tax([100.0, 50.0], tax_rate=0.2))
    assert taxed == [120.0, 60.0]


def test_reusable_decorator_preserves_metadata_and_return() -> None:
    @log_and_time
    def sample_add(a: int, b: int) -> int:
        """Add two numbers."""
        return a + b

    assert sample_add.__name__ == "sample_add"
    assert sample_add.__doc__ == "Add two numbers."
    assert sample_add(3, 4) == 7


def test_custom_context_manager_cleans_up_on_success_and_error() -> None:
    with BatchSession("unit-test") as session:
        assert session.active is True
        assert session.closed is False
    assert session.active is False
    assert session.closed is True

    with pytest.raises(RuntimeError):
        with managed_batch("error-test") as err_session:
            assert err_session.active is True
            raise RuntimeError("boom")
    assert err_session.closed is True


def test_full_pipeline() -> None:
    records: list[dict[str, object]] = [
        {"status": "paid", "amount": 50.0},
        {"status": "unpaid", "amount": 30.0},
    ]
    assert run_pipeline(records, session_name="test-run", tax_rate=0.1) == [55.0]