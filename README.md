# Generator-Based Data Processor, Reusable Decorator And Custom Context Manager

## Components
- Generator Pipeline (`stream_valid_amounts`, `apply_tax`): Lazily filters paid positive records and applies tax one item at a time using `yield`.
- Reusable Decorator (`@log_and_time`): Uses `functools.wraps` to log function execution time while preserving function metadata.
- Custom Context Manager (`BatchSession` & `managed_batch`): Guarantees setup and cleanup of processing sessions even if an exception occurs.

## How to Run
```bash
pip install -r requirements.txt
python app/processor.py
python -m pytest -v