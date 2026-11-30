# Development

```bash
pip install -e ".[dev]"
ruff check .
mypy .
pytest
```

CI runs ruff, mypy (including the tests) and pytest. Tests cover the client against a mocked
transport and, in `tests/test_compositions_broker_contract.py`, against the real broker app (skipped when the broker is not installed).
Build check: `python -m build && twine check dist/*`.
