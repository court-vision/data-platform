# Peewee has no types, and a checker reading its source takes a row's column for the Field that
# declares it: `record.minutes` would be a DecimalField, not a number, and 70 of the first 90
# errors said so. Known here as Any, so what is checked is what this platform sends and reads.
from typing import Any

def __getattr__(name: str) -> Any: ...
