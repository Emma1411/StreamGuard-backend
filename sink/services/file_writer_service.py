import base64
import json
import os
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import TextIO

MAX_OPEN_FILES = 6


def _json_default(obj):
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, (bytes, bytearray)):
        return base64.b64encode(obj).decode("ascii")
    raise TypeError(f"type non sérialisable : {type(obj)}")


class FileWriterService:
    """JSONL partitionné : <base>/<kind>/dt=YYYY-MM-DD/hour=HH/<kind>-<instance>.jsonl (UTC)."""

    def __init__(self, base_dir: Path, instance: str):
        self._base = base_dir
        self._instance = instance
        self._handles: dict[Path, TextIO] = {}

    def _path(self, kind: str, ts: datetime) -> Path:
        return (
            self._base / kind / f"dt={ts:%Y-%m-%d}" / f"hour={ts:%H}"
            / f"{kind}-{self._instance}.jsonl"
        )

    def write(self, kind: str, ts: datetime, record: dict) -> None:
        path = self._path(kind, ts)
        handle = self._handles.get(path)
        if handle is None:
            path.parent.mkdir(parents=True, exist_ok=True)
            handle = path.open("a", encoding="utf-8")
            self._handles[path] = handle
        handle.write(json.dumps(record, ensure_ascii=False, default=_json_default) + "\n")

    def flush(self) -> None:
        for handle in self._handles.values():
            handle.flush()
            os.fsync(handle.fileno())
        if len(self._handles) > MAX_OPEN_FILES:
            for path in sorted(self._handles)[: len(self._handles) - MAX_OPEN_FILES]:
                self._handles.pop(path).close()

    def close(self) -> None:
        self.flush()
        for handle in self._handles.values():
            handle.close()
        self._handles.clear()