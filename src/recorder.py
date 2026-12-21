"""Append-only JSON lines, one file per UTC hour, flushed on every write."""
import json
import time
from pathlib import Path


class Recorder:
    def __init__(self, folder):
        self.folder = Path(folder)
        self.folder.mkdir(parents=True, exist_ok=True)
        self.hour, self.handle = None, None

    def write(self, rows):
        hour = time.strftime("%Y%m%dT%H", time.gmtime())
        if hour != self.hour:
            if self.handle:
                self.handle.close()
            self.handle = open(self.folder / f"{hour}.jsonl", "a", encoding="utf-8")
            self.hour = hour
        for row in rows:
            self.handle.write(json.dumps(row, separators=(",", ":")) + "\n")
        self.handle.flush()
