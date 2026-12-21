"""Cut the recordings in data/ into five minute files, the way a live feed would land them.

usage: python lakehouse/make_landing.py <out folder> [polls to keep, default: the 415 behind the published numbers]
"""
import json
import sys
from pathlib import Path

DATA = Path(__file__).parent.parent / "data"
SOURCES = {"served": ("trust_wallet", "received"), "quotes": ("exchange", "at"), "clock": ("clock", "at")}


def main(out, polls):
    rows = {name: [json.loads(line) for path in sorted((DATA / folder).glob("*.jsonl"))
                   for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
            for name, (folder, _) in SOURCES.items()}
    received = sorted({r["received"] for r in rows["served"]})[:polls]
    end = received[-1]
    for name, (_, clock) in SOURCES.items():
        files = {}
        for row in rows[name]:
            if row[clock] <= end:
                files.setdefault(int(row[clock] // 300 * 300), []).append(json.dumps(row))
        folder = Path(out) / name
        folder.mkdir(parents=True, exist_ok=True)
        for start, lines in files.items():
            (folder / f"{start}.json").write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(name, len(files), "files", sum(map(len, files.values())), "rows")


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 415)
