"""Run the existing refresh command one calendar year at a time."""

import argparse
import os
import tempfile
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from refresh_dates import resolve_refresh_range, split_years


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-date", default="")
    parser.add_argument("--end-date", default="")
    args = parser.parse_args()
    try:
        first, last = resolve_refresh_range(args.start_date, args.end_date)
    except ValueError as exc:
        parser.error(str(exc))
    changed = refresh_years(first, last)
    if output := os.getenv("GITHUB_OUTPUT"):
        with open(output, "a") as stream:
            stream.write(f"sync_changed={'true' if changed else 'false'}\n")


def refresh_years(first, last):
    """Aggregate successful child outputs; an incomplete range raises."""
    changed = False
    with tempfile.TemporaryDirectory() as tmp:
        for start, end in split_years(first, last):
            print(f"Refreshing {start} through {end}", flush=True)
            output = Path(tmp) / f"{start.year}.output"
            subprocess.run(
                [
                    sys.executable,
                    "download.py",
                    "--sync-s3-refresh",
                    "--start_date",
                    str(start),
                    "--end_date",
                    str(end),
                ],
                check=True,
                cwd=Path(__file__).resolve().parents[1],
                env={**os.environ, "GITHUB_OUTPUT": str(output)},
            )
            value = output.read_text().strip()
            if value not in ("sync_changed=true", "sync_changed=false"):
                raise RuntimeError("Missing or invalid refresh outcome")
            changed = changed or value == "sync_changed=true"
    return changed


if __name__ == "__main__":
    main()
