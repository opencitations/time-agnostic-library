# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

"""Writer and reader of the live benchmark, run inside the OSTRICH container.

Both drive the evaluation tool OSTRICH ships, one process per operation: the
writer appends one version per call, the reader evaluates one query pattern per
call. Only the standard library is used, since the script runs on the
interpreter of the OSTRICH image.
"""

import argparse
import json
import os
import subprocess
import time
from pathlib import Path

BUILD_DIR = Path("/opt/ostrich/build")
STORE_DIR = Path("/var/evalrun")
PATCHES_DIR = Path("/var/patches")
OUTPUT_DIR = Path("/out")
DONE_FILE = OUTPUT_DIR / "done"
EVALUATE = str(BUILD_DIR / "ostrich-evaluate")


def store_bytes() -> int:
    with os.scandir(STORE_DIR) as entries:
        return sum(entry.stat().st_size for entry in entries if entry.is_file())


def append_version(index: int, strategy: list[str]) -> dict:
    """Append the version BEAR numbers `index`, which OSTRICH stores as `index - 1`."""
    command = [
        EVALUATE,
        "ingest",
        *strategy,
        str(PATCHES_DIR),
        str(index),
        str(index),
    ]
    started_at = time.time()
    start = time.perf_counter()
    result = subprocess.run(
        command, cwd=STORE_DIR, capture_output=True, text=True, check=True
    )
    elapsed = time.perf_counter() - start
    # The tool prints version, triples read, its own duration in milliseconds,
    # rate and store size.
    fields = result.stdout.strip().splitlines()[-1].split(",")
    return {
        "version": index - 1,
        "started_at": started_at,
        "write_s": elapsed,
        "changes": int(fields[1]),
        "tool_ms": int(fields[2]),
        "store_bytes": store_bytes(),
    }


def run_writer(first: int, last: int, strategy: list[str]) -> None:
    with (OUTPUT_DIR / "writer.jsonl").open("a", encoding="utf-8") as output:
        for index in range(first, last + 1):
            row = append_version(index, strategy)
            output.write(json.dumps(row) + "\n")
            output.flush()


def version_query(evaluation: str) -> list[str]:
    """Row the evaluation tool prints for the query over the whole history.

    It holds offset, limit, count time, a median the tool leaves unset, lookup
    time in microseconds, and number of results.
    """
    section = evaluation.split("--- ---VERSION\n", 1)[1]
    return section.splitlines()[1].split(",")


def run_reader(timeout_s: int) -> None:
    """Evaluate the patterns in rotation until the writer is done.

    The evaluation tool always runs every kind of query on a pattern, so each
    call yields the lookup time of the query over the whole history, next to
    the duration of the whole call.
    """
    pattern_files = sorted((OUTPUT_DIR / "patterns").iterdir())
    count = 0
    with (OUTPUT_DIR / "reader.jsonl").open("a", encoding="utf-8") as output:
        while not DONE_FILE.exists():
            pattern_index = count % len(pattern_files)
            row = {"started_at": time.time(), "pattern": pattern_index}
            start = time.perf_counter()
            # A query that fails or times out while the store is being written
            # is a result of the benchmark, so it is recorded.
            try:
                result = subprocess.run(
                    [EVALUATE, "query", str(pattern_files[pattern_index]), "1"],
                    cwd=STORE_DIR,
                    capture_output=True,
                    text=True,
                    timeout=timeout_s,
                    check=True,
                )
                _, _, _, _, lookup_us, rows = version_query(result.stdout)
                row |= {"lookup_us": int(lookup_us), "rows": int(rows)}
            except subprocess.TimeoutExpired:
                row["error"] = "timeout"
            except subprocess.CalledProcessError as error:
                row["error"] = f"exit {error.returncode}: {error.stderr[-200:]}"
            row["latency_s"] = time.perf_counter() - start
            output.write(json.dumps(row) + "\n")
            output.flush()
            count += 1


def main() -> None:
    parser = argparse.ArgumentParser()
    roles = parser.add_subparsers(dest="role", required=True)
    writer = roles.add_parser("writer")
    writer.add_argument("first", type=int)
    writer.add_argument("last", type=int)
    writer.add_argument("strategy", nargs=2)
    reader = roles.add_parser("reader")
    reader.add_argument("timeout_s", type=int)
    args = parser.parse_args()
    if args.role == "writer":
        run_writer(args.first, args.last, args.strategy)
    else:
        run_reader(args.timeout_s)


if __name__ == "__main__":
    main()
