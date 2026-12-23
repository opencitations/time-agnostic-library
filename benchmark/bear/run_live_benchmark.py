# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

"""Live benchmark: versions reach a running store while a client queries it.

The versions are the BEAR-B changesets as distributed. OSTRICH takes them
through its own evaluation tool, called once per version. The OCDM side turns
each of them into data changes and provenance snapshots with the converter of
the library, and sends both to a triplestore in one SPARQL update. On both
sides a reader asks for the whole history of one BEAR-B query pattern at a
time, in rotation.
"""

import argparse
import json
import multiprocessing
import os
import shutil
import subprocess
import time
from datetime import datetime
from pathlib import Path

import corpora
import requests
from convert_to_ocdm import (
    AGENT_URI,
    DATA_GRAPH,
    find_cb_files,
    find_ic_files,
    normalize_term,
)
from parse_queries import Query, load_query_set, to_sparql
from protocol import (
    DEFAULT_TIMEOUT_S,
    docker_image_id,
    git_dirty,
    git_revision,
    hardware_info,
)
from sparqlite.exceptions import EndpointError
from store_builders import SYSTEM_IMAGES, prepare_image

from time_agnostic_library.agnostic_query import VersionQuery
from time_agnostic_library.ocdm_converter import IncrementalConversion, OCDMConverter

SCRIPT_DIR = Path(__file__).resolve().parent
LIVE_DIR = corpora.DATA_DIR / "live"
LIVE_CORPORA = ("bear-b-daily", "bear-b-hourly", "bear-b-instant")

# The strategies of the batch ingestion in store_builders.py.
OSTRICH_STRATEGIES = {
    "bear-b-daily": ("interval", "5"),
    "bear-b-hourly": ("interval", "50"),
    "bear-b-instant": ("time", "20"),
}

VIRTUOSO_IMAGE = (
    "docker.io/openlink/virtuoso-opensource-7:7.2.17@sha256:"
    "0dbe1ab4fa0cb7bbafc1f6c0c2b0a5d6f22d918dbd17672f2ddb24580aa6756a"
)
# The container is disposable and published on the loopback interface only.
VIRTUOSO_PASSWORD = "dba"
# Virtuoso truncates larger results.
VIRTUOSO_MAX_ROWS = 1048576

SPECIALIZATION_OF = "<http://www.w3.org/ns/prov#specializationOf>"
SNAPSHOT_COUNT_QUERY = (
    "SELECT (COUNT(?snapshot) AS ?n) WHERE { GRAPH ?g { "
    f"?snapshot {SPECIALIZATION_OF} ?entity }} }}"
)
TRIPLE_COUNT_QUERY = (
    f"SELECT (COUNT(*) AS ?n) WHERE {{ GRAPH <{DATA_GRAPH}> {{ ?s ?p ?o }} }}"
)
CONVERTER = OCDMConverter(DATA_GRAPH, AGENT_URI, normalize_term)


def bear_patterns(corpus: corpora.Corpus) -> list[Query]:
    return [
        pattern for query_set in corpus.queries for pattern in load_query_set(query_set)
    ]


def run_metadata(args: argparse.Namespace, image: str) -> dict:
    return {
        "system": args.system,
        "corpus": args.corpus,
        "base_size": args.base_size,
        "replication": args.replication,
        "query_timeout_s": args.timeout,
        "image": image,
        "image_id": docker_image_id(image),
        "git_revision": git_revision(),
        "git_dirty": git_dirty(),
        "hardware": hardware_info(),
    }


# OSTRICH


def link_patches(corpus: corpora.Corpus, base_file: Path, patches: Path) -> None:
    """Lay the files out as the OSTRICH evaluation tool expects them."""
    initial = patches / "alldata.IC.nt"
    changesets = patches / "alldata.CB.nt"
    initial.mkdir(parents=True)
    changesets.mkdir()
    os.link(base_file, initial / "000001.nt")
    with os.scandir(corpus.dir / "CB") as entries:
        for entry in entries:
            if entry.name.endswith(".nt") and entry.is_file():
                os.link(entry.path, changesets / entry.name)


def run_ostrich(args: argparse.Namespace, base_file: Path, run_dir: Path) -> dict:
    corpus = corpora.get(args.corpus)
    image = SYSTEM_IMAGES["ostrich"]
    prepare_image("ostrich")
    strategy = OSTRICH_STRATEGIES[corpus.name]
    patches = run_dir / "patches"
    store = run_dir / "store"
    link_patches(corpus, base_file, patches)
    store.mkdir()
    pattern_dir = run_dir / "patterns"
    pattern_dir.mkdir()
    for index, pattern in enumerate(bear_patterns(corpus)):
        (pattern_dir / f"{index:03}.txt").write_text(f"{' '.join(pattern)} .\n")

    container = f"tal-live-ostrich-{os.getpid()}"
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "--name",
            container,
            "--ulimit",
            "nofile=65536:65536",
            "--entrypoint",
            "sleep",
            "-v",
            f"{store}:/var/evalrun",
            "-v",
            f"{patches}:/var/patches:ro",
            "-v",
            f"{SCRIPT_DIR}:/scripts:ro",
            "-v",
            f"{run_dir}:/out",
            image,
            "infinity",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    script = ["docker", "exec", container, "python3", "/scripts/ostrich_live.py"]
    try:
        start = time.perf_counter()
        subprocess.run([*script, "writer", "1", "1", *strategy], check=True)
        initial_load_s = time.perf_counter() - start
        with subprocess.Popen([*script, "reader", str(args.timeout)]) as reader:
            try:
                subprocess.run(
                    [*script, "writer", "2", str(corpus.num_versions), *strategy],
                    check=True,
                )
            finally:
                (run_dir / "done").touch()
        if reader.returncode:
            raise subprocess.CalledProcessError(reader.returncode, reader.args)
        last_version = subprocess.run(
            [
                "docker",
                "exec",
                "-w",
                "/var/evalrun",
                container,
                "/opt/ostrich/build/ostrich-query-version-materialized",
                str(corpus.num_versions - 1),
                "?",
                "?",
                "?",
            ],
            check=True,
            capture_output=True,
        )
    finally:
        subprocess.run(
            ["docker", "rm", "-f", container], check=True, stdout=subprocess.DEVNULL
        )

    written = len((run_dir / "writer.jsonl").read_text().splitlines())
    last_version_triples = last_version.stdout.count(b"\n")
    if written != corpus.num_versions or not last_version_triples:
        msg = (
            f"OSTRICH holds {written} of {corpus.num_versions} versions, "
            f"the last one with {last_version_triples} triples"
        )
        raise RuntimeError(msg)
    for working_dir in (patches, store, pattern_dir):
        shutil.rmtree(working_dir)
    (run_dir / "done").unlink()
    return {
        **run_metadata(args, image),
        "strategy": list(strategy),
        "initial_load_s": initial_load_s,
        "check": {
            "versions_written": written,
            "last_version_triples": last_version_triples,
        },
    }


# OCDM


def isql(container: str, *statements: str) -> None:
    subprocess.run(
        [
            "docker",
            "exec",
            container,
            "isql",
            "1111",
            "dba",
            VIRTUOSO_PASSWORD,
            *(f"exec={statement}" for statement in statements),
        ],
        check=True,
        capture_output=True,
    )


def start_virtuoso(container: str, port: int, load_dir: Path, buffers: int) -> str:
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "--name",
            container,
            "-p",
            f"127.0.0.1:{port}:8890",
            "-e",
            f"DBA_PASSWORD={VIRTUOSO_PASSWORD}",
            "-e",
            "VIRT_Parameters_DirsAllowed=., /data, /opt/virtuoso-opensource/vad",
            "-e",
            f"VIRT_Parameters_NumberOfBuffers={buffers}",
            "-e",
            f"VIRT_Parameters_MaxDirtyBuffers={buffers * 3 // 4}",
            "-e",
            f"VIRT_SPARQL_ResultSetMaxRows={VIRTUOSO_MAX_ROWS}",
            "-v",
            f"{load_dir}:/data:ro",
            VIRTUOSO_IMAGE,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    endpoint = f"http://127.0.0.1:{port}/sparql"
    for _ in range(120):
        try:
            with requests.get(endpoint, params={"query": "ASK {}"}, timeout=1) as reply:
                if reply.ok:
                    break
        except requests.RequestException:
            pass
        time.sleep(1)
    else:
        msg = f"Virtuoso did not answer at {endpoint}"
        raise RuntimeError(msg)
    isql(
        container,
        'GRANT SPARQL_UPDATE TO "SPARQL";',
        "DB.DBA.RDF_DEFAULT_USER_PERMS_SET('nobody', 7);",
    )
    return endpoint


def virtuoso_bytes(container: str) -> int:
    """Size of the database file after a checkpoint has flushed it.

    Virtuoso refuses queries during a checkpoint, so the size is taken only
    before the first write and after the last one.
    """
    isql(container, "checkpoint;")
    size = subprocess.run(
        ["docker", "exec", container, "stat", "-c", "%s", "/database/virtuoso.db"],
        check=True,
        capture_output=True,
        text=True,
    )
    return int(size.stdout)


def count(endpoint: str, query: str) -> int:
    with requests.post(
        endpoint,
        data={"query": query},
        headers={"Accept": "application/sparql-results+json"},
        timeout=DEFAULT_TIMEOUT_S,
    ) as reply:
        reply.raise_for_status()
        return int(reply.json()["results"]["bindings"][0]["n"]["value"])


def load_initial_version(
    corpus: corpora.Corpus, base_file: Path, load_dir: Path, container: str
) -> None:
    """Bulk load the first version, every entity with its creation snapshot."""
    CONVERTER.convert_from_ic(
        ic_files=[base_file],
        timestamps=corpus.datetimes(1),
        dataset_output=load_dir / "dataset.nq",
        provenance_output=load_dir / "provenance.nq",
    )
    isql(
        container,
        f"ld_dir('/data', '*.nq', '{DATA_GRAPH}');",
        "rdf_loader_run();",
        "checkpoint;",
    )


def changing_triples(conversion: IncrementalConversion) -> int:
    """Count the triples of the entities the changesets can touch."""
    return sum(len(terms) for terms in conversion.state.values())


def send_update(session: requests.Session, endpoint: str, update: str) -> None:
    with session.post(
        endpoint,
        data=update.encode(),
        headers={"Content-Type": "application/sparql-update"},
        timeout=DEFAULT_TIMEOUT_S,
    ) as reply:
        reply.raise_for_status()


def record_version(
    changeset: tuple[Path, Path],
    timestamp: datetime,
    conversion: IncrementalConversion,
    session: requests.Session,
    endpoint: str,
) -> dict:
    started_at = time.time()
    start = time.perf_counter()
    update = conversion.record(*changeset, timestamp)
    converted = time.perf_counter()
    send_update(session, endpoint, update)
    end = time.perf_counter()
    return {
        "started_at": started_at,
        "snapshots": update.count(SPECIALIZATION_OF),
        "write_s": end - start,
        "convert_s": converted - start,
        "store_s": end - converted,
    }


def live_config(endpoint: str, timeout_s: int) -> dict:
    source = {"triplestore_urls": [endpoint], "file_paths": [], "is_quadstore": True}
    return {
        "dataset": source,
        "provenance": source,
        "sparql_timeout": timeout_s,
        "sparql_max_retries": 0,
    }


def run_tal_reader(
    run_dir: Path, corpus_name: str, endpoint: str, timeout_s: int
) -> None:
    queries = [
        to_sparql(pattern) for pattern in bear_patterns(corpora.get(corpus_name))
    ]
    config = live_config(endpoint, timeout_s)
    done = run_dir / "done"
    executed = 0
    with (run_dir / "reader.jsonl").open("a", encoding="utf-8") as output:
        while not done.exists():
            pattern_index = executed % len(queries)
            row = {"started_at": time.time(), "pattern": pattern_index}
            start = time.perf_counter()
            # A query the endpoint fails to answer while the store is being
            # written is a result of the benchmark, so it is recorded.
            try:
                result, _, _ = VersionQuery(
                    queries[pattern_index],
                    merge_aware=False,
                    include_prov_metadata=False,
                    config_dict=config,
                ).run_agnostic_query()
                row["rows"] = sum(len(bindings) for bindings in result.values())
            except EndpointError as error:
                row["error"] = str(error)[:200]
            row["latency_s"] = time.perf_counter() - start
            output.write(json.dumps(row) + "\n")
            output.flush()
            executed += 1


def run_ocdm(args: argparse.Namespace, base_file: Path, run_dir: Path) -> dict:
    corpus = corpora.get(args.corpus)
    changesets = find_cb_files(corpus.dir / "CB")
    moments = corpus.datetimes()
    load_dir = run_dir / "load"
    load_dir.mkdir()
    container = f"tal-live-virtuoso-{os.getpid()}"
    endpoint = start_virtuoso(container, args.port, load_dir, args.virtuoso_buffers)
    try:
        start = time.perf_counter()
        load_initial_version(corpus, base_file, load_dir, container)
        conversion = CONVERTER.start_from_cb(
            find_ic_files(corpus.dir / "IC")[0], moments[0]
        )
        initial_load_s = time.perf_counter() - start
        initial_snapshots = count(endpoint, SNAPSHOT_COUNT_QUERY)
        static_triples = count(endpoint, TRIPLE_COUNT_QUERY) - changing_triples(
            conversion
        )
        initial_store_bytes = virtuoso_bytes(container)
        reader = multiprocessing.Process(
            target=run_tal_reader,
            args=(run_dir, corpus.name, endpoint, args.timeout),
        )
        reader.start()
        generated_snapshots = 0
        try:
            with (
                requests.Session() as session,
                (run_dir / "writer.jsonl").open("a", encoding="utf-8") as output,
            ):
                for version, changeset in enumerate(changesets, start=1):
                    row = record_version(
                        changeset, moments[version], conversion, session, endpoint
                    )
                    row["version"] = version
                    generated_snapshots += row["snapshots"]
                    output.write(json.dumps(row) + "\n")
                    output.flush()
        finally:
            (run_dir / "done").touch()
            reader.join()
        if reader.exitcode:
            msg = f"The reader stopped with exit code {reader.exitcode}"
            raise RuntimeError(msg)
        stored_snapshots = count(endpoint, SNAPSHOT_COUNT_QUERY)
        stored_triples = count(endpoint, TRIPLE_COUNT_QUERY)
        final_store_bytes = virtuoso_bytes(container)
    finally:
        subprocess.run(
            ["docker", "rm", "-f", container], check=True, stdout=subprocess.DEVNULL
        )

    expected_snapshots = initial_snapshots + generated_snapshots
    expected_triples = static_triples + changing_triples(conversion)
    if (stored_snapshots, stored_triples) != (expected_snapshots, expected_triples):
        msg = (
            f"The store holds {stored_snapshots} snapshots and {stored_triples} "
            f"triples, expected {expected_snapshots} and {expected_triples}"
        )
        raise RuntimeError(msg)
    shutil.rmtree(load_dir)
    (run_dir / "done").unlink()
    return {
        **run_metadata(args, VIRTUOSO_IMAGE),
        "virtuoso_buffers": args.virtuoso_buffers,
        "initial_load_s": initial_load_s,
        "initial_store_bytes": initial_store_bytes,
        "final_store_bytes": final_store_bytes,
        "check": {
            "initial_snapshots": initial_snapshots,
            "generated_snapshots": generated_snapshots,
            "stored_snapshots": stored_snapshots,
            "static_triples": static_triples,
            "stored_triples": stored_triples,
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--system", choices=("ocdm", "ostrich"), required=True)
    parser.add_argument("--corpus", choices=LIVE_CORPORA, required=True)
    parser.add_argument("--base-size", type=int, default=0)
    parser.add_argument("--replication", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_S)
    parser.add_argument("--port", type=int, default=8895)
    parser.add_argument("--virtuoso-buffers", type=int, default=170000)
    args = parser.parse_args()

    corpus = corpora.get(args.corpus)
    if args.base_size:
        base_file = LIVE_DIR / "base" / f"{corpus.name}_base{args.base_size}.nt"
    else:
        base_file = find_ic_files(corpus.dir / "IC")[0]

    run_dir = LIVE_DIR / (
        f"{corpus.name}_base{args.base_size}_{args.system}_r{args.replication}"
    )
    run_dir.mkdir(parents=True)
    runner = run_ostrich if args.system == "ostrich" else run_ocdm
    summary = runner(args, base_file, run_dir)
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2))
    print(f"Run saved to {run_dir}")


if __name__ == "__main__":
    main()
