# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

import re

from answer_sets import expected_delta, expected_summary, parse_mat_answers
from corpora import Corpus, QuerySet
from rich.console import Console

console = Console()

Query = tuple[str, str, str]

_TRAILING_DOT = re.compile(r"\s*\.\s*$")


def parse_pattern(line: str) -> tuple[str, str, str] | None:
    """Split a line of N-Triples into its three terms.

    Terms are never split on `?`: BEAR-A has subjects whose URI carries a query
    string, and reading variables out of them would corrupt the pattern.
    """
    parts = line.split(" ", 2)
    if len(parts) != 3:
        return None
    subject, predicate, obj = parts
    return subject.strip(), predicate.strip(), _TRAILING_DOT.sub("", obj).strip()


def load_query_set(query_set: QuerySet) -> list[Query]:
    queries = []
    with query_set.path.open(encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            pattern = parse_pattern(line)
            if pattern:
                queries.append(pattern)
    return queries


def to_sparql(query: Query) -> str:
    variables: list[str] = []
    for term in query:
        if term.startswith("?") and term not in variables:
            variables.append(term)
    subject, predicate, obj = query
    # A fully bound pattern, as in BEAR-A spo, projects no variable: the answer
    # is whether the triple holds in that version.
    projection = " ".join(variables) if variables else "*"
    return f"SELECT {projection} WHERE {{ {subject} {predicate} {obj} . }}"


def diff_versions(num_versions: int, dm_step: int) -> list[int]:
    """Endpoints diffed against version 0, one every dm_step versions."""
    versions = list(range(dm_step, num_versions, dm_step))
    last = num_versions - 1
    if last not in versions:
        versions.append(last)
    return versions


def expected_answers(
    corpus: Corpus,
    query_set: QuerySet,
    index: int,
    sd_versions: list[int],
    timestamps: list[str],
) -> tuple[list[dict], list[dict], dict]:
    answer_path = corpus.expected_results(query_set, "mat", index + 1)
    if not answer_path.exists():
        message = f"Missing Mat answer set: {answer_path}"
        raise FileNotFoundError(message)
    answers = parse_mat_answers(answer_path)
    summaries = [
        expected_summary(answers, version) for version in range(corpus.num_versions)
    ]
    vm = [
        {"num_results": summary["count"], "digest": summary["digest"]}
        for summary in summaries
    ]
    sd = [expected_delta(answers, 0, version) for version in sd_versions]
    cv = {
        "num_results": sum(
            len(answers[version]) if version in answers else 0
            for version in range(corpus.num_versions)
        ),
        "num_versions": corpus.num_versions,
        "versions": {
            timestamps[version]: summaries[version]
            for version in range(corpus.num_versions)
        },
    }
    return vm, sd, cv


def generate(corpus: Corpus) -> dict[str, list[dict]]:
    timestamps = corpus.timestamps()
    sd_versions = diff_versions(corpus.num_versions, corpus.dm_step)
    all_queries: dict[str, list[dict]] = {"vm": [], "sd": [], "cv": []}

    for query_set in corpus.queries:
        if not query_set.path.exists():
            console.print(f"  [yellow]Query file not found: {query_set.path}")
            continue
        queries = load_query_set(query_set)
        vm_versions = range(corpus.num_versions)
        console.print(
            f"  Parsed {len(queries)} {query_set.name} queries"
            f" ({len(vm_versions)} versions each)"
        )

        for index, query in enumerate(queries):
            if query_set.results:
                vm_expected, sd_expected, cv_expected = expected_answers(
                    corpus, query_set, index, sd_versions, timestamps
                )
            else:
                vm_expected = [None] * corpus.num_versions
                sd_expected = [None] * len(sd_versions)
                cv_expected = None
            common = {
                "pattern_type": query_set.name,
                "pattern_index": index,
                "sparql": to_sparql(query),
                "variables": [term[1:] for term in query if term.startswith("?")],
            }
            all_queries["vm"].extend(
                {
                    **common,
                    "type": "vm",
                    "version_index": version,
                    "timestamp": timestamps[version],
                    "on_time": (timestamps[version], timestamps[version]),
                    "expected": vm_expected[version],
                }
                for version in vm_versions
            )
            all_queries["sd"].extend(
                {
                    **common,
                    "type": "sd",
                    "version_start": 0,
                    "version_end": version,
                    "timestamp_start": timestamps[0],
                    "timestamp_end": timestamps[version],
                    "on_time": (timestamps[0], timestamps[version]),
                    "expected": expected,
                }
                for version, expected in zip(sd_versions, sd_expected, strict=True)
            )
            all_queries["cv"].append(
                {
                    **common,
                    "type": "cv",
                    "on_time": None,
                    "timestamps": timestamps,
                    "expected": cv_expected,
                }
            )

    return all_queries
