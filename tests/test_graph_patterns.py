# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

"""Compare the answers over a history with those Oxigraph gives on every full state."""

import json
from collections import Counter

import pytest
from pyoxigraph import QuerySolutions, RdfFormat, Store

from time_agnostic_library.agnostic_query import DeltaQuery, VersionQuery
from time_agnostic_library.prov_entity import ProvEntity
from time_agnostic_library.sparql import _binding_to_n3

_EX = "http://example.org/"
_XSD = "http://www.w3.org/2001/XMLSchema#"
_GRAPH = f"<{_EX}g/>"
_TIMES = [f"2021-0{month}-01T00:00:00+00:00" for month in range(1, 7)]

# The state of each entity from the given position of _TIMES on.
_HISTORY = {
    "a": {
        0: 'a ex:Paper ; ex:title "a" ; ex:year 2001 ; ex:cites ex:b ; ex:by ex:ann',
        3: 'a ex:Paper ; ex:title "z" ; ex:year 2001 ; ex:cites ex:b, ex:c ; '
        "ex:by ex:ann",
    },
    "b": {
        0: 'a ex:Paper ; ex:title "b" ; ex:year 2005 ; ex:cites ex:c ; ex:by ex:bob',
        2: 'a ex:Paper ; ex:title "b" ; ex:year "2006" ; ex:cites ex:c, ex:d ; '
        "ex:by ex:bob",
    },
    "c": {
        1: 'a ex:Paper ; ex:title "c" ; ex:year 2010.0 ; ex:cites ex:c ; ex:by ex:ann',
        4: 'a ex:Paper ; ex:title "c" ; ex:year 2011 ; ex:by ex:bob',
    },
    "d": {
        1: 'a ex:Book ; ex:title "d" ; ex:year 2020 ; ex:by ex:ann',
        5: 'a ex:Book ; ex:title "d" ; ex:cites ex:e ; ex:by ex:ann',
    },
    "e": {0: 'a ex:Book ; ex:title "e" ; ex:year "unknown"^^xsd:integer'},
    "ann": {0: 'a ex:Person ; ex:name "Ann"', 4: 'a ex:Person ; ex:name "Anna"'},
    "bob": {0: 'a ex:Person ; ex:name "Bob"'},
}


def _statements(entity: str, state: str) -> set[str]:
    store = Store()
    store.load(
        f"@prefix ex: <{_EX}> . @prefix xsd: <{_XSD}> . ex:{entity} {state} .".encode(),
        format=RdfFormat.TURTLE,
    )
    return {f"{quad.subject} {quad.predicate} {quad.object}" for quad in store}


def _state_at(entity: str, position: int) -> set[str]:
    starts = [start for start in _HISTORY[entity] if start <= position]
    return _statements(entity, _HISTORY[entity][max(starts)]) if starts else set()


def _update_query(before: set[str], after: set[str]) -> str:
    return "; ".join(
        f"{operation} DATA {{ GRAPH {_GRAPH} {{ {' . '.join(sorted(changed))} . }} }}"
        for operation, changed in (
            ("DELETE", before - after),
            ("INSERT", after - before),
        )
        if changed
    )


def _provenance(entity: str) -> list[str]:
    graph = f"<{_EX}{entity}/prov/>"
    lines = []
    previous = None
    for number, start in enumerate(_HISTORY[entity], 1):
        snapshot = f"<{_EX}{entity}/prov/se/{number}>"
        state = _state_at(entity, start)
        properties = {
            ProvEntity.iri_specialization_of: f"<{_EX}{entity}>",
            ProvEntity.iri_generated_at_time: f'"{_TIMES[start]}"^^<{_XSD}dateTime>',
        }
        if previous is not None:
            properties[ProvEntity.iri_has_update_query] = json.dumps(
                _update_query(previous, state)
            )
        lines += [
            f"{snapshot} <{name}> {value} {graph} ."
            for name, value in properties.items()
        ]
        previous = state
    return lines


@pytest.fixture(scope="module")
def config(tmp_path_factory: pytest.TempPathFactory) -> dict:
    directory = tmp_path_factory.mktemp("history")
    last = len(_TIMES) - 1
    data = [
        f"{line} {_GRAPH} ." for entity in _HISTORY for line in _state_at(entity, last)
    ]
    provenance = [line for entity in _HISTORY for line in _provenance(entity)]
    paths = {}
    for name, lines in (("dataset", data), ("provenance", provenance)):
        path = directory / f"{name}.nq"
        path.write_text("\n".join(lines) + "\n")
        paths[name] = {
            "triplestore_urls": [],
            "file_paths": [str(path)],
            "is_quadstore": True,
        }
    return paths


def _query(pattern: str, selection: str = "*") -> str:
    return f"PREFIX ex: <{_EX}> SELECT {selection} WHERE {{ {pattern} }}"


def _expected(query: str) -> dict[str, Counter]:
    answers = {}
    for position, time in enumerate(_TIMES):
        store = Store()
        lines = [f"{s} ." for entity in _HISTORY for s in _state_at(entity, position)]
        store.load("\n".join(lines).encode(), format=RdfFormat.N_TRIPLES)
        solutions = store.query(query)
        assert isinstance(solutions, QuerySolutions)
        names = [variable.value for variable in solutions.variables]
        answers[time] = Counter(
            frozenset(
                (name, str(solution[name]))
                for name in names
                if solution[name] is not None
            )
            for solution in solutions
        )
    return answers


def _solutions(bindings: list[dict]) -> Counter:
    return Counter(
        frozenset((name, _binding_to_n3(value)) for name, value in binding.items())
        for binding in bindings
    )


def _over_every_version(query: str, config: dict) -> dict[str, Counter]:
    results, _, _ = VersionQuery(query, config_dict=config).run_agnostic_query()
    answers = {}
    latest = Counter()
    for time in _TIMES:
        if time in results:
            latest = _solutions(results[time])
        answers[time] = latest
    return answers


def _version_by_version(query: str, config: dict) -> dict[str, Counter]:
    return {
        time: _solutions(
            VersionQuery(
                query, on_time=(time, time), config_dict=config
            ).run_agnostic_query()[0][time]
        )
        for time in _TIMES
    }


_QUERIES = {
    "one pattern": _query("?s ex:title ?t"),
    "one pattern, projected": _query("?s ex:cites ?x", "?x"),
    "one pattern, distinct": _query("?s ex:cites ?x", "DISTINCT ?x"),
    "repeated variable": _query("?x ex:cites ?x"),
    "blank node": _query("?s ex:cites []"),
    "only variables": _query("?s ?p ?o"),
    "star": _query("?s a ex:Paper ; ex:title ?t"),
    "star, distinct across entities": _query("?s a ex:Paper ; ex:by ?a", "DISTINCT ?a"),
    "chain from an IRI": _query("ex:a ex:cites ?x . ?x ex:by ?a . ?a ex:name ?n"),
    "chain without an IRI": _query("?s ex:cites ?x . ?x ex:title ?t"),
    "chain towards an IRI": _query("?x ex:cites ex:c . ?y ex:cites ?x"),
    "chain through a blank node": _query("?s ex:by [ ex:name ?n ]"),
    "shared object": _query("?x ex:by ?a . ?y ex:by ?a"),
    "shared object from an IRI": _query("ex:a ex:by ?a . ?y ex:by ?a"),
    "variable predicate before a join": _query("ex:a ?p ?x . ?x ex:title ?t"),
    "every triple of a linked entity": _query("ex:a ex:cites ?x . ?x ?p ?o"),
    "cycle": _query("ex:a ex:cites ?x . ?x ex:cites ?y . ?y ex:cites ?x"),
    "product": _query("ex:a ex:title ?t . ex:b ex:title ?w"),
    "loop, then its general form": _query("?x ex:cites ?x . ?s ex:cites ?o"),
    "optional": _query("?s a ex:Paper OPTIONAL { ?s ex:cites ?x }"),
    "optional with a join": _query(
        "ex:a ex:cites ?x OPTIONAL { ?x ex:by ?a . ?a ex:name 'Bob' }"
    ),
    "optional alone": _query("OPTIONAL { ?s ex:cites ex:c }"),
    "nested optional": _query(
        "?s ex:year ?y OPTIONAL { ?s ex:cites ?x OPTIONAL { ?x ex:year ?z } }"
    ),
    "variable bound only by an optional": _query(
        "ex:ann a ex:Person OPTIONAL { ex:ann ex:cites ?x } ?x ex:title ?t"
    ),
    "filter": _query("?s ex:year ?y FILTER(?y > 2004)"),
    "filter on a variable that is not selected": _query(
        "?s ex:title ?t FILTER regex(?t, '^[ab]')", "?s"
    ),
    "filter across a join": _query(
        "?s ex:cites ?x . ?x ex:year ?y FILTER(?y >= 2005 && ?s != ?x)"
    ),
    "filter on literals of any type": _query("?s ?p ?o FILTER(?o < 'c')"),
    "filter with IN": _query("?s ex:year ?y FILTER(?y IN (2010, '2006'))"),
    "filter with NOT IN": _query("?s ex:cites ?x FILTER(?x NOT IN (ex:b, ex:c))"),
    "filter on an unbound variable": _query(
        "?s ex:title ?t OPTIONAL { ?s ex:cites ?x } FILTER(!bound(?x))"
    ),
    "filter in an optional": _query(
        "?s ex:title ?t OPTIONAL { ?s ex:year ?y FILTER(?y > 2005 && ?t != 'd') }"
    ),
    "filter in a nested group": _query(
        "?s ex:year ?y { ?s ex:title ?t FILTER(!bound(?y) && ?t != 'b') }"
    ),
}


@pytest.mark.parametrize("query", _QUERIES.values(), ids=_QUERIES.keys())
def test_answers_match_the_full_states(query: str, config: dict):
    expected = _expected(query)
    assert any(expected.values())
    assert _over_every_version(query, config) == expected
    assert _version_by_version(query, config) == expected


def test_nothing_is_in_an_empty_list(config: dict):
    pattern = "?s ex:cites ?x"
    everything = _over_every_version(_query(pattern), config)
    query = _query(f"{pattern} FILTER(?x NOT IN ())")
    assert _over_every_version(query, config) == everything


def test_delta_query_applies_the_filter(config: dict):
    query = _query("?s ex:cites ?x . ?x ex:title ?t FILTER(?t != 'c')")
    expected = _expected(query)
    delta, _, _ = DeltaQuery(
        query, on_time=(_TIMES[0], _TIMES[-1]), config_dict=config
    ).run_agnostic_query()
    first, last = expected[_TIMES[0]], expected[_TIMES[-1]]
    assert _solutions(delta["additions"]) == last - first
    assert _solutions(delta["deletions"]) == first - last


def test_a_constant_object_does_not_load_its_siblings(config: dict):
    query = _query("ex:b ex:cites ex:c OPTIONAL { ex:c ex:title ?t }")
    assert VersionQuery(query, config_dict=config).reconstructed_entities == {
        f"{_EX}b",
        f"{_EX}c",
    }


def test_a_cycle_does_not_load_what_lies_beyond_it(config: dict):
    query = _query("ex:e ex:cites ?x . ?x ex:cites ?y . ?y ex:cites ?x")
    assert VersionQuery(query, config_dict=config).reconstructed_entities == {f"{_EX}e"}
    query = _query("ex:d ex:cites ?x . ?x ex:cites ?y . ?y ex:cites ?x")
    assert VersionQuery(query, config_dict=config).reconstructed_entities == {
        f"{_EX}d",
        f"{_EX}e",
    }
