# SPDX-FileCopyrightText: 2021-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

import pytest
from triplestore_config import CONFIG

from time_agnostic_library.agnostic_query import DeltaQuery, _consecutive_deltas

_AR = "https://github.com/arcangelo7/time_agnostic/ar/15519"
_OLD_AGENT = "https://github.com/arcangelo7/time_agnostic/ra/15519"
_NEW_AGENT = "https://github.com/arcangelo7/time_agnostic/ra/4"
_START = "2021-05-07T09:59:15+00:00"
_UNRELATED_CHANGE = "2021-05-31T18:19:47+00:00"
_END = "2021-06-01T18:46:41+00:00"
_AGENT_QUERY = f"""
    PREFIX pro: <http://purl.org/spar/pro/>
    SELECT ?agent WHERE {{
        <{_AR}> a pro:RoleInTime;
            pro:isHeldBy ?agent.
    }}
"""


def _uri_binding(variable: str, value: str) -> dict:
    return {variable: {"type": "uri", "value": value}}


def _run(query: str, on_time=None, *, cross_delta=False):
    result, provenance, other_provenance = DeltaQuery(
        query,
        on_time=on_time,
        cross_delta=cross_delta,
        config_dict=CONFIG,
    ).run_agnostic_query()
    assert provenance is None
    assert other_provenance is None
    return result


def test_consecutive_deltas_preserve_duplicate_solution_mappings():
    a = _uri_binding("value", "https://example.org/a")
    b = _uri_binding("value", "https://example.org/b")
    results = {
        "2021-01-01T00:00:00+00:00": [a, a, b],
        "2021-01-02T00:00:00+00:00": [a, b, b],
    }

    assert _consecutive_deltas(results, None) == [
        {
            "start": "2021-01-01T00:00:00+00:00",
            "end": "2021-01-02T00:00:00+00:00",
            "additions": [b],
            "deletions": [a],
        }
    ]


def test_consecutive_deltas_include_bounds_without_changes():
    a = _uri_binding("value", "https://example.org/a")
    results = {"2021-01-02T00:00:00+00:00": [a]}

    assert _consecutive_deltas(
        results,
        ("2021-01-01T12:00:00+00:00", "2021-01-02T12:00:00+00:00"),
    ) == [
        {
            "start": "2021-01-01T12:00:00+00:00",
            "end": "2021-01-02T00:00:00+00:00",
            "additions": [a],
            "deletions": [],
        },
        {
            "start": "2021-01-02T00:00:00+00:00",
            "end": "2021-01-02T12:00:00+00:00",
            "additions": [],
            "deletions": [],
        },
    ]


def test_single_delta_compares_only_the_bounds():
    assert _run(_AGENT_QUERY, (_START, _END)) == {
        "additions": [_uri_binding("agent", _NEW_AGENT)],
        "deletions": [],
        "merges": None,
    }


def test_cross_delta_compares_consecutive_timestamps():
    old_agent = _uri_binding("agent", _OLD_AGENT)
    new_agent = _uri_binding("agent", _NEW_AGENT)

    assert _run(_AGENT_QUERY, (_START, _END), cross_delta=True) == {
        "merges": None,
        "changes": [
            {
                "start": _START,
                "end": _UNRELATED_CHANGE,
                "additions": [old_agent],
                "deletions": [],
            },
            {
                "start": _UNRELATED_CHANGE,
                "end": _END,
                "additions": [new_agent],
                "deletions": [old_agent],
            },
        ],
    }


@pytest.mark.parametrize(
    "query",
    [
        _AGENT_QUERY,
        "SELECT ?role ?agent WHERE { "
        "?role <http://purl.org/spar/pro/isHeldBy> ?agent. }",
    ],
    ids=["known entity", "unknown entities"],
)
def test_single_delta_skips_the_timestamps_between_the_bounds(query):
    interval = (_START, _END)
    single = DeltaQuery(query, on_time=interval, config_dict=CONFIG)
    cross = DeltaQuery(query, on_time=interval, cross_delta=True, config_dict=CONFIG)

    assert set(single._version_results) == {_START, _END}
    assert _UNRELATED_CHANGE in cross._version_results


def test_single_delta_before_the_first_snapshot_returns_only_additions():
    before = "2020-01-01T00:00:00+00:00"

    assert _run(_AGENT_QUERY, (before, _END)) == {
        "additions": [_uri_binding("agent", _NEW_AGENT)],
        "deletions": [],
        "merges": None,
    }


def test_coincident_bounds_have_no_differences():
    interval = (_UNRELATED_CHANGE, _UNRELATED_CHANGE)

    assert _run(_AGENT_QUERY, interval) == {
        "additions": [],
        "deletions": [],
        "merges": None,
    }
    assert _run(_AGENT_QUERY, interval, cross_delta=True) == {
        "changes": [],
        "merges": None,
    }


@pytest.mark.parametrize("interval", [None, (_START, None), (None, _END)])
def test_single_delta_needs_both_bounds(interval):
    with pytest.raises(ValueError, match="needs both the start and the end"):
        _run(_AGENT_QUERY, interval)


@pytest.mark.parametrize("cross_delta", [False, True])
def test_the_start_cannot_follow_the_end(cross_delta):
    with pytest.raises(ValueError, match="must not follow its end"):
        _run(_AGENT_QUERY, (_END, _START), cross_delta=cross_delta)


def test_delta_query_evaluates_optional_patterns_at_each_endpoint():
    query = f"""
        PREFIX pro: <http://purl.org/spar/pro/>
        PREFIX foaf: <http://xmlns.com/foaf/0.1/>
        SELECT DISTINCT ?agent ?name WHERE {{
            <{_AR}> pro:isHeldBy ?agent.
            OPTIONAL {{ ?agent foaf:name ?name. }}
        }}
    """
    result = _run(query, (_START, _END))

    assert result["additions"] == [
        {
            "agent": {"type": "uri", "value": _NEW_AGENT},
            "name": {
                "type": "literal",
                "value": "Giulio Marini",
            },
        }
    ]
    assert result["deletions"] == [
        {
            "agent": {"type": "uri", "value": _OLD_AGENT},
            "name": {
                "type": "literal",
                "value": "Giulio Marini",
            },
        }
    ]


def test_delta_query_returns_nothing_for_a_missing_pattern():
    query = "SELECT ?value WHERE { ?value a <https://example.org/MissingType>. }"

    assert _run(query, (_START, _END)) == {
        "additions": [],
        "deletions": [],
        "merges": None,
    }
    assert _run(query, cross_delta=True) == {"changes": [], "merges": None}
