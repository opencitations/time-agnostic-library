---
# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

title: Delta queries
description: Compare SPARQL solution mappings between versions
---

Delta queries compare the bags of solution mappings that a SPARQL query returns at different times. They follow the same rules as `VersionQuery`, which supports basic graph patterns, `FILTER` conditions, `OPTIONAL` clauses, `DISTINCT`, and the inverse of one predicate.

## Single-delta query

A single-delta query returns the net change between two dates. It evaluates the SPARQL query at `START` and at `END`, and needs both.

```python
from time_agnostic_library.agnostic_query import DeltaQuery

delta = DeltaQuery(
    query=QUERY_STRING,
    on_time=(START, END),
    merge_aware=True,
    include_prov_metadata=True,
    config_path=CONFIG_PATH,
)
results, provenance, other_provenance = delta.run_agnostic_query()
```

```python
{
    "additions": [SOLUTION_MAPPING, ...],
    "deletions": [SOLUTION_MAPPING, ...],
    "merges": [
        {
            "time": TIMESTAMP,
            "snapshot": SNAPSHOT_IRI,
            "survivor": ENTITY_IRI,
            "absorbed": [ENTITY_IRI, ...],
        }
    ],
}
```

`additions` contains the solution mappings that the query returns only at `END`, and `deletions` those that it returns only at `START`. Each solution mapping has the same format as in the results of `VersionQuery`.

## Cross-delta query

With `cross_delta=True`, the query returns every recorded step. Omit `on_time` to cover the full history, or set either bound to `None` when the interval has one open end.

```python
delta = DeltaQuery(
    query=QUERY_STRING,
    on_time=(START, END),
    cross_delta=True,
    config_path=CONFIG_PATH,
)
results, provenance, other_provenance = delta.run_agnostic_query()
```

```python
{
    "changes": [
        {
            "start": TIMESTAMP,
            "end": TIMESTAMP,
            "additions": [SOLUTION_MAPPING, ...],
            "deletions": [SOLUTION_MAPPING, ...],
        }
    ],
    "merges": [...],
}
```

Each item in `changes` compares two consecutive states, identifies both timestamps, and appears in time order.

## Merged entities

With `merge_aware=True`, both kinds of query also read entity histories connected by merges. The `merges` field then contains every merge event used to connect the query IRIs to the entity histories that were evaluated. This includes events before the requested interval because they can explain why a different historical IRI contributed a solution. The field is `[]` when no merge was found and `None` when merge handling is disabled.
