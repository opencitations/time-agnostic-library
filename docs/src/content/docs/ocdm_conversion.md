---
# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

title: OCDM conversion
description: Convert RDF versioned data into OCDM-compliant format using independent copies or change-based strategies
---

The `OCDMConverter` class converts versioned RDF data into OCDM-compliant N-Quads files (dataset + provenance), ready for querying with the library. It supports two ingestion strategies:

- **Independent copies (IC)**: each version is a complete snapshot. The converter computes diffs between consecutive versions and generates provenance metadata.
- **Change-based (CB)**: an initial snapshot plus a sequence of delta files (additions and deletions). The converter applies deltas incrementally and generates provenance metadata.

## Independent copies

Use this strategy when you have complete snapshots for each version.

```python
from datetime import datetime, timedelta, timezone
from pathlib import Path

from time_agnostic_library.ocdm_converter import OCDMConverter

converter = OCDMConverter(
    data_graph_uri="http://example.org/data/",
    agent_uri="http://example.org/agent/1",
)

ic_files = [Path(f"snapshots/v{i}.nt") for i in range(10)]
timestamps = [
    datetime(2024, 1, 1, tzinfo=timezone.utc) + timedelta(days=i) for i in range(10)
]

converter.convert_from_ic(
    ic_files=ic_files,
    timestamps=timestamps,
    dataset_output=Path("output/dataset.nq"),
    provenance_output=Path("output/provenance.nq"),
)
```

Parameters:
- `ic_files`: list of N-Triples file paths (`.nt` or `.nt.gz`), sorted by version
- `timestamps`: list of `datetime` objects, one per version
- `dataset_output`: path for the generated dataset N-Quads file (latest state)
- `provenance_output`: path for the generated provenance N-Quads file (snapshot history)

## Change-based

Use this strategy when you have an initial snapshot and a sequence of delta files describing additions and deletions between consecutive versions.

```python
from datetime import datetime, timedelta, timezone
from pathlib import Path

from time_agnostic_library.ocdm_converter import OCDMConverter

converter = OCDMConverter(
    data_graph_uri="http://example.org/data/",
    agent_uri="http://example.org/agent/1",
)

changesets = [
    (Path("deltas/added_0-1.nt"), Path("deltas/deleted_0-1.nt")),
    (Path("deltas/added_1-2.nt"), Path("deltas/deleted_1-2.nt")),
]
timestamps = [
    datetime(2024, 1, 1, tzinfo=timezone.utc) + timedelta(days=i) for i in range(3)
]

converter.convert_from_cb(
    initial_snapshot=Path("snapshots/v0.nt"),
    changesets=changesets,
    timestamps=timestamps,
    dataset_output=Path("output/dataset.nq"),
    provenance_output=Path("output/provenance.nq"),
)
```

Parameters:
- `initial_snapshot`: path to the N-Triples file for version 0
- `changesets`: list of `(added_file, deleted_file)` tuples, sorted by version. Each tuple contains paths to N-Triples files with added and deleted triples for that version transition
- `timestamps`: list of `datetime` objects. `timestamps[0]` is for the initial snapshot, `timestamps[i+1]` for changeset `i`
- `dataset_output`: path for the generated dataset N-Quads file
- `provenance_output`: path for the generated provenance N-Quads file

## One changeset at a time

A change-based history can also be converted as it arrives, for instance to keep a running triplestore up to date. `start_from_cb` reads the initial snapshot, and each call to `record` turns one changeset into a SPARQL update.

```python
from datetime import datetime, timezone
from pathlib import Path

from sparqlite import SPARQLClient

from time_agnostic_library.ocdm_converter import OCDMConverter

converter = OCDMConverter(
    data_graph_uri="http://example.org/data/",
    agent_uri="http://example.org/agent/1",
)
conversion = converter.start_from_cb(
    initial_snapshot=Path("snapshots/v0.nt"),
    created_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
)
update = conversion.record(
    added_file=Path("deltas/added_0-1.nt"),
    deleted_file=Path("deltas/deleted_0-1.nt"),
    timestamp=datetime(2024, 1, 2, tzinfo=timezone.utc),
)

with SPARQLClient("http://localhost:8890/sparql") as client:
    client.update(update)
```

`record` writes nothing by itself: it returns the text of a SPARQL update. Once the triplestore runs it, the triples of the changeset are deleted and inserted, and each changed entity gets a provenance snapshot. When a changeset removes every triple of an entity, the same update marks that entity as invalidated.

## Term normalization

Some SPARQL backends require specific datatype representations, and a source file may carry terms no SPARQL query can address, such as blank nodes and relative IRIs. The `term_normalizer` parameter rewrites subjects and objects as they are parsed, and receives each term in its N-Triples form:

```python
XSD = "http://www.w3.org/2001/XMLSchema#"
GENID = "http://example.org/.well-known/genid/"


def normalize(term: str) -> str:
    if term.startswith("_:"):
        return f"<{GENID}{term[2:]}>"
    if term.endswith(f"^^<{XSD}integer>"):
        return term.replace(f"^^<{XSD}integer>", f"^^<{XSD}int>")
    return term


converter = OCDMConverter(
    data_graph_uri="http://example.org/data/",
    agent_uri="http://example.org/agent/1",
    term_normalizer=normalize,
)
```

Predicates are left untouched.

## Output format

Both strategies produce two N-Quads files:

**dataset.nq** contains the latest state of all entities in the specified data graph:

```
<http://example.org/entity1> <http://xmlns.com/foaf/0.1/name> "Alice" <http://example.org/data/> .
```

**provenance.nq** contains OCDM-compliant provenance metadata with snapshots, timestamps, and SPARQL UPDATE queries in entity-specific provenance graphs:

```
<http://example.org/entity1/prov/se/1> <http://www.w3.org/ns/prov#specializationOf> <http://example.org/entity1> <http://example.org/entity1/prov/> .
<http://example.org/entity1/prov/se/1> <http://www.w3.org/ns/prov#generatedAtTime> "2024-01-01T00:00:00+00:00"^^<http://www.w3.org/2001/XMLSchema#dateTime> <http://example.org/entity1/prov/> .
```
