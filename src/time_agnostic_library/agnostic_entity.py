# SPDX-FileCopyrightText: 2021-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

import re
from collections.abc import Callable, Iterator

from time_agnostic_library.prov_entity import ProvEntity
from time_agnostic_library.sparql import Sparql, _n3_value, _typed_literal_n3
from time_agnostic_library.support import _cached_parse as _parse_datetime
from time_agnostic_library.support import convert_to_datetime

# The alternatives before the keyword consume the constructs a keyword can hide
# inside, so that only one standing in the query itself is reported.
_UPDATE_TOKEN_RE = re.compile(
    r"<[^>]*>"  # IRI
    r'|"(?:[^"\\]|\\.)*"'  # literal between double quotes
    r"|'(?:[^'\\]|\\.)*'"  # literal between single quotes
    r"|#[^\r\n]*"  # comment, up to the end of the line
    r"|(?P<operation>DELETE|INSERT)\s+DATA",  # the keyword being looked for
    re.IGNORECASE,
)
_GRAPH_BLOCK_RE = re.compile(r"GRAPH\s*<([^>]+)>\s*\{", re.IGNORECASE)

_RDF_TERM_RE = re.compile(
    r"<(?P<iri>[^>]+)>"
    r'|"(?P<typed>(?:[^"\\]|\\.)*)"\^\^<(?P<datatype>[^>]+)>'
    r'|"(?P<tagged>(?:[^"\\]|\\.)*)"@(?P<language>[a-zA-Z][\w-]*)'
    r'|"(?P<quoted>(?:[^"\\]|\\.)*)"'
    r"|'(?P<single_quoted>(?:[^'\\]|\\.)*)'"
    r"|(?P<blank_node>_:\S+)",
    re.DOTALL,
)

_ESCAPE_CHAR_RE = re.compile(r"\\(.)")
_ESCAPE_CHAR_MAP = {"n": "\n", "r": "\r", "t": "\t"}

_RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"

_TRIPLE_LEN = 3


def _unescape_literal(s: str) -> str:
    if "\\" not in s:
        return s
    return _ESCAPE_CHAR_RE.sub(
        lambda m: _ESCAPE_CHAR_MAP.get(m.group(1), m.group(1)), s
    )


def _normalize_literal(raw: str) -> str:
    unescaped = _unescape_literal(raw)
    return (
        unescaped.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )


def _regex_match_to_n3(match: re.Match) -> str:
    iri = match.group("iri")
    if iri is not None:
        return f"<{iri}>"

    typed = match.group("typed")
    if typed is not None:
        return _typed_literal_n3(_normalize_literal(typed), match.group("datatype"))

    tagged = match.group("tagged")
    if tagged is not None:
        return f'"{_normalize_literal(tagged)}"@{match.group("language")}'

    quoted = match.group("quoted")
    if quoted is not None:
        return f'"{_normalize_literal(quoted)}"'

    single_quoted = match.group("single_quoted")
    if single_quoted is not None:
        return f'"{_normalize_literal(single_quoted)}"'

    return match.group("blank_node")


_STRUCTURE_TOKEN_RE = re.compile(
    r"<[^>]*>"  # IRI
    r'|"(?:[^"\\]|\\.)*"'  # literal between double quotes
    r"|'(?:[^'\\]|\\.)*'"  # literal between single quotes
    r"|#[^\r\n]*"  # comment, up to the end of the line
    r"|(?P<brace>[{}])"
)


def _find_matching_close_brace(text: str, start: int) -> int:
    depth = 1
    for token_match in _STRUCTURE_TOKEN_RE.finditer(text, start):
        brace = token_match.group("brace")
        if brace is None:
            continue
        if brace == "{":
            depth += 1
            continue
        depth -= 1
        if depth == 0:
            return token_match.start()
    return len(text)


def _parse_triples(
    text: str, start: int, end: int, graph_n3: str | None
) -> list[tuple[str, ...]]:
    statements: list[tuple[str, ...]] = []
    terms: list[str] = []
    for m in _RDF_TERM_RE.finditer(text, start, end):
        terms.append(_regex_match_to_n3(m))
        if len(terms) == _TRIPLE_LEN:
            statements.append((*terms, graph_n3) if graph_n3 else tuple(terms))
            terms.clear()
    return statements


# An update on a triplestore has no GRAPH blocks, and its statements are triples.
def _parse_graph_blocks(text: str, start: int, end: int) -> list[tuple[str, ...]]:
    if _GRAPH_BLOCK_RE.search(text, start, end) is None:
        return _parse_triples(text, start, end, None)
    quads: list[tuple[str, ...]] = []
    pos = start
    while pos < end:
        graph_match = _GRAPH_BLOCK_RE.search(text, pos, end)
        if graph_match is None:
            break
        triples_start = graph_match.end()
        triples_end = min(_find_matching_close_brace(text, triples_start), end)
        quads.extend(
            _parse_triples(
                text, triples_start, triples_end, f"<{graph_match.group(1)}>"
            )
        )
        pos = triples_end + 1
    return quads


def _find_next_operation(text: str, start: int) -> re.Match | None:
    for token_match in _UPDATE_TOKEN_RE.finditer(text, start):
        if token_match.group("operation") is not None:
            return token_match
    return None


def _fast_parse_update(
    update_query: str,
) -> list[tuple[str, list[tuple[str, ...]]]]:
    operations: list[tuple[str, list[tuple[str, ...]]]] = []
    query_len = len(update_query)
    pos = 0

    # Each operation is parsed up to the brace that closes it, and the scan
    # resumes past that brace: a literal quoting "INSERT DATA" would otherwise
    # read as the start of a new operation and truncate the one it sits in.
    while pos < query_len:
        operation_match = _find_next_operation(update_query, pos)
        if operation_match is None:
            break
        block_start = update_query.find("{", operation_match.end())
        if block_start == -1:
            break
        operation_type = (
            "DeleteData"
            if operation_match.group("operation").upper() == "DELETE"
            else "InsertData"
        )
        block_end = _find_matching_close_brace(update_query, block_start + 1)
        operations.append(
            (
                operation_type,
                _parse_graph_blocks(update_query, block_start + 1, block_end),
            )
        )
        pos = block_end + 1

    return operations


def _apply_inverse_update(
    current_state: set[tuple[str, ...]],
    update_query: str,
    quad_filter: Callable[[tuple[str, ...]], bool] | None = None,
) -> None:
    for operation_type, quads in _fast_parse_update(update_query):
        if quad_filter is not None:
            matching_quads = [quad for quad in quads if quad_filter(quad)]
        else:
            matching_quads = quads
        if operation_type == "DeleteData":
            for quad in matching_quads:
                current_state.add(quad)
        elif operation_type == "InsertData":
            for quad in matching_quads:
                current_state.discard(quad)


def _apply_update_ops(
    operations: list[tuple[str, list[tuple[str, ...]]]],
    additions: set[tuple[str, ...]],
    deletions: set[tuple[str, ...]],
) -> None:
    for op_type, quads in operations:
        if op_type == "DeleteData":
            for quad in quads:
                if quad in additions:
                    additions.discard(quad)
                else:
                    deletions.add(quad)
        elif op_type == "InsertData":
            for quad in quads:
                if quad in deletions:
                    deletions.discard(quad)
                else:
                    additions.add(quad)


def _compose_update_queries(
    update_queries: list[str],
) -> tuple[set[tuple[str, ...]], set[tuple[str, ...]]]:
    additions: set[tuple[str, ...]] = set()
    deletions: set[tuple[str, ...]] = set()
    for uq in update_queries:
        _apply_update_ops(_fast_parse_update(uq), additions, deletions)
    return additions, deletions


def _iter_working_states(
    sorted_versions: list[tuple[str, str | None]],
    current_state: set[tuple[str, ...]],
    target_times: set[str] | None = None,
    quad_filter: Callable[[tuple[str, ...]], bool] | None = None,
) -> Iterator[tuple[str, set[tuple[str, ...]]]]:
    target_count = len(target_times) if target_times is not None else None
    working_state = set(current_state)
    materialized_count = 0
    for index, (timestamp, _update_query) in enumerate(sorted_versions):
        if index > 0:
            previous_update = sorted_versions[index - 1][1]
            if previous_update is not None:
                _apply_inverse_update(working_state, previous_update, quad_filter)
        if target_times is None or timestamp in target_times:
            normalized_timestamp = str(convert_to_datetime(timestamp, stringify=True))
            yield normalized_timestamp, working_state
            materialized_count += 1
            if target_count is not None and materialized_count == target_count:
                return


def _materialize_versions(
    sorted_versions: list[tuple[str, str | None]],
    current_state: set[tuple[str, ...]],
    target_times: set[str] | None = None,
    quad_filter: Callable[[tuple[str, ...]], bool] | None = None,
) -> list[tuple[str, tuple[tuple[str, ...], ...]]]:
    return [
        (timestamp, tuple(working_state))
        for timestamp, working_state in _iter_working_states(
            sorted_versions, current_state, target_times, quad_filter
        )
    ]


CONFIG_PATH = "./config.json"


_GEN_AT_TIME_N3 = f"<{ProvEntity.iri_generated_at_time}>"
_HAS_UQ_N3 = f"<{ProvEntity.iri_has_update_query}>"


def _extract_snapshot_update_queries(
    quads: set[tuple[str, ...]],
) -> dict[str, str | None]:
    by_subject: dict[str, dict[str, str]] = {}
    for quad in quads:
        if quad[1] in (_GEN_AT_TIME_N3, _HAS_UQ_N3):
            by_subject.setdefault(quad[0], {})[quad[1]] = _n3_value(quad[2])
    result: dict[str, str | None] = {}
    for props in by_subject.values():
        if _GEN_AT_TIME_N3 in props:
            result[props[_GEN_AT_TIME_N3]] = props.get(_HAS_UQ_N3)
    return result


_PROV_PREFIX = ProvEntity.PROV
_RDF_TYPE_N3 = f"<{_RDF_TYPE}>"


def _find_related_object_uris(entity_uri: str, graphs: dict) -> set[str]:
    entity_n3 = f"<{entity_uri}>"
    result = set()
    for quad_set in graphs.values():
        if quad_set is None:
            continue
        for quad in quad_set:
            if (
                quad[0] == entity_n3
                and quad[2].startswith("<")
                and _PROV_PREFIX not in quad[1]
                and quad[1] != _RDF_TYPE_N3
            ):
                result.add(_n3_value(quad[2]))
    return result


class AgnosticEntity:
    def __init__(
        self,
        res: str,
        config: dict,
        *,
        include_related_objects: bool = False,
        include_merged_entities: bool = False,
        include_reverse_relations: bool = False,
        include_historical_reverse_relations: bool = False,
        reverse_relations_depth: int | None = None,
    ):
        self.res = res
        self.include_related_objects = include_related_objects
        self.include_merged_entities = include_merged_entities
        self.include_reverse_relations = include_reverse_relations
        self.include_historical_reverse_relations = include_historical_reverse_relations
        self.reverse_relations_depth = reverse_relations_depth
        self.config = config

    def get_history(self, *, include_prov_metadata: bool = False) -> tuple:
        if (
            self.include_related_objects
            or self.include_merged_entities
            or self.include_reverse_relations
        ):
            histories = {}
            self._collect_all_related_entities_histories(
                histories, include_prov_metadata=include_prov_metadata
            )
            return self._get_merged_histories(
                histories, include_prov_metadata=include_prov_metadata
            )
        entity_history = self._get_entity_current_state(
            include_prov_metadata=include_prov_metadata
        )
        entity_history = self._get_old_graphs(entity_history)
        for uri, time_dict in entity_history[0].items():
            for ts, quad_set in time_dict.items():
                if quad_set is None:
                    entity_history[0][uri][ts] = set()
        return tuple(entity_history)

    def get_histories_by_entity(self, *, include_prov_metadata: bool = False) -> tuple:
        histories = {}
        self._collect_all_related_entities_histories(
            histories, include_prov_metadata=include_prov_metadata
        )
        entity_histories = {}
        metadata = {}
        for entity_uri, (entity_history_dict, entity_metadata) in histories.items():
            entity_states = entity_history_dict[entity_uri]
            if not entity_states:
                continue
            entity_histories[entity_uri] = {
                timestamp: quad_set if quad_set is not None else set()
                for timestamp, quad_set in entity_states.items()
            }
            if include_prov_metadata and entity_metadata:
                metadata[entity_uri] = entity_metadata[entity_uri]
        return entity_histories, metadata

    def _collect_all_related_entities_histories(
        self, histories: dict, *, include_prov_metadata: bool
    ) -> None:
        main_entity = AgnosticEntity(
            self.res,
            self.config,
            include_related_objects=False,
            include_merged_entities=False,
            include_reverse_relations=False,
        )
        entity_history = main_entity._get_entity_current_state(
            include_prov_metadata=include_prov_metadata
        )
        entity_history = main_entity._get_old_graphs(entity_history)
        histories[self.res] = (entity_history[0], entity_history[1])

        processed_entities = {self.res}

        if self.include_related_objects:
            self._collect_related_objects_recursively(
                self.res,
                processed_entities,
                histories,
                include_prov_metadata=include_prov_metadata,
            )

        if self.include_merged_entities:
            self._collect_merged_entities_recursively(
                self.res,
                processed_entities,
                histories,
                include_prov_metadata=include_prov_metadata,
            )

        if self.include_reverse_relations:
            self._collect_reverse_relations_recursively(
                self.res,
                processed_entities,
                histories,
                include_prov_metadata=include_prov_metadata,
                depth=self.reverse_relations_depth,
            )

    def _collect_related_objects_recursively(
        self,
        entity_uri: str,
        processed_entities: set[str],
        histories: dict,
        *,
        include_prov_metadata: bool,
        depth: int | None = None,
    ) -> None:
        if depth is not None and depth <= 0:
            return

        next_depth = None if depth is None else depth - 1

        entity_graphs = (
            histories[entity_uri][0][entity_uri] if entity_uri in histories else None
        )
        if not entity_graphs:
            return

        for obj_uri in _find_related_object_uris(entity_uri, entity_graphs):
            if obj_uri not in processed_entities:
                processed_entities.add(obj_uri)
                agnostic_entity = AgnosticEntity(
                    obj_uri,
                    self.config,
                    include_related_objects=False,
                    include_merged_entities=False,
                    include_reverse_relations=False,
                )
                entity_history = agnostic_entity._get_entity_current_state(
                    include_prov_metadata=include_prov_metadata
                )
                entity_history = agnostic_entity._get_old_graphs(entity_history)
                histories[obj_uri] = (entity_history[0], entity_history[1])
                self._collect_related_objects_recursively(
                    obj_uri,
                    processed_entities,
                    histories,
                    include_prov_metadata=include_prov_metadata,
                    depth=next_depth,
                )

    def _collect_merged_entities_recursively(
        self,
        entity_uri: str,
        processed_entities: set[str],
        histories: dict,
        *,
        include_prov_metadata: bool,
        depth: int | None = None,
    ) -> None:
        if depth is not None and depth <= 0:
            return

        next_depth = None if depth is None else depth - 1

        merged_entities = self._find_merged_entities(entity_uri)

        for merged_entity_uri in merged_entities:
            if merged_entity_uri not in processed_entities:
                processed_entities.add(merged_entity_uri)
                agnostic_entity = AgnosticEntity(
                    merged_entity_uri,
                    self.config,
                    include_related_objects=False,
                    include_merged_entities=False,
                    include_reverse_relations=False,
                )
                entity_history = agnostic_entity._get_entity_current_state(
                    include_prov_metadata=include_prov_metadata
                )
                entity_history = agnostic_entity._get_old_graphs(entity_history)
                histories[merged_entity_uri] = (entity_history[0], entity_history[1])
                self._collect_merged_entities_recursively(
                    merged_entity_uri,
                    processed_entities,
                    histories,
                    include_prov_metadata=include_prov_metadata,
                    depth=next_depth,
                )

    def _collect_reverse_relations_recursively(
        self,
        entity_uri: str,
        processed_entities: set[str],
        histories: dict,
        *,
        include_prov_metadata: bool,
        depth: int | None = None,
    ) -> None:
        if depth is not None and depth <= 0:
            return

        next_depth = None if depth is None else depth - 1

        reverse_related_entities = self._find_reverse_related_entities(entity_uri)

        for reverse_entity_uri in reverse_related_entities:
            if reverse_entity_uri not in processed_entities:
                processed_entities.add(reverse_entity_uri)
                agnostic_entity = AgnosticEntity(
                    reverse_entity_uri,
                    self.config,
                    include_related_objects=False,
                    include_merged_entities=False,
                    include_reverse_relations=False,
                )
                entity_history = agnostic_entity._get_entity_current_state(
                    include_prov_metadata=include_prov_metadata
                )
                entity_history = agnostic_entity._get_old_graphs(entity_history)
                histories[reverse_entity_uri] = (entity_history[0], entity_history[1])
                self._collect_reverse_relations_recursively(
                    reverse_entity_uri,
                    processed_entities,
                    histories,
                    include_prov_metadata=include_prov_metadata,
                    depth=next_depth,
                )

    def _get_merged_histories(
        self, histories: dict, *, include_prov_metadata: bool
    ) -> tuple:
        entity_histories = {}
        metadata = {}
        for entity_uri, (entity_history_dict, entity_metadata) in histories.items():
            entity_histories[entity_uri] = entity_history_dict[entity_uri]
            if include_prov_metadata and entity_metadata:
                metadata[entity_uri] = entity_metadata[entity_uri]

        main_entity_times = sorted(
            entity_histories[self.res].keys(), key=_parse_datetime
        )

        merged_histories = {self.res: {}}

        related_sorted_times = {}
        for entity_uri, entity_history in entity_histories.items():
            if entity_uri == self.res:
                continue
            related_sorted_times[entity_uri] = sorted(
                ((t, _parse_datetime(t)) for t in entity_history), key=lambda x: x[1]
            )

        for timestamp in main_entity_times:
            merged_set = set(entity_histories[self.res][timestamp])
            timestamp_dt = _parse_datetime(timestamp)

            for entity_uri, sorted_times in related_sorted_times.items():
                relevant_time = None
                for etime, etime_dt in sorted_times:
                    if etime_dt <= timestamp_dt:
                        relevant_time = etime
                    else:
                        break
                if relevant_time:
                    merged_set.update(entity_histories[entity_uri][relevant_time])

            merged_histories[self.res][timestamp] = merged_set

        return merged_histories, metadata

    def get_state_at_time(
        self,
        time: tuple[str | None, str | None],
        *,
        include_prov_metadata: bool = False,
    ) -> tuple:
        if (
            self.include_related_objects
            or self.include_merged_entities
            or self.include_reverse_relations
        ):
            histories = {}
            self._collect_all_related_entities_states_at_time(
                histories, time, include_prov_metadata=include_prov_metadata
            )
            return self._get_merged_histories_at_time(
                histories, include_prov_metadata=include_prov_metadata
            )
        return self._get_entity_state_at_time(
            time, include_prov_metadata=include_prov_metadata
        )

    def get_delta(
        self,
        time_start: str,
        time_end: str,
    ) -> tuple[set[tuple[str, ...]], set[tuple[str, ...]]]:
        is_quadstore = self.config["provenance"]["is_quadstore"]
        graph_statement = f"GRAPH <{self.res}/prov/>" if is_quadstore else ""
        query_snapshots = f"""
            SELECT ?time ?updateQuery
            WHERE {{
                {graph_statement}
                {{
                    ?snapshot <{ProvEntity.iri_specialization_of}> <{self.res}>;
                        <{ProvEntity.iri_generated_at_time}> ?time.
                    OPTIONAL {{
                        ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
                    }}
                }}
            }}
        """
        results = Sparql(query_snapshots, config=self.config).run_select_query()
        bindings = results["results"]["bindings"]
        if not bindings:
            return set(), set()
        start_dt = _parse_datetime(time_start)
        end_dt = _parse_datetime(time_end)
        parsed = [(b, _parse_datetime(b["time"]["value"])) for b in bindings]
        first_snapshot_dt = min(dt for _, dt in parsed)
        if first_snapshot_dt > start_dt:
            entity_graphs, _, _ = self._get_entity_state_at_time(
                (time_end, time_end), include_prov_metadata=False
            )
            if not entity_graphs:
                return set(), set()
            state_at_end = next(iter(entity_graphs.values()))
            return state_at_end, set()
        relevant = sorted(
            (
                (b, dt)
                for b, dt in parsed
                if start_dt < dt <= end_dt
                and "updateQuery" in b
                and "value" in b["updateQuery"]
            ),
            key=lambda x: x[1],
        )
        return _compose_update_queries([b["updateQuery"]["value"] for b, _ in relevant])

    def _collect_all_related_entities_states_at_time(
        self,
        histories: dict,
        time: tuple[str | None, str | None],
        *,
        include_prov_metadata: bool,
    ) -> None:
        main_entity = AgnosticEntity(
            self.res,
            self.config,
            include_related_objects=False,
            include_merged_entities=False,
            include_reverse_relations=False,
        )
        entity_graphs, entity_snapshots, other_snapshots_metadata = (
            main_entity._get_entity_state_at_time(
                time, include_prov_metadata=include_prov_metadata
            )
        )
        histories[self.res] = (
            entity_graphs,
            entity_snapshots,
            other_snapshots_metadata,
        )

        processed_entities = {self.res}

        if self.include_related_objects:
            self._collect_related_objects_states_at_time(
                self.res,
                processed_entities,
                histories,
                time,
                include_prov_metadata=include_prov_metadata,
            )

        if self.include_merged_entities:
            self._collect_merged_entities_states_at_time(
                self.res,
                processed_entities,
                histories,
                time,
                include_prov_metadata=include_prov_metadata,
            )

        if self.include_reverse_relations:
            self._collect_reverse_relations_states_at_time(
                self.res,
                processed_entities,
                histories,
                time,
                include_prov_metadata=include_prov_metadata,
                depth=self.reverse_relations_depth,
            )

    def _collect_related_objects_states_at_time(
        self,
        entity_uri: str,
        processed_entities: set[str],
        histories: dict,
        time: tuple[str | None, str | None],
        *,
        include_prov_metadata: bool,
        depth: int | None = None,
    ) -> None:
        if depth is not None and depth <= 0:
            return

        next_depth = None if depth is None else depth - 1

        entity_graphs = histories[entity_uri][0] if entity_uri in histories else None
        if not entity_graphs:
            return

        for obj_uri in _find_related_object_uris(entity_uri, entity_graphs):
            if obj_uri not in processed_entities:
                processed_entities.add(obj_uri)
                agnostic_entity = AgnosticEntity(
                    obj_uri,
                    self.config,
                    include_related_objects=False,
                    include_merged_entities=False,
                    include_reverse_relations=False,
                )
                entity_graphs_new, entity_snapshots, other_snapshots_metadata = (
                    agnostic_entity._get_entity_state_at_time(
                        time, include_prov_metadata=include_prov_metadata
                    )
                )
                histories[obj_uri] = (
                    entity_graphs_new,
                    entity_snapshots,
                    other_snapshots_metadata,
                )
                self._collect_related_objects_states_at_time(
                    obj_uri,
                    processed_entities,
                    histories,
                    time,
                    include_prov_metadata=include_prov_metadata,
                    depth=next_depth,
                )

    def _collect_merged_entities_states_at_time(
        self,
        entity_uri: str,
        processed_entities: set[str],
        histories: dict,
        time: tuple[str | None, str | None],
        *,
        include_prov_metadata: bool,
        depth: int | None = None,
    ) -> None:
        if depth is not None and depth <= 0:
            return

        next_depth = None if depth is None else depth - 1

        merged_entities = self._find_merged_entities(entity_uri)

        for merged_entity_uri in merged_entities:
            if merged_entity_uri not in processed_entities:
                processed_entities.add(merged_entity_uri)
                agnostic_entity = AgnosticEntity(
                    merged_entity_uri,
                    self.config,
                    include_related_objects=False,
                    include_merged_entities=False,
                    include_reverse_relations=False,
                )
                entity_graphs, entity_snapshots, other_snapshots_metadata = (
                    agnostic_entity._get_entity_state_at_time(
                        time, include_prov_metadata=include_prov_metadata
                    )
                )
                histories[merged_entity_uri] = (
                    entity_graphs,
                    entity_snapshots,
                    other_snapshots_metadata,
                )
                self._collect_merged_entities_states_at_time(
                    merged_entity_uri,
                    processed_entities,
                    histories,
                    time,
                    include_prov_metadata=include_prov_metadata,
                    depth=next_depth,
                )

    def _collect_reverse_relations_states_at_time(
        self,
        entity_uri: str,
        processed_entities: set[str],
        histories: dict,
        time: tuple[str | None, str | None],
        *,
        include_prov_metadata: bool,
        depth: int | None = None,
    ) -> None:
        if depth is not None and depth <= 0:
            return

        next_depth = None if depth is None else depth - 1

        reverse_related_entities = self._find_reverse_related_entities(entity_uri)

        for reverse_entity_uri in reverse_related_entities:
            if reverse_entity_uri not in processed_entities:
                processed_entities.add(reverse_entity_uri)
                agnostic_entity = AgnosticEntity(
                    reverse_entity_uri,
                    self.config,
                    include_related_objects=False,
                    include_merged_entities=False,
                    include_reverse_relations=False,
                )
                entity_graphs, entity_snapshots, other_snapshots_metadata = (
                    agnostic_entity._get_entity_state_at_time(
                        time, include_prov_metadata=include_prov_metadata
                    )
                )
                histories[reverse_entity_uri] = (
                    entity_graphs,
                    entity_snapshots,
                    other_snapshots_metadata,
                )
                self._collect_reverse_relations_states_at_time(
                    reverse_entity_uri,
                    processed_entities,
                    histories,
                    time,
                    include_prov_metadata=include_prov_metadata,
                    depth=next_depth,
                )

    def _get_merged_histories_at_time(
        self, histories: dict, *, include_prov_metadata: bool
    ) -> tuple:
        entity_histories = {}
        entity_snapshots_metadata = {}
        other_snapshots_metadata = {} if include_prov_metadata else None

        for entity_uri, (
            entity_graphs,
            entity_snapshots,
            other_snapshots,
        ) in histories.items():
            entity_histories[entity_uri] = entity_graphs
            entity_snapshots_metadata[entity_uri] = entity_snapshots
            if (
                include_prov_metadata
                and other_snapshots
                and other_snapshots_metadata is not None
            ):
                other_snapshots_metadata[entity_uri] = other_snapshots

        main_entity_times = sorted(
            set(entity_histories[self.res].keys()), key=_parse_datetime
        )

        merged_histories = {self.res: {}}

        related_sorted_times = {}
        for entity_uri, graphs_at_times in entity_histories.items():
            if entity_uri == self.res:
                continue
            related_sorted_times[entity_uri] = sorted(
                ((t, _parse_datetime(t)) for t in graphs_at_times), key=lambda x: x[1]
            )

        for timestamp in main_entity_times:
            merged_set = set(entity_histories[self.res][timestamp])
            timestamp_dt = _parse_datetime(timestamp)

            for entity_uri, sorted_times in related_sorted_times.items():
                graphs_at_times = entity_histories[entity_uri]
                if timestamp in graphs_at_times:
                    related_quads = graphs_at_times[timestamp]
                else:
                    relevant_time = None
                    for rt, rt_dt in sorted_times:
                        if rt_dt <= timestamp_dt:
                            relevant_time = rt
                        else:
                            break
                    if relevant_time:
                        related_quads = graphs_at_times[relevant_time]
                    else:
                        continue
                merged_set.update(related_quads)

            merged_histories[self.res][timestamp] = merged_set

        return merged_histories, entity_snapshots_metadata, other_snapshots_metadata

    def _get_entity_state_at_time(
        self,
        time: tuple[str | None, str | None],
        *,
        include_prov_metadata: bool,
        only_bounds: bool = False,
    ) -> tuple:
        other_snapshots_metadata = {}
        is_quadstore = self.config["provenance"]["is_quadstore"]
        graph_statement = f"GRAPH <{self.res}/prov/>" if is_quadstore else ""
        if include_prov_metadata:
            query_snapshots = f"""
                SELECT ?snapshot ?time ?responsibleAgent ?updateQuery
                    ?primarySource ?description ?invalidatedAtTime ?derivedFrom
                WHERE {{
                    {graph_statement}
                    {{
                        ?snapshot <{ProvEntity.iri_specialization_of}> <{self.res}>;
                            <{ProvEntity.iri_generated_at_time}> ?time;
                            <{ProvEntity.iri_was_attributed_to}> ?responsibleAgent.
                        OPTIONAL {{
                            ?snapshot <{ProvEntity.iri_invalidated_at_time}>
                                ?invalidatedAtTime.
                        }}
                        OPTIONAL {{
                            ?snapshot <{ProvEntity.iri_description}> ?description.
                        }}
                        OPTIONAL {{
                            ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
                        }}
                        OPTIONAL {{
                            ?snapshot <{ProvEntity.iri_had_primary_source}>
                                ?primarySource.
                        }}
                        OPTIONAL {{
                            ?snapshot <{ProvEntity.iri_was_derived_from}> ?derivedFrom.
                        }}
                    }}
                }}
            """
        else:
            query_snapshots = f"""
                SELECT ?snapshot ?time ?updateQuery
                WHERE {{
                    {graph_statement}
                    {{
                        ?snapshot <{ProvEntity.iri_specialization_of}> <{self.res}>;
                            <{ProvEntity.iri_generated_at_time}> ?time.
                        OPTIONAL {{
                            ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
                        }}
                    }}
                }}
            """
        results = Sparql(query_snapshots, config=self.config).run_select_query()
        bindings = results["results"]["bindings"]
        if not bindings:
            return {}, {}, other_snapshots_metadata
        snapshots_by_uri = {}
        for binding in bindings:
            snapshots_by_uri.setdefault(binding["snapshot"]["value"], binding)
        sorted_results = sorted(
            snapshots_by_uri.values(),
            key=lambda x: _parse_datetime(x["time"]["value"]),
            reverse=True,
        )
        relevant_results, requested_times = _select_snapshots(
            time, sorted_results, time_index="time", only_bounds=only_bounds
        )
        relevant_snapshot_uris = {
            result["snapshot"]["value"] for result in relevant_results
        }
        entity_snapshots = {}
        if include_prov_metadata:
            metadata_by_snapshot = {}
            for result in bindings:
                snapshot_uri = result["snapshot"]["value"]
                snapshot_metadata = metadata_by_snapshot.setdefault(
                    snapshot_uri,
                    {
                        "generatedAtTime": result["time"]["value"],
                        "invalidatedAtTime": result.get("invalidatedAtTime", {}).get(
                            "value"
                        ),
                        "wasAttributedTo": result["responsibleAgent"]["value"],
                        "hasUpdateQuery": result.get("updateQuery", {}).get("value"),
                        "hadPrimarySource": result.get("primarySource", {}).get(
                            "value"
                        ),
                        "description": result.get("description", {}).get("value"),
                        "wasDerivedFrom": [],
                    },
                )
                if "derivedFrom" in result:
                    snapshot_metadata["wasDerivedFrom"].append(
                        result["derivedFrom"]["value"]
                    )
            for snapshot_metadata in metadata_by_snapshot.values():
                snapshot_metadata["wasDerivedFrom"] = sorted(
                    set(snapshot_metadata["wasDerivedFrom"])
                )
            entity_snapshots = {
                snapshot_uri: metadata
                for snapshot_uri, metadata in metadata_by_snapshot.items()
                if snapshot_uri in relevant_snapshot_uris
            }
            other_snapshots_metadata = {
                snapshot_uri: metadata
                for snapshot_uri, metadata in metadata_by_snapshot.items()
                if snapshot_uri not in relevant_snapshot_uris
            }
        if not relevant_results:
            return {}, entity_snapshots, other_snapshots_metadata
        entity_quads = self._query_dataset(self.res)
        sorted_versions = [
            (
                result["time"]["value"],
                result["updateQuery"]["value"]
                if "updateQuery" in result and "value" in result["updateQuery"]
                else None,
            )
            for result in sorted_results
        ]
        target_times = {
            relevant_result["time"]["value"] for relevant_result in relevant_results
        }
        entity_graphs = {}
        for timestamp, quad_set in _materialize_versions(
            sorted_versions, entity_quads, target_times
        ):
            for result_timestamp in _result_times(timestamp, requested_times):
                entity_graphs[result_timestamp] = set(quad_set)
        return entity_graphs, entity_snapshots, other_snapshots_metadata

    def _include_prov_metadata(
        self, triples_generated_at_time: list, current_state: set[tuple[str, ...]]
    ) -> dict:
        res_n3 = f"<{self.res}>"
        entity_n3 = f"<{ProvEntity.iri_entity}>"
        for quad in current_state:
            if quad[0] == res_n3 and quad[1] == _RDF_TYPE_N3 and quad[2] == entity_n3:
                return {}
        prov_properties = {
            f"<{ProvEntity.iri_invalidated_at_time}>": "invalidatedAtTime",
            f"<{ProvEntity.iri_was_attributed_to}>": "wasAttributedTo",
            f"<{ProvEntity.iri_had_primary_source}>": "hadPrimarySource",
            f"<{ProvEntity.iri_description}>": "description",
            f"<{ProvEntity.iri_has_update_query}>": "hasUpdateQuery",
            f"<{ProvEntity.iri_was_derived_from}>": "wasDerivedFrom",
        }
        prov_metadata: dict = {self.res: {}}
        for triple in triples_generated_at_time:
            time = convert_to_datetime(_n3_value(triple[2]), stringify=True)
            snapshot_uri_str = _n3_value(triple[0])
            prov_metadata[self.res][snapshot_uri_str] = {
                "generatedAtTime": time,
                "invalidatedAtTime": None,
                "wasAttributedTo": None,
                "hadPrimarySource": None,
                "description": None,
                "hasUpdateQuery": None,
                "wasDerivedFrom": [],
            }
        prov_prop_n3_set = set(prov_properties)
        index: dict[str, dict[str, list[str]]] = {}
        for quad in current_state:
            if quad[1] in prov_prop_n3_set:
                index.setdefault(quad[0], {}).setdefault(quad[1], []).append(
                    _n3_value(quad[2])
                )
        for metadata in dict(prov_metadata).values():
            for se_uri_str, snapshot_data in metadata.items():
                se_n3 = f"<{se_uri_str}>"
                se_props = index.get(se_n3, {})
                for prov_prop_n3, abbr in prov_properties.items():
                    for value in se_props.get(prov_prop_n3, ()):
                        if abbr == "wasDerivedFrom":
                            snapshot_data[abbr].append(value)
                        else:
                            snapshot_data[abbr] = value
                if isinstance(snapshot_data.get("wasDerivedFrom"), list):
                    snapshot_data["wasDerivedFrom"] = sorted(
                        snapshot_data["wasDerivedFrom"]
                    )

        return prov_metadata

    def _get_entity_current_state(self, *, include_prov_metadata: bool = False) -> list:
        entity_current_state: list = [{self.res: {}}]
        prov_quads = self._query_provenance(include_prov_metadata=include_prov_metadata)
        if len(prov_quads) == 0:
            entity_current_state.append({})
            return entity_current_state
        dataset_quads = self._query_dataset(self.res)
        gen_at_time_n3 = f"<{ProvEntity.iri_generated_at_time}>"
        triples_generated_at_time = [
            quad for quad in prov_quads if quad[1] == gen_at_time_n3
        ]
        most_recent_time = None
        most_recent_time_str: str | None = None
        for quad in triples_generated_at_time:
            snapshot_time_str = _n3_value(quad[2])
            snapshot_date_time = _parse_datetime(snapshot_time_str)
            if most_recent_time:
                if snapshot_date_time > most_recent_time:
                    most_recent_time = snapshot_date_time
                    most_recent_time_str = snapshot_time_str
            else:
                most_recent_time = snapshot_date_time
                most_recent_time_str = snapshot_time_str
            entity_current_state[0][self.res][snapshot_time_str] = None
        entity_current_state[0][self.res][most_recent_time_str] = dataset_quads
        if include_prov_metadata:
            prov_metadata = self._include_prov_metadata(
                triples_generated_at_time, prov_quads
            )
            entity_current_state.append(prov_metadata)
        else:
            entity_current_state.append(None)
        entity_current_state.append(prov_quads)
        return entity_current_state

    def _get_old_graphs(self, entity_current_state: list) -> list:
        prov_quads_index = 2
        prov_quads = (
            entity_current_state.pop(prov_quads_index)
            if len(entity_current_state) > prov_quads_index
            else set()
        )
        snapshot_update_queries = _extract_snapshot_update_queries(prov_quads)
        ordered_data: list[tuple[str, set[tuple[str, ...]]]] = sorted(
            entity_current_state[0][self.res].items(),
            key=lambda x: _parse_datetime(str(x[0])),
            reverse=True,
        )
        if not ordered_data:
            return entity_current_state
        for index, date_graph in enumerate(ordered_data):
            if index > 0:
                next_snapshot = ordered_data[index - 1][0]
                previous_graph = set(entity_current_state[0][self.res][next_snapshot])
                update_query = snapshot_update_queries.get(str(next_snapshot))
                if update_query is None:
                    entity_current_state[0][self.res][date_graph[0]] = previous_graph
                else:
                    _apply_inverse_update(previous_graph, update_query)
                    entity_current_state[0][self.res][date_graph[0]] = previous_graph
        for time in list(entity_current_state[0][self.res]):
            quad_set = entity_current_state[0][self.res].pop(time)
            time_str = str(convert_to_datetime(str(time), stringify=True))
            entity_current_state[0][self.res][time_str] = quad_set
        return entity_current_state

    def iter_versions(self):
        prov_quads = self._query_provenance(include_prov_metadata=False)
        if len(prov_quads) == 0:
            return
        dataset_quads = self._query_dataset(self.res)
        working: set[tuple[str, ...]] = set(dataset_quads)
        snapshots = _extract_snapshot_update_queries(prov_quads)
        ordered = sorted(
            snapshots.items(), key=lambda x: _parse_datetime(x[0]), reverse=True
        )
        for i, (time_str, _update_query) in enumerate(ordered):
            if i > 0:
                prev_update = ordered[i - 1][1]
                if prev_update is not None:
                    _apply_inverse_update(working, prev_update)
            normalized = str(convert_to_datetime(time_str, stringify=True))
            yield normalized, set(working)

    def _query_dataset(self, entity_uri: str | None = None) -> set[tuple[str, ...]]:
        entity_uri = self.res if entity_uri is None else entity_uri

        is_quadstore = self.config["dataset"]["is_quadstore"]

        if is_quadstore:
            query_dataset = f"""
                SELECT ?s ?p ?o ?g
                WHERE {{
                    GRAPH ?g {{
                        VALUES ?s {{<{entity_uri}>}}
                        ?s ?p ?o
                    }}
                }}
            """
        else:
            query_dataset = f"""
                SELECT ?s ?p ?o
                WHERE {{
                    VALUES ?s {{<{entity_uri}>}}
                    ?s ?p ?o
                }}
            """

        return Sparql(query_dataset, config=self.config).run_select_to_quad_set()

    def _query_provenance(
        self, *, include_prov_metadata: bool = False
    ) -> set[tuple[str, ...]]:
        if include_prov_metadata:
            query_provenance = f"""
                SELECT ?s ?p ?o WHERE {{
                    ?s <{ProvEntity.iri_specialization_of}> <{self.res}>;
                       <{ProvEntity.iri_was_attributed_to}> ?_agent;
                       <{ProvEntity.iri_generated_at_time}> ?_t.
                    ?s ?p ?o.
                    VALUES ?p {{
                        <{ProvEntity.iri_generated_at_time}>
                        <{ProvEntity.iri_was_attributed_to}>
                        <{ProvEntity.iri_had_primary_source}>
                        <{ProvEntity.iri_description}>
                        <{ProvEntity.iri_has_update_query}>
                        <{ProvEntity.iri_invalidated_at_time}>
                        <{ProvEntity.iri_was_derived_from}>
                        <{ProvEntity.iri_specialization_of}>
                    }}
                }}
            """
        else:
            query_provenance = f"""
                SELECT ?s ?p ?o WHERE {{
                    ?s <{ProvEntity.iri_specialization_of}> <{self.res}>;
                       <{ProvEntity.iri_generated_at_time}> ?_t.
                    ?s ?p ?o.
                    VALUES ?p {{
                        <{ProvEntity.iri_generated_at_time}>
                        <{ProvEntity.iri_has_update_query}>
                        <{ProvEntity.iri_was_derived_from}>
                        <{ProvEntity.iri_specialization_of}>
                    }}
                }}
            """
        return Sparql(query_provenance, config=self.config).run_select_to_quad_set()

    def _find_merged_entities(self, entity_uri: str) -> set[str]:
        merged_entity_uris = set()
        query_simple = f"""
            SELECT ?merged_entity_uri
            WHERE {{
                ?snapshot <{ProvEntity.iri_specialization_of}> <{entity_uri}> .
                ?snapshot <{ProvEntity.iri_was_derived_from}> ?derived_snapshot .
                ?derived_snapshot <{ProvEntity.iri_specialization_of}>
                    ?merged_entity_uri .
                FILTER (?merged_entity_uri != <{entity_uri}>)
            }}
        """
        results = Sparql(query_simple, config=self.config).run_select_query()
        bindings = results.get("results", {}).get("bindings", [])
        for binding in bindings:
            if (
                "merged_entity_uri" in binding
                and "value" in binding["merged_entity_uri"]
            ):
                merged_entity_uris.add(binding["merged_entity_uri"]["value"])

        return merged_entity_uris

    def _find_reverse_related_entities(self, entity_uri: str) -> set[str]:
        reverse_related_entity_uris = set()

        is_quadstore = self.config["dataset"]["is_quadstore"]

        if is_quadstore:
            query = f"""
                SELECT ?subject
                WHERE {{
                    GRAPH ?g {{
                        ?subject ?predicate <{entity_uri}> .
                        FILTER(?predicate != <{_RDF_TYPE}>
                            && !strstarts(str(?predicate), "{ProvEntity.PROV}"))
                    }}
                }}
            """
        else:
            query = f"""
                SELECT ?subject
                WHERE {{
                    ?subject ?predicate <{entity_uri}> .
                    FILTER(?predicate != <{_RDF_TYPE}>
                        && !strstarts(str(?predicate), "{ProvEntity.PROV}"))
                }}
            """

        self._add_reverse_related_entities_from_query(
            query, entity_uri, reverse_related_entity_uris
        )

        # No index can serve CONTAINS on a literal, so this scans every update
        # query in the provenance store. It is the only way to reach entities
        # whose reference was deleted, but it costs a full scan per call and is
        # therefore requested explicitly rather than by default.
        if self.include_historical_reverse_relations:
            prov_query = f"""
                SELECT DISTINCT ?subject
                WHERE {{
                    ?snapshot <{ProvEntity.iri_specialization_of}> ?subject .
                    ?snapshot <{ProvEntity.iri_has_update_query}> ?update_query .
                    FILTER(CONTAINS(?update_query, "<{entity_uri}>"))
                }}
            """
            self._add_reverse_related_entities_from_query(
                prov_query, entity_uri, reverse_related_entity_uris
            )

        return reverse_related_entity_uris

    def _add_reverse_related_entities_from_query(
        self, select_query: str, entity_uri: str, reverse_related_entity_uris: set[str]
    ) -> None:
        results = Sparql(select_query, config=self.config).run_select_query()
        bindings = results.get("results", {}).get("bindings", [])
        for binding in bindings:
            if "subject" in binding and "value" in binding["subject"]:
                subject_uri = binding["subject"]["value"]
                if subject_uri != entity_uri:
                    reverse_related_entity_uris.add(subject_uri)


def _filter_timestamps_by_interval(
    interval: tuple[str | None, str | None] | None,
    iterator: list,
    time_index: str | None = None,
) -> list:
    if interval:
        after_time = _parse_datetime(interval[0]) if interval[0] else None
        before_time = _parse_datetime(interval[1]) if interval[1] else None
        relevant_timestamps = []
        for timestamp in iterator:
            if time_index is not None and time_index in timestamp:
                time_binding = timestamp[time_index]
                if "value" in time_binding:
                    time_str = time_binding["value"]
                    time = _parse_datetime(time_str)
                else:
                    continue
            else:
                continue
            if after_time and before_time:
                if after_time <= time <= before_time:
                    relevant_timestamps.append(timestamp)
            elif after_time and not before_time:
                if time >= after_time:
                    relevant_timestamps.append(timestamp)
            elif before_time and not after_time:
                if time <= before_time:
                    relevant_timestamps.append(timestamp)
            else:
                relevant_timestamps.append(timestamp)
    else:
        relevant_timestamps = iterator.copy()
    return relevant_timestamps


def _select_snapshots(
    interval: tuple[str | None, str | None] | None,
    snapshots: list[dict],
    *,
    time_index: str,
    only_bounds: bool = False,
) -> tuple[list[dict], dict[str, list[str]]]:
    """Select the snapshots of the states to materialise.

    The state at the start of the interval is the one of the latest snapshot
    generated by then. With ``only_bounds``, the same holds for its end, and the
    snapshots between the two are left out. The returned map links the time of
    these snapshots to the bounds they answer.
    """
    start, end = interval or (None, None)
    if only_bounds:
        selected_snapshots = []
        bounds = [start, end]
    else:
        selected_snapshots = _filter_timestamps_by_interval(
            interval, snapshots, time_index=time_index
        )
        bounds = [start]
    requested_times: dict[str, list[str]] = {}
    for bound in bounds:
        if not bound:
            continue
        bound_time = _parse_datetime(bound)
        previous_snapshots = [
            snapshot
            for snapshot in snapshots
            if _parse_datetime(snapshot[time_index]["value"]) <= bound_time
        ]
        if not previous_snapshots:
            continue
        valid_snapshot = max(
            previous_snapshots,
            key=lambda snapshot: _parse_datetime(snapshot[time_index]["value"]),
        )
        if valid_snapshot not in selected_snapshots:
            selected_snapshots.append(valid_snapshot)
        snapshot_time = str(
            convert_to_datetime(valid_snapshot[time_index]["value"], stringify=True)
        )
        requested_times.setdefault(snapshot_time, []).append(
            str(convert_to_datetime(bound, stringify=True))
        )
    return selected_snapshots, requested_times


def _result_times(timestamp: str, requested_times: dict[str, list[str]]) -> list[str]:
    return requested_times[timestamp] if timestamp in requested_times else [timestamp]
