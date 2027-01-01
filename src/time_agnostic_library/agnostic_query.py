# SPDX-FileCopyrightText: 2021-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC


import atexit
import json
import os
import re
from collections import Counter
from collections.abc import Callable, Collection, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from functools import cached_property
from itertools import pairwise, product
from pathlib import Path
from typing import NoReturn, cast

from rdflib import RDF, XSD, BNode, Literal, URIRef, Variable
from rdflib.paths import InvPath
from rdflib.paths import Path as PropertyPath
from rdflib.plugins.sparql.algebra import traverse
from rdflib.plugins.sparql.evalutils import _ebv
from rdflib.plugins.sparql.operators import RelationalExpression, numeric
from rdflib.plugins.sparql.parserutils import CompValue, Expr
from rdflib.plugins.sparql.processor import prepareQuery
from rdflib.plugins.sparql.sparql import FrozenBindings, QueryContext, SPARQLError
from rdflib.term import Identifier

from time_agnostic_library.agnostic_entity import (
    AgnosticEntity,
    _fast_parse_update,
    _iter_working_states,
    _materialize_versions,
    _parse_datetime,
    _result_times,
    _select_snapshots,
)
from time_agnostic_library.prov_entity import ProvEntity
from time_agnostic_library.qlever import QLEVER_HAS_WORD, qlever_search_tokens
from time_agnostic_library.sparql import Sparql, _binding_to_n3, _n3_to_binding
from time_agnostic_library.support import convert_to_datetime

CONFIG_PATH = "./config.json"

_OBJECT_POS = 2

_PARALLEL_THRESHOLD = os.cpu_count() or 1

# jena-text answers a text:query with no explicit limit with at most 10000 hits
# and drops the rest silently, leaving entities out of the reconstruction.
_FUSEKI_TEXT_SEARCH_LIMIT = 10_000_000

# Algebra nodes the reconstruction and the evaluation know how to walk.
_SUPPORTED_ALGEBRA_NODES = frozenset(
    {"SelectQuery", "Project", "Distinct", "Filter", "Join", "LeftJoin", "BGP"}
)

# rdflib maps BIND, the expressions of a SELECT clause and every form of
# grouping onto Extend, which always wraps the aggregation nodes below it, so
# the label has to hold for all of them.
_SPARQL_CONSTRUCT_NAMES = {
    "Union": "UNION",
    "Minus": "MINUS",
    "Graph": "GRAPH",
    "OrderBy": "ORDER BY",
    "Slice": "LIMIT or OFFSET",
    "Extend": "BIND or an aggregate function",
    "ToMultiSet": "VALUES or a subquery",
}

_COVERAGE_NOTE = (
    "Time agnostic queries cover SELECT queries made of basic graph patterns, "
    "FILTER conditions, and OPTIONAL clauses."
)


def _reject(construct: str) -> NoReturn:
    msg = f"The query uses {construct}, which is not supported. {_COVERAGE_NOTE}"
    raise ValueError(msg)


def _reject_unsupported(node_name: str) -> None:
    if node_name in _SUPPORTED_ALGEBRA_NODES:
        return
    _reject(_SPARQL_CONSTRUCT_NAMES.get(node_name, node_name))


def _contains_algebra_node(node: object, *names: str) -> bool:
    if isinstance(node, CompValue):
        return node.name in names or any(
            _contains_algebra_node(value, *names) for value in node.values()
        )
    return isinstance(node, list) and any(
        _contains_algebra_node(item, *names) for item in node
    )


def _is_unsupported_path(term: object) -> bool:
    # An inverse path over a plain predicate is the one path form the library
    # resolves, by rewriting it in _n3_triples. Every other form would reach the
    # matcher as an opaque predicate string and match nothing.
    if isinstance(term, InvPath):
        return not isinstance(term.arg, URIRef)
    return isinstance(term, PropertyPath)


def _pattern_term(term: Identifier) -> str:
    if isinstance(term, BNode):
        # In a query a blank node is a variable that cannot be selected. Its label
        # may hold characters that a variable name does not allow.
        return f"?bnode_{term.encode().hex()}"
    return term.n3()


def _n3_triples(node: CompValue) -> list[tuple[str, ...]]:
    triples = []
    for triple in node["triples"]:
        if any(_is_unsupported_path(el) for el in triple):
            _reject("a property path")
        subject, predicate, obj = triple
        if isinstance(predicate, InvPath):
            # Read the pattern in its direct orientation, so that every step
            # downstream works on a plain triple.
            subject, predicate, obj = obj, cast("URIRef", predicate.arg), subject
        triples.append(tuple(_pattern_term(el) for el in (subject, predicate, obj)))
    return triples


def _n3_to_term(n3: str) -> Identifier:
    binding = _n3_to_binding(n3)
    if binding["type"] == "uri":
        return URIRef(binding["value"])
    if binding["type"] == "bnode":
        return BNode(binding["value"])
    return Literal(
        binding["value"],
        lang=binding["xml:lang"] if "xml:lang" in binding else None,
        datatype=binding["datatype"] if "datatype" in binding else None,
        normalize=False,
    )


def _expression_variables(expression: object) -> set[str]:
    if isinstance(expression, Variable):
        return {expression.n3()}
    if isinstance(expression, CompValue):
        operands = list(expression.values())
    elif isinstance(expression, list):
        operands = expression
    else:
        return set()
    return {name for operand in operands for name in _expression_variables(operand)}


def _ordering_type(term: object) -> URIRef:
    if not isinstance(term, Literal) or term.language or term.ill_typed:
        msg = f"{term!r} has no order"
        raise SPARQLError(msg)
    try:
        numeric(term)
    except SPARQLError:
        return term.datatype or XSD.string
    return XSD.decimal


def _is_one_of(term: Identifier, options: list[Identifier]) -> bool:
    error = None
    for option in options:
        try:
            if term.eq(option):
                return True
        except TypeError as exception:
            error = exception
    if error is not None:
        raise SPARQLError(*error.args)
    return False


def _compare(expression: Expr, context: FrozenBindings) -> Literal:
    left, operator, right = expression.expr, expression.op, expression.other
    # rdflib looks up IN by term, which tells 1 from 1.0, and sorts literals of
    # different types by datatype, which in a FILTER is an error instead.
    if operator in {"IN", "NOT IN"}:
        options = [] if right == RDF.nil else right
        return Literal(_is_one_of(left, options) == (operator == "IN"))
    if operator in {"<", "<=", ">", ">="} and _ordering_type(left) != _ordering_type(
        right
    ):
        msg = "Literals of different types have no order"
        raise SPARQLError(msg)
    return RelationalExpression(expression, context)


def _with_strict_comparisons(node: object) -> Expr | None:
    if isinstance(node, CompValue) and node.name == "RelationalExpression":
        return Expr(node.name, _compare, **node)
    return None


def _compile_condition(expression) -> Callable[[dict[str, str]], bool]:
    if _contains_algebra_node(expression, "Builtin_EXISTS", "Builtin_NOTEXISTS"):
        _reject("EXISTS")
    names = sorted(_expression_variables(expression))
    expression = traverse(expression, visitPost=_with_strict_comparisons)
    context = QueryContext(initBindings={})
    # Most solutions recur unchanged from one version to the next.
    outcomes: dict[tuple[str | None, ...], bool] = {}

    def holds(binding: dict[str, str]) -> bool:
        key = tuple(binding[name] if name in binding else None for name in names)
        if key not in outcomes:
            terms = {
                Variable(name[1:]): _n3_to_term(n3)
                for name, n3 in zip(names, key, strict=True)
                if n3 is not None
            }
            outcomes[key] = _ebv(expression, FrozenBindings(context, terms))
        return outcomes[key]

    return holds


def _compile_algebra(node: CompValue) -> list[list[tuple[str, ...]]]:
    """Prepare the algebra for the evaluation and return its basic graph patterns."""
    if "triples" in node:
        node["patterns"] = _n3_triples(node)
        return [node["patterns"]]
    _reject_unsupported(node.name)
    if "expr" in node:
        node["condition"] = _compile_condition(node["expr"])
    return [
        patterns
        for operand in ("p", "p1", "p2")
        if operand in node
        for patterns in _compile_algebra(node[operand])
    ]


_IO_EXECUTOR = ThreadPoolExecutor(max_workers=2)
atexit.register(_IO_EXECUTOR.shutdown, wait=False)


def _run_in_parallel(worker_fn, args_list):
    if len(args_list) < _PARALLEL_THRESHOLD:
        for args in args_list:
            yield worker_fn(*args)
        return
    with ThreadPoolExecutor() as executor:
        futures = {
            executor.submit(worker_fn, *args): i for i, args in enumerate(args_list)
        }
        for future in as_completed(futures):
            yield future.result()


def _reconstruct_entity_worker(entity, config, on_time, only_bounds):
    agnostic_entity = AgnosticEntity(
        entity,
        config=config,
        include_related_objects=False,
        include_merged_entities=False,
        include_reverse_relations=False,
    )
    if on_time:
        entity_graphs, _, _ = agnostic_entity._get_entity_state_at_time(  # noqa: SLF001
            on_time,
            include_prov_metadata=False,
            only_bounds=only_bounds,
        )
        return entity, entity_graphs
    entity_history = agnostic_entity.get_history(include_prov_metadata=False)
    return entity, entity_history[0]


_LITERAL_N3_RE = re.compile(
    r"""
    ^ " (?P<lexical>.*) "  # Greedy matching retains escaped quotes.
    (?: @(?P<language>[\w-]+) | \^\^<[^>]*> )?
    \Z
    """,
    re.VERBOSE,
)


def _normalize_constant(term_n3: str) -> str | None:
    if term_n3.startswith("<") and term_n3.endswith(">"):
        return term_n3
    match = _LITERAL_N3_RE.match(term_n3)
    if match is None:
        return None
    language = match["language"]
    if language is None:
        return term_n3
    return f'"{match["lexical"]}"@{language.lower()}'


def _pattern_search_terms(triple: tuple) -> set[str]:
    return {el[1:-1] for el in triple[:3] if el.startswith("<") and el.endswith(">")}


def _fuseki_search_phrases(triple: tuple) -> list[str]:
    predicate = _normalize_constant(triple[1])
    obj = _normalize_constant(triple[2])
    if obj is not None and obj.startswith("<"):
        if predicate is not None:
            return [f"{predicate} {obj} ."]
        return [f"{obj} ."]
    return [f"<{term}>" for term in sorted(_pattern_search_terms(triple))]


def _escape_search_term(text: str, *quotes: str) -> str:
    escaped = text.replace("\\", "\\\\")
    for quote in quotes:
        escaped = escaped.replace(quote, "\\" + quote)
    return escaped


def _expected_quad_slots(triple: tuple) -> tuple[str | None, str | None, str | None]:
    subject, predicate, obj = triple[:3]
    return (
        _normalize_constant(subject),
        _normalize_constant(predicate),
        _normalize_constant(obj),
    )


def _matching_update_quads(update_query: str, triple: tuple) -> list[tuple[str, ...]]:
    quad_matches = _quad_filter_for_pattern(triple)
    return [
        quad
        for _, quads in _fast_parse_update(update_query)
        for quad in quads
        if quad_matches(quad)
    ]


def _quad_filter_for_pattern(
    triple: tuple,
) -> Callable[[tuple[str, ...]], bool]:
    expected = tuple(
        (index, slot, slot.startswith("<"))
        for index, slot in enumerate(_expected_quad_slots(triple))
        if slot is not None
    )

    def matches(quad: tuple[str, ...]) -> bool:
        return all(
            quad[index] == slot if is_iri else _normalize_constant(quad[index]) == slot
            for index, slot, is_iri in expected
        )

    return matches


def _sparql_values(uris: set[str]) -> str:
    return " ".join(f"<{uri}>" for uri in uris)


def _wrap_in_graph(body: str, *, is_quadstore: bool) -> str:
    if is_quadstore:
        return f"GRAPH ?g {{ {body} }}"
    return body


def _batch_query_provenance_snapshots(
    entity_uris: set[str], config: dict, start_time: str | None = None
) -> dict[str, list[dict]]:
    # Two joins instead of one OPTIONAL, no GRAPH around them, and the time
    # bound applied here: QLever evaluates an OPTIONAL or a FILTER over the
    # whole provenance before it joins the VALUES, and two patterns under the
    # same GRAPH variable join on the graph too, which sorts every snapshot.
    # The union default graph answers the query, as for the other provenance
    # queries.
    snapshots = f"""
        ?snapshot <{ProvEntity.iri_specialization_of}> ?entity;
            <{ProvEntity.iri_generated_at_time}> ?time.
        VALUES ?entity {{ {_sparql_values(entity_uris)} }}
    """
    updates = f"""
        ?snapshot <{ProvEntity.iri_specialization_of}> ?entity;
            <{ProvEntity.iri_has_update_query}> ?updateQuery.
        VALUES ?entity {{ {_sparql_values(entity_uris)} }}
    """
    snapshot_rows = Sparql(
        f"SELECT ?snapshot ?entity ?time WHERE {{ {snapshots} }}", config
    ).run_select_query()
    update_rows = Sparql(
        f"SELECT ?snapshot ?updateQuery WHERE {{ {updates} }}", config
    ).run_select_query()
    update_queries = {
        binding["snapshot"]["value"]: binding["updateQuery"]["value"]
        for binding in update_rows["results"]["bindings"]
    }
    start = _parse_datetime(start_time) if start_time is not None else None
    output: dict[str, list[dict]] = {uri: [] for uri in entity_uris}
    for binding in snapshot_rows["results"]["bindings"]:
        snapshot = binding["snapshot"]["value"]
        time = binding["time"]["value"]
        after_start = start is None or _parse_datetime(time) > start
        entry = {
            "time": time,
            "updateQuery": update_queries[snapshot]
            if snapshot in update_queries and after_start
            else None,
        }
        output[binding["entity"]["value"]].append(entry)
    return output


def _sparql_filter_in(var: str, uris: set[str]) -> str:
    return f"FILTER({var} IN ({', '.join(f'<{uri}>' for uri in uris)}))"


def _batch_query_dataset_triples(
    entity_uris: set[str],
    config: dict,
    *,
    is_virtuoso: bool,
    triple: tuple | None = None,
) -> dict[str, set[tuple]]:
    is_quadstore = config["dataset"]["is_quadstore"]
    predicate = "?p"
    obj = "?o"
    if triple is not None:
        predicate = triple[1] if _normalize_constant(triple[1]) is not None else "?p"
        obj = triple[2] if _normalize_constant(triple[2]) is not None else "?o"
    # Virtuoso resolves VALUES inexplicably slowly, while Jena needs it: under
    # FILTER ... IN no index prefix applies and it scans the whole store.
    if is_virtuoso:
        body = f"?s {predicate} {obj}. {_sparql_filter_in('?s', entity_uris)}"
    else:
        body = f"VALUES ?s {{ {_sparql_values(entity_uris)} }} ?s {predicate} {obj}."
    wrapped = _wrap_in_graph(body, is_quadstore=is_quadstore)
    select_vars = " ".join(
        variable
        for variable in ("?s", predicate, obj, "?g" if is_quadstore else None)
        if variable is not None and variable.startswith("?")
    )
    query = f"SELECT {select_vars} WHERE {{ {wrapped} }}"
    results = Sparql(query, config).run_select_query()
    output: dict[str, set[tuple]] = {uri: set() for uri in entity_uris}
    for binding in results["results"]["bindings"]:
        s_val = binding["s"]["value"]
        s = _binding_to_n3(binding["s"])
        p = _binding_to_n3(binding["p"]) if predicate == "?p" else predicate
        o = _binding_to_n3(binding["o"]) if obj == "?o" else obj
        if is_quadstore and "g" in binding:
            output[s_val].add((s, p, o, _binding_to_n3(binding["g"])))
        else:
            output[s_val].add((s, p, o))
    return output


def _reconstruct_at_time_as_sets(
    prov_snapshots: list[dict],
    dataset_quads: set[tuple],
    on_time: tuple[str | None, str | None],
    triple: tuple | None = None,
    *,
    only_bounds: bool = False,
) -> list[tuple[str, tuple]]:
    if not prov_snapshots:
        return []
    sorted_snaps = sorted(
        prov_snapshots, key=lambda x: _parse_datetime(x["time"]), reverse=True
    )
    snapshot_bindings = [
        {"time": {"value": snapshot["time"]}} for snapshot in sorted_snaps
    ]
    relevant, requested_times = _select_snapshots(
        on_time, snapshot_bindings, time_index="time", only_bounds=only_bounds
    )
    if not relevant:
        return []
    relevant_times = {r["time"]["value"] for r in relevant}
    sorted_versions = [
        (snapshot["time"], snapshot["updateQuery"]) for snapshot in sorted_snaps
    ]
    quad_filter = _quad_filter_for_pattern(triple) if triple is not None else None
    materialized = _materialize_versions(
        sorted_versions, dataset_quads, relevant_times, quad_filter
    )
    return [
        (result_time, quads)
        for timestamp, quads in materialized
        for result_time in _result_times(timestamp, requested_times)
    ]


def _match_single_pattern(
    triple_pattern: tuple, quads: Iterable[tuple[str, ...]]
) -> list[dict]:
    s_pat, p_pat, o_pat = triple_pattern[0], triple_pattern[1], triple_pattern[2]
    s_is_var = s_pat.startswith("?")
    p_is_var = p_pat.startswith("?")
    o_is_var = o_pat.startswith("?")
    bindings = []
    for quad in quads:
        s, p, o = quad[0], quad[1], quad[2]
        if not p_is_var and p != p_pat:
            continue
        if not o_is_var and o != o_pat:
            continue
        if not s_is_var and s != s_pat:
            continue
        binding = {}
        if s_is_var:
            binding[s_pat[1:]] = _n3_to_binding(s)
        if p_is_var:
            binding[p_pat[1:]] = _n3_to_binding(p)
        if o_is_var:
            binding[o_pat[1:]] = _n3_to_binding(o)
        bindings.append(binding)
    return bindings


def _index_quads_by_subject(
    quads: set[tuple[str, ...]],
) -> dict[str, set[tuple[str, ...]]]:
    by_subject: dict[str, set[tuple[str, ...]]] = {}
    for quad in quads:
        subject = quad[0]
        if subject in by_subject:
            by_subject[subject].add(quad)
        else:
            by_subject[subject] = {quad}
    return by_subject


class _QuadIndex:
    def __init__(self, quads: Collection[tuple[str, ...]]):
        self._quads = quads
        self._by_term: dict[tuple[int, str], list[tuple[str, ...]]] = {}
        for quad in quads:
            for slot in enumerate(quad[:3]):
                self._by_term.setdefault(slot, []).append(quad)

    def candidates(self, slots: list[tuple[int, str]]) -> Iterable[tuple[str, ...]]:
        """Return the quads of the most selective among (position, term) slots."""
        if not slots:
            return self._quads
        return min(
            (self._by_term[slot] if slot in self._by_term else [] for slot in slots),
            key=len,
        )


def _compatible(left: dict[str, str], right: dict[str, str]) -> bool:
    return all(
        variable not in left or left[variable] == term
        for variable, term in right.items()
    )


def _covers(searched: tuple, triple: tuple) -> bool:
    # The entities of a pattern include those of any narrower one, unless a
    # repeated variable restricts it further than its constants do.
    variables = [term for term in searched if term.startswith("?")]
    return len(variables) == len(set(variables)) and all(
        slot is None or slot == other
        for slot, other in zip(
            _expected_quad_slots(searched), _expected_quad_slots(triple), strict=True
        )
    )


def _merge_entity_bindings(
    entity_bindings: dict[str, dict[str, list[dict]]],
) -> dict[str, list[dict]]:
    all_timestamps: set[str] = set()
    for per_ts in entity_bindings.values():
        all_timestamps.update(per_ts.keys())
    sorted_timestamps = sorted(all_timestamps, key=_parse_datetime)
    result: dict[str, list[dict]] = {}
    last_known: dict[str, list[dict]] = {}
    for ts in sorted_timestamps:
        merged: list[dict] = []
        for entity_str, per_ts in entity_bindings.items():
            if ts in per_ts:
                last_known[entity_str] = per_ts[ts]
            if entity_str in last_known:
                merged.extend(last_known[entity_str])
        result[ts] = merged
    return result


def _binding_key(
    binding: dict[str, dict[str, str]],
) -> frozenset[tuple[str, frozenset[tuple[str, str]]]]:
    return frozenset(
        (variable, frozenset(value.items())) for variable, value in binding.items()
    )


def _bag_difference(left: list[dict], right: list[dict]) -> list[dict]:
    remaining = Counter(_binding_key(binding) for binding in right)
    difference = []
    for binding in left:
        key = _binding_key(binding)
        if remaining[key] > 0:
            remaining[key] -= 1
        else:
            difference.append(binding)
    return difference


def _consecutive_deltas(
    version_results: dict[str, list[dict]],
    on_time: tuple[str | None, str | None] | None,
) -> list[dict]:
    if not version_results:
        return []
    results = dict(version_results)
    start, end = on_time or (None, None)
    if start is not None and start not in results:
        results[start] = []
    if end is not None and end not in results:
        results[end] = results[max(results, key=_parse_datetime)]
    return [
        {
            "start": previous_time,
            "end": current_time,
            "additions": _bag_difference(results[current_time], results[previous_time]),
            "deletions": _bag_difference(results[previous_time], results[current_time]),
        }
        for previous_time, current_time in pairwise(
            sorted(results, key=_parse_datetime)
        )
    ]


class AgnosticQuery:
    blazegraph_full_text_search: bool
    fuseki_full_text_search: bool
    virtuoso_full_text_search: bool
    qlever_full_text_search: bool
    graphdb_connector_name: str
    _only_bounds = False

    def __init__(
        self,
        query: str,
        on_time: tuple[str | None, str | None] | None = (None, None),
        *,
        merge_aware: bool = False,
        include_prov_metadata: bool = False,
        config_path: str = CONFIG_PATH,
        config_dict: dict | None = None,
    ):
        self.query = query
        self.merge_aware = merge_aware
        self.include_prov_metadata = include_prov_metadata
        self.config_path = config_path
        self._merge_adjacency: dict[str, set[str]] = {}
        self._merge_events: dict[str, dict] = {}
        self._merge_scanned_entities: set[str] = set()
        if config_dict is not None:
            self.config = config_dict
        else:
            with Path(config_path).open(encoding="utf8") as json_file:
                self.config = json.load(json_file)
        self.__init_text_index(self.config)
        if on_time:
            after_time = convert_to_datetime(on_time[0], stringify=True)
            before_time = convert_to_datetime(on_time[1], stringify=True)
            self.on_time: tuple[str | None, str | None] | None = (
                after_time,
                before_time,
            )  # type: ignore[assignment]
        else:
            self.on_time = None
        self.reconstructed_entities: set[str] = set()
        self.relevant_entities_graphs: dict[str, dict[str, set]] = {}
        self.relevant_graphs: dict[str, set[tuple[str, ...]]] = {}
        self._rebuild_relevant_graphs()

    def _query_adjacent_merge_events(self, entity_uris: set[str]) -> list[dict]:
        values = _sparql_values(entity_uris)
        merge_pattern = f"""
            ?snapshot <{ProvEntity.iri_specialization_of}> ?survivor;
                <{ProvEntity.iri_generated_at_time}> ?time;
                <{ProvEntity.iri_was_derived_from}> ?sourceSnapshot.
        """
        source_pattern = (
            f"?sourceSnapshot <{ProvEntity.iri_specialization_of}> ?absorbed."
        )
        if self.config["provenance"]["is_quadstore"]:
            merge_pattern = f"GRAPH ?mergeGraph {{ {merge_pattern} }}"
            source_pattern = f"GRAPH ?sourceGraph {{ {source_pattern} }}"
        query = f"""
            SELECT DISTINCT ?snapshot ?time ?survivor ?absorbed
            WHERE {{
                VALUES ?participant {{ {values} }}
                {merge_pattern}
                {source_pattern}
                FILTER (?survivor != ?absorbed)
                FILTER (?survivor = ?participant || ?absorbed = ?participant)
            }}
        """
        results = Sparql(query, self.config).run_select_query()
        return results["results"]["bindings"]

    def _expand_entities_with_merges(self, entity_uris: set[str]) -> set[str]:
        if not self.merge_aware or not entity_uris:
            return set(entity_uris)
        component = set(entity_uris)
        frontier = component.difference(self._merge_scanned_entities)
        while frontier:
            self._merge_scanned_entities.update(frontier)
            discovered = set()
            for binding in self._query_adjacent_merge_events(frontier):
                survivor = binding["survivor"]["value"]
                absorbed = binding["absorbed"]["value"]
                snapshot = binding["snapshot"]["value"]
                event = self._merge_events.setdefault(
                    snapshot,
                    {
                        "time": str(
                            convert_to_datetime(
                                binding["time"]["value"], stringify=True
                            )
                        ),
                        "snapshot": snapshot,
                        "survivor": survivor,
                        "absorbed": set(),
                    },
                )
                event["absorbed"].add(absorbed)
                self._merge_adjacency.setdefault(survivor, set()).add(absorbed)
                self._merge_adjacency.setdefault(absorbed, set()).add(survivor)
                discovered.update((survivor, absorbed))
            component.update(discovered)
            frontier = discovered.difference(self._merge_scanned_entities)
        queue = list(component)
        while queue:
            entity_uri = queue.pop()
            adjacent_entities = (
                self._merge_adjacency[entity_uri]
                if entity_uri in self._merge_adjacency
                else set()
            )
            for adjacent in adjacent_entities:
                if adjacent not in component:
                    component.add(adjacent)
                    queue.append(adjacent)
        return component

    def _entity_aliases(self, entity_uri: str) -> set[str]:
        return self._expand_entities_with_merges({entity_uri})

    def _expand_triple_aliases(self, triple: tuple[str, ...]) -> list[tuple[str, ...]]:
        term_options = []
        for index, term in enumerate(triple):
            if (
                index in (0, _OBJECT_POS)
                and term.startswith("<")
                and term.endswith(">")
            ):
                term_options.append(
                    [f"<{uri}>" for uri in sorted(self._entity_aliases(term[1:-1]))]
                )
            else:
                term_options.append([term])
        return [tuple(terms) for terms in product(*term_options)]

    def _load_provenance(
        self, entity_uris: set[str]
    ) -> tuple[dict | None, dict | None]:
        if not self.include_prov_metadata:
            return None, None
        provenance = {}
        other_provenance = {}
        for entity_uri in sorted(entity_uris):
            agnostic_entity = AgnosticEntity(
                entity_uri,
                config=self.config,
                include_related_objects=False,
                include_merged_entities=False,
                include_reverse_relations=False,
            )
            if self.on_time is None:
                _, entity_metadata = agnostic_entity.get_history(
                    include_prov_metadata=True
                )
                snapshots = (
                    entity_metadata[entity_uri] if entity_uri in entity_metadata else {}
                )
                if snapshots:
                    provenance[entity_uri] = snapshots
                continue
            _, relevant_snapshots, other_snapshots = agnostic_entity.get_state_at_time(
                self.on_time,
                include_prov_metadata=True,
            )
            if relevant_snapshots:
                provenance[entity_uri] = relevant_snapshots
            if other_snapshots:
                other_provenance[entity_uri] = other_snapshots
        return provenance, other_provenance

    def __init_text_index(self, config: dict):
        config = {
            "blazegraph_full_text_search": "no",
            "fuseki_full_text_search": "no",
            "virtuoso_full_text_search": "no",
            "qlever_full_text_search": "no",
            "graphdb_connector_name": "",
            **config,
        }
        for full_text_search in (
            "blazegraph_full_text_search",
            "fuseki_full_text_search",
            "virtuoso_full_text_search",
            "qlever_full_text_search",
        ):
            ts_full_text_search: str = config[full_text_search]
            if ts_full_text_search.lower() in {"true", "1", 1, "t", "y", "yes", "ok"}:
                setattr(self, full_text_search, True)
            elif (
                ts_full_text_search.lower() in {"false", "0", 0, "n", "f", "no"}
                or not ts_full_text_search
            ):
                setattr(self, full_text_search, False)
            else:
                msg = (
                    f"Enter a valid value for '{full_text_search}' in the "
                    "configuration file, for example 'yes' or 'no'."
                )
                raise ValueError(msg)
        self.graphdb_connector_name = config["graphdb_connector_name"]
        if (
            len(
                [
                    index
                    for index in [
                        self.blazegraph_full_text_search,
                        self.fuseki_full_text_search,
                        self.virtuoso_full_text_search,
                        self.qlever_full_text_search,
                        self.graphdb_connector_name,
                    ]
                    if index
                ]
            )
            > 1
        ):
            msg = (
                "The use of multiple indexing systems simultaneously "
                "is currently not supported."
            )
            raise ValueError(msg)

    def _process_query(self) -> list[tuple[str, ...]]:
        algebra = prepareQuery(self.query).algebra
        if algebra.name != "SelectQuery":
            msg = "Only SELECT queries are allowed."
            raise ValueError(msg)
        self._algebra = algebra
        self._basic_graph_patterns = _compile_algebra(algebra)
        self._select_vars = [str(v) for v in algebra["PV"]]
        self._distinct = _contains_algebra_node(algebra, "Distinct")
        return [
            triple for patterns in self._basic_graph_patterns for triple in patterns
        ]

    def _rebuild_relevant_graphs(self) -> None:
        self.triples = self._process_query()
        self._rebuild_aligned_graphs()

    def _rebuild_aligned_graphs(self) -> None:
        self._searched_triples: set[tuple[str, ...]] = set()
        self._reconstruct_operand(self._algebra, {})
        self._align_snapshots()

    def _reconstruct_operand(
        self, node: CompValue, known: dict[str, set[str]]
    ) -> dict[str, set[str]]:
        """Reconstruct the entities that the solutions of an operand can involve.

        ``known`` maps the terms bound outside the operand to the entities they can
        denote. The same map is returned for the terms that every solution of the
        operand binds, hence without the variables that only an OPTIONAL binds.
        """
        if "patterns" in node:
            return self._reconstruct_basic_graph_pattern(node["patterns"], known)
        if node.name == "Join":
            left = self._reconstruct_operand(node["p1"], known)
            right = self._reconstruct_operand(node["p2"], {**known, **left})
            return {**left, **right}
        if node.name == "LeftJoin":
            left = self._reconstruct_operand(node["p1"], known)
            self._reconstruct_operand(node["p2"], left)
            return left
        return self._reconstruct_operand(node["p"], known)

    def _reconstruct_basic_graph_pattern(
        self, patterns: list[tuple[str, ...]], known: dict[str, set[str]]
    ) -> dict[str, set[str]]:
        entities = dict(known)
        for subject, _, _ in patterns:
            if subject.startswith("<"):
                entities[subject] = {subject[1:-1]}
                self._reconstruct_entities(entities[subject])
        subject_variables = {
            triple[0] for triple in self.triples if triple[0].startswith("?")
        }
        # One link is enough for each variable: its values must satisfy every
        # pattern of the group, and following all links would walk cycles.
        while links := [
            triple
            for triple in patterns
            if triple[0] in entities
            and triple[2] in subject_variables
            and triple[2] not in entities
        ]:
            subject, predicate, linked = links[0]
            entities[linked] = self._linked_entities(entities[subject], predicate)
            self._reconstruct_entities(entities[linked])
        for triple in patterns:
            if triple[0] not in entities and self._is_a_new_triple(
                triple, self._searched_triples
            ):
                self._find_entities_in_update_queries(
                    triple, self._get_present_entities(triple)
                )
                self._searched_triples.add(triple)
        terms = {term for triple in patterns for term in triple}
        return {term: uris for term, uris in entities.items() if term in terms}

    def _linked_entities(self, subjects: set[str], predicate: str) -> set[str]:
        return {
            quad[2][1:-1]
            for entity_uri in self._expand_entities_with_merges(subjects)
            if entity_uri in self.relevant_entities_graphs
            for quads in self.relevant_entities_graphs[entity_uri].values()
            for quad in quads
            if quad[2].startswith("<")
            and (predicate.startswith("?") or quad[1] == predicate)
        }

    def _reconstruct_entities(self, entity_uris: set[str]) -> None:
        pending = self._expand_entities_with_merges(entity_uris).difference(
            self.reconstructed_entities
        )
        args_list = [
            (entity_uri, self.config, self.on_time, self._only_bounds)
            for entity_uri in pending
        ]
        for entity_uri, entity_graphs in _run_in_parallel(
            _reconstruct_entity_worker, args_list
        ):
            self.reconstructed_entities.add(entity_uri)
            self._merge_entity_result(entity_uri, entity_graphs)

    def _merge_entity_result(self, entity_uri: str, entity_graphs: dict) -> None:
        if self.on_time:
            if entity_graphs:
                for relevant_timestamp, quad_set in entity_graphs.items():
                    self.relevant_entities_graphs.setdefault(entity_uri, {})[
                        relevant_timestamp
                    ] = quad_set
        elif entity_graphs.get(entity_uri):
            self.relevant_entities_graphs.update(entity_graphs)

    def _get_present_entities(self, triple: tuple) -> set[str]:
        entities = set()
        for expanded_triple in self._expand_triple_aliases(triple):
            entities.update(self._get_present_entities_exact(expanded_triple))
        return entities

    def _get_present_entities_exact(self, triple: tuple) -> set[str]:
        variables = dict.fromkeys(el for el in triple if el.startswith("?"))
        if self.config["dataset"]["is_quadstore"]:
            query = (
                f"SELECT {' '.join(variables)} WHERE "
                f"{{GRAPH ?_g {{{triple[0]} {triple[1]} {triple[2]}}} "
                "FILTER(!CONTAINS(STR(?_g), '/prov/'))}"
            )
        else:
            query = (
                f"SELECT {' '.join(variables)} WHERE "
                f"{{{triple[0]} {triple[1]} {triple[2]}}}"
            )
        results = Sparql(query, self.config).run_select_query()
        bindings = results["results"]["bindings"]
        var_name = triple[0][1:]
        return {
            b[var_name]["value"]
            for b in bindings
            if var_name in b and b[var_name]["type"] == "uri"
        }

    def _is_a_new_triple(self, triple: tuple, triples_checked: set) -> bool:
        return not any(_covers(checked, triple) for checked in triples_checked)

    def _get_query_to_update_queries(self, triple: tuple) -> str:
        if self._use_qlever_index():
            associations = "\n".join(
                f"?snapshot <{QLEVER_HAS_WORD}> {Literal(token).n3()}."
                for token in sorted(qlever_search_tokens(triple))
            )
            return f"""
                SELECT ?updateQuery WHERE {{
                    ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
                    {associations}
                }}
            """
        phrases = _fuseki_search_phrases(triple)
        if self.fuseki_full_text_search and phrases:
            query_obj = '\\" AND \\"'.join(
                _escape_search_term(phrase, '"') for phrase in phrases
            )
            return f"""
                PREFIX text: <http://jena.apache.org/text#>
                SELECT ?updateQuery WHERE {{
                    ?se text:query ("\\"{query_obj}\\"" {_FUSEKI_TEXT_SEARCH_LIMIT});
                        <{ProvEntity.iri_has_update_query}> ?updateQuery.
                }}
            """
        return self.get_full_text_search(_pattern_search_terms(triple))

    def _use_qlever_index(self) -> bool:
        return (
            self.qlever_full_text_search
            and bool(self.config["provenance"]["triplestore_urls"])
            and not self.config["provenance"]["file_paths"]
        )

    def get_full_text_search(self, terms: set) -> str:
        if not terms:
            query_to_identify = f"""
            SELECT ?updateQuery
            WHERE {{
                ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
            }}
            """
        elif self.blazegraph_full_text_search:
            query_obj = " ".join(_escape_search_term(term, '"') for term in terms)
            query_to_identify = f"""
            PREFIX bds: <http://www.bigdata.com/rdf/search#>
            SELECT ?updateQuery
            WHERE {{
                ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
                ?updateQuery bds:search "{query_obj}";
                    bds:matchAllTerms 'true'.
            }}
            """
        elif self.fuseki_full_text_search:
            # The angle brackets keep the IRI a single token under the
            # whitespace tokenizer the index requires, so a namespace root such
            # as <http://www.w3.org/> no longer matches every IRI below it.
            query_obj = '\\" AND \\"'.join(
                _escape_search_term(f"<{term}>", '"') for term in terms
            )
            query_to_identify = f"""
                PREFIX text: <http://jena.apache.org/text#>
                SELECT ?updateQuery WHERE {{
                    ?se text:query ("\\"{query_obj}\\"" {_FUSEKI_TEXT_SEARCH_LIMIT});
                        <{ProvEntity.iri_has_update_query}> ?updateQuery.
                }}
            """
        elif self.virtuoso_full_text_search:
            query_obj = "' AND '".join(
                _escape_search_term(term, '"', "'") for term in terms
            )
            query_to_identify = f"""
            PREFIX bif: <bif:>
            SELECT ?updateQuery
            WHERE {{
                ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
                ?updateQuery bif:contains "'{query_obj}'".
            }}
            """
        elif self.graphdb_connector_name:
            quote = '"'
            con_queries = (
                f"con:query '{quote}"
                + f"{quote}'; con:query '{quote}".join(
                    _escape_search_term(term, "'", '"') for term in terms
                )
                + f"{quote}'"
            )
            query_to_identify = f"""
            PREFIX con: <http://www.ontotext.com/connectors/lucene#>
            PREFIX con-inst: <http://www.ontotext.com/connectors/lucene/instance#>
            SELECT ?updateQuery
            WHERE {{
                ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
                [] a con-inst:{self.graphdb_connector_name};
                    {con_queries};
                    con:entities ?snapshot.
            }}
            """
        else:
            escaped = [_escape_search_term(term, "'") for term in terms]
            filters = ").".join(
                f"FILTER CONTAINS (?updateQuery, '{term}'" for term in escaped
            )
            query_to_identify = f"""
            SELECT ?updateQuery
            WHERE {{
                ?snapshot <{ProvEntity.iri_has_update_query}> ?updateQuery.
                {filters}).
            }}
            """
        return query_to_identify

    def _find_entity_uris_in_update_queries(self, triple: tuple, entities: set) -> None:
        for expanded_triple in self._expand_triple_aliases(triple):
            self._find_entity_uris_in_update_queries_exact(expanded_triple, entities)

    def _find_entity_uris_in_update_queries_exact(
        self, triple: tuple, entities: set
    ) -> None:
        if not any(
            [
                self.blazegraph_full_text_search,
                self.fuseki_full_text_search,
                self.virtuoso_full_text_search,
                (self._use_qlever_index() and _pattern_search_terms(triple)),
                self.graphdb_connector_name,
            ]
        ):
            terms = _pattern_search_terms(triple)
            escaped = [_escape_search_term(term, "'") for term in terms]
            filter_clauses = "\n".join(
                f"FILTER CONTAINS (?updateQuery, '{term}')." for term in escaped
            )
            query = f"""
                SELECT ?entity ?updateQuery WHERE {{
                    ?snapshot <{ProvEntity.iri_specialization_of}> ?entity;
                        <{ProvEntity.iri_has_update_query}> ?updateQuery.
                    {filter_clauses}
                }}
            """
            results = Sparql(query, self.config).run_select_query()
            for binding in results["results"]["bindings"]:
                matching_quads = _matching_update_quads(
                    binding["updateQuery"]["value"], triple
                )
                if matching_quads:
                    entities.add(binding["entity"]["value"])
            return
        query_to_identify = self._get_query_to_update_queries(triple)
        results = Sparql(query_to_identify, self.config).run_select_query()
        bindings = results["results"]["bindings"]
        if self.fuseki_full_text_search and len(bindings) >= _FUSEKI_TEXT_SEARCH_LIMIT:
            terms = ", ".join(sorted(_pattern_search_terms(triple)))
            msg = (
                f"The full-text search for {terms} returned "
                f"{_FUSEKI_TEXT_SEARCH_LIMIT} update queries, which is the "
                "limit, so the rest were dropped and the entities behind them "
                "would be missing from the answer."
            )
            raise ValueError(msg)
        for binding in bindings:
            for quad in _matching_update_quads(binding["updateQuery"]["value"], triple):
                subject = quad[0].removeprefix("<").removesuffix(">")
                if subject.startswith("_:"):
                    continue
                entities.add(subject)

    def _find_entities_in_update_queries(
        self, triple: tuple, present_entities: set | None = None
    ):
        if present_entities is None:
            present_entities = set()
        self._find_entity_uris_in_update_queries(triple, present_entities)
        self._reconstruct_entities(present_entities)

    def _term_matches(self, expected: str, actual: str, index: int) -> bool:
        if expected == actual:
            return True
        if (
            not self.merge_aware
            or index not in (0, _OBJECT_POS)
            or not expected.startswith("<")
            or not expected.endswith(">")
            or not actual.startswith("<")
            or not actual.endswith(">")
        ):
            return False
        return actual[1:-1] in self._entity_aliases(expected[1:-1])

    def _align_snapshots(self) -> None:
        for snapshots in self.relevant_entities_graphs.values():
            for snapshot, quad_set in snapshots.items():
                if snapshot in self.relevant_graphs:
                    self.relevant_graphs[snapshot].update(quad_set)
                else:
                    self.relevant_graphs[snapshot] = set(quad_set)
        relevant_graphs_by_subject = {
            timestamp: _index_quads_by_subject(quad_set)
            for timestamp, quad_set in self.relevant_graphs.items()
        }
        if len(self.relevant_graphs) <= 1:
            return
        ordered_data = sorted(
            self.relevant_graphs.items(),
            key=lambda x: _parse_datetime(x[0]),
        )
        for index in range(1, len(ordered_data)):
            previous_se = ordered_data[index - 1][0]
            se = ordered_data[index][0]
            previous_by_subject = relevant_graphs_by_subject[previous_se]
            current_by_subject = relevant_graphs_by_subject[se]
            for subject_n3, subject_quads in previous_by_subject.items():
                subject_uri = (
                    subject_n3[1:-1] if subject_n3.startswith("<") else subject_n3
                )
                if (
                    subject_n3 not in current_by_subject
                    and subject_uri in self.relevant_entities_graphs
                    and se not in self.relevant_entities_graphs[subject_uri]
                ):
                    self.relevant_graphs[se].update(subject_quads)
                    current_by_subject[subject_n3] = set(subject_quads)


class VersionQuery(AgnosticQuery):
    """Time-travel queries on a single version and all versions of the knowledge graph.

    :param query: The SPARQL query string.
    :type query: str
    :param on_time: If you want to query a specific version, specify the time
        interval here. The format is (START, END). If one of the two values is None,
        only the other is considered. Dates must be in ISO 8601 format.
    :type on_time: Tuple[Union[str, None]], optional
    :param merge_aware: Follow entity histories connected by merges.
    :type merge_aware: bool, optional
    :param include_prov_metadata: Return snapshot metadata with the query results.
    :type include_prov_metadata: bool, optional
    :param config_path: The path to the configuration file.
    :type config_path: str, optional
    """

    def __init__(
        self,
        query: str,
        on_time: tuple[str | None, str | None] | None = None,
        *,
        merge_aware: bool = False,
        include_prov_metadata: bool = False,
        config_path: str = CONFIG_PATH,
        config_dict: dict | None = None,
    ):
        self._streaming_results: dict[str, list[dict]] = {}
        super().__init__(
            query,
            on_time,
            merge_aware=merge_aware,
            include_prov_metadata=include_prov_metadata,
            config_path=config_path,
            config_dict=config_dict,
        )

    def _rebuild_relevant_graphs(self) -> None:
        self.triples = self._process_query()
        if self._is_answered_by_single_entities():
            if self.on_time is None:
                self._rebuild_streaming()
                return
            if len(self.triples) == 1 and not self.merge_aware:
                self._rebuild_vm_batch(self.on_time)
                return
        self._rebuild_aligned_graphs()
        if self.on_time is None:
            self._streaming_results = {
                str(convert_to_datetime(ts, stringify=True)): self._extract_bindings(g)
                for ts, g in self.relevant_graphs.items()
            }

    def _is_answered_by_single_entities(self) -> bool:
        # When the same variable is the subject of every pattern, all the triples
        # behind a solution belong to one entity.
        subjects = {triple[0] for triple in self.triples}
        return (
            len(subjects) == 1
            and subjects.pop().startswith("?")
            and all(self._basic_graph_patterns)
        )

    @cached_property
    def _is_plain_pattern(self) -> bool:
        """Whether the query only selects every variable of one triple pattern."""
        variables = [term for term in self.triples[0] if term.startswith("?")]
        return (
            len(self.triples) == 1
            and not self.merge_aware
            and self._algebra["p"]["p"].name == "BGP"
            and sorted(variables) == sorted(f"?{var}" for var in self._select_vars)
        )

    def _evaluate_entity(self, quads: Collection[tuple[str, ...]]) -> list[dict]:
        if self._is_plain_pattern:
            return _match_single_pattern(self.triples[0], quads)
        return self._evaluate(self._algebra, _QuadIndex(quads))

    def _merge_entity_solutions(
        self, entity_solutions: dict[str, dict[str, list[dict]]]
    ) -> dict[str, list[dict]]:
        merged = _merge_entity_bindings(entity_solutions)
        if self._is_plain_pattern:
            return merged
        return {ts: self._project(solutions) for ts, solutions in merged.items()}

    def _discover_entities_parallel(self, triple: tuple) -> set[str]:
        fut_present = _IO_EXECUTOR.submit(self._get_present_entities, triple)
        entities_set: set = set()
        fut_prov = _IO_EXECUTOR.submit(
            self._find_entity_uris_in_update_queries, triple, entities_set
        )
        present_entities = fut_present.result()
        fut_prov.result()
        all_entities = set(present_entities)
        all_entities.update(entities_set)
        return all_entities

    def _rebuild_vm_batch(self, on_time: tuple[str | None, str | None]) -> None:
        triple = self.triples[0]
        all_entity_strs = self._discover_entities_parallel(triple)
        all_entity_strs = self._expand_entities_with_merges(all_entity_strs)
        if not all_entity_strs:
            return
        self.reconstructed_entities.update(all_entity_strs)
        fut_prov = _IO_EXECUTOR.submit(
            _batch_query_provenance_snapshots,
            all_entity_strs,
            self.config,
            on_time[0],
        )
        fut_data = _IO_EXECUTOR.submit(
            _batch_query_dataset_triples,
            all_entity_strs,
            self.config,
            is_virtuoso=self.virtuoso_full_text_search,
            triple=triple,
        )
        prov_data = fut_prov.result()
        dataset_data = fut_data.result()
        point_time = (
            str(convert_to_datetime(on_time[0], stringify=True))
            if on_time[0] is not None and on_time[0] == on_time[1]
            else None
        )
        entity_bindings: dict[str, dict[str, list[dict]]] = {}
        for entity_str in all_entity_strs:
            per_ts: dict[str, list[dict]] = {}
            for ts, quad_set in _reconstruct_at_time_as_sets(
                prov_data[entity_str],
                dataset_data[entity_str],
                on_time,
                triple,
                only_bounds=self._only_bounds,
            ):
                result_time = point_time if point_time is not None else ts
                per_ts[result_time] = self._evaluate_entity(quad_set)
            entity_bindings[entity_str] = per_ts
        self._streaming_results = self._merge_entity_solutions(entity_bindings)

    def _extract_bindings(self, quads: set[tuple[str, ...]]) -> list[dict]:
        return self._project(self._evaluate(self._algebra, _QuadIndex(quads)))

    def _project(self, solutions: list[dict[str, str]]) -> list[dict]:
        projected = [
            {
                var: solution[f"?{var}"]
                for var in self._select_vars
                if f"?{var}" in solution
            }
            for solution in solutions
        ]
        if self._distinct:
            projected = {
                frozenset(solution.items()): solution for solution in projected
            }.values()
        return [
            {var: _n3_to_binding(n3) for var, n3 in solution.items()}
            for solution in projected
        ]

    def _evaluate(self, node: CompValue, index: _QuadIndex) -> list[dict[str, str]]:
        if "patterns" in node:
            return self._match_patterns(node["patterns"], index, {})
        if node.name == "Join":
            extend = self._solution_extender(node["p2"], index)
            return [
                joined
                for solution in self._evaluate(node["p1"], index)
                for joined in extend(solution)
            ]
        if node.name == "LeftJoin":
            extend = self._solution_extender(node["p2"], index)
            solutions = []
            for solution in self._evaluate(node["p1"], index):
                extended = [s for s in extend(solution) if node["condition"](s)]
                solutions.extend(extended or [solution])
            return solutions
        solutions = self._evaluate(node["p"], index)
        if node.name == "Filter":
            return [s for s in solutions if node["condition"](s)]
        return solutions

    def _solution_extender(
        self, node: CompValue, index: _QuadIndex
    ) -> Callable[[dict[str, str]], list[dict[str, str]]]:
        if "patterns" in node:
            return lambda solution: self._match_patterns(
                node["patterns"], index, solution
            )
        # Any other operand is evaluated on its own, because the variables bound
        # outside it are not visible to its FILTER and OPTIONAL clauses.
        others = self._evaluate(node, index)
        return lambda solution: [
            {**solution, **other} for other in others if _compatible(solution, other)
        ]

    def _match_patterns(
        self,
        patterns: list[tuple[str, ...]],
        index: _QuadIndex,
        solution: dict[str, str],
    ) -> list[dict[str, str]]:
        solutions = [solution]
        for pattern in patterns:
            solutions = [
                extended
                for partial in solutions
                for quad in index.candidates(self._known_slots(pattern, partial))
                if (extended := self._try_match(pattern, quad, partial)) is not None
            ]
        return solutions

    def _known_slots(
        self, pattern: tuple[str, ...], solution: dict[str, str]
    ) -> list[tuple[int, str]]:
        slots = []
        for position, term in enumerate(pattern):
            if term in solution:
                slots.append((position, solution[term]))
            # A constant that follows merges matches more than its own IRI.
            elif not term.startswith("?") and (not self.merge_aware or position == 1):
                slots.append((position, term))
        return slots

    def _try_match(self, pattern: tuple, quad: tuple, binding: dict) -> dict | None:
        # Check if a triple pattern (s, p, o) matches a quad.
        new_binding = dict(binding)
        for index, (expected, actual) in enumerate(
            zip(pattern[:3], quad[:3], strict=True)
        ):
            is_variable = expected.startswith("?")
            if is_variable and expected in new_binding:
                # Variable already bound: check consistency
                if new_binding[expected] != actual:
                    return None
            elif is_variable:
                # New variable: bind it
                new_binding[expected] = actual
            elif not self._term_matches(expected, actual, index):
                return None
        return new_binding

    def _rebuild_streaming(self) -> None:
        triples_checked = set()
        all_entity_strs: set[str] = set()
        use_fast_path = len(self.triples) == 1 and not self.merge_aware
        for triple in self.triples:
            if self._is_a_new_triple(triple, triples_checked):
                present_entities = self._get_present_entities(triple)
                prov_entities: set = set()
                self._find_entity_uris_in_update_queries(triple, prov_entities)
                all_entity_strs.update(present_entities)
                all_entity_strs.update(prov_entities)
            triples_checked.add(triple)
        if not all_entity_strs:
            self._streaming_results = {}
            return
        all_entity_strs = self._expand_entities_with_merges(all_entity_strs)
        self.reconstructed_entities.update(all_entity_strs)
        if use_fast_path:
            fut_prov = _IO_EXECUTOR.submit(
                _batch_query_provenance_snapshots, all_entity_strs, self.config
            )
            fut_data = _IO_EXECUTOR.submit(
                _batch_query_dataset_triples,
                all_entity_strs,
                self.config,
                is_virtuoso=self.virtuoso_full_text_search,
                triple=self.triples[0],
            )
            prov_data = fut_prov.result()
            dataset_data = fut_data.result()
            triple = self.triples[0]
            quad_filter = _quad_filter_for_pattern(triple)
            entity_bindings: dict[str, dict[str, list[dict]]] = {}
            for entity_str in all_entity_strs:
                per_ts: dict[str, list[dict]] = {}
                sorted_versions = sorted(
                    (
                        (snapshot["time"], snapshot["updateQuery"])
                        for snapshot in prov_data[entity_str]
                    ),
                    key=lambda version: _parse_datetime(version[0]),
                    reverse=True,
                )
                for ts, quad_set in _iter_working_states(
                    sorted_versions,
                    dataset_data[entity_str],
                    quad_filter=quad_filter,
                ):
                    per_ts[ts] = self._evaluate_entity(quad_set)
                entity_bindings[entity_str] = per_ts
        else:
            entity_bindings = {}
            for entity_str in all_entity_strs:
                ae = AgnosticEntity(
                    entity_str,
                    config=self.config,
                    include_related_objects=False,
                    include_merged_entities=False,
                    include_reverse_relations=False,
                )
                per_ts = {}
                for ts, quad_set in ae.iter_versions():
                    per_ts[ts] = self._evaluate_entity(quad_set)
                entity_bindings[entity_str] = per_ts
        self._streaming_results = self._merge_entity_solutions(entity_bindings)

    def run_agnostic_query(
        self,
    ) -> tuple[dict[str, list[dict]], dict | None, dict | None]:
        is_point_query = (
            self.on_time is not None
            and self.on_time[0] is not None
            and self.on_time[0] == self.on_time[1]
        )
        if self._streaming_results:
            agnostic_result = self._streaming_results
        elif is_point_query:
            point_graph: set[tuple[str, ...]] = set()
            for graph in self.relevant_graphs.values():
                point_graph.update(graph)
            point_interval = cast("tuple[str | None, str | None]", self.on_time)
            point_time = cast("str", point_interval[0])
            agnostic_result = {point_time: self._extract_bindings(point_graph)}
        elif self.on_time is None:
            agnostic_result = self._streaming_results
        else:
            agnostic_result = {}
            for timestamp, graph in self.relevant_graphs.items():
                normalized = str(convert_to_datetime(timestamp, stringify=True))
                agnostic_result[normalized] = self._extract_bindings(graph)
        provenance, other_provenance = self._load_provenance(
            self.reconstructed_entities
        )
        return agnostic_result, provenance, other_provenance


class _BoundsQuery(VersionQuery):
    """Version query answered only at the start and at the end of the interval."""

    _only_bounds = True


class DeltaQuery(AgnosticQuery):
    """Single-delta or cross-delta structured query.

    A single-delta query compares the solution mappings at the start of the
    interval with those at its end, as multisets. A cross-delta query compares
    them at each pair of consecutive timestamps in the interval.

    :param query: A SPARQL query string.
    :type query: str
    :param on_time: The time interval in the format (START, END), with dates in
        ISO 8601 format. A single-delta query needs both values. In a
        cross-delta query, a value can be None, in which case only the other is
        considered; without an interval, the query covers the entire
        history of the knowledge graph.
    :type on_time: Tuple[Union[str, None]], optional
    :param cross_delta: Run a cross-delta query instead of a single-delta one.
    :type cross_delta: bool, optional
    :param merge_aware: Follow entity histories connected by merges.
    :type merge_aware: bool, optional
    :param include_prov_metadata: Return snapshot metadata with the query results.
    :type include_prov_metadata: bool, optional
    :param config_path: The path to the configuration file.
    :type config_path: str, optional
    """

    def __init__(
        self,
        query: str,
        on_time: tuple[str | None, str | None] | None = None,
        *,
        cross_delta: bool = False,
        merge_aware: bool = False,
        include_prov_metadata: bool = False,
        config_path: str = CONFIG_PATH,
        config_dict: dict | None = None,
    ):
        self.cross_delta = cross_delta
        super().__init__(
            query=query,
            on_time=on_time,
            merge_aware=merge_aware,
            include_prov_metadata=include_prov_metadata,
            config_path=config_path,
            config_dict=config_dict,
        )

    def _check_interval(self) -> None:
        start, end = self.on_time if self.on_time is not None else (None, None)
        if start is not None and end is not None:
            if _parse_datetime(start) > _parse_datetime(end):
                message = "The start of the interval must not follow its end"
                raise ValueError(message)
        elif not self.cross_delta:
            message = "A single-delta query needs both the start and the end"
            raise ValueError(message)

    def _rebuild_relevant_graphs(self) -> None:
        self._check_interval()
        query_class = VersionQuery if self.cross_delta else _BoundsQuery
        version_query = query_class(
            self.query,
            on_time=self.on_time,
            merge_aware=self.merge_aware,
            include_prov_metadata=False,
            config_dict=self.config,
        )
        self._version_results, _, _ = version_query.run_agnostic_query()
        self.reconstructed_entities = version_query.reconstructed_entities
        self._merge_events = version_query._merge_events  # noqa: SLF001
        self.triples = version_query.triples

    def _reported_merge_events(self) -> list[dict] | None:
        if not self.merge_aware:
            return None
        return [
            {
                "time": event["time"],
                "snapshot": event["snapshot"],
                "survivor": event["survivor"],
                "absorbed": list(event["absorbed"]),
            }
            for event in self._merge_events.values()
        ]

    def run_agnostic_query(self) -> tuple[dict, dict | None, dict | None]:
        results = self._version_results
        result: dict[str, list[dict] | None] = {"merges": self._reported_merge_events()}
        if self.cross_delta:
            result["changes"] = _consecutive_deltas(results, self.on_time)
        else:
            at_start, at_end = (
                results[bound] if bound in results else []
                for bound in cast("tuple[str, str]", self.on_time)
            )
            result["additions"] = _bag_difference(at_end, at_start)
            result["deletions"] = _bag_difference(at_start, at_end)
        provenance, other_provenance = self._load_provenance(
            self.reconstructed_entities
        )
        return result, provenance, other_provenance


def get_insert_query(graph_iri: str, data: set[tuple[str, ...]]) -> tuple[str, int]:
    if not data:
        return "", 0
    statements = "\n".join(f"{q[0]} {q[1]} {q[2]} ." for q in data)
    return f"INSERT DATA {{ GRAPH <{graph_iri}> {{ {statements} }} }}", len(data)
