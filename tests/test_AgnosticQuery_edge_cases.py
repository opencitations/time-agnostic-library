# SPDX-FileCopyrightText: 2025-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

from unittest.mock import MagicMock, patch

import pytest
from triplestore_config import CONFIG

from time_agnostic_library.agnostic_query import (
    VersionQuery,
    _batch_query_dataset_triples,
    _batch_query_provenance_snapshots,
    _escape_search_term,
    _expected_quad_slots,
    _match_single_pattern,
    _pattern_search_terms,
    _reconstruct_at_time_as_sets,
    get_insert_query,
)


class TestAgnosticQueryEdgeCases:
    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_batch_provenance_joins_snapshots_with_filtered_updates(
        self, mock_sparql_class
    ):
        mock_sparql_class.return_value.run_select_query.side_effect = [
            {
                "results": {
                    "bindings": [
                        {
                            "snapshot": {"value": "http://example.com/s1"},
                            "entity": {"value": "http://example.com/e"},
                            "time": {"value": "2026-01-01T00:00:00+00:00"},
                        },
                        {
                            "snapshot": {"value": "http://example.com/s2"},
                            "entity": {"value": "http://example.com/e"},
                            "time": {"value": "2026-02-01T00:00:00+00:00"},
                        },
                    ]
                }
            },
            {
                "results": {
                    "bindings": [
                        {
                            "snapshot": {"value": "http://example.com/s1"},
                            "updateQuery": {"value": "INSERT DATA { <before> }"},
                        },
                        {
                            "snapshot": {"value": "http://example.com/s2"},
                            "updateQuery": {"value": "INSERT DATA {}"},
                        },
                    ]
                }
            },
        ]

        result = _batch_query_provenance_snapshots(
            {"http://example.com/e"}, CONFIG, "2026-01-15T00:00:00+00:00"
        )

        snapshots_query, updates_query = (
            call.args[0] for call in mock_sparql_class.call_args_list
        )
        assert "SELECT ?snapshot ?entity ?time WHERE" in snapshots_query
        assert "OPTIONAL" not in snapshots_query
        assert "GRAPH" not in snapshots_query
        assert "FILTER" not in snapshots_query
        assert "SELECT ?snapshot ?updateQuery WHERE" in updates_query
        assert "FILTER" not in updates_query
        assert "OPTIONAL" not in updates_query
        assert result == {
            "http://example.com/e": [
                {
                    "time": "2026-01-01T00:00:00+00:00",
                    "updateQuery": None,
                },
                {
                    "time": "2026-02-01T00:00:00+00:00",
                    "updateQuery": "INSERT DATA {}",
                },
            ]
        }

    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_batch_dataset_query_filters_the_isolated_pattern(self, mock_sparql_class):
        mock_sparql_class.return_value.run_select_query.return_value = {
            "results": {
                "bindings": [
                    {
                        "s": {"type": "uri", "value": "http://example.com/e"},
                        "g": {"type": "uri", "value": "http://example.com/g"},
                    }
                ]
            }
        }

        result = _batch_query_dataset_triples(
            {"http://example.com/e"},
            CONFIG,
            is_virtuoso=False,
            triple=("?s", "<http://example.com/p>", '"value"'),
        )

        assert mock_sparql_class.call_args.args[0] == (
            "SELECT ?s ?g WHERE { GRAPH ?g { VALUES ?s { "
            '<http://example.com/e> } ?s <http://example.com/p> "value". } }'
        )
        assert result == {
            "http://example.com/e": {
                (
                    "<http://example.com/e>",
                    "<http://example.com/p>",
                    '"value"',
                    "<http://example.com/g>",
                )
            }
        }

    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_batch_dataset_query_reconstructs_a_constant_predicate(
        self, mock_sparql_class
    ):
        mock_sparql_class.return_value.run_select_query.return_value = {
            "results": {
                "bindings": [
                    {
                        "s": {"type": "uri", "value": "http://example.com/e"},
                        "o": {"type": "literal", "value": "value"},
                        "g": {"type": "uri", "value": "http://example.com/g"},
                    }
                ]
            }
        }

        result = _batch_query_dataset_triples(
            {"http://example.com/e"},
            CONFIG,
            is_virtuoso=False,
            triple=("?s", "<http://example.com/p>", "?o"),
        )

        assert mock_sparql_class.call_args.args[0] == (
            "SELECT ?s ?o ?g WHERE { GRAPH ?g { VALUES ?s { "
            "<http://example.com/e> } ?s <http://example.com/p> ?o. } }"
        )
        assert result == {
            "http://example.com/e": {
                (
                    "<http://example.com/e>",
                    "<http://example.com/p>",
                    '"value"',
                    "<http://example.com/g>",
                )
            }
        }

    def test_fuseki_full_text_search_configuration(self):
        fuseki_config = CONFIG.copy()
        fuseki_config["fuseki_full_text_search"] = "yes"

        query = """
            SELECT ?agent
            WHERE {
                ?agent a <http://xmlns.com/foaf/0.1/Agent> .
            }
        """

        version_query = VersionQuery(query, config_dict=fuseki_config)

        assert version_query is not None

    def test_virtuoso_full_text_search_configuration(self):
        virtuoso_config = CONFIG.copy()
        virtuoso_config["virtuoso_full_text_search"] = "yes"

        query = """
            SELECT ?agent
            WHERE {
                ?agent a <http://xmlns.com/foaf/0.1/Agent> .
            }
        """

        version_query = VersionQuery(query, config_dict=virtuoso_config)

        assert version_query is not None

    def test_graphdb_connector_configuration(self):
        graphdb_config = CONFIG.copy()
        graphdb_config["graphdb_connector_name"] = "test_connector"

        query = """
            SELECT ?agent
            WHERE {
                ?agent a <http://xmlns.com/foaf/0.1/Agent> .
            }
        """

        version_query = VersionQuery(query, config_dict=graphdb_config)

        assert version_query is not None

    def test_configuration_with_invalid_full_text_search_value(self):
        invalid_config = CONFIG.copy()
        invalid_config["blazegraph_full_text_search"] = "invalid_value"

        query = """
            SELECT ?agent
            WHERE {
                ?agent a <http://xmlns.com/foaf/0.1/Agent> .
            }
        """

        with pytest.raises(ValueError, match="full_text_search"):
            VersionQuery(query, config_dict=invalid_config)

    def test_configuration_with_multiple_full_text_search_enabled(self):
        multi_config = CONFIG.copy()
        multi_config["blazegraph_full_text_search"] = "yes"
        multi_config["fuseki_full_text_search"] = "yes"

        query = """
            SELECT ?agent
            WHERE {
                ?agent a <http://xmlns.com/foaf/0.1/Agent> .
            }
        """

        with pytest.raises(ValueError, match="multiple indexing systems"):
            VersionQuery(query, config_dict=multi_config)

    def test_query_with_no_hooks(self):
        query_no_hooks = """
            SELECT *
            WHERE { }
        """

        version_query = VersionQuery(query_no_hooks, config_dict=CONFIG)
        assert version_query is not None

    def test_version_query_with_config_dict_parameter(self):
        query = """
            SELECT ?agent
            WHERE {
                ?agent a <http://xmlns.com/foaf/0.1/Agent> .
            }
        """

        version_query = VersionQuery(query, config_dict=CONFIG)

        assert version_query is not None
        assert version_query.config == CONFIG

    def test_get_insert_query_with_empty_set(self):
        result, num_statements = get_insert_query("http://example.com/graph", set())
        assert result == ""
        assert num_statements == 0

    def test_get_insert_query_with_non_empty_set(self):
        data = {("<http://example.com/s>", "<http://example.com/p>", '"object"')}
        result, num_statements = get_insert_query("http://example.com/graph", data)
        assert isinstance(result, str)
        assert "INSERT" in result.upper()
        assert num_statements == 1

    def test_reconstruct_at_time_as_sets_empty_prov(self):
        result = _reconstruct_at_time_as_sets(
            [], set(), ("2021-05-20T00:00:00+00:00", "2021-05-20T00:00:00+00:00")
        )
        assert result == []

    def test_reconstruct_at_time_as_sets_earlier_snapshot(self):
        prov = [
            {"time": "2021-05-07T09:59:15+00:00", "updateQuery": None},
            {"time": "2021-06-01T18:46:41+00:00", "updateQuery": None},
        ]
        quads = {("<http://s>", "<http://p>", '"o"', "<http://g>")}
        result = _reconstruct_at_time_as_sets(
            prov, quads, ("2021-05-20T00:00:00+00:00", "2021-05-20T00:00:00+00:00")
        )
        assert result == [
            (
                "2021-05-20T00:00:00+00:00",
                (("<http://s>", "<http://p>", '"o"', "<http://g>"),),
            )
        ]

    def test_reconstruct_at_time_as_sets_includes_interval_start_state(self):
        graph = "<https://example.org/graph>"
        subject = "<https://example.org/entity>"
        predicate = "<https://example.org/value>"
        old = (subject, predicate, '"old"', graph)
        middle = (subject, predicate, '"middle"', graph)
        latest = (subject, predicate, '"latest"', graph)
        to_middle = (
            f'DELETE DATA {{ GRAPH {graph} {{ {subject} {predicate} "old" . }} }}; '
            f'INSERT DATA {{ GRAPH {graph} {{ {subject} {predicate} "middle" . }} }}'
        )
        to_latest = (
            f'DELETE DATA {{ GRAPH {graph} {{ {subject} {predicate} "middle" . }} }}; '
            f'INSERT DATA {{ GRAPH {graph} {{ {subject} {predicate} "latest" . }} }}'
        )
        prov = [
            {"time": "2021-01-01T00:00:00+00:00", "updateQuery": None},
            {"time": "2021-01-03T00:00:00+00:00", "updateQuery": to_middle},
            {"time": "2021-01-05T00:00:00+00:00", "updateQuery": to_latest},
        ]

        result = _reconstruct_at_time_as_sets(
            prov,
            {latest},
            ("2021-01-02T00:00:00+00:00", "2021-01-04T00:00:00+00:00"),
        )

        assert result == [
            ("2021-01-03T00:00:00+00:00", (middle,)),
            ("2021-01-02T00:00:00+00:00", (old,)),
        ]

    def test_reconstruct_at_time_as_sets_with_open_end(self):
        prov = [
            {"time": "2021-01-01T00:00:00+00:00", "updateQuery": None},
            {"time": "2021-01-03T00:00:00+00:00", "updateQuery": None},
        ]
        quad = ("<http://s>", "<http://p>", '"o"', "<http://g>")

        result = _reconstruct_at_time_as_sets(
            prov, {quad}, ("2021-01-02T00:00:00+00:00", None)
        )

        assert result == [
            ("2021-01-03T00:00:00+00:00", (quad,)),
            ("2021-01-02T00:00:00+00:00", (quad,)),
        ]

    def test_reconstruct_at_time_as_sets_with_open_start(self):
        prov = [
            {"time": "2021-01-01T00:00:00+00:00", "updateQuery": None},
            {"time": "2021-01-03T00:00:00+00:00", "updateQuery": None},
            {"time": "2021-01-05T00:00:00+00:00", "updateQuery": None},
        ]
        quad = ("<http://s>", "<http://p>", '"o"', "<http://g>")

        result = _reconstruct_at_time_as_sets(
            prov, {quad}, (None, "2021-01-04T00:00:00+00:00")
        )

        assert result == [
            ("2021-01-03T00:00:00+00:00", (quad,)),
            ("2021-01-01T00:00:00+00:00", (quad,)),
        ]

    def test_reconstruct_at_time_as_sets_for_entity_created_inside_interval(self):
        prov = [
            {"time": "2021-01-03T00:00:00+00:00", "updateQuery": None},
        ]
        quad = ("<http://s>", "<http://p>", '"o"', "<http://g>")

        result = _reconstruct_at_time_as_sets(
            prov,
            {quad},
            ("2021-01-02T00:00:00+00:00", "2021-01-04T00:00:00+00:00"),
        )

        assert result == [("2021-01-03T00:00:00+00:00", (quad,))]

    def test_reconstruct_at_time_as_sets_no_earlier_snapshot(self):
        prov = [
            {"time": "2021-05-07T09:59:15+00:00", "updateQuery": None},
        ]
        quads = {("<http://s>", "<http://p>", '"o"', "<http://g>")}
        result = _reconstruct_at_time_as_sets(
            prov, quads, ("2021-01-01T00:00:00+00:00", "2021-01-01T00:00:00+00:00")
        )
        assert result == []

    def test_reconstruct_at_time_as_sets_no_interval_start(self):
        prov = [
            {"time": "2021-05-07T09:59:15+00:00", "updateQuery": None},
        ]
        quads = {("<http://s>", "<http://p>", '"o"', "<http://g>")}
        result = _reconstruct_at_time_as_sets(
            prov, quads, (None, "2021-01-01T00:00:00+00:00")
        )
        assert result == []

    def test_match_single_pattern_subject_filter(self):
        quads = (
            ("<http://a>", "<http://p>", '"val"', "<http://g>"),
            ("<http://b>", "<http://p>", '"val"', "<http://g>"),
        )
        result = _match_single_pattern(("<http://a>", "<http://p>", "?o"), quads)
        assert len(result) == 1
        assert result[0]["o"]["value"] == "val"

    def test_distinct_is_supported(self):
        query = "SELECT DISTINCT ?s WHERE { ?s <http://ex.com/p> <http://ex.com/o> }"
        vq = VersionQuery(query, config_dict=CONFIG)
        assert vq.triples == [("?s", "<http://ex.com/p>", "<http://ex.com/o>")]

    @pytest.mark.parametrize(
        ("query", "construct"),
        [
            (
                "SELECT ?s WHERE { { ?s <http://ex.com/p> <http://ex.com/o1> } "
                "UNION { ?s <http://ex.com/p> <http://ex.com/o2> } }",
                "UNION",
            ),
            (
                "SELECT ?s WHERE { ?s <http://ex.com/p> ?t "
                "FILTER NOT EXISTS { ?s <http://ex.com/q> ?t } }",
                "EXISTS",
            ),
            (
                "SELECT ?s WHERE { ?s <http://ex.com/p> ?t "
                "FILTER(?t > 3 || EXISTS { ?s <http://ex.com/q> ?t }) }",
                "EXISTS",
            ),
            (
                "SELECT ?s WHERE { ?s <http://ex.com/p> <http://ex.com/o> "
                "MINUS { ?s <http://ex.com/q> ?o } }",
                "MINUS",
            ),
            (
                "SELECT ?s WHERE { GRAPH ?g "
                "{ ?s <http://ex.com/p> <http://ex.com/o> } }",
                "GRAPH",
            ),
            (
                "SELECT ?s ?o WHERE { ?s <http://ex.com/p> ?o } ORDER BY ?o",
                "ORDER BY",
            ),
            (
                "SELECT ?s ?o WHERE { ?s <http://ex.com/p> ?o } LIMIT 10",
                "LIMIT or OFFSET",
            ),
            (
                "SELECT ?s ?x WHERE { ?s <http://ex.com/p> <http://ex.com/o> "
                "BIND(?s AS ?x) }",
                "BIND or an aggregate function",
            ),
            (
                "SELECT (COUNT(?o) AS ?c) WHERE { ?s <http://ex.com/p> ?o }",
                "BIND or an aggregate function",
            ),
            (
                "SELECT ?s WHERE { ?s <http://ex.com/p> ?o "
                "VALUES ?o { <http://ex.com/o> } }",
                "VALUES or a subquery",
            ),
            (
                "SELECT ?s WHERE { { SELECT ?s WHERE "
                "{ ?s <http://ex.com/p> <http://ex.com/o> } } }",
                "VALUES or a subquery",
            ),
            (
                "SELECT ?s ?y WHERE { ?s <http://ex.com/p>/<http://ex.com/q> ?y }",
                "a property path",
            ),
            (
                "SELECT ?s ?y WHERE { ?s <http://ex.com/p> <http://ex.com/o> "
                "OPTIONAL { ?s <http://ex.com/q> ?y FILTER EXISTS { ?y ?p ?s } } }",
                "EXISTS",
            ),
            (
                "SELECT ?s ?b WHERE { ?s <http://ex.com/p> <http://ex.com/o> "
                "OPTIONAL { ?s <http://ex.com/q> ?b . "
                "{ SELECT ?c WHERE { ?c <http://ex.com/r> <http://ex.com/x> } } } }",
                "VALUES or a subquery",
            ),
        ],
    )
    def test_unsupported_constructs_are_rejected(self, query, construct):
        # Without this check the algebra walk flattens the operands into a
        # conjunction and the query silently returns wrong results.
        with pytest.raises(ValueError, match=f"uses {construct}, which is not"):
            VersionQuery(query, config_dict=CONFIG)

    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_inverse_path_is_read_in_direct_orientation(self, mock_sparql_class):
        mock_sparql = MagicMock()
        mock_sparql_class.return_value = mock_sparql
        mock_sparql.run_select_query.return_value = {"results": {"bindings": []}}
        query = "SELECT ?value WHERE { ?value ^<http://ex.com/p> ?o }"
        vq = VersionQuery(query, config_dict=CONFIG)
        assert vq.triples == [("?o", "<http://ex.com/p>", "?value")]

    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_find_entity_uris_in_update_queries_with_full_text_search(
        self, mock_sparql_class
    ):
        query = "SELECT ?s WHERE { ?s <http://ex.com/p> <http://ex.com/o> }"
        config_fts = CONFIG.copy()
        config_fts["blazegraph_full_text_search"] = "yes"
        vq = VersionQuery(query, config_dict=config_fts)
        mock_sparql = MagicMock()
        mock_sparql_class.return_value = mock_sparql
        mock_sparql.run_select_query.return_value = {
            "results": {
                "bindings": [
                    {
                        "updateQuery": {
                            "value": "INSERT DATA { GRAPH <http://g/> { "
                            "<http://ex.com/e1> <http://ex.com/p> "
                            "<http://ex.com/o> . } }"
                        },
                    },
                ]
            }
        }
        entities = set()
        triple = ("?s", "<http://ex.com/p>", "<http://ex.com/o>")
        vq._find_entity_uris_in_update_queries(triple, entities)
        assert entities == {"http://ex.com/e1"}

    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_find_entities_in_update_queries_default_none(self, mock_sparql_class):
        query = "SELECT ?s WHERE { ?s <http://ex.com/p> <http://ex.com/o> }"
        config_fts = CONFIG.copy()
        config_fts["blazegraph_full_text_search"] = "yes"
        vq = VersionQuery(query, config_dict=config_fts)
        mock_sparql = MagicMock()
        mock_sparql_class.return_value = mock_sparql
        mock_sparql.run_select_query.return_value = {"results": {"bindings": []}}
        triple = ("?s", "<http://ex.com/p>", "<http://ex.com/o>")
        vq._find_entities_in_update_queries(triple)


_LITERAL_QUERY = "SELECT ?s WHERE { ?s <http://ex.com/p> ?o }"


class TestEntityDiscoverySearchTerms:
    def test_pattern_terms_normalize_language_tags(self):
        triple = ("?s", "<http://ex.com/p>", '"foo"@EN')
        assert _expected_quad_slots(triple) == (None, "<http://ex.com/p>", '"foo"@en')
        assert _pattern_search_terms(triple) == {"http://ex.com/p"}

    def test_escape_search_term(self):
        assert _escape_search_term(r"it's", "'") == r"it\'s"
        assert _escape_search_term(r"say \"hi\"", '"') == r"say \\\"hi\\\""
        assert _escape_search_term("a'b\"c", '"', "'") == "a\\'b\\\"c"

    @patch("time_agnostic_library.agnostic_query.Sparql", new=MagicMock())
    def test_query_to_update_queries_uses_iri_prefilter(self):
        vq = VersionQuery(_LITERAL_QUERY, config_dict=CONFIG)
        triple = ("?s", "<http://ex.com/p>", '"it\'s"@en')
        query_to_identify = (
            vq._get_query_to_update_queries(triple).replace(" ", "").replace("\n", "")
        )
        expected = """
            SELECT ?updateQuery
            WHERE {
                ?snapshot <https://w3id.org/oc/ontology/hasUpdateQuery> ?updateQuery.
                FILTER CONTAINS (?updateQuery, 'http://ex.com/p').
            }
        """.replace(" ", "").replace("\n", "")
        assert query_to_identify == expected

    @pytest.mark.parametrize(
        ("pattern_predicate", "pattern_literal", "update_literal"),
        [
            ("<http://ex.com/p>", '"foo"', '"foo"'),
            ("<http://ex.com/p>", r'"say \"hi\""', "'say \"hi\"'"),
            ("<http://ex.com/p>", '"foo"@EN', '"foo"@en'),
            ("?p", '"foo"', '"foo"'),
        ],
    )
    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_find_entity_uris_matches_literal_quad(
        self,
        mock_sparql_class,
        pattern_predicate,
        pattern_literal,
        update_literal,
    ):
        config_fts = CONFIG.copy()
        config_fts["blazegraph_full_text_search"] = "yes"
        vq = VersionQuery(_LITERAL_QUERY, config_dict=config_fts)
        mock_sparql = MagicMock()
        mock_sparql_class.return_value = mock_sparql
        mock_sparql.run_select_query.return_value = {
            "results": {
                "bindings": [
                    {
                        "updateQuery": {
                            "value": "DELETE DATA { GRAPH <http://g/> { "
                            f"<http://ex.com/e1> <http://ex.com/p> {update_literal} . "
                            '<http://ex.com/e2> <http://ex.com/p> "bar" . } }'
                        },
                    },
                ]
            }
        }
        entities = set()
        vq._find_entity_uris_in_update_queries(
            ("?s", pattern_predicate, pattern_literal), entities
        )
        assert entities == {"http://ex.com/e1"}

    @pytest.mark.parametrize(
        ("triple", "expected_entities"),
        [
            (
                ("?s", "<http://ex.com/p>", "<http://ex.com/o>"),
                {"http://ex.com/e1"},
            ),
            (
                ("<http://ex.com/o>", "<http://ex.com/p>", "?value"),
                {"http://ex.com/o"},
            ),
        ],
    )
    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_find_entity_uris_matches_pattern_positions(
        self, mock_sparql_class, triple, expected_entities
    ):
        config_fts = CONFIG.copy()
        config_fts["blazegraph_full_text_search"] = "yes"
        vq = VersionQuery(_LITERAL_QUERY, config_dict=config_fts)
        mock_sparql = MagicMock()
        mock_sparql_class.return_value = mock_sparql
        mock_sparql.run_select_query.return_value = {
            "results": {
                "bindings": [
                    {
                        "updateQuery": {
                            "value": "INSERT DATA { GRAPH <http://g/> { "
                            "<http://ex.com/e1> <http://ex.com/p> "
                            "<http://ex.com/o> . } }"
                        },
                    },
                    {
                        "updateQuery": {
                            "value": "INSERT DATA { GRAPH <http://g/> { "
                            "<http://ex.com/o> <http://ex.com/p> "
                            "<http://ex.com/x> . } }"
                        },
                    },
                ]
            }
        }
        entities = set()
        vq._find_entity_uris_in_update_queries(triple, entities)
        assert entities == expected_entities

    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_find_entity_uris_filters_default_candidates(self, mock_sparql_class):
        vq = VersionQuery(_LITERAL_QUERY, config_dict=CONFIG)
        mock_sparql = MagicMock()
        mock_sparql_class.return_value = mock_sparql
        mock_sparql.run_select_query.return_value = {
            "results": {
                "bindings": [
                    {
                        "entity": {"value": "http://ex.com/e1"},
                        "updateQuery": {
                            "value": "DELETE DATA { GRAPH <http://g/> { "
                            '<http://ex.com/e1> <http://ex.com/p> "foo" . } }'
                        },
                    },
                    {
                        "entity": {"value": "http://ex.com/e2"},
                        "updateQuery": {
                            "value": "DELETE DATA { GRAPH <http://g/> { "
                            '<http://ex.com/e2> <http://ex.com/p> "bar" . } }'
                        },
                    },
                ]
            }
        }
        entities = set()
        vq._find_entity_uris_in_update_queries(
            ("?s", "<http://ex.com/p>", '"foo"'), entities
        )
        query_to_identify = (
            mock_sparql_class.call_args.args[0].replace(" ", "").replace("\n", "")
        )
        expected = """
            SELECT ?entity ?updateQuery
            WHERE {
                ?snapshot <http://www.w3.org/ns/prov#specializationOf> ?entity;
                    <https://w3id.org/oc/ontology/hasUpdateQuery> ?updateQuery.
                FILTER CONTAINS (?updateQuery, 'http://ex.com/p').
            }
        """.replace(" ", "").replace("\n", "")
        assert entities == {"http://ex.com/e1"}
        assert query_to_identify == expected

    @patch("time_agnostic_library.agnostic_query.Sparql", new=MagicMock())
    def test_is_a_new_triple_distinguishes_literals(self):
        vq = VersionQuery(_LITERAL_QUERY, config_dict=CONFIG)
        checked = {("?s", "<http://ex.com/p>", '"foo"')}
        assert not vq._is_a_new_triple(("?s", "<http://ex.com/p>", '"foo"'), checked)
        assert vq._is_a_new_triple(("?s", "<http://ex.com/p>", '"bar"'), checked)

    @patch("time_agnostic_library.agnostic_query.Sparql", new=MagicMock())
    def test_a_searched_triple_covers_only_narrower_ones(self):
        vq = VersionQuery(_LITERAL_QUERY, config_dict=CONFIG)
        wide = ("?s", "<http://ex.com/p>", "?o")
        narrow = ("?s", "<http://ex.com/p>", "<http://ex.com/o>")
        loop = ("?s", "<http://ex.com/p>", "?s")
        assert not vq._is_a_new_triple(narrow, {wide})
        assert not vq._is_a_new_triple(loop, {wide})
        assert vq._is_a_new_triple(wide, {narrow})
        assert vq._is_a_new_triple(wide, {loop})

    @patch("time_agnostic_library.agnostic_query.Sparql", new=MagicMock())
    def test_fuseki_reads_every_update_without_a_term_to_search(self):
        config_fts = CONFIG.copy()
        config_fts["fuseki_full_text_search"] = "yes"
        vq = VersionQuery(_LITERAL_QUERY, config_dict=config_fts)
        query_to_identify = vq._get_query_to_update_queries(("?s", "?p", "?o"))
        assert "text:query" not in query_to_identify

    @patch("time_agnostic_library.agnostic_query.Sparql", new=MagicMock())
    def test_fuseki_search_looks_up_the_whole_iri(self):
        config_fts = CONFIG.copy()
        config_fts["fuseki_full_text_search"] = "yes"
        vq = VersionQuery(_LITERAL_QUERY, config_dict=config_fts)
        query = vq.get_full_text_search({"http://www.w3.org/"})
        assert '"\\"<http://www.w3.org/>\\""' in query

    @patch("time_agnostic_library.agnostic_query.Sparql", new=MagicMock())
    def test_fuseki_search_uses_predicate_object_position(self):
        config_fts = {**CONFIG, "fuseki_full_text_search": "yes"}
        vq = VersionQuery(_LITERAL_QUERY, config_dict=config_fts)

        query = vq._get_query_to_update_queries(
            ("?s", "<http://ex.com/p>", "<http://ex.com/o>")
        )

        assert '\\"<http://ex.com/p> <http://ex.com/o> .\\"' in query

    @patch("time_agnostic_library.agnostic_query.Sparql", new=MagicMock())
    def test_fuseki_search_uses_object_position(self):
        config_fts = {**CONFIG, "fuseki_full_text_search": "yes"}
        vq = VersionQuery(_LITERAL_QUERY, config_dict=config_fts)

        query = vq._get_query_to_update_queries(("?s", "?p", "<http://ex.com/o>"))

        assert '\\"<http://ex.com/o> .\\"' in query

    @patch("time_agnostic_library.agnostic_query._FUSEKI_TEXT_SEARCH_LIMIT", 2)
    @patch("time_agnostic_library.agnostic_query.Sparql")
    def test_saturated_fuseki_search_raises(self, mock_sparql_class):
        config_fts = CONFIG.copy()
        config_fts["fuseki_full_text_search"] = "yes"
        vq = VersionQuery(_LITERAL_QUERY, config_dict=config_fts)
        mock_sparql = MagicMock()
        mock_sparql_class.return_value = mock_sparql
        update_query = (
            "INSERT DATA { GRAPH <http://g/> { "
            "<http://ex.com/e1> <http://ex.com/p> <http://ex.com/o> . } }"
        )
        mock_sparql.run_select_query.return_value = {
            "results": {"bindings": [{"updateQuery": {"value": update_query}}] * 2}
        }
        with pytest.raises(ValueError, match="which is the limit"):
            vq._find_entity_uris_in_update_queries(
                ("?s", "<http://ex.com/p>", "<http://ex.com/o>"), set()
            )
