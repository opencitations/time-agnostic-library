# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

import gzip
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from pyoxigraph import NamedNode, RdfFormat, Store

from time_agnostic_library.ocdm_converter import (
    OCDMConverter,
    _build_update_query,
    _escape_sparql_for_nquads,
    _format_timestamp,
    _read_and_group,
    extract_subject_uri,
    group_triples_by_subject,
    parse_ntriples_line,
    read_ntriples_file,
)


class TestParseNtriplesLine:
    def test_uri_triple(self):
        line = "<http://example.com/s> <http://example.com/p> <http://example.com/o> ."
        assert parse_ntriples_line(line) == (
            "<http://example.com/s>",
            "<http://example.com/p>",
            "<http://example.com/o>",
        )

    def test_literal_with_datatype(self):
        line = (
            "<http://example.com/s> <http://example.com/p> "
            '"42"^^<http://www.w3.org/2001/XMLSchema#integer> .'
        )
        result = parse_ntriples_line(line)
        assert result is not None
        assert result[0] == "<http://example.com/s>"
        assert result[1] == "<http://example.com/p>"
        assert "42" in result[2]

    def test_literal_with_lang_tag(self):
        line = '<http://example.com/s> <http://example.com/p> "hello"@en .'
        result = parse_ntriples_line(line)
        assert result is not None
        assert result[2] == '"hello"@en'

    def test_plain_literal(self):
        line = '<http://example.com/s> <http://example.com/p> "plain text" .'
        result = parse_ntriples_line(line)
        assert result is not None
        assert result[2] == '"plain text"'

    def test_blank_node_subject(self):
        line = "_:b0 <http://example.com/p> <http://example.com/o> ."
        result = parse_ntriples_line(line)
        assert result is not None
        assert result[0] == "_:b0"

    def test_blank_node_object(self):
        line = "<http://example.com/s> <http://example.com/p> _:b1 ."
        result = parse_ntriples_line(line)
        assert result is not None
        assert result[2] == "_:b1"

    def test_comment_line(self):
        assert parse_ntriples_line("# This is a comment") is None

    def test_empty_line(self):
        assert parse_ntriples_line("") is None
        assert parse_ntriples_line("   ") is None

    def test_term_normalizer(self):
        line = '<http://example.com/s> <http://example.com/p> "value" .'

        def normalizer(term):
            return term.upper()

        result = parse_ntriples_line(line, term_normalizer=normalizer)
        assert result == (
            "<HTTP://EXAMPLE.COM/S>",
            "<http://example.com/p>",
            '"VALUE"',
        )

    def test_escaped_literal(self):
        line = r'<http://example.com/s> <http://example.com/p> "line1\nline2" .'
        result = parse_ntriples_line(line)
        assert result is not None
        assert "line1" in result[2]


class TestParseNtriplesLineFallback:
    def test_non_uri_datatype_fallback(self):
        line = '<http://s> <http://p> "42"^^xsd:integer .'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"42"^^xsd:integer')

    def test_no_trailing_dot(self):
        line = "<http://s> <http://p> <http://o>"
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", "<http://o>")

    def test_fallback_literal_with_datatype_uri(self):
        line = '<http://s> <http://p> "val"^^<http://type>'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"val"^^<http://type>')

    def test_fallback_literal_with_lang_tag(self):
        line = '<http://s> <http://p> "hello"@en'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"hello"@en')

    def test_fallback_plain_literal(self):
        line = '<http://s> <http://p> "text"'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"text"')

    def test_fallback_blank_node(self):
        line = "_:b0 <http://p> _:b1"
        result = parse_ntriples_line(line)
        assert result == ("_:b0", "<http://p>", "_:b1")

    def test_fallback_escaped_literal(self):
        line = r'<http://s> <http://p> "line1\"quoted"'
        result = parse_ntriples_line(line)
        assert result is not None
        assert "quoted" in result[2]

    def test_fallback_with_normalizer(self):
        line = '<http://s> <http://p> "value"'

        def normalizer(term):
            return term.upper()

        result = parse_ntriples_line(line, term_normalizer=normalizer)
        assert result == ("<HTTP://S>", "<http://p>", '"VALUE"')

    def test_fallback_incomplete_line(self):
        line = "<http://s> <http://p>"
        result = parse_ntriples_line(line)
        assert result is None

    def test_fallback_dot_no_space(self):
        line = "<http://s> <http://p> <http://o>."
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", "<http://o>")

    def test_fallback_tab_separator(self):
        line = "<http://s>\t<http://p>\t<http://o>"
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", "<http://o>")

    def test_fallback_dot_no_space_non_uri_dtype(self):
        line = '<http://s> <http://p> "42"^^xsd:integer.'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"42"^^xsd:integer')

    def test_fallback_non_uri_datatype_with_trailing(self):
        line = '<http://s> <http://p> "42"^^xsd:integer extra'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"42"^^xsd:integer')

    def test_fallback_non_uri_datatype_no_space(self):
        line = '<http://s> <http://p> "42"^^xsd:integer'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"42"^^xsd:integer')

    def test_fallback_lang_tag_with_trailing(self):
        line = '<http://s> <http://p> "hello"@en extra'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"hello"@en')

    def test_fallback_unknown_chars(self):
        line = "foo <http://p> bar"
        result = parse_ntriples_line(line)
        assert result == ("foo", "<http://p>", "bar")

    def test_fallback_lang_tag_no_space(self):
        line = '<http://s> <http://p> "ciao"@it'
        result = parse_ntriples_line(line)
        assert result == ("<http://s>", "<http://p>", '"ciao"@it')


class TestExtractSubjectUri:
    def test_angle_bracket_uri(self):
        assert extract_subject_uri("<http://example.com/s>") == "http://example.com/s"

    def test_blank_node(self):
        assert extract_subject_uri("_:b0") == "_:b0"


class TestReadNtriplesFile:
    def test_read_plain_file(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".nt", delete=False) as f:
            f.write(
                "<http://example.com/s1> <http://example.com/p> "
                "<http://example.com/o1> .\n"
            )
            f.write("# comment\n")
            f.write('<http://example.com/s2> <http://example.com/p> "text" .\n')
            path = Path(f.name)
        result = read_ntriples_file(path)
        assert len(result) == 2
        assert result[0][0] == "<http://example.com/s1>"
        assert result[1][2] == '"text"'
        path.unlink()

    def test_read_ntriples_file_gzip(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "test.nt.gz"
            with gzip.open(path, "wt", encoding="utf-8") as f:
                f.write(
                    "<http://example.com/s> <http://example.com/p> "
                    "<http://example.com/o> .\n"
                )
            result = read_ntriples_file(path)
            assert result == [
                (
                    "<http://example.com/s>",
                    "<http://example.com/p>",
                    "<http://example.com/o>",
                )
            ]


class TestGroupTriplesBySubject:
    def test_grouping(self):
        triples = [
            ("<http://example.com/s1>", "<http://example.com/p1>", '"a"'),
            ("<http://example.com/s1>", "<http://example.com/p2>", '"b"'),
            ("<http://example.com/s2>", "<http://example.com/p1>", '"c"'),
        ]
        result = group_triples_by_subject(triples)
        assert result["http://example.com/s1"] == {
            ("<http://example.com/p1>", '"a"'),
            ("<http://example.com/p2>", '"b"'),
        }
        assert result["http://example.com/s2"] == {("<http://example.com/p1>", '"c"')}


class TestReadAndGroup:
    def test_with_normalizer(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "test.nt"
            path.write_text(
                '<http://example.com/s1> <http://example.com/p> "abc" .\n'
                '<http://example.com/s2> <http://example.com/p> "42"^^xsd:integer\n'
            )

            def normalizer(term):
                return term.upper()

            result = _read_and_group(path, normalizer)
            assert result == {
                "HTTP://EXAMPLE.COM/S1": {("<http://example.com/p>", '"ABC"')},
                "HTTP://EXAMPLE.COM/S2": {
                    ("<http://example.com/p>", '"42"^^XSD:INTEGER')
                },
            }

    def test_gzip(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "test.nt.gz"
            with gzip.open(path, "wt", encoding="utf-8") as f:
                f.write(
                    "<http://example.com/s> <http://example.com/p> "
                    "<http://example.com/o> .\n"
                )
            result = _read_and_group(path)
            assert result["http://example.com/s"] == {
                ("<http://example.com/p>", "<http://example.com/o>")
            }

    def test_fallback_no_normalizer(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "test.nt"
            path.write_text(
                '<http://example.com/s> <http://example.com/p> "42"^^xsd:integer\n'
            )
            result = _read_and_group(path)
            assert result["http://example.com/s"] == {
                ("<http://example.com/p>", '"42"^^xsd:integer')
            }


class TestBuildUpdateQuery:
    def test_delete_and_insert(self):
        result = _build_update_query(
            "http://example.com/s",
            "http://example.com/graph/",
            {("<http://example.com/p>", '"old"')},
            {("<http://example.com/p>", '"new"')},
        )
        assert "DELETE DATA" in result
        assert "INSERT DATA" in result
        assert "; " in result

    def test_delete_only(self):
        result = _build_update_query(
            "http://example.com/s",
            "http://example.com/graph/",
            {("<http://example.com/p>", '"old"')},
            set(),
        )
        assert "DELETE DATA" in result
        assert "INSERT DATA" not in result

    def test_insert_only(self):
        result = _build_update_query(
            "http://example.com/s",
            "http://example.com/graph/",
            set(),
            {("<http://example.com/p>", '"new"')},
        )
        assert "DELETE DATA" not in result
        assert "INSERT DATA" in result


class TestEscapeSparql:
    def test_escapes(self):
        result = _escape_sparql_for_nquads('a"b\nc\\d\r\t')
        assert result == 'a\\"b\\nc\\\\d\\r\\t'


class TestFormatTimestamp:
    def test_format(self):
        dt = datetime(2021, 5, 7, 9, 59, 15, tzinfo=timezone.utc)
        assert _format_timestamp(dt) == "2021-05-07T09:59:15+00:00"


class TestOCDMConverterIC:
    def test_convert_from_ic(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            v1 = tmp / "v1.nt"
            v2 = tmp / "v2.nt"
            v3 = tmp / "v3.nt"
            v1.write_text(
                '<http://example.com/e1> <http://example.com/p> "value1" .\n'
                "<http://example.com/e1> "
                "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
                "<http://example.com/Type> .\n"
                '<http://example.com/e2> <http://example.com/p> "value2" .\n'
            )
            v2.write_text(
                '<http://example.com/e1> <http://example.com/p> "value1_updated" .\n'
                "<http://example.com/e1> "
                "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
                "<http://example.com/Type> .\n"
                '<http://example.com/e2> <http://example.com/p> "value2" .\n'
            )
            v3.write_text(
                '<http://example.com/e1> <http://example.com/p> "value1_updated" .\n'
                "<http://example.com/e1> "
                "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
                "<http://example.com/Type> .\n"
            )

            timestamps = [
                datetime(2021, 5, 7, 9, 0, 0, tzinfo=timezone.utc),
                datetime(2021, 5, 8, 9, 0, 0, tzinfo=timezone.utc),
                datetime(2021, 5, 9, 9, 0, 0, tzinfo=timezone.utc),
            ]
            dataset_out = tmp / "dataset.nq"
            prov_out = tmp / "provenance.nq"

            converter = OCDMConverter(
                "http://example.com/graph/", "http://example.com/agent"
            )
            converter.convert_from_ic([v1, v2, v3], timestamps, dataset_out, prov_out)

            dataset_text = dataset_out.read_text()
            assert "<http://example.com/e1>" in dataset_text
            assert "value1_updated" in dataset_text
            assert "<http://example.com/e2>" not in dataset_text

            prov_text = prov_out.read_text()
            assert "specializationOf" in prov_text
            assert "generatedAtTime" in prov_text
            assert "hasUpdateQuery" in prov_text
            assert "wasDerivedFrom" in prov_text
            assert "invalidatedAtTime" in prov_text
            assert "The entity has been created." in prov_text
            assert "The entity has been modified." in prov_text

            entities_in_data = {"http://example.com/e1", "http://example.com/e2"}
            for entity in entities_in_data:
                assert f"<{entity}/prov/se/1>" in prov_text


class TestOCDMConverterCB:
    def test_convert_from_cb(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            initial = tmp / "initial.nt"
            initial.write_text(
                '<http://example.com/e1> <http://example.com/p> "value1" .\n'
                '<http://example.com/e2> <http://example.com/p> "value2" .\n'
            )
            added1 = tmp / "added1.nt"
            added1.write_text(
                '<http://example.com/e1> <http://example.com/p> "value1_new" .\n'
            )
            deleted1 = tmp / "deleted1.nt"
            deleted1.write_text(
                '<http://example.com/e1> <http://example.com/p> "value1" .\n'
            )
            added2 = tmp / "added2.nt"
            added2.write_text("")
            deleted2 = tmp / "deleted2.nt"
            deleted2.write_text(
                '<http://example.com/e2> <http://example.com/p> "value2" .\n'
            )

            timestamps = [
                datetime(2021, 5, 7, 9, 0, 0, tzinfo=timezone.utc),
                datetime(2021, 5, 8, 9, 0, 0, tzinfo=timezone.utc),
                datetime(2021, 5, 9, 9, 0, 0, tzinfo=timezone.utc),
            ]
            dataset_out = tmp / "dataset.nq"
            prov_out = tmp / "provenance.nq"

            converter = OCDMConverter(
                "http://example.com/graph/", "http://example.com/agent"
            )
            converter.convert_from_cb(
                initial,
                [(added1, deleted1), (added2, deleted2)],
                timestamps,
                dataset_out,
                prov_out,
            )

            dataset_text = dataset_out.read_text()
            assert "value1_new" in dataset_text
            assert "value2" not in dataset_text

            prov_text = prov_out.read_text()
            assert "specializationOf" in prov_text
            assert "invalidatedAtTime" in prov_text


class TestIncrementalConversion:
    GRAPH = "http://example.com/graph/"
    TIMESTAMPS = (
        datetime(2021, 5, 7, 9, 0, 0, tzinfo=timezone.utc),
        datetime(2021, 5, 8, 9, 0, 0, tzinfo=timezone.utc),
        datetime(2021, 5, 9, 9, 0, 0, tzinfo=timezone.utc),
    )
    E1_PROV = "<http://example.com/e1/prov/>"
    E1_SE2 = "<http://example.com/e1/prov/se/2>"

    def _history(self, tmp: Path) -> tuple[Path, list[tuple[Path, Path]]]:
        contents = {
            "initial.nt": (
                '<http://example.com/e1> <http://example.com/p> "value1" .\n'
                '<http://example.com/e2> <http://example.com/p> "value2" .\n'
            ),
            "added1.nt": (
                '<http://example.com/e1> <http://example.com/p> "value1_new" .\n'
                '<http://example.com/e3> <http://example.com/p> "value3" .\n'
            ),
            "deleted1.nt": (
                '<http://example.com/e1> <http://example.com/p> "value1" .\n'
            ),
            "added2.nt": "",
            "deleted2.nt": (
                '<http://example.com/e2> <http://example.com/p> "value2" .\n'
            ),
        }
        for name, content in contents.items():
            (tmp / name).write_text(content)
        return tmp / "initial.nt", [
            (tmp / "added1.nt", tmp / "deleted1.nt"),
            (tmp / "added2.nt", tmp / "deleted2.nt"),
        ]

    def test_one_changeset_at_a_time_matches_the_whole_history(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            initial, changesets = self._history(tmp)
            converter = OCDMConverter(self.GRAPH, "http://example.com/agent")
            converter.convert_from_cb(
                initial,
                changesets,
                list(self.TIMESTAMPS),
                tmp / "dataset.nq",
                tmp / "provenance.nq",
            )

            conversion = converter.start_from_cb(initial, self.TIMESTAMPS[0])
            provenance = list(conversion.initial_provenance())
            for timestamp, (added, deleted) in zip(
                self.TIMESTAMPS[1:], changesets, strict=True
            ):
                recorded = conversion.changes(
                    _read_and_group(added), _read_and_group(deleted), timestamp
                )
                provenance.append(recorded.provenance)
            provenance.append(conversion.invalidations())

            whole_history = (tmp / "provenance.nq").read_text()
            assert sorted("".join(provenance).splitlines()) == sorted(
                whole_history.splitlines()
            )
            assert conversion.state == {
                "http://example.com/e1": {("<http://example.com/p>", '"value1_new"')},
                "http://example.com/e3": {("<http://example.com/p>", '"value3"')},
            }

    def test_recorded_updates_leave_a_store_like_the_whole_conversion(self):
        timestamps = [
            *self.TIMESTAMPS,
            datetime(2021, 5, 10, 9, 0, 0, tzinfo=timezone.utc),
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            initial, changesets = self._history(tmp)
            # The file that emptied an entity, read as additions, restores it.
            changesets.append((tmp / "deleted2.nt", tmp / "added2.nt"))
            converter = OCDMConverter(self.GRAPH, "http://example.com/agent")

            # Two changesets leave an entity without triples, the third restores it.
            for length in (2, 3):
                whole = tmp / f"whole{length}"
                converter.convert_from_cb(
                    initial,
                    changesets[:length],
                    timestamps[: length + 1],
                    whole / "dataset.nq",
                    whole / "provenance.nq",
                )
                expected = Store()
                expected.load(path=whole / "dataset.nq")
                expected.load(path=whole / "provenance.nq")

                conversion = converter.start_from_cb(initial, timestamps[0])
                store = Store()
                store.load(path=initial, to_graph=NamedNode(self.GRAPH))
                store.load("".join(conversion.initial_provenance()), RdfFormat.N_QUADS)
                for changeset, timestamp in zip(
                    changesets[:length], timestamps[1:], strict=False
                ):
                    store.update(conversion.record(*changeset, timestamp))

                assert set(store) == set(expected)

    def test_a_changeset_becomes_one_sparql_update(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            initial, changesets = self._history(Path(tmpdir))
            converter = OCDMConverter(self.GRAPH, "http://example.com/agent")
            conversion = converter.start_from_cb(initial, self.TIMESTAMPS[0])
            update = conversion.record(*changesets[0], self.TIMESTAMPS[1])

        e1_change = (
            f"DELETE DATA {{ GRAPH <{self.GRAPH}> {{ <http://example.com/e1> "
            f'<http://example.com/p> "value1" . }} }}; '
            f"INSERT DATA {{ GRAPH <{self.GRAPH}> {{ <http://example.com/e1> "
            f'<http://example.com/p> "value1_new" . }} }}'
        )
        assert e1_change in update
        assert (
            f"GRAPH {self.E1_PROV} {{ {self.E1_SE2} "
            "<http://www.w3.org/ns/prov#wasDerivedFrom> "
            "<http://example.com/e1/prov/se/1> }"
        ) in update
        assert (
            "GRAPH <http://example.com/e3/prov/> { <http://example.com/e3/prov/se/1> "
            "<http://www.w3.org/ns/prov#specializationOf> <http://example.com/e3> }"
        ) in update

    def test_an_emptied_entity_is_invalidated_until_it_comes_back(self):
        invalidation = (
            "GRAPH <http://example.com/e2/prov/> { <http://example.com/e2/prov/se/2> "
            "<http://www.w3.org/ns/prov#invalidatedAtTime> "
            '"2021-05-09T09:00:00+00:00"'
            "^^<http://www.w3.org/2001/XMLSchema#dateTime> }"
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            initial, changesets = self._history(tmp)
            converter = OCDMConverter(self.GRAPH, "http://example.com/agent")
            conversion = converter.start_from_cb(initial, self.TIMESTAMPS[0])
            conversion.record(*changesets[0], self.TIMESTAMPS[1])
            emptying = conversion.record(*changesets[1], self.TIMESTAMPS[2])
            # The file that emptied the entity, read as additions, restores it.
            restoring = conversion.record(
                tmp / "deleted2.nt",
                tmp / "added2.nt",
                datetime(2021, 5, 10, 9, 0, 0, tzinfo=timezone.utc),
            )

        assert emptying.endswith(f"{invalidation} }}")
        assert "DELETE DATA { GRAPH <http://example.com/e2/prov/>" not in emptying
        assert f"DELETE DATA {{ {invalidation} }}" in restoring
        assert restoring.count("invalidatedAtTime") == 1

    def test_changesets_go_through_the_term_normalizer(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            initial, changesets = self._history(Path(tmpdir))
            converter = OCDMConverter(
                self.GRAPH,
                "http://example.com/agent",
                term_normalizer=lambda term: term.replace("value", "normalized"),
            )
            conversion = converter.start_from_cb(initial, self.TIMESTAMPS[0])
            update = conversion.record(*changesets[0], self.TIMESTAMPS[1])

        assert '"normalized1_new"' in update
        assert "value" not in update


class TestCompressedOutput:
    def _versions(self, tmp: Path) -> list[Path]:
        files = []
        for version in range(3):
            path = tmp / f"v{version}.nt"
            path.write_text(
                "".join(
                    f"<http://example.com/e{entity}> <http://example.com/p> "
                    f'"value{entity}-{version}" .\n'
                    for entity in range(20)
                )
            )
            files.append(path)
        return files

    def test_a_gz_name_writes_the_same_content_compressed(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            versions = self._versions(tmp)
            timestamps = [
                datetime(2021, 5, 7 + i, 9, 0, 0, tzinfo=timezone.utc) for i in range(3)
            ]
            converter = OCDMConverter(
                data_graph_uri="http://example.com/graph/",
                agent_uri="http://example.com/agent",
            )

            converter.convert_from_ic(
                versions, timestamps, tmp / "plain.d.nq", tmp / "plain.p.nq"
            )
            converter.convert_from_ic(
                versions, timestamps, tmp / "gz.d.nq.gz", tmp / "gz.p.nq.gz"
            )

            for kind in ("d", "p"):
                with gzip.open(tmp / f"gz.{kind}.nq.gz", "rt", encoding="utf-8") as f:
                    assert f.read() == (tmp / f"plain.{kind}.nq").read_text()


class TestReadAndGroupSkipsUnparsableLines:
    def test_comments_and_blank_lines_are_ignored(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "v.nt"
            path.write_text(
                "# a comment\n"
                "\n"
                '<http://example.com/e> <http://example.com/p> "v" .\n'
                "<http://example.com/e> .\n"
            )
            grouped = _read_and_group(path)
            assert grouped == {
                "http://example.com/e": {("<http://example.com/p>", '"v"')}
            }
