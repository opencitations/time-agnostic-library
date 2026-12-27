# SPDX-FileCopyrightText: 2021-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC


import atexit
import threading
import zipfile
from pathlib import Path, PurePath

from rdflib import Dataset
from rdflib.query import Result
from rdflib.term import Literal, URIRef
from sparqlite import SPARQLClient

from time_agnostic_library.prov_entity import ProvEntity

__all__ = [
    "Sparql",
    "_binding_to_n3",
    "_n3_to_binding",
    "_n3_value",
    "_typed_literal_n3",
]

CONFIG_PATH = "./config.json"

_PROV_PROPERTY_STRINGS: tuple[str, ...] = tuple(ProvEntity.get_prov_properties())

_client_cache: dict[tuple[str, int, int, float, float | None], SPARQLClient] = {}
_client_lock = threading.Lock()


def _get_client(
    url: str,
    max_retries: int = 5,
    backoff_factor: float = 0.5,
    timeout: float | None = None,
) -> SPARQLClient:
    key = (url, threading.get_ident(), max_retries, backoff_factor, timeout)
    with _client_lock:
        client = _client_cache.get(key)
        if client is None:
            client = SPARQLClient(
                url,
                max_retries=max_retries,
                backoff_factor=backoff_factor,
                timeout=timeout,
            )
            _client_cache[key] = client
        return client


def _close_all_clients() -> None:
    with _client_lock:
        for client in _client_cache.values():
            client.close()
        _client_cache.clear()


atexit.register(_close_all_clients)

FILE_FORMATS: dict[str, str] = {
    ".json": "json-ld",
    ".jsonld": "json-ld",
    ".nq": "nquads",
    ".nt": "nt",
    ".trig": "trig",
    ".ttl": "turtle",
}

_file_cache: dict[str, tuple[int, int, Dataset]] = {}
_file_lock = threading.Lock()


def _file_format(name: str) -> str:
    suffix = PurePath(name).suffix
    if suffix not in FILE_FORMATS:
        msg = (
            f"Unsupported file extension '{suffix}' in {name}."
            f" Available extensions: {sorted(FILE_FORMATS)} and .zip."
        )
        raise ValueError(msg)
    return FILE_FORMATS[suffix]


def _parse_file(file_path: str) -> Dataset:
    dataset = Dataset(default_union=True)
    if file_path.endswith(".zip"):
        with zipfile.ZipFile(file_path, "r") as z:
            member = z.namelist()[0]
            with z.open(member) as file:
                dataset.parse(file=file, format=_file_format(member))  # type: ignore[arg-type]
    else:
        dataset.parse(location=file_path, format=_file_format(file_path))
    return dataset


# A file is parsed again only after it changes on disk, so a long-running
# process sees what other processes write.
def _load_file(file_path: str) -> Dataset:
    stat = Path(file_path).stat()
    with _file_lock:
        if file_path in _file_cache:
            mtime, size, dataset = _file_cache[file_path]
            if (mtime, size) == (stat.st_mtime_ns, stat.st_size):
                return dataset
        dataset = _parse_file(file_path)
        _file_cache[file_path] = (stat.st_mtime_ns, stat.st_size, dataset)
        return dataset


def _query_file(file_path: str, query: str) -> Result:
    dataset = _load_file(file_path)
    # rdflib's SPARQL parser is not thread-safe.
    with _file_lock:
        return dataset.query(query)


def _escape_n3(v: str) -> str:
    return (
        v.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )


XSD_STRING = "http://www.w3.org/2001/XMLSchema#string"


def _typed_literal_n3(escaped_value: str, datatype: str) -> str:
    # In RDF 1.1 an xsd:string literal and a simple literal are the same term,
    # and triplestores such as QLever return it without a datatype.
    if datatype == XSD_STRING:
        return f'"{escaped_value}"'
    return f'"{escaped_value}"^^<{datatype}>'


def _binding_to_n3(val: dict) -> str:
    if val["type"] == "uri":
        return f"<{val['value']}>"
    if val["type"] == "bnode":
        return f"_:{val['value']}"
    escaped = _escape_n3(val["value"])
    if "datatype" in val:
        return _typed_literal_n3(escaped, val["datatype"])
    if "xml:lang" in val:
        return f'"{escaped}"@{val["xml:lang"]}'
    return f'"{escaped}"'


def _find_closing_quote(n3: str) -> int:
    pos = n3.find('"', 1)
    while pos > 0:
        num_backslashes = 0
        check = pos - 1
        while check >= 1 and n3[check] == "\\":
            num_backslashes += 1
            check -= 1
        if num_backslashes % 2 == 0:
            return pos
        pos = n3.find('"', pos + 1)
    return -1


def _unescape_n3(raw: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(raw):
        if raw[i] == "\\" and i + 1 < len(raw):
            nxt = raw[i + 1]
            if nxt == "n":
                out.append("\n")
            elif nxt == "r":
                out.append("\r")
            elif nxt == '"':
                out.append('"')
            elif nxt == "\\":
                out.append("\\")
            else:
                out.append(raw[i])
                out.append(nxt)
            i += 2
        else:
            out.append(raw[i])
            i += 1
    return "".join(out)


def _parse_n3_literal(n3: str) -> tuple[str, str]:
    quote_end = _find_closing_quote(n3)
    if quote_end == -1:
        return n3, ""
    raw = n3[1:quote_end]
    return _unescape_n3(raw), n3[quote_end + 1 :]


def _n3_value(n3: str) -> str:
    if n3.startswith("<") and n3.endswith(">"):
        return n3[1:-1]
    if n3.startswith("_:"):
        return n3[2:]
    value, _ = _parse_n3_literal(n3)
    return value


def _n3_to_binding(n3: str) -> dict:
    if n3.startswith("<") and n3.endswith(">"):
        return {"type": "uri", "value": n3[1:-1]}
    if n3.startswith("_:"):
        return {"type": "bnode", "value": n3[2:]}
    value, rest = _parse_n3_literal(n3)
    if rest.startswith("^^<") and rest.endswith(">"):
        return {"type": "literal", "value": value, "datatype": rest[3:-1]}
    if rest.startswith("@"):
        return {"type": "literal", "value": value, "xml:lang": rest[1:]}
    return {"type": "literal", "value": value}


class Sparql:
    def __init__(self, query: str, config: dict):
        self.query = query
        self.config = config
        if any(uri in query for uri in _PROV_PROPERTY_STRINGS):
            self.storer: dict = config["provenance"]
        else:
            self.storer: dict = config["dataset"]

    def _client(self, url: str) -> SPARQLClient:
        max_retries = (
            self.config["sparql_max_retries"]
            if "sparql_max_retries" in self.config
            else 5
        )
        backoff_factor = (
            self.config["sparql_backoff_factor"]
            if "sparql_backoff_factor" in self.config
            else 0.5
        )
        timeout = (
            self.config["sparql_timeout"] if "sparql_timeout" in self.config else None
        )
        return _get_client(url, max_retries, backoff_factor, timeout)

    def run_select_query(self) -> dict:
        output = {"head": {"vars": []}, "results": {"bindings": []}}
        if self.storer["file_paths"]:
            output = self._get_results_from_files(output)
        if self.storer["triplestore_urls"]:
            output = self._get_results_from_triplestores(output)
        return output

    def _get_results_from_files(self, output: dict) -> dict:
        for file_path in self.storer["file_paths"]:
            query_results = _query_file(file_path, self.query)
            vars_list = [str(var) for var in query_results.vars or []]
            output["head"]["vars"] = vars_list
            for result in query_results:
                binding = {}
                for var in vars_list:
                    value = result[var]  # type: ignore[index]
                    if value is not None:
                        binding[var] = self._format_result_value(value)
                output["results"]["bindings"].append(binding)
        return output

    def _get_results_from_triplestores(self, output: dict) -> dict:
        storer = self.storer["triplestore_urls"]
        for url in storer:
            results = self._client(url).query(self.query)
            if not output["head"]["vars"]:
                output["head"]["vars"] = results["head"]["vars"]
            output["results"]["bindings"].extend(results["results"]["bindings"])
        return output

    @staticmethod
    def _format_result_value(value) -> dict:
        if isinstance(value, URIRef):
            return {"type": "uri", "value": str(value)}
        if isinstance(value, Literal):
            result = {"type": "literal", "value": str(value)}
            if value.datatype:
                result["datatype"] = str(value.datatype)
            if value.language:
                result["xml:lang"] = value.language
            return result
        return {"type": "literal", "value": str(value)}

    def run_select_to_quad_set(self) -> set[tuple[str, ...]]:
        results = self.run_select_query()
        output: set[tuple[str, ...]] = set()
        vars_list = results["head"]["vars"]
        for binding in results["results"]["bindings"]:
            components: list[str] = []
            skip = False
            for var in vars_list:
                if var not in binding:
                    skip = True
                    break
                components.append(_binding_to_n3(binding[var]))
            if not skip:
                output.add(tuple(components))
        return output

    def run_ask_query(self) -> bool:
        for file_path in self.storer["file_paths"]:
            if _query_file(file_path, self.query).askAnswer:
                return True
        for url in self.storer["triplestore_urls"]:
            if self._client(url).ask(self.query):
                return True
        return False

    @classmethod
    def _get_tuples_set(cls, result_dict: dict, output: set, vars_list: list) -> None:
        results_list = []
        for var in vars_list:
            if str(var) in result_dict:
                val = result_dict[str(var)]
                if isinstance(val, dict) and "value" in val:
                    results_list.append(str(val["value"]))
                else:
                    results_list.append(str(val))
            else:
                results_list.append(None)
        output.add(tuple(results_list))
