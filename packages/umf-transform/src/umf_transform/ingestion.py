# Copyright (c) 2026 Synaptiq
# SPDX-License-Identifier: MIT OR Apache-2.0

"""Cleanroom typed ingestion source specifications aligned with CONTRACT-084 (``umf.transform``)."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

_FORBIDDEN_SECRET_KEYS = frozenset({
    "password",
    "secret",
    "token",
    "pwd",
    "passphrase",
    "credentials",
    "api_key",
    "apikey",
    "access_token",
    "accesstoken",
    "auth_token",
    "authtoken",
    "client_secret",
    "clientsecret",
    "raw_password",
    "raw_secret",
    "raw_token",
})

_URL_USERINFO_RE = re.compile(r"://[^/@:\s]+:[^/@\s]+@")
_URL_SECRET_PARAM_RE = re.compile(r"(?:^|[;&?])(?:password|secret|token)=", re.IGNORECASE)

_SQL_SCALAR_TYPE = {
    "string": "VARCHAR",
    "integer": "BIGINT",
    "float": "DOUBLE",
    "decimal": "DOUBLE",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "time": "TIME",
    "timestamp": "TIMESTAMP",
    "binary": "BLOB",
    "uuid": "VARCHAR",
}


def _require_non_empty(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        msg = f"{field_name} must be a non-empty string"
        raise ValueError(msg)
    return value.strip()


def _optional_non_empty(value: Any, field_name: str) -> str | None:
    if value is None:
        return None
    return _require_non_empty(value, field_name)


def _reject_literal_secrets(node: Any, path: str = "source") -> None:
    """Fail closed if any mapping key carries literal password/secret/token material."""
    if isinstance(node, Mapping):
        for raw_key, val in node.items():
            key_str = str(raw_key)
            if key_str.lower() in _FORBIDDEN_SECRET_KEYS:
                msg = (
                    f"literal credential key {key_str!r} at {path} is forbidden; "
                    "use 'secretReference' instead"
                )
                raise ValueError(msg)
            _reject_literal_secrets(val, f"{path}.{key_str}")
    elif isinstance(node, Sequence) and not isinstance(node, (str, bytes, bytearray)):
        for idx, item in enumerate(node):
            _reject_literal_secrets(item, f"{path}[{idx}]")


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def _combine_location_and_pattern(location: str, pattern: str | None) -> str:
    if not pattern:
        return location
    if location.endswith(pattern):
        return location
    return f"{location.rstrip('/')}/{pattern.lstrip('/')}"


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


@dataclass(frozen=True)
class SecretReference:
    """Declarative reference to a secret stored in an external secret provider."""

    provider: str | None = None
    scope: str | None = None
    key: str | None = None
    reference: str | None = None

    def __post_init__(self) -> None:
        provider = _optional_non_empty(self.provider, "SecretReference.provider")
        scope = _optional_non_empty(self.scope, "SecretReference.scope")
        key = _optional_non_empty(self.key, "SecretReference.key")
        reference = _optional_non_empty(self.reference, "SecretReference.reference")
        if not any((provider, scope, key, reference)):
            msg = (
                "SecretReference requires at least one non-empty provider, scope, key, or reference"
            )
            raise ValueError(msg)
        object.__setattr__(self, "provider", provider)
        object.__setattr__(self, "scope", scope)
        object.__setattr__(self, "key", key)
        object.__setattr__(self, "reference", reference)

    @classmethod
    def from_raw(cls, raw: SecretReference | str | Mapping[str, Any]) -> SecretReference:
        """Build a :class:`SecretReference` from a string, mapping, or existing instance."""
        if isinstance(raw, cls):
            return raw
        if isinstance(raw, str):
            return cls(reference=_require_non_empty(raw, "secretReference"))
        if isinstance(raw, Mapping):
            _reject_literal_secrets(raw, "secretReference")
            return cls(
                provider=raw.get("provider"),
                scope=raw.get("scope"),
                key=raw.get("key"),
                reference=raw.get("reference"),
            )
        msg = "secretReference must be a SecretReference, non-empty string, or mapping"
        raise ValueError(msg)

    def to_dict(self) -> dict[str, str]:
        """Serialize non-empty reference fields to a CONTRACT-084 mapping."""
        out: dict[str, str] = {}
        for attr in ("provider", "scope", "key", "reference"):
            val = getattr(self, attr)
            if val is not None:
                out[attr] = val
        return out

    def to_placeholder(self) -> str:
        """Return a deterministic, secret-free placeholder string for read plans."""
        if self.reference is not None:
            return self.reference
        target = "/".join(part for part in (self.scope, self.key) if part is not None)
        if self.provider is not None and target:
            return f"{self.provider}://{target}"
        return target or (self.provider or "")


@dataclass(frozen=True)
class DelimitedSourceSpec:
    """Declarative specification for delimited text sources (CSV/TSV/PSV)."""

    location: str
    pattern: str | None = None
    delimiter: str = ","
    header: bool = True
    encoding: str = "utf-8"
    quote_char: str = '"'
    escape_char: str = "\\"
    secret_reference: SecretReference | None = None

    def __post_init__(self) -> None:
        loc = _require_non_empty(self.location, "DelimitedSourceSpec.location")
        pat = _optional_non_empty(self.pattern, "DelimitedSourceSpec.pattern")
        if not isinstance(self.delimiter, str) or not self.delimiter:
            msg = "DelimitedSourceSpec.delimiter must be a non-empty string"
            raise ValueError(msg)
        enc = _require_non_empty(self.encoding, "DelimitedSourceSpec.encoding")
        if not isinstance(self.quote_char, str) or not self.quote_char:
            msg = "DelimitedSourceSpec.quote_char must be a non-empty string"
            raise ValueError(msg)
        if not isinstance(self.escape_char, str) or not self.escape_char:
            msg = "DelimitedSourceSpec.escape_char must be a non-empty string"
            raise ValueError(msg)
        object.__setattr__(self, "location", loc)
        object.__setattr__(self, "pattern", pat)
        object.__setattr__(self, "header", bool(self.header))
        object.__setattr__(self, "encoding", enc)

    def to_umf_source(self, *, relation: str | None = None) -> dict[str, Any]:
        """Serialize to canonical ``umf.transform`` ``sourceSpec`` mapping."""
        payload: dict[str, Any] = {
            "kind": "delimited",
            "location": self.location,
            "delimiter": self.delimiter,
            "header": self.header,
            "encoding": self.encoding,
            "quoteChar": self.quote_char,
            "escapeChar": self.escape_char,
        }
        if relation:
            payload["relation"] = relation
        if self.pattern is not None:
            payload["pattern"] = self.pattern
        if self.secret_reference is not None:
            payload["secretReference"] = self.secret_reference.to_dict()
        return payload


@dataclass(frozen=True)
class ParquetSourceSpec:
    """Declarative specification for Parquet file sources."""

    location: str
    pattern: str | None = None
    merge_schema: bool = False
    secret_reference: SecretReference | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "location", _require_non_empty(self.location, "ParquetSourceSpec.location")
        )
        object.__setattr__(
            self, "pattern", _optional_non_empty(self.pattern, "ParquetSourceSpec.pattern")
        )
        object.__setattr__(self, "merge_schema", bool(self.merge_schema))

    def to_umf_source(self, *, relation: str | None = None) -> dict[str, Any]:
        """Serialize to canonical ``umf.transform`` ``sourceSpec`` mapping."""
        payload: dict[str, Any] = {
            "kind": "parquet",
            "location": self.location,
            "mergeSchema": self.merge_schema,
        }
        if relation:
            payload["relation"] = relation
        if self.pattern is not None:
            payload["pattern"] = self.pattern
        if self.secret_reference is not None:
            payload["secretReference"] = self.secret_reference.to_dict()
        return payload


@dataclass(frozen=True)
class JsonProjection:
    """Typed path projection for JSON ingestion sources."""

    alias: str
    path: str
    scalar_type: str = "string"

    def __post_init__(self) -> None:
        object.__setattr__(self, "alias", _require_non_empty(self.alias, "JsonProjection.alias"))
        object.__setattr__(self, "path", _require_non_empty(self.path, "JsonProjection.path"))
        object.__setattr__(
            self,
            "scalar_type",
            _require_non_empty(self.scalar_type, "JsonProjection.scalar_type").lower(),
        )

    def to_dict(self) -> dict[str, str]:
        """Serialize projection entry to CONTRACT-084 mapping."""
        return {"alias": self.alias, "path": self.path, "scalarType": self.scalar_type}


@dataclass(frozen=True)
class JsonSourceSpec:
    """Declarative specification for JSON/NDJSON file sources with optional projections."""

    location: str
    pattern: str | None = None
    multiline: bool = False
    projections: tuple[JsonProjection, ...] = ()
    secret_reference: SecretReference | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "location", _require_non_empty(self.location, "JsonSourceSpec.location")
        )
        object.__setattr__(
            self, "pattern", _optional_non_empty(self.pattern, "JsonSourceSpec.pattern")
        )
        object.__setattr__(self, "multiline", bool(self.multiline))
        object.__setattr__(self, "projections", tuple(self.projections))

    def to_umf_source(self, *, relation: str | None = None) -> dict[str, Any]:
        """Serialize to canonical ``umf.transform`` ``sourceSpec`` mapping."""
        payload: dict[str, Any] = {
            "kind": "json",
            "location": self.location,
            "multiline": self.multiline,
        }
        if relation:
            payload["relation"] = relation
        if self.pattern is not None:
            payload["pattern"] = self.pattern
        if self.projections:
            payload["projection"] = [proj.to_dict() for proj in self.projections]
        if self.secret_reference is not None:
            payload["secretReference"] = self.secret_reference.to_dict()
        return payload


@dataclass(frozen=True)
class JdbcSourceSpec:
    """Strictly declarative JDBC source specification; never opens a live connection."""

    url: str
    table: str | None = None
    driver: str | None = None
    secret_reference: SecretReference | None = None
    partition_column: str | None = None
    fetch_size: int | None = None
    query: str | None = None

    def __post_init__(self) -> None:
        url = _require_non_empty(self.url, "JdbcSourceSpec.url")
        if _URL_USERINFO_RE.search(url) or _URL_SECRET_PARAM_RE.search(url):
            msg = "JdbcSourceSpec.url must not embed literal credentials; use secret_reference"
            raise ValueError(msg)
        table = _optional_non_empty(self.table, "JdbcSourceSpec.table")
        query = _optional_non_empty(self.query, "JdbcSourceSpec.query")
        if table is None and query is None:
            msg = "JdbcSourceSpec requires either 'table' or 'query'"
            raise ValueError(msg)
        if table is not None and query is not None:
            msg = "JdbcSourceSpec cannot specify both 'table' and 'query'"
            raise ValueError(msg)
        if not isinstance(self.secret_reference, SecretReference):
            msg = "JdbcSourceSpec requires a SecretReference instance in 'secret_reference'"
            raise ValueError(msg)
        if self.fetch_size is not None and (
            isinstance(self.fetch_size, bool) or self.fetch_size < 1
        ):
            msg = "JdbcSourceSpec.fetch_size must be a positive integer"
            raise ValueError(msg)
        object.__setattr__(self, "url", url)
        object.__setattr__(self, "table", table)
        object.__setattr__(
            self, "driver", _optional_non_empty(self.driver, "JdbcSourceSpec.driver")
        )
        object.__setattr__(
            self,
            "partition_column",
            _optional_non_empty(self.partition_column, "JdbcSourceSpec.partition_column"),
        )
        object.__setattr__(self, "query", query)

    def to_umf_source(self, *, relation: str | None = None) -> dict[str, Any]:
        """Serialize to canonical ``umf.transform`` ``sourceSpec`` mapping."""
        assert self.secret_reference is not None
        payload: dict[str, Any] = {
            "kind": "jdbc",
            "url": self.url,
            "secretReference": self.secret_reference.to_dict(),
        }
        if relation:
            payload["relation"] = relation
        if self.table is not None:
            payload["table"] = self.table
        if self.driver is not None:
            payload["driver"] = self.driver
        if self.partition_column is not None:
            payload["partitionColumn"] = self.partition_column
        if self.fetch_size is not None:
            payload["fetchSize"] = self.fetch_size
        if self.query is not None:
            payload["query"] = self.query
        return payload


IngestionSourceSpec = DelimitedSourceSpec | ParquetSourceSpec | JsonSourceSpec | JdbcSourceSpec


def _parse_secret_ref(source_dict: Mapping[str, Any]) -> SecretReference | None:
    raw = source_dict.get("secretReference")
    if raw is None:
        raw = source_dict.get("secret_reference")
    return SecretReference.from_raw(raw) if raw is not None else None


def _parse_delimited(source_dict: Mapping[str, Any]) -> DelimitedSourceSpec:
    return DelimitedSourceSpec(
        location=source_dict.get("location", ""),
        pattern=source_dict.get("pattern"),
        delimiter=source_dict.get("delimiter", ","),
        header=source_dict.get("header", True),
        encoding=source_dict.get("encoding", "utf-8"),
        quote_char=source_dict.get("quoteChar") or source_dict.get("quote_char") or '"',
        escape_char=source_dict.get("escapeChar") or source_dict.get("escape_char") or "\\",
        secret_reference=_parse_secret_ref(source_dict),
    )


def _parse_parquet(source_dict: Mapping[str, Any]) -> ParquetSourceSpec:
    merge_schema = (
        source_dict["mergeSchema"]
        if "mergeSchema" in source_dict
        else source_dict.get("merge_schema", False)
    )
    return ParquetSourceSpec(
        location=source_dict.get("location", ""),
        pattern=source_dict.get("pattern"),
        merge_schema=bool(merge_schema),
        secret_reference=_parse_secret_ref(source_dict),
    )


def _parse_projection_item(item: Any) -> JsonProjection:
    if isinstance(item, JsonProjection):
        return item
    if isinstance(item, str):
        cleaned = _require_non_empty(item, "projection")
        return JsonProjection(alias=cleaned, path=cleaned)
    if isinstance(item, Mapping):
        alias = item.get("alias") or item.get("name") or item.get("path")
        path = item.get("path") or alias
        scalar_type = item.get("scalarType") or item.get("scalar_type") or "string"
        return JsonProjection(alias=alias or "", path=path or "", scalar_type=scalar_type)
    msg = "JSON projection entry must be a string or mapping"
    raise ValueError(msg)


def _parse_json(source_dict: Mapping[str, Any]) -> JsonSourceSpec:
    raw_proj = source_dict.get("projection")
    if raw_proj is None:
        raw_proj = source_dict.get("projections") or ()
    projections = tuple(_parse_projection_item(item) for item in raw_proj)
    return JsonSourceSpec(
        location=source_dict.get("location", ""),
        pattern=source_dict.get("pattern"),
        multiline=bool(source_dict.get("multiline", False)),
        projections=projections,
        secret_reference=_parse_secret_ref(source_dict),
    )


def _parse_jdbc(source_dict: Mapping[str, Any]) -> JdbcSourceSpec:
    fetch_size = (
        source_dict["fetchSize"] if "fetchSize" in source_dict else source_dict.get("fetch_size")
    )
    return JdbcSourceSpec(
        url=source_dict.get("url", ""),
        table=source_dict.get("table") or source_dict.get("dbtable"),
        driver=source_dict.get("driver"),
        secret_reference=_parse_secret_ref(source_dict),
        partition_column=source_dict.get("partitionColumn") or source_dict.get("partition_column"),
        fetch_size=fetch_size,
        query=source_dict.get("query"),
    )


_SOURCE_PARSERS: dict[str, Callable[[Mapping[str, Any]], IngestionSourceSpec]] = {
    "delimited": _parse_delimited,
    "parquet": _parse_parquet,
    "json": _parse_json,
    "jdbc": _parse_jdbc,
}


def parse_ingestion_source(source_dict: Mapping[str, Any]) -> IngestionSourceSpec:
    """Parse and validate a CONTRACT-084 ``sourceSpec`` mapping into a typed source object."""
    if not isinstance(source_dict, Mapping):
        msg = "source_dict must be a mapping"
        raise ValueError(msg)
    _reject_literal_secrets(source_dict)
    kind = _require_non_empty(source_dict.get("kind"), "source.kind").lower()
    parser = _SOURCE_PARSERS.get(kind)
    if parser is None:
        supported = ", ".join(sorted(_SOURCE_PARSERS))
        msg = f"unsupported source kind {kind!r}; expected one of: {supported}"
        raise ValueError(msg)
    return parser(source_dict)


def _attach_secret_metadata(
    plan: dict[str, Any],
    secret_ref: SecretReference | None,
) -> dict[str, Any]:
    if secret_ref is not None:
        plan["secret_reference"] = secret_ref.to_dict()
        plan["secret_placeholder"] = f"${{secret:{secret_ref.to_placeholder()}}}"
    return plan


def _delimited_read_plan(spec: DelimitedSourceSpec) -> dict[str, Any]:
    path = _combine_location_and_pattern(spec.location, spec.pattern)
    sql = (
        f"SELECT * FROM read_csv('{_escape_sql_literal(path)}', "
        f"delim='{_escape_sql_literal(spec.delimiter)}', "
        f"header={str(spec.header).lower()}, "
        f"quote='{_escape_sql_literal(spec.quote_char)}', "
        f"escape='{_escape_sql_literal(spec.escape_char)}')"
    )
    plan: dict[str, Any] = {
        "kind": "delimited",
        "declarative_only": True,
        "path": path,
        "duckdb_sql": sql,
        "spark_plan": {
            "format": "csv",
            "path": path,
            "options": {
                "delimiter": spec.delimiter,
                "header": str(spec.header).lower(),
                "encoding": spec.encoding,
                "quote": spec.quote_char,
                "escape": spec.escape_char,
            },
        },
    }
    return _attach_secret_metadata(plan, spec.secret_reference)


def _parquet_read_plan(spec: ParquetSourceSpec) -> dict[str, Any]:
    path = _combine_location_and_pattern(spec.location, spec.pattern)
    union_clause = ", union_by_name=true" if spec.merge_schema else ""
    sql = f"SELECT * FROM read_parquet('{_escape_sql_literal(path)}'{union_clause})"
    plan: dict[str, Any] = {
        "kind": "parquet",
        "declarative_only": True,
        "path": path,
        "duckdb_sql": sql,
        "spark_plan": {
            "format": "parquet",
            "path": path,
            "options": {"mergeSchema": str(spec.merge_schema).lower()},
        },
    }
    return _attach_secret_metadata(plan, spec.secret_reference)


def _json_projection_expr(proj: JsonProjection) -> str:
    clean_path = proj.path.removeprefix("$.")
    expr = ".".join(_quote_ident(seg) for seg in clean_path.split(".") if seg)
    target_type = _SQL_SCALAR_TYPE.get(proj.scalar_type, "VARCHAR")
    return f"TRY_CAST({expr} AS {target_type}) AS {_quote_ident(proj.alias)}"


def _json_read_plan(spec: JsonSourceSpec) -> dict[str, Any]:
    path = _combine_location_and_pattern(spec.location, spec.pattern)
    json_fmt = "array" if spec.multiline else "newline_delimited"
    select_list = (
        ", ".join(_json_projection_expr(proj) for proj in spec.projections)
        if spec.projections
        else "*"
    )
    sql = f"SELECT {select_list} FROM read_json('{_escape_sql_literal(path)}', format='{json_fmt}')"
    plan: dict[str, Any] = {
        "kind": "json",
        "declarative_only": True,
        "path": path,
        "duckdb_sql": sql,
        "spark_plan": {
            "format": "json",
            "path": path,
            "options": {"multiLine": str(spec.multiline).lower()},
            "projections": [proj.to_dict() for proj in spec.projections],
        },
    }
    return _attach_secret_metadata(plan, spec.secret_reference)


def _jdbc_read_plan(spec: JdbcSourceSpec) -> dict[str, Any]:
    assert spec.secret_reference is not None
    placeholder = f"${{secret:{spec.secret_reference.to_placeholder()}}}"
    options: dict[str, str] = {"url": spec.url, "password": placeholder}
    if spec.table is not None:
        options["dbtable"] = spec.table
    if spec.query is not None:
        options["query"] = spec.query
    if spec.driver is not None:
        options["driver"] = spec.driver
    if spec.partition_column is not None:
        options["partitionColumn"] = spec.partition_column
    if spec.fetch_size is not None:
        options["fetchsize"] = str(spec.fetch_size)

    plan: dict[str, Any] = {
        "kind": "jdbc",
        "declarative_only": True,
        "duckdb_sql": None,
        "spark_plan": {
            "format": "jdbc",
            "options": dict(sorted(options.items())),
        },
    }
    return _attach_secret_metadata(plan, spec.secret_reference)


def emit_source_read_plan(source_spec: IngestionSourceSpec) -> dict[str, Any]:
    """Emit a deterministic declarative read plan without opening any network/DB connection."""
    if isinstance(source_spec, DelimitedSourceSpec):
        return _delimited_read_plan(source_spec)
    if isinstance(source_spec, ParquetSourceSpec):
        return _parquet_read_plan(source_spec)
    if isinstance(source_spec, JsonSourceSpec):
        return _json_read_plan(source_spec)
    if isinstance(source_spec, JdbcSourceSpec):
        return _jdbc_read_plan(source_spec)
    msg = f"unsupported source specification type: {type(source_spec).__name__}"
    raise TypeError(msg)


__all__ = [
    "DelimitedSourceSpec",
    "IngestionSourceSpec",
    "JdbcSourceSpec",
    "JsonProjection",
    "JsonSourceSpec",
    "ParquetSourceSpec",
    "SecretReference",
    "emit_source_read_plan",
    "parse_ingestion_source",
]
