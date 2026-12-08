"""Schema introspection and minimal query helpers.

Each helper takes ``influxdb3_local`` explicitly and may optionally use the
TTL cache. Queries mirror the patterns already used across the plugins.
Helpers accept an optional ``database`` argument for engines that support
cross-database plugin queries.
"""

import json
import re
from types import MappingProxyType

from .cache import cached

__all__ = [
    "TAG_DATA_TYPE",
    "NUMERIC_TYPES",
    "LINE_TYPES",
    "NUMERIC_LINE_TYPES",
    "get_table_names",
    "get_query_tables",
    "get_tag_names",
    "get_field_names",
    "get_schema",
    "get_line_schema",
    "query_window",
]

TAG_DATA_TYPE = "Dictionary(Int32, Utf8)"
"""The ``information_schema`` data type of a tag column."""

NUMERIC_TYPES = frozenset({"Int64", "UInt64", "Float64", "Int32", "Float32"})
"""The ``information_schema`` data types of the columns a numeric aggregate accepts."""

LINE_TYPES = MappingProxyType(
    {
        "Int64": "int",
        "Int32": "int",
        "UInt64": "uint",
        "Float64": "float",
        "Float32": "float",
        "Boolean": "bool",
        "Utf8": "string",
    }
)
"""``information_schema`` data type to the :func:`write.add_field_with_type` type.

Read-only: a plugin that needs a different mapping builds its own from this one.
"""

NUMERIC_LINE_TYPES = frozenset(LINE_TYPES[data_type] for data_type in NUMERIC_TYPES)
"""The line types of :data:`NUMERIC_TYPES`: ``int``, ``uint`` and ``float``."""


def _quote_identifier(identifier: str) -> str:
    """Quote a SQL identifier, escaping embedded double quotes."""
    return '"' + identifier.replace('"', '""') + '"'


def _query(
    influxdb3_local,
    query: str,
    args: dict | None = None,
    database: str | None = None,
):
    """Run a plugin query, preserving the old call shape when no database is set."""
    if database is None:
        if args is None:
            return influxdb3_local.query(query)
        return influxdb3_local.query(query, args)
    if args is None:
        return influxdb3_local.query(query, database=database)
    return influxdb3_local.query(query, args, database=database)


def _not_found(table: str, database: str | None) -> str:
    """The message for a table the catalog has no columns for."""
    where = f" in database {database!r}" if database is not None else ""
    return f"Table {table!r} not found{where}"


def _cache_key(base: str, database: str | None) -> str:
    """Return a cache key, keeping existing default-database keys unchanged."""
    if database is None:
        return base
    return f"{base}:database:{database}"


def get_table_names(
    influxdb3_local,
    *,
    database: str | None = None,
    use_cache: bool = True,
    ttl_seconds: int = 3600,
) -> list[str]:
    """Return base table names via ``SHOW TABLES``."""

    def producer() -> list[str]:
        rows = _query(influxdb3_local, "SHOW TABLES", database=database)
        return [
            row["table_name"]
            for row in rows
            if row.get("table_type") == "BASE TABLE"
        ]

    if use_cache:
        return cached(
            influxdb3_local,
            _cache_key("shared:tables", database),
            producer,
            ttl_seconds=ttl_seconds,
            cache_empty=False,
        )
    return producer()


# The schema of the database's own tables; a plan omits it for an unqualified name.
_TABLE_SCHEMA = "iox"

# Table functions that read a cache; the plan names their scan "<function>()".
_CACHE_FUNCTIONS = ("last_cache", "distinct_cache")

# One SQL token by the engine's rules; a block comment can nest, so _tokens finds its end.
_TOKEN = re.compile(
    r"""(?P<space>\s+|--[^\n]*)
      | (?P<comment>/\*)
      | (?P<string>[eE]'(?:[^'\\]|\\.|'')*'?|'(?:[^']|'')*'?|\$(?P<tag>\w*)\$.*?\$(?P=tag)\$)
      | (?P<quoted>"(?:[^"]|"")*"?|`(?:[^`]|``)*`?)
      | (?P<word>\w+)
      | (?P<other>.)""",
    re.VERBOSE | re.DOTALL,
)
_TOKEN_KINDS = ("space", "comment", "string", "quoted", "word", "other")


def _tokens(sql: str) -> list[tuple[str, str, int, int]]:
    """The tokens of ``sql`` as ``(kind, text, start, end)``, without spaces and comments."""
    tokens, position = [], 0
    while position < len(sql):
        match = _TOKEN.match(sql, position)
        kind = next(name for name in _TOKEN_KINDS if match.group(name) is not None)
        end = match.end()
        if kind == "comment":
            depth = 1
            while depth and end < len(sql):
                if sql.startswith("/*", end):
                    depth, end = depth + 1, end + 2
                elif sql.startswith("*/", end):
                    depth, end = depth - 1, end + 2
                else:
                    end += 1
        elif kind != "space":
            tokens.append((kind, sql[position:end], position, end))
        position = end
    return tokens


def _first_arguments(sql: str, function: str) -> list[str]:
    """The text of the first argument of each call of the table function ``function`` in ``sql``."""
    tokens = _tokens(sql)
    arguments = []
    for index, (kind, text, _, _) in enumerate(tokens[:-1]):
        if kind != "word" or text != function or tokens[index + 1][1] != "(":
            continue
        # The argument ends at the first comma or closing parenthesis outside nested brackets.
        depth, begin = 0, tokens[index + 1][3]
        for kind, text, start, _ in tokens[index + 2 :]:
            if kind != "other":
                continue
            if text in ("(", "["):
                depth += 1
            elif text in (")", "]") and depth:
                depth -= 1
            elif text in (")", ",") and not depth:
                arguments.append(sql[begin:start])
                break
    return arguments


def _scanned_tables(plans: list) -> tuple[set[str], set[str]]:
    """The database tables and the system tables that the scans of ``plans`` read.

    Raises:
        ValueError: A plan is not the JSON that ``EXPLAIN FORMAT pgjson`` writes.
    """
    tables, system_tables = set(), set()
    try:
        for plan in plans:
            nodes = [entry["Plan"] for entry in json.loads(plan)]
            while nodes:
                node = nodes.pop()
                if node.get("Node Type") == "TableScan":
                    schema, name = node.get("Schema"), node["Relation Name"]
                    if schema in (None, _TABLE_SCHEMA):
                        tables.add(name)
                    else:
                        system_tables.add(f"{schema}.{name}")
                nodes.extend(node.get("Plans", []))
    except (AttributeError, KeyError, TypeError, ValueError) as error:
        raise ValueError(f"Cannot read the query plan: {type(error).__name__}: {error}") from error
    return tables, system_tables


def _cache_read_tables(influxdb3_local, sql: str, function: str, database: str | None) -> set[str]:
    """The tables behind the scan ``<function>()`` in the plan of ``sql``.

    The engine evaluates the first argument of each call: it accepts any
    constant string expression there, such as ``'cpu'`` or ``concat('c', 'pu')``.
    When no call names a table, the scan reads a table named ``<function>()``
    if the database has one.

    Raises:
        ValueError: Neither a call nor the database names the table; the
            message holds the last engine error, if any.
    """
    tables, error = set(), None
    for argument in _first_arguments(sql, function):
        query = f"SELECT arrow_cast((\n{argument}\n), 'Utf8') AS name"
        try:
            rows = _query(influxdb3_local, query, database=database)
        except Exception as caught:
            # Not a table function call, for example the column list of a CTE named like it.
            error = caught
            continue
        if rows and isinstance(rows[0].get("name"), str):
            tables.add(rows[0]["name"])
    if tables:
        return tables
    scan = f"{function}()"
    try:
        if scan in get_table_names(influxdb3_local, database=database, use_cache=False):
            return {scan}
    except Exception as caught:
        error = caught
    reason = f": {error}" if error is not None else ""
    raise ValueError(f"Cannot find the table the query reads through {scan}{reason}") from error


def get_query_tables(
    influxdb3_local,
    sql: str,
    args: dict | None = None,
    *,
    database: str | None = None,
) -> tuple[list[str], list[str]]:
    """Return the tables a query reads, from its logical plan.

    Runs ``EXPLAIN FORMAT pgjson <sql>``, which needs InfluxDB 3.4 or later;
    older versions cannot plan any query. A subquery, alias or CTE resolves to
    the tables it scans; a recursive CTE also comes back by its own name.
    ``cpu``, ``iox.cpu`` and ``public.iox.cpu`` are the same table ``cpu``.

    The plan does not name the table of a ``last_cache(...)`` or
    ``distinct_cache(...)`` read, so it is taken from the query text: the first
    argument of the call, evaluated by the engine with one more query per call.
    When the query reads through ``last_cache``, a ``last_cache`` call in a CTE
    that the query does not use is listed as well; the same holds for
    ``distinct_cache``. A table that is itself named ``last_cache()`` or
    ``distinct_cache()`` comes back by that name.

    Args:
        influxdb3_local: The plugin runtime API.
        sql: The query; it is planned, not run.
        args: The ``$name`` parameters of ``sql``; values must be strings, as
            for ``influxdb3_local.query``.
        database: The database to plan in; default the trigger's database.

    Returns:
        ``(tables, system_tables)``, each sorted and without repeats; both
        empty for a query without tables. ``tables`` holds the tables of the
        database by their catalog name, a dot included (a table named
        ``system.queries`` comes back here); ``system_tables`` holds the
        ``system`` and ``information_schema`` tables as ``schema.name``.

    Raises:
        ValueError: The query cannot be planned (bad syntax, an unknown table
            or column, a failed planner rule such as a type mismatch, or
            InfluxDB older than 3.4; the message holds the engine's error), the
            plan cannot be read, or the table of a cache read cannot be found.
    """
    try:
        rows = _query(influxdb3_local, f"EXPLAIN FORMAT pgjson {sql}", args, database)
    except Exception as error:
        raise ValueError(f"Cannot plan the query: {error}") from error
    plans = [row.get("plan") for row in rows if row.get("plan_type") == "logical_plan"]
    if not plans:
        # A failed planner rule does not raise: EXPLAIN ends with a row that holds its error.
        reason = "no plan returned"
        if rows:
            reason = f"{rows[-1].get('plan_type')}: {rows[-1].get('plan')}"
        raise ValueError(f"Cannot plan the query: {reason}")
    tables, system_tables = _scanned_tables(plans)
    for function in _CACHE_FUNCTIONS:
        scan = f"{function}()"
        if scan in tables:
            tables.discard(scan)
            tables |= _cache_read_tables(influxdb3_local, sql, function, database)
    return sorted(tables), sorted(system_tables)


def get_tag_names(
    influxdb3_local,
    table: str,
    *,
    database: str | None = None,
    use_cache: bool = True,
    ttl_seconds: int = 3600,
) -> list[str]:
    """Return tag column names of a table (``Dictionary(Int32, Utf8)`` columns)."""

    def producer() -> list[str]:
        query = (
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = $table AND data_type = $data_type"
        )
        rows = _query(
            influxdb3_local,
            query,
            {"table": table, "data_type": TAG_DATA_TYPE},
            database=database,
        )
        return [row["column_name"] for row in rows]

    if use_cache:
        return cached(
            influxdb3_local,
            _cache_key(f"shared:tags:{table}", database),
            producer,
            ttl_seconds=ttl_seconds,
            cache_empty=False,
        )
    return producer()


def get_field_names(
    influxdb3_local,
    table: str,
    *,
    numeric_only: bool = False,
    database: str | None = None,
    use_cache: bool = True,
    ttl_seconds: int = 3600,
) -> list[str]:
    """Return field column names of a table (excludes tags and ``time``).

    With ``numeric_only=True`` only integer/float columns are returned, and a
    table without numeric columns gives ``[]``. Raises ``ValueError`` when the
    catalog has no columns for the table at all, which is to say it does not
    exist: a table cannot exist without a field, so an empty catalog answer is
    never "no fields". :func:`get_tag_names` and :func:`get_table_names` return
    ``[]`` instead, since a table without tags and a database without tables
    are ordinary answers.
    """

    def producer() -> list[str]:
        query = (
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = $table"
        )
        rows = _query(influxdb3_local, query, {"table": table}, database=database)
        if not rows:
            raise ValueError(_not_found(table, database))
        names: list[str] = []
        for row in rows:
            name = row["column_name"]
            data_type = row.get("data_type", "")
            if name == "time" or data_type == TAG_DATA_TYPE:
                continue
            if numeric_only and data_type not in NUMERIC_TYPES:
                continue
            names.append(name)
        return names

    if use_cache:
        key = _cache_key(f"shared:fields:{table}:{int(numeric_only)}", database)
        return cached(
            influxdb3_local, key, producer, ttl_seconds=ttl_seconds, cache_empty=False
        )
    return producer()


def get_schema(
    influxdb3_local,
    table: str,
    *,
    exclude_time: bool = True,
    database: str | None = None,
    use_cache: bool = True,
    ttl_seconds: int | None = 3600,
    refresh: bool = False,
) -> dict:
    """Return ``{column_name: data_type}`` for a table.

    With ``exclude_time=False`` the ``time`` column is included. ``refresh=True``
    re-reads the catalog and replaces the cached entry, for callers that noticed
    a column the cache does not know.

    Raises ``ValueError`` when the catalog has no columns for the table, which
    is to say it does not exist. Nothing is cached then, so a table created
    later is seen on the next call, and a refresh that finds the table gone
    drops the entry it had.
    """

    def producer() -> dict:
        query = (
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = $table"
        )
        rows = _query(influxdb3_local, query, {"table": table}, database=database)
        columns = {
            row["column_name"]: row.get("data_type", "")
            for row in rows
            if not (exclude_time and row["column_name"] == "time")
        }
        if not columns:
            raise ValueError(_not_found(table, database))
        return columns

    if not use_cache:
        return producer()
    key = _cache_key(f"shared:schema:{table}:{int(exclude_time)}", database)
    try:
        return cached(
            influxdb3_local,
            key,
            producer,
            ttl_seconds=ttl_seconds,
            refresh=refresh,
            cache_empty=False,
        )
    except ValueError:
        influxdb3_local.cache.delete(key)
        raise


def get_line_schema(
    influxdb3_local,
    table: str,
    *,
    database: str | None = None,
    use_cache: bool = True,
    ttl_seconds: int | None = 3600,
    refresh: bool = False,
) -> dict:
    """Return ``{"tags": [name, ...], "fields": {name: line_type}}`` for a table.

    Splits :func:`get_schema` into the tag names and a map of field name to
    the :func:`write.add_field_with_type` type of that column, or ``None`` for
    a data type :data:`LINE_TYPES` does not know. Such a column is kept rather
    than dropped so a caller checking a row's keys against the schema can tell
    a known column of an odd type from one it has never seen, and refresh only
    for the latter. ``time`` is left out. An unknown table raises
    ``ValueError``, from :func:`get_schema`.
    ``refresh=True`` re-reads the catalog, for a caller that
    saw a column the cached schema does not know. The cache entry is the one
    :func:`get_schema` keeps, so a refresh through either is seen by both.
    """
    columns = get_schema(
        influxdb3_local,
        table,
        database=database,
        use_cache=use_cache,
        ttl_seconds=ttl_seconds,
        refresh=refresh,
    )
    return {
        "tags": [name for name, dt in columns.items() if dt == TAG_DATA_TYPE],
        "fields": {
            name: LINE_TYPES.get(dt)
            for name, dt in columns.items()
            if dt != TAG_DATA_TYPE
        },
    }


def query_window(
    influxdb3_local,
    table: str,
    *,
    start,
    end,
    columns: list[str] | None = None,
    database: str | None = None,
) -> list[dict]:
    """Run a basic ``time``-window query and return rows (``[]`` if none).

    ``start``/``end`` are passed as query parameters; provide values the engine
    accepts for ``time`` comparisons (e.g. RFC3339 strings).
    """
    selected = (
        ", ".join(_quote_identifier(column) for column in columns) if columns else "*"
    )
    query = (
        f"SELECT {selected} FROM {_quote_identifier(table)} "
        "WHERE time >= $start AND time < $end ORDER BY time"
    )
    rows = _query(
        influxdb3_local,
        query,
        {"start": start, "end": end},
        database=database,
    )
    return rows or []
