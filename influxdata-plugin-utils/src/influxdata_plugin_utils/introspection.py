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

# The schema of the system tables; a plan scans its views without the schema.
_SYSTEM_SCHEMA = "system"

# The engine looks up the tables of this schema in lower case.
_INFORMATION_SCHEMA = "information_schema"

# Table functions that read the table their first argument names.
_READING_FUNCTIONS = ("last_cache", "distinct_cache", "tag_values")

# Table functions that read no table.
_OTHER_FUNCTIONS = ("generate_series", "range")

# InfluxDB before 3.5 gives the scan of every table function this name.
_UNNAMED_FUNCTION_SCAN = "tmp_table"

_UNKNOWN_SCAN = (
    "Cannot tell what the scan {scan} reads: it is not a table or a view of the "
    "database, and not a table function that get_query_tables knows"
)
_UNREADABLE_MENTION = (
    "Cannot read {function} at offset {offset}: the query reads through a table "
    "function, so every mention of {function} in its text must be a call with one "
    "or two plain string literals, such as {function}('cpu')"
)

# The only arguments a call may have: ('table') or ('table', 'cache').
_CALL_ARGUMENTS = re.compile(r"\s*\(\s*'([^']*)'\s*(?:,\s*'[^']*'\s*)?\)")


def _called_tables(sql: str, function: str) -> set[str]:
    """The tables named by the calls of the table function ``function`` in ``sql``.

    Every mention of the name counts on its own, in any letter case and inside
    comments and strings too, so no call that the engine runs is missed.

    Raises:
        ValueError: A mention is not a call with one or two plain string literals.
    """
    # Next to these characters the name is a part of a longer identifier.
    mentions = rf"(?<![A-Za-z_]){function}(?![A-Za-z0-9_$#@])"
    tables = set()
    for mention in re.finditer(mentions, sql, re.IGNORECASE):
        call = _CALL_ARGUMENTS.match(sql, mention.end())
        if call is None:
            raise ValueError(
                _UNREADABLE_MENTION.format(function=function, offset=mention.start())
            )
        tables.add(call.group(1))
    return tables


def _scan_functions(sql: str, scan: str) -> list[str]:
    """The known table functions that can be behind the unqualified scan ``scan``.

    The scan of a function is ``<name>()``, or ``<name>`` for a ``LATERAL`` call.
    """
    known = _READING_FUNCTIONS + _OTHER_FUNCTIONS
    if scan == _UNNAMED_FUNCTION_SCAN:
        # The scan does not say which function it is, but the text has to mention it.
        return [name for name in known if re.search(name, sql, re.IGNORECASE)]
    function = scan.removesuffix("()")
    return [function] if function in known else []


def _scanned_tables(plans: list) -> tuple[set[tuple], set[str]]:
    """The scans of ``plans`` and the names of the recursive CTEs in them.

    A scan is ``(schema, name, full_name)``. ``schema`` is None when the query
    did not qualify the name. ``full_name`` is the dotted name, case-folded; a
    recursive CTE scans its own rows under its name in that form.

    Raises:
        ValueError: A plan is not the JSON that ``EXPLAIN FORMAT pgjson`` writes.
    """
    scans, recursive_ctes = set(), set()
    try:
        for plan in plans:
            nodes = [(entry["Plan"], "") for entry in json.loads(plan)]
            while nodes:
                node, alias = nodes.pop()
                node_type = node.get("Node Type")
                if node_type == "TableScan":
                    schema, name = node.get("Schema"), node["Relation Name"]
                    if not isinstance(name, str):
                        raise TypeError("a relation name is not a string")
                    parts = [node.get("Catalog"), schema, name]
                    full_name = ".".join(part for part in parts if part is not None)
                    scans.add((schema, name, full_name.casefold()))
                elif node_type == "Subquery":
                    alias = node.get("Alias", "")
                elif node_type == "RecursiveQuery":
                    recursive_ctes.add(alias.casefold())
                nodes.extend((child, alias) for child in node.get("Plans", []))
    except (AttributeError, KeyError, RecursionError, TypeError, ValueError) as error:
        reason = f"{type(error).__name__}: {error}"
        raise ValueError(f"Cannot read the query plan: {reason}") from error
    return scans, recursive_ctes


def _catalog_names(
    influxdb3_local, database: str | None
) -> tuple[set[tuple], set[str]]:
    """The ``(schema, name)`` pairs of ``SHOW TABLES`` and the system view names.

    Raises:
        ValueError: The catalog cannot be read.
    """
    listed, system_views = set(), set()
    try:
        for row in _query(influxdb3_local, "SHOW TABLES", database=database):
            schema, name = row.get("table_schema"), row.get("table_name")
            listed.add((schema, name))
            if schema == _SYSTEM_SCHEMA and row.get("table_type") == "VIEW":
                system_views.add(name)
    except Exception as error:
        raise ValueError(f"Cannot list the tables of the database: {error}") from error
    return listed, system_views


def get_query_tables(
    influxdb3_local,
    sql: str,
    args: dict | None = None,
    *,
    database: str | None = None,
) -> tuple[list[str], list[str]]:
    """Return the tables a query reads, from its logical plan.

    Plans the query with ``EXPLAIN FORMAT pgjson <sql>`` (InfluxDB 3.4 or
    later) and checks every scanned name with one ``SHOW TABLES`` query; the
    query itself is not run. A subquery, alias or CTE resolves to the tables it
    scans. ``cpu``, ``iox.cpu`` and ``public.iox.cpu`` are the same table
    ``cpu``.

    The table functions ``generate_series`` and ``range`` and a recursive CTE
    are not tables, and the view ``system.processing_engine_logs`` is a system
    table. The plan names all of them like tables, so the answer can hold
    more than the query reads. A table of the database is listed when it is
    named like a recursive CTE of the query, like a system view, or like the
    scan of a table function that the query calls: ``range()``, ``range`` for
    a ``LATERAL`` call, ``tmp_table`` on InfluxDB before 3.5. The system view
    is listed when a table or a recursive CTE of the query has its name. The
    plan writes the name of a recursive CTE in lower case and splits it at
    its dots: ``"iox.cpu"`` lists ``cpu``, ``"system.queries"`` lists
    ``system.queries``, and such a name that the catalog does not list raises
    ``ValueError``.

    The plan does not name the table that ``last_cache(...)``,
    ``distinct_cache(...)`` or ``tag_values(...)`` reads, so it is taken from
    the query text. When the query reads through one of these functions,
    every mention of the function's name in the text must be a call with one
    or two plain string literals, ``last_cache('cpu')`` or
    ``last_cache('cpu', 'my_cache')``; the first literal is listed as a table.
    A mention in a comment or a string counts too. Any other mention raises
    ``ValueError``: a call written another way (an expression or a comment
    inside it, a quote in the table name, a quoted function name, a dot after
    the name), or the name used as a table, a CTE, an alias or a word of a
    comment. A name is not a mention only when an ASCII letter or ``_`` stands
    right before it, or an ASCII letter, a digit or one of ``_ $ # @`` right
    after it, as in ``cpu_host_last_cache``. All of this also applies to a
    query that reads a table named ``tmp_table`` and, on InfluxDB before 3.5,
    to a query that calls any table function.

    The answer holds for the given ``args`` at the time of the call: the
    optimizer leaves out a table whose rows a constant condition rules out,
    such as ``WHERE $src = 'cpu'`` for another ``src``, ``WHERE false``,
    ``LIMIT 0`` or a time bound that ``now()`` has not reached. Check the
    query on every run, with the arguments of that run. Only planning is
    checked: a query that passes can still fail when it runs.

    Args:
        influxdb3_local: The plugin runtime API.
        sql: The query. ``EXPLAIN <query>`` is refused by the engine, and
            ``EXPLAIN ANALYZE <query>`` is planned like ``<query>``.
        args: The ``$name`` parameters of ``sql``; values must be strings, as
            for ``influxdb3_local.query``.
        database: The database to plan in; default the trigger's database.

    Returns:
        ``(tables, system_tables)``, each sorted and without repeats; both
        empty for a query that reads no table, ``DESCRIBE`` included.
        ``tables`` holds the tables of the database by their catalog name, a
        dot included (a table named ``system.queries`` comes back here);
        ``system_tables`` holds the ``system`` and ``information_schema``
        tables as ``schema.name``, spelled as the catalog lists them
        (``information_schema."TABLES"`` is ``information_schema.tables``).

    Raises:
        ValueError: One of these happened; the message says which.

            - The query cannot be planned: bad syntax, an unknown table or
              column, a failed planner rule such as a type mismatch, or
              InfluxDB older than 3.4. The message holds the engine's error.
            - The plan or the catalog cannot be read.
            - A scan is not a table, a system view, a recursive CTE or one of
              the five table functions named above.
            - The query reads through ``last_cache``, ``distinct_cache`` or
              ``tag_values`` and a mention of the function is not such a
              call, or no call names a table.
    """
    try:
        rows = _query(influxdb3_local, f"EXPLAIN FORMAT pgjson {sql}", args, database)
    except Exception as error:
        raise ValueError(f"Cannot plan the query: {error}") from error
    plans = [row.get("plan") for row in rows if row.get("plan_type") == "logical_plan"]
    if not plans:
        # A failed planner rule does not raise: the last EXPLAIN row holds its error.
        reason = "no plan returned"
        if rows:
            reason = f"{rows[-1].get('plan_type')}: {rows[-1].get('plan')}"
        raise ValueError(f"Cannot plan the query: {reason}")
    scans, recursive_ctes = _scanned_tables(plans)
    if not scans:
        return [], []
    listed, system_views = _catalog_names(influxdb3_local, database)
    schemas = {schema for schema, _ in listed}
    tables, system_tables = set(), set()
    for schema, name, full_name in sorted(scans, key=lambda scan: scan[2]):
        if schema is not None:
            if schema == _INFORMATION_SCHEMA:
                name = name.lower()
            if (schema, name) in listed:
                if schema == _TABLE_SCHEMA:
                    tables.add(name)
                else:
                    system_tables.add(f"{schema}.{name}")
            # A recursive CTE explains a scan only outside the schemas of the catalog.
            elif schema in schemas or full_name not in recursive_ctes:
                raise ValueError(_UNKNOWN_SCAN.format(scan=f"{schema}.{name}"))
            continue
        is_table, is_view = (_TABLE_SCHEMA, name) in listed, name in system_views
        if is_table:
            tables.add(name)
        if is_view:
            system_tables.add(f"{_SYSTEM_SCHEMA}.{name}")
        functions = _scan_functions(sql, name)
        called_tables = set()
        for function in functions:
            if function in _READING_FUNCTIONS:
                called_tables |= _called_tables(sql, function)
        tables |= called_tables
        if is_table or is_view or called_tables or full_name in recursive_ctes:
            continue
        # What is left has to be the scan of a table function that reads no table.
        if not functions:
            raise ValueError(_UNKNOWN_SCAN.format(scan=name))
        if not set(functions) & set(_OTHER_FUNCTIONS):
            raise ValueError(f"Cannot find the table the query reads through {name}")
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
