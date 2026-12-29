"""Tests for influxdata_plugin_utils.introspection."""

import json

import pytest

from influxdata_plugin_utils.introspection import (
    LINE_TYPES,
    NUMERIC_LINE_TYPES,
    NUMERIC_TYPES,
    TAG_DATA_TYPE,
    get_field_names,
    get_line_schema,
    get_query_tables,
    get_schema,
    get_table_names,
    get_tag_names,
    query_window,
)


class FakeCache:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    def get(self, key):
        return self.values.get(key)

    def put(self, key, value, ttl_seconds):
        self.values[key] = value
        self.ttls[key] = ttl_seconds

    def delete(self, key):
        self.ttls.pop(key, None)
        return self.values.pop(key, None) is not None


class FakeInfluxDB:
    def __init__(self, responder):
        self.cache = FakeCache()
        self.calls = []
        self._responder = responder

    def query(self, query, args=None, *, database=None):
        self.calls.append({"query": query, "args": args, "database": database})
        return self._responder(query, args, database)


def test_get_table_names_passes_database_and_separates_cache():
    def responder(query, args, database):
        return [
            {"table_name": f"{database}_cpu", "table_type": "BASE TABLE"},
            {"table_name": f"{database}_view", "table_type": "VIEW"},
        ]

    influxdb3_local = FakeInfluxDB(responder)

    assert get_table_names(influxdb3_local, database="db_a") == ["db_a_cpu"]
    assert get_table_names(influxdb3_local, database="db_a") == ["db_a_cpu"]
    assert get_table_names(influxdb3_local, database="db_b") == ["db_b_cpu"]

    assert [call["database"] for call in influxdb3_local.calls] == ["db_a", "db_b"]
    assert "shared:tables:database:db_a" in influxdb3_local.cache.values
    assert "shared:tables:database:db_b" in influxdb3_local.cache.values


def test_default_database_keeps_existing_table_cache_key():
    influxdb3_local = FakeInfluxDB(
        lambda query, args, database: [
            {"table_name": "cpu", "table_type": "BASE TABLE"}
        ]
    )

    assert get_table_names(influxdb3_local) == ["cpu"]

    assert influxdb3_local.calls[0]["database"] is None
    assert "shared:tables" in influxdb3_local.cache.values


def test_get_tag_names_passes_database_and_separates_cache():
    def responder(query, args, database):
        assert args == {
            "table": "cpu",
            "data_type": "Dictionary(Int32, Utf8)",
        }
        return [{"column_name": f"{database}_host"}]

    influxdb3_local = FakeInfluxDB(responder)

    assert get_tag_names(influxdb3_local, "cpu", database="db_a") == ["db_a_host"]
    assert get_tag_names(influxdb3_local, "cpu", database="db_b") == ["db_b_host"]

    assert [call["database"] for call in influxdb3_local.calls] == ["db_a", "db_b"]
    assert "shared:tags:cpu:database:db_a" in influxdb3_local.cache.values
    assert "shared:tags:cpu:database:db_b" in influxdb3_local.cache.values


def test_get_field_names_passes_database_and_separates_cache():
    def responder(query, args, database):
        assert args == {"table": "cpu"}
        return [
            {"column_name": "time", "data_type": "Timestamp"},
            {"column_name": "host", "data_type": "Dictionary(Int32, Utf8)"},
            {"column_name": f"{database}_usage", "data_type": "Float64"},
            {"column_name": f"{database}_state", "data_type": "Utf8"},
        ]

    influxdb3_local = FakeInfluxDB(responder)

    assert get_field_names(influxdb3_local, "cpu", database="db_a") == [
        "db_a_usage",
        "db_a_state",
    ]
    assert get_field_names(
        influxdb3_local, "cpu", numeric_only=True, database="db_b"
    ) == ["db_b_usage"]

    assert [call["database"] for call in influxdb3_local.calls] == ["db_a", "db_b"]
    assert "shared:fields:cpu:0:database:db_a" in influxdb3_local.cache.values
    assert "shared:fields:cpu:1:database:db_b" in influxdb3_local.cache.values


def test_query_window_passes_database():
    def responder(query, args, database):
        assert '"cpu"' in query
        assert '"usage"' in query
        assert args == {
            "start": "2026-01-01T00:00:00Z",
            "end": "2026-01-02T00:00:00Z",
        }
        assert database == "db_a"
        return [{"usage": 1.2}]

    influxdb3_local = FakeInfluxDB(responder)

    assert query_window(
        influxdb3_local,
        "cpu",
        start="2026-01-01T00:00:00Z",
        end="2026-01-02T00:00:00Z",
        columns=["usage"],
        database="db_a",
    ) == [{"usage": 1.2}]

    assert influxdb3_local.calls[0]["database"] == "db_a"


def test_get_schema_returns_column_types_and_leaves_time_out():
    def responder(query, args, database):
        return [
            {"column_name": "time", "data_type": "Timestamp(Nanosecond, None)"},
            {"column_name": "host", "data_type": "Dictionary(Int32, Utf8)"},
            {"column_name": "usage", "data_type": "Float64"},
        ]

    local = FakeInfluxDB(responder)
    assert get_schema(local, "cpu") == {
        "host": "Dictionary(Int32, Utf8)",
        "usage": "Float64",
    }
    assert "time" in get_schema(local, "cpu", exclude_time=False)


def test_a_schema_is_cached_until_a_caller_asks_for_a_re_read():
    """The recipe for "I just saw a column the cache does not know"."""
    columns = [[{"column_name": "usage", "data_type": "Float64"}]]

    def responder(query, args, database):
        return columns[-1]

    local = FakeInfluxDB(responder)
    assert get_schema(local, "cpu") == {"usage": "Float64"}

    columns.append(columns[-1] + [{"column_name": "temp", "data_type": "Float64"}])
    assert get_schema(local, "cpu") == {"usage": "Float64"}
    assert get_schema(local, "cpu", refresh=True) == {
        "usage": "Float64",
        "temp": "Float64",
    }


def test_a_missing_table_raises_and_is_asked_for_again_rather_than_remembered():
    columns = [[]]

    def responder(query, args, database):
        return columns[-1]

    local = FakeInfluxDB(responder)
    with pytest.raises(ValueError, match="Table 'cpu' not found"):
        get_schema(local, "cpu")
    assert local.cache.values == {}

    columns.append([{"column_name": "usage", "data_type": "Float64"}])
    assert get_schema(local, "cpu") == {"usage": "Float64"}


def test_a_table_dropped_between_reads_is_forgotten_on_refresh():
    columns = [[{"column_name": "usage", "data_type": "Float64"}]]
    local = FakeInfluxDB(lambda query, args, database: columns[-1])
    assert get_schema(local, "cpu") == {"usage": "Float64"}
    assert "shared:schema:cpu:1" in local.cache.values

    columns.append([])
    with pytest.raises(ValueError, match="Table 'cpu' not found"):
        get_schema(local, "cpu", refresh=True)
    assert "shared:schema:cpu:1" not in local.cache.values
    with pytest.raises(ValueError):
        get_schema(local, "cpu")  # no stale entry left to answer from


def test_get_field_names_raises_for_a_missing_table_but_not_for_no_numeric_fields():
    columns = [[]]
    local = FakeInfluxDB(lambda query, args, database: columns[-1])

    with pytest.raises(ValueError, match="Table 'cpu' not found"):
        get_field_names(local, "cpu")
    assert local.cache.values == {}

    columns.append(
        [
            {"column_name": "time", "data_type": "Timestamp(Nanosecond, None)"},
            {"column_name": "host", "data_type": "Dictionary(Int32, Utf8)"},
            {"column_name": "state", "data_type": "Utf8"},
        ]
    )
    assert get_field_names(local, "cpu") == ["state"]
    assert get_field_names(local, "cpu", numeric_only=True) == []


def test_get_tag_names_and_get_table_names_answer_empty_rather_than_raise():
    """A table without tags and a database without tables are ordinary."""
    local = FakeInfluxDB(lambda query, args, database: [])

    assert get_tag_names(local, "ghost") == []
    assert get_table_names(local) == []


def test_a_missing_table_names_its_database():
    local = FakeInfluxDB(lambda query, args, database: [])

    with pytest.raises(ValueError, match="Table 'cpu' not found in database 'db_a'"):
        get_schema(local, "cpu", database="db_a")


CPU_COLUMNS = [
    {"column_name": "time", "data_type": "Timestamp(Nanosecond, None)"},
    {"column_name": "host", "data_type": "Dictionary(Int32, Utf8)"},
    {"column_name": "region", "data_type": "Dictionary(Int32, Utf8)"},
    {"column_name": "usage", "data_type": "Float64"},
    {"column_name": "count", "data_type": "Int64"},
    {"column_name": "seq", "data_type": "UInt64"},
    {"column_name": "ok", "data_type": "Boolean"},
    {"column_name": "state", "data_type": "Utf8"},
    {"column_name": "odd", "data_type": "Decimal128(10, 2)"},
]


def test_get_line_schema_splits_tags_from_typed_fields_and_leaves_time_out():
    local = FakeInfluxDB(lambda query, args, database: CPU_COLUMNS)

    assert get_line_schema(local, "cpu") == {
        "tags": ["host", "region"],
        "fields": {
            "usage": "float",
            "count": "int",
            "seq": "uint",
            "ok": "bool",
            "state": "string",
            "odd": None,
        },
    }


def test_get_line_schema_of_an_unknown_table_raises_and_is_asked_again():
    columns = [[]]
    local = FakeInfluxDB(lambda query, args, database: columns[-1])

    with pytest.raises(ValueError, match="Table 'ghost' not found"):
        get_line_schema(local, "ghost")

    columns.append(CPU_COLUMNS[:2])
    assert get_line_schema(local, "ghost") == {"tags": ["host"], "fields": {}}
    assert len(local.calls) == 2


def test_get_line_schema_shares_the_get_schema_entry_and_its_refresh():
    columns = [CPU_COLUMNS[:4]]
    local = FakeInfluxDB(lambda query, args, database: columns[-1])

    assert get_line_schema(local, "cpu")["fields"] == {"usage": "float"}

    columns.append(CPU_COLUMNS[:5])
    # still the cached answer, through either helper
    assert get_line_schema(local, "cpu")["fields"] == {"usage": "float"}
    assert get_schema(local, "cpu") == {
        "host": TAG_DATA_TYPE,
        "region": TAG_DATA_TYPE,
        "usage": "Float64",
    }

    assert get_line_schema(local, "cpu", refresh=True)["fields"] == {
        "usage": "float",
        "count": "int",
    }
    assert "count" in get_schema(local, "cpu")
    assert len(local.calls) == 2
    assert local.cache.ttls["shared:schema:cpu:1"] == 3600


def test_get_line_schema_passes_database_and_can_skip_the_cache():
    local = FakeInfluxDB(lambda query, args, database: CPU_COLUMNS[:3])

    get_line_schema(local, "cpu", database="db_a", use_cache=False)
    get_line_schema(local, "cpu", database="db_a", use_cache=False)

    assert [call["database"] for call in local.calls] == ["db_a", "db_a"]
    assert local.cache.values == {}


def test_the_catalog_constants_agree_with_each_other():
    assert TAG_DATA_TYPE == "Dictionary(Int32, Utf8)"
    assert TAG_DATA_TYPE not in LINE_TYPES
    assert NUMERIC_TYPES == {"Int64", "UInt64", "Float64", "Int32", "Float32"}
    assert NUMERIC_TYPES <= set(LINE_TYPES)
    assert {LINE_TYPES[name] for name in NUMERIC_TYPES} == {"int", "uint", "float"}
    assert NUMERIC_LINE_TYPES == {"int", "uint", "float"}
    assert set(LINE_TYPES.values()) == {"int", "uint", "float", "bool", "string"}


def test_line_types_cannot_be_changed_by_a_caller():
    with pytest.raises(TypeError):
        LINE_TYPES["Int64"] = "float"


def scan(name, **qualifiers):
    """A TableScan node as EXPLAIN FORMAT pgjson writes it."""
    return {"Node Type": "TableScan", "Plans": [], "Relation Name": name, **qualifiers}


def node(node_type, *children, **attributes):
    return {"Node Type": node_type, "Plans": list(children), **attributes}


def recursive_cte(alias, *scans, column_list=False):
    """The plan of a recursive CTE; a column list adds a Projection under the alias."""
    query = node("RecursiveQuery", node("Projection"), *scans)
    if column_list:
        query = node("Projection", query)
    return node("Subquery", query, Alias=alias)


def engine(plan, tables=(), system_views=()):
    """An engine that plans ``plan`` and lists ``tables`` and ``system_views``."""
    catalog = [("system", "queries", "BASE TABLE")]
    catalog += [("information_schema", "tables", "VIEW")]
    catalog += [("iox", name, "BASE TABLE") for name in tables]
    catalog += [("system", name, "VIEW") for name in system_views]

    def responder(query, args, database):
        if query.startswith("EXPLAIN"):
            return [
                {"plan_type": "logical_plan", "plan": json.dumps(plan, indent=2)},
                {"plan_type": "physical_plan", "plan": "not json"},
            ]
        assert query == "SHOW TABLES"
        return [
            {"table_schema": schema, "table_name": name, "table_type": table_type}
            for schema, name, table_type in catalog
        ]

    return FakeInfluxDB(responder)


PLAN = [
    {
        "Plan": node(
            "Union",
            node(
                "Inner Join",
                node("Subquery", scan("cpu", Catalog="public", Schema="iox")),
                scan("cpu", Schema="iox"),
            ),
            node("Subquery", scan("iox.cpu")),
            scan("x, fetch=5"),
            scan("queries", Schema="system"),
            scan("system.queries"),
            scan("tables", Schema="information_schema"),
        )
    },
    {"Plan": scan("my table")},
]
TABLES = ["cpu", "iox.cpu", "my table", "system.queries", "x, fetch=5"]


def test_get_query_tables_reads_the_tables_from_the_logical_plan():
    assert get_query_tables(engine(PLAN, tables=TABLES), "SELECT 1") == (
        TABLES,
        ["information_schema.tables", "system.queries"],
    )


VIEW = "processing_engine_logs"


def test_get_query_tables_classifies_every_scan_by_the_catalog():
    plan = [
        {
            "Plan": node(
                "Union",
                node("Subquery", node("Projection", scan(VIEW)), Alias=VIEW),
                scan("generate_series()"),
                scan("range()"),
                scan("logs"),
                # Only a view of the schema "system" is scanned without the schema.
                scan("queries"),
                scan("tables"),
                recursive_cte("mem", scan("mem"), scan("mem", Schema="iox")),
                node("Subquery", recursive_cte("R", scan("r"), column_list=True)),
                recursive_cte("foo.bar", scan("bar", Schema="foo")),
                recursive_cte("a.b.c", scan("c", Schema="b", Catalog="a")),
                # The engine reads the names of information_schema in lower case.
                recursive_cte(
                    "information_schema.tables",
                    scan("TABLES", Schema="information_schema"),
                ),
            )
        }
    ]
    tables = ["range()", "logs", "mem", "queries", "tables"]
    local = engine(plan, tables=tables, system_views=[VIEW, "logs"])

    # A scan the catalog lists is reported, whatever else has its name.
    assert get_query_tables(local, "SELECT 1", database="db") == (
        ["logs", "mem", "queries", "range()", "tables"],
        ["information_schema.tables", "system.logs", f"system.{VIEW}"],
    )
    show_tables = {"query": "SHOW TABLES", "args": None, "database": "db"}
    assert local.calls[1:] == [show_tables]


@pytest.mark.parametrize(
    "unknown_scan, name",
    [
        (scan("new_function()"), r"new_function\(\)"),
        (scan("tmp_table"), "tmp_table"),
        (scan("t", Schema="other"), "other.t"),
        # A recursive CTE does not explain a scan in a schema of the catalog.
        (
            recursive_cte("system.hidden", scan("hidden", Schema="system")),
            "system.hidden",
        ),
    ],
)
def test_get_query_tables_refuses_a_scan_it_cannot_explain(unknown_scan, name):
    local = engine([{"Plan": unknown_scan}])

    with pytest.raises(ValueError, match=f"^Cannot tell what the scan {name} reads"):
        get_query_tables(local, "SELECT * FROM new_function('cpu')")


@pytest.mark.parametrize(
    "plan, sql, tables",
    [
        (scan("tag_values()"), "SELECT * FROM tag_values('cpu')", ["cpu"]),
        (scan("generate_series()"), "SELECT * FROM generate_series(1, 3)", []),
        # The scan of a LATERAL call has no parentheses; the name is in any case.
        (scan("last_cache"), "SELECT * FROM LATERAL LAST_CACHE('cpu')", ["cpu"]),
        # InfluxDB before 3.5 names the scan of every table function "tmp_table".
        (
            scan("tmp_table"),
            "SELECT 1 FROM distinct_cache('cpu'), last_cache('mem')",
            ["cpu", "mem"],
        ),
        (scan("tmp_table"), "SELECT cpu_host_last_cache FROM range(3)", []),
        # A recursive CTE named like the scan does not hide the call.
        (
            recursive_cte("tmp_table", scan("tmp_table")),
            "WITH RECURSIVE tmp_table AS (...) SELECT 1 FROM last_cache('cpu')",
            ["cpu"],
        ),
    ],
)
def test_get_query_tables_reads_the_scan_of_a_table_function(plan, sql, tables):
    assert get_query_tables(engine([{"Plan": plan}]), sql) == (tables, [])


CACHE_PLAN = [
    {
        "Plan": node(
            "Inner Join",
            scan("last_cache()"),
            scan("distinct_cache()"),
            scan("mem", Schema="iox"),
        )
    }
]
LAST_CACHE_PLAN = [{"Plan": scan("last_cache()")}]


def test_get_query_tables_names_the_table_behind_a_cache_read_from_the_call():
    # A longer name is no mention; a call in a comment counts.
    sql = """SELECT last_cache_hits FROM last_cache
( 'cpu' , 'cpu_host_last_cache' ) AS l
JOIN distinct_cache\N{NO-BREAK SPACE}('mem') AS d USING (host)
-- distinct_cache('note')"""

    expected = (["cpu", "mem", "note"], [])
    assert get_query_tables(engine(CACHE_PLAN, tables=["mem"]), sql) == expected


@pytest.mark.parametrize(
    "sql",
    [
        # The engine runs each of these as a read of the table "cpu".
        "SELECT 1 FROM last_cache(concat('c', 'pu'))",
        "SELECT 1 FROM last_cache /* c */ ('cpu')",
        "SELECT 1 FROM last_cache PARTITION (p) ('cpu') -- last_cache('x')",
        "SELECT 1 FROM last_cache.x('cpu') JOIN last_cache('mem') ON true",
        """SELECT 1 FROM LATERAL "last_cache"('cpu')""",
        # A quote in the name, a third argument and the name alone are refused too.
        "SELECT 1 FROM last_cache('o''cpu')",
        "SELECT 1 FROM last_cache('cpu', 'a', 'b')",
        "-- rows of last_cache\nSELECT 1 FROM last_cache('cpu')",
    ],
)
def test_get_query_tables_refuses_a_mention_that_is_not_a_plain_call(sql):
    message = r"^Cannot read last_cache at offset \d+: the query reads through"

    with pytest.raises(ValueError, match=message):
        get_query_tables(engine(LAST_CACHE_PLAN), sql)


def test_get_query_tables_lists_a_table_named_like_a_cache_scan():
    local = engine(LAST_CACHE_PLAN, tables=["last_cache()"])

    expected = (["cpu", "last_cache()"], [])
    assert get_query_tables(local, "SELECT * FROM last_cache('cpu')") == expected


def test_get_query_tables_refuses_a_cache_read_whose_table_it_cannot_find():
    message = r"^Cannot find the table the query reads through last_cache\(\)$"

    with pytest.raises(ValueError, match=message):
        get_query_tables(engine(LAST_CACHE_PLAN), "SELECT cpu_host_last_cache FROM t")


@pytest.mark.parametrize(
    "plan, error",
    [
        ("not json", "JSONDecodeError"),
        (json.dumps([{"Node": {}}]), "KeyError: 'Plan'"),
        (json.dumps([{"Plan": node("TableScan")}]), "KeyError: 'Relation Name'"),
        (json.dumps([{"Plan": scan(None, Schema="iox")}]), "TypeError"),
        (json.dumps([{"Plan": "TableScan"}]), "AttributeError"),
        (None, "TypeError"),
        ("[" * 100_000, "RecursionError"),
    ],
)
def test_get_query_tables_refuses_a_plan_it_cannot_read(plan, error):
    rows = [{"plan_type": "logical_plan", "plan": plan}]
    local = FakeInfluxDB(lambda query, args, database: rows)

    with pytest.raises(ValueError, match=f"^Cannot read the query plan: {error}"):
        get_query_tables(local, "SELECT * FROM cpu")


def test_get_query_tables_explains_the_query_with_its_arguments_and_database():
    plan = json.dumps([{"Plan": node("EmptyRelation")}])
    local = FakeInfluxDB(
        lambda query, args, database: [{"plan_type": "logical_plan", "plan": plan}]
    )
    sql = "SELECT * FROM t WHERE time >= $s"

    assert get_query_tables(local, sql, {"s": "x"}, database="db") == ([], [])
    assert get_query_tables(local, "SELECT 1") == ([], [])

    explain = "EXPLAIN FORMAT pgjson "
    assert local.calls == [
        {"query": explain + sql, "args": {"s": "x"}, "database": "db"},
        {"query": explain + "SELECT 1", "args": None, "database": None},
    ]


@pytest.mark.parametrize(
    "failing_query, problem",
    [
        ("EXPLAIN", "Cannot plan the query"),
        ("SHOW TABLES", "Cannot list the tables of the database"),
    ],
)
def test_get_query_tables_turns_an_engine_error_into_a_value_error(
    failing_query, problem
):
    engine_error = RuntimeError("table 'nope' not found")
    plan = json.dumps([{"Plan": scan("nope")}])

    def responder(query, args, database):
        if query.startswith(failing_query):
            raise engine_error
        return [{"plan_type": "logical_plan", "plan": plan}]

    with pytest.raises(ValueError, match=f"^{problem}: {engine_error}$") as caught:
        get_query_tables(FakeInfluxDB(responder), "SELECT * FROM nope")
    assert caught.value.__cause__ is engine_error


FAILED_RULE = "logical_plan after type_coercion"


@pytest.mark.parametrize(
    "rows, reason",
    [
        (
            [
                {"plan_type": "initial_logical_plan", "plan": "Filter: time > true"},
                {"plan_type": FAILED_RULE, "plan": "Error during planning: no type"},
            ],
            f"{FAILED_RULE}: Error during planning: no type",
        ),
        ([], "no plan returned"),
    ],
)
def test_get_query_tables_refuses_a_query_without_a_logical_plan(rows, reason):
    local = FakeInfluxDB(lambda query, args, database: rows)

    with pytest.raises(ValueError, match=f"^Cannot plan the query: {reason}$"):
        get_query_tables(local, "SELECT * FROM cpu WHERE time > true")
