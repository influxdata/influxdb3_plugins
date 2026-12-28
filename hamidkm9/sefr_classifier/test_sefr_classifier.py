import importlib.util
import json
import random
from pathlib import Path

import pytest

PLUGIN_PATH = Path(__file__).with_name("sefr_classifier.py")
spec = importlib.util.spec_from_file_location("sefr_classifier", PLUGIN_PATH)
plugin = importlib.util.module_from_spec(spec)
spec.loader.exec_module(plugin)


class FakeCache:
    def __init__(self):
        self.store = {}
        self.ttl = {}

    def get(self, key, default=None, use_global=False):
        assert not use_global
        return self.store.get(key, default)

    def put(self, key, value, ttl=None, use_global=False):
        assert not use_global
        self.store[key] = value
        self.ttl[key] = ttl


class FakeLineBuilder:
    def __init__(self, measurement):
        self.measurement = measurement
        self.tags = {}
        self.fields = {}
        self.time = None

    def tag(self, key, value):
        self.tags[key] = value
        return self

    def string_field(self, key, value):
        self.fields[key] = value
        return self

    def int64_field(self, key, value):
        self.fields[key] = int(value)
        return self

    def float64_field(self, key, value):
        self.fields[key] = float(value)
        return self

    def time_ns(self, value):
        self.time = value
        return self

    def build(self):
        return f"{self.measurement} {self.fields}"


def sql_string(value):
    """CAST(value AS VARCHAR) as the engine does it: booleans become true/false."""
    return str(value).lower() if isinstance(value, bool) else str(value)


def cast_label(rows, label):
    return [{**r, label: sql_string(r[label])} if label in r else r for r in rows]


class FakeInflux:
    """Answers the plugin's queries from in-memory rows.

    rows are training rows; recent marks which ones fall in the newest fifth of
    the window. schema maps table to {column: data type}.
    """

    def __init__(self, rows=(), recent=(), schema=None, models=(), fail_writes=False):
        self.rows = list(rows)
        self.recent = set(recent)
        self.schema = dict(schema or {})
        if models:
            self.schema[plugin.MODEL_TABLE] = {
                "model": plugin.TAG_TYPE,
                "model_json": "Utf8",
            }
        self.models = list(models)
        self.fail_writes = fail_writes
        self.cache = FakeCache()
        self.written = []
        self.queries = []
        self.logs = []

    def query(self, sql, params=None):
        self.queries.append((sql, params))
        if "information_schema" in sql:
            return [
                {"column_name": c, "data_type": t}
                for c, t in self.schema.get(params["table"], {}).items()
            ]
        if f'FROM "{plugin.MODEL_TABLE}"' in sql:
            found = [m for name, m in self.models if name == params["model"]]
            return [{"model_json": json.dumps(found[-1])}] if found else []
        features, label = self.query_columns
        rows = self.rows
        if f'CAST("{label}" AS VARCHAR)' in sql:
            rows = cast_label(rows, label)
        if "GROUP BY" in sql:
            older = [r for i, r in enumerate(rows) if i not in self.recent]
            newer = [r for i, r in enumerate(rows) if i in self.recent]
            out = []
            for flag, part in ((0, older), (1, newer)):
                for c, s in plugin.stats_from_rows(part, features, label).items():
                    row = {"label": c, "recent": flag, "n": s["n"]}
                    for j in range(len(features)):
                        row[f"s{j}"] = s["sum"][j]
                        row[f"lo{j}"] = s["min"][j]
                        row[f"hi{j}"] = s["max"][j]
                    out.append(row)
            return out
        return [r for i, r in enumerate(rows) if i in self.recent]

    def write_sync(self, line, no_sync=False):
        if self.fail_writes:
            raise RuntimeError("write rejected")
        self.written += line.lines if isinstance(line, plugin.BatchLines) else [line]

    def info(self, msg):
        self.logs.append(("info", msg))

    def warn(self, msg):
        self.logs.append(("warn", msg))

    def error(self, msg):
        self.logs.append(("error", msg))


@pytest.fixture(autouse=True)
def line_builder(monkeypatch):
    monkeypatch.setattr(plugin, "LineBuilder", FakeLineBuilder, raising=False)


# Scaled to [0, 1], class "off" is {0, 0} and {0, 1}, class "on" is {1, 0} and {1, 1}.
# So p = [1, 0.5], n = [0, 0.5], w = [1, 0], the scores are 0, 0, 1, 1 and b = 0.5.
HAND_ROWS = [
    {"a": 2.0, "b": 10.0, "state": "off"},
    {"a": 2.0, "b": 20.0, "state": "off"},
    {"a": 4.0, "b": 10.0, "state": "on"},
    {"a": 4.0, "b": 20.0, "state": "on"},
]
PUMP_SCHEMA = {
    "pump": {
        "a": "Float64",
        "b": "Int64",
        "state": plugin.TAG_TYPE,
        "machine": plugin.TAG_TYPE,
        "note": "Utf8",
        "time": "Timestamp(Nanosecond, None)",
    }
}
TRAIN_ARGS = {"table": "pump", "features": "a b", "label": "state", "window": "7d"}


def pump(rows=HAND_ROWS, recent=(), **kwargs):
    influx = FakeInflux(rows, recent, PUMP_SCHEMA, **kwargs)
    influx.query_columns = (["a", "b"], "state")
    return influx


def test_weights_match_the_hand_computed_example():
    model = plugin.train_sefr(HAND_ROWS, ["a", "b"], "state")
    assert model["classes"] == ["off", "on"]
    assert model["weights"] == [[1.0, 0.0]]
    assert model["bias"] == [0.5]
    assert plugin.predict_sefr(model, [4.0, 15.0]) == ("on", 0.5)
    assert plugin.predict_sefr(model, [2.0, 15.0]) == ("off", -0.5)


def test_merged_stats_give_the_same_model_as_all_rows():
    rng = random.Random(1)
    rows = [
        {"a": rng.gauss(c, 1), "b": rng.gauss(-c, 2), "s": str(c)}
        for c in (0, 1, 2)
        for _ in range(30)
    ]
    whole = plugin.train_sefr(rows, ["a", "b"], "s")
    halves = plugin.merge_class_stats(
        plugin.stats_from_rows(rows[::2], ["a", "b"], "s"),
        plugin.stats_from_rows(rows[1::2], ["a", "b"], "s"),
    )
    merged = plugin.model_from_stats(halves, ["a", "b"])
    for w_merged, w_whole in zip(merged["weights"], whole["weights"]):
        assert w_merged == pytest.approx(w_whole)
    for key in ("bias", "min", "range"):
        assert merged[key] == pytest.approx(whole[key])


def test_three_classes_one_vs_rest():
    rows = []
    for label, (cx, cy) in {"idle": (0, 0), "run": (10, 0), "fault": (0, 10)}.items():
        rows += [
            {"x": cx + dx, "y": cy + dy, "s": label}
            for dx, dy in [(0, 0), (1, 0), (0, 1)]
        ]
    model = plugin.train_sefr(rows, ["x", "y"], "s")
    assert len(model["weights"]) == 3
    assert plugin.predict_sefr(model, [0.5, 0.5])[0] == "idle"
    assert plugin.predict_sefr(model, [10.5, 0.5])[0] == "run"
    assert plugin.predict_sefr(model, [0.5, 10.5])[0] == "fault"


def test_rows_with_missing_values_are_skipped():
    rows = [
        *HAND_ROWS,
        {"a": None, "b": 1.0, "state": "on"},
        {"a": 1.0, "b": 1.0, "state": ""},
    ]
    assert plugin.train_sefr(rows, ["a", "b"], "state")["samples"] == 4


def test_a_constant_feature_gets_weight_zero():
    # 0.1 has no exact binary form, so its mean is not exactly its minimum, and
    # without the special case the weight of b came from rounding errors.
    rows = [{**r, "b": 0.1} for r in HAND_ROWS * 3]
    model = plugin.train_sefr(rows, ["a", "b"], "state")
    assert model["weights"] == [[1.0, 0.0]]
    assert model["constant"] == ["b"]
    # A later change of the constant feature does not move the score.
    assert plugin.predict_sefr(model, [4.0, 0.1]) == plugin.predict_sefr(
        model, [4.0, 55.0]
    )

    influx = FakeInflux(rows, (), PUMP_SCHEMA)
    influx.query_columns = (["a", "b"], "state")
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)
    assert "Features ['b'] are constant" in influx.logs[-1][1]


def test_weights_stay_between_minus_one_and_one():
    # The mean of three 0.7s rounds to just below 0.7, the minimum of the feature.
    rows = [{"a": 0.7, "s": "low"}] * 3 + [
        {"a": 0.9, "s": "high"},
        {"a": 0.8, "s": "high"},
    ]
    assert plugin.train_sefr(rows, ["a"], "s")["weights"] == [[-1.0]]


def test_one_class_is_rejected():
    with pytest.raises(ValueError):
        plugin.train_sefr(HAND_ROWS[:2], ["a", "b"], "state")


def test_training_uses_one_aggregate_query_and_stores_the_model():
    influx = pump()
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)

    sql = next(q for q, _ in influx.queries if "GROUP BY" in q)
    assert 'FROM "pump"' in sql and 'max("b")' in sql
    # Sums of integer columns must not overflow.
    assert 'sum(CAST("a" AS DOUBLE))' in sql and 'sum(CAST("b" AS DOUBLE))' in sql
    # The schema lookup must not pick up system tables.
    schema_sql = next(q for q, _ in influx.queries if "information_schema" in q)
    assert "table_schema = 'iox'" in schema_sql
    [line] = influx.written
    assert line.measurement == "sefr_models" and line.tags == {"model": "pump"}
    model = json.loads(line.fields["model_json"])
    assert model == plugin.train_sefr(HAND_ROWS, ["a", "b"], "state")
    assert not influx.cache.store, "the scheduled trigger must not use the cache"


def test_accuracy_is_measured_on_held_out_rows():
    rows = HAND_ROWS * 3 + [
        {"a": 4.0, "b": 15.0, "state": "on"},
        {"a": 2.0, "b": 15.0, "state": "on"},  # wrong side of the boundary
    ]
    influx = pump(rows, recent={12, 13})
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)

    [line] = influx.written
    assert line.fields["holdout_rows"] == 2
    assert line.fields["holdout_accuracy"] == 0.5
    assert "accuracy 0.500 on 2 held-out rows" in influx.logs[0][1]
    # The stored model still learns from every row, the held-out ones included.
    assert json.loads(line.fields["model_json"])["samples"] == 14


def test_held_out_rows_are_a_random_sample():
    influx = pump(HAND_ROWS * 2, recent={4, 5, 6, 7})
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)
    [sql] = [q for q, _ in influx.queries if "LIMIT" in q and "GROUP BY" not in q]
    assert sql.endswith(f"ORDER BY random() LIMIT {plugin.HOLDOUT_ROWS}")


def test_a_boolean_label_is_scored_like_in_training():
    rows = [{**r, "state": r["state"] == "on"} for r in HAND_ROWS * 2]
    influx = FakeInflux(
        rows, {4, 5, 6, 7}, {"pump": {**PUMP_SCHEMA["pump"], "state": "Boolean"}}
    )
    influx.query_columns = (["a", "b"], "state")
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)

    [line] = influx.written
    assert json.loads(line.fields["model_json"])["classes"] == ["false", "true"]
    assert line.fields["holdout_accuracy"] == 1.0


def test_no_held_out_accuracy_when_every_row_is_recent():
    influx = pump(recent={0, 1, 2, 3})
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)
    [line] = influx.written
    assert line.fields["holdout_rows"] == 0 and "holdout_accuracy" not in line.fields
    assert "without a timestamp" in influx.logs[0][1]


def test_no_held_out_accuracy_without_recent_rows():
    influx = pump()
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)
    [line] = influx.written
    assert "holdout_accuracy" not in line.fields
    assert "no held-out accuracy" in influx.logs[0][1]


@pytest.mark.parametrize(
    "features, label, message",
    [
        ("a a", "state", "must not repeat"),
        ("a state", "state", "cannot also be a feature"),
        ("a machine", "state", "'machine' of 'pump' is a tag"),
        ("a note", "state", "'note' of 'pump' is of type Utf8"),
        ("a nothing", "state", "'nothing' is not a column"),
        ("a b", "missing", "label 'missing' is not a column"),
    ],
)
def test_bad_columns_are_reported_before_querying(features, label, message):
    influx = pump()
    args = {"table": "pump", "features": features, "label": label}
    plugin.process_scheduled_call(influx, None, args)
    assert not any("GROUP BY" in q for q, _ in influx.queries)
    [(level, text)] = influx.logs
    assert level == "error" and message in text


def test_unsafe_names_are_rejected():
    influx = pump()
    plugin.process_scheduled_call(
        influx, None, {"table": 'x"; DROP', "features": "a", "label": "s"}
    )
    assert not influx.queries
    assert influx.logs[0][0] == "error"


def test_a_missing_class_keeps_the_previous_model():
    previous = plugin.train_sefr(
        [*HAND_ROWS, {"a": 9.0, "b": 9.0, "state": "fault"}], ["a", "b"], "state"
    )
    influx = pump(models=[("pump", previous)])
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)
    assert not influx.written
    assert influx.logs[-1][0] == "warn" and "['fault']" in influx.logs[-1][1]

    influx = pump(models=[("pump", previous)])
    plugin.process_scheduled_call(
        influx, None, {**TRAIN_ARGS, "allow_missing_classes": "true"}
    )
    assert len(influx.written) == 1
    assert "dropped" in influx.logs[-1][1]


def test_dry_run_does_not_store_anything():
    influx = pump()
    plugin.process_scheduled_call(influx, None, {**TRAIN_ARGS, "dry_run": "true"})
    assert not influx.written


def test_a_rejected_model_write_is_logged():
    influx = pump(fail_writes=True)
    plugin.process_scheduled_call(influx, None, TRAIN_ARGS)
    level, text = influx.logs[-1]
    assert level == "error" and text.endswith("Could not store pump: write rejected")


def model_influx(**kwargs):
    model = plugin.train_sefr(HAND_ROWS, ["a", "b"], "state")
    return pump(models=[("pump", model)], **kwargs)


def test_writes_get_predictions_with_the_source_tags():
    influx = model_influx()
    batches = [
        {
            "table_name": "pump",
            "rows": [
                {"a": 4.0, "b": 15.0, "machine": "p1", "note": "x", "time": 123},
                {"a": 2.0, "b": 15.0, "machine": "p2", "time": 124},
                {"a": "broken", "b": 15.0, "machine": "p3", "time": 125},
            ],
        }
    ]
    plugin.process_writes(influx, batches, {"model_name": "pump"})

    # Without a tags argument every tag column is copied, so rows with the same
    # time from different machines stay separate points.
    assert [
        (w.measurement, w.tags, w.fields["predicted"], w.time) for w in influx.written
    ] == [
        ("pump_predictions", {"machine": "p1", "model_name": "pump"}, "on", 123),
        ("pump_predictions", {"machine": "p2", "model_name": "pump"}, "off", 124),
    ]


def test_the_tags_argument_overrides_the_default():
    influx = model_influx()
    rows = [{"a": 4.0, "b": 15.0, "machine": "p1", "note": "x"}]
    plugin.process_writes(
        influx,
        [{"table_name": "pump", "rows": rows}],
        {"model_name": "pump", "tags": "note"},
    )
    assert influx.written[0].tags == {"note": "x", "model_name": "pump"}


def test_predictions_of_different_models_and_sources_stay_apart():
    model = plugin.train_sefr(HAND_ROWS, ["a", "b"], "state")
    influx = pump(models=[("pump", model), ("pump_v2", model)])
    rows = [{"a": 4.0, "b": 15.0, "machine": "p1", "time": 1}]
    batches = [
        {"table_name": "pump", "rows": rows},
        {"table_name": "fan", "rows": rows},
    ]
    influx.schema["fan"] = PUMP_SCHEMA["pump"]
    for name in ("pump", "pump_v2"):
        plugin.process_writes(
            influx, batches, {"model_name": name, "target_table": "states"}
        )

    keys = {
        (w.measurement, tuple(sorted(w.tags.items())), w.time) for w in influx.written
    }
    assert len(influx.written) == len(keys) == 4
    assert {w.tags["source_table"] for w in influx.written} == {"pump", "fan"}
    assert {w.tags["model_name"] for w in influx.written} == {"pump", "pump_v2"}


def test_a_source_tag_is_only_added_with_a_shared_target_table():
    influx = model_influx()
    batches = [{"table_name": "pump", "rows": [{"a": 4.0, "b": 15.0}]}]
    plugin.process_writes(influx, batches, {"model_name": "pump"})
    assert influx.written[0].tags == {"model_name": "pump"}


def test_a_source_column_named_like_our_tag_is_not_copied():
    influx = model_influx()
    influx.schema["pump"] = {**PUMP_SCHEMA["pump"], "model_name": plugin.TAG_TYPE}
    rows = [{"a": 4.0, "b": 15.0, "machine": "p1", "model_name": "X200"}]
    plugin.process_writes(
        influx, [{"table_name": "pump", "rows": rows}], {"model_name": "pump"}
    )
    assert influx.written[0].tags == {"machine": "p1", "model_name": "pump"}

    influx = model_influx()
    plugin.process_writes(
        influx,
        [{"table_name": "pump", "rows": rows}],
        {"model_name": "pump", "tags": "machine model_name"},
    )
    assert not influx.written
    assert influx.logs[0][0] == "error" and "tags cannot include" in influx.logs[0][1]


@pytest.mark.parametrize("target", ["#preds", "preds\\", "pre\nds", "pre\rds"])
def test_unusable_target_tables_are_rejected(target):
    influx = model_influx()
    batches = [{"table_name": "pump", "rows": [{"a": 4.0, "b": 15.0}]}]
    plugin.process_writes(
        influx, batches, {"model_name": "pump", "target_table": target}
    )
    assert not influx.written
    [(level, text)] = influx.logs
    assert level == "error" and "invalid target table" in text


def test_the_model_is_read_from_the_database_and_cached_briefly():
    influx = model_influx()
    batches = [{"table_name": "pump", "rows": [{"a": 4.0, "b": 15.0}]}]
    plugin.process_writes(influx, batches, {"model_name": "pump"})
    plugin.process_writes(influx, batches, {"model_name": "pump"})

    model_queries = [p for q, p in influx.queries if plugin.MODEL_TABLE in q]
    model_queries = [p for p in model_queries if "model" in p]
    assert model_queries == [{"model": "pump"}]
    assert influx.cache.ttl["model:pump"] == plugin.CACHE_TTL_SECONDS
    assert [w.fields["predicted"] for w in influx.written] == ["on", "on"]


def test_no_model_yet_is_a_warning():
    influx = pump()
    plugin.process_writes(
        influx, [{"table_name": "pump", "rows": []}], {"model_name": "pump"}
    )
    assert influx.logs[0][0] == "warn"


def test_writes_skip_the_prediction_table_itself():
    influx = model_influx()
    batches = [{"table_name": "pump_predictions", "rows": [{"a": 4.0, "b": 15.0}]}]
    plugin.process_writes(influx, batches, {"model_name": "pump"})
    assert not influx.written


def test_a_failing_batch_does_not_stop_the_others():
    influx = model_influx()
    batches = [
        {"table_name": "pump", "rows": None},  # raises inside the batch
        {"table_name": "pump", "rows": [{"a": 4.0, "b": 15.0}]},
    ]
    plugin.process_writes(influx, batches, {"model_name": "pump"})
    assert len(influx.written) == 1
    assert influx.logs[0][0] == "error" and "rows of pump failed" in influx.logs[0][1]
