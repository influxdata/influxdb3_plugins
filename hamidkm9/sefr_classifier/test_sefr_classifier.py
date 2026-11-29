import importlib.util
import json
from pathlib import Path

import pytest

PLUGIN_PATH = Path(__file__).with_name("sefr_classifier.py")
spec = importlib.util.spec_from_file_location("sefr_classifier", PLUGIN_PATH)
plugin = importlib.util.module_from_spec(spec)
spec.loader.exec_module(plugin)


class FakeCache:
    def __init__(self):
        self.store = {}

    def get(self, key, default=None, use_global=None):
        return self.store.get(key, default)

    def put(self, key, value, ttl=None, use_global=None):
        self.store[key] = value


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


class FakeInflux:
    def __init__(self, rows=None):
        self.rows = rows or []
        self.cache = FakeCache()
        self.written = []
        self.queries = []
        self.logs = []

    def query(self, sql, params=None):
        self.queries.append((sql, params))
        return self.rows

    def write(self, line):
        self.written.append(line)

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


def test_weights_match_the_hand_computed_example():
    model = plugin.train_sefr(HAND_ROWS, ["a", "b"], "state")
    assert model["classes"] == ["off", "on"]
    assert model["weights"] == [[1.0, 0.0]]
    assert model["bias"] == [0.5]
    assert plugin.predict_sefr(model, [4.0, 15.0]) == ("on", 0.5)
    assert plugin.predict_sefr(model, [2.0, 15.0]) == ("off", -0.5)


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


def test_one_class_is_rejected():
    with pytest.raises(ValueError):
        plugin.train_sefr(HAND_ROWS[:2], ["a", "b"], "state")


def test_scheduled_call_stores_the_model():
    influx = FakeInflux(HAND_ROWS)
    args = {"table": "pump", "features": "a b", "label": "state", "window": "7d"}
    plugin.process_scheduled_call(influx, None, args)

    sql, _ = influx.queries[0]
    assert '"pump"' in sql and "INTERVAL '7 days'" in sql
    model = influx.cache.get(plugin.cache_key("pump"))
    assert model["classes"] == ["off", "on"]
    [line] = influx.written
    assert line.measurement == "sefr_models" and line.tags == {"model": "pump"}
    assert json.loads(line.fields["model_json"]) == model
    assert line.fields["train_accuracy"] == 1.0


def test_scheduled_call_rejects_unsafe_names():
    influx = FakeInflux(HAND_ROWS)
    plugin.process_scheduled_call(
        influx, None, {"table": 'x"; DROP', "features": "a", "label": "s"}
    )
    assert not influx.queries
    assert influx.logs[0][0] == "error"


def test_dry_run_does_not_store_anything():
    influx = FakeInflux(HAND_ROWS)
    args = {"table": "pump", "features": "a b", "label": "state", "dry_run": "true"}
    plugin.process_scheduled_call(influx, None, args)
    assert not influx.written
    assert influx.cache.get(plugin.cache_key("pump")) is None


def test_writes_get_predictions():
    influx = FakeInflux()
    influx.cache.put(
        plugin.cache_key("pump"), plugin.train_sefr(HAND_ROWS, ["a", "b"], "state")
    )
    batches = [
        {
            "table_name": "pump",
            "rows": [
                {"a": 4.0, "b": 15.0, "machine": "p1", "time": 123},
                {"a": 2.0, "b": 15.0, "machine": "p2", "time": 124},
                {"a": "broken", "b": 15.0, "machine": "p3", "time": 125},
            ],
        }
    ]
    plugin.process_writes(influx, batches, {"model_name": "pump", "tags": "machine"})

    assert [
        (w.measurement, w.tags, w.fields["predicted"], w.time) for w in influx.written
    ] == [
        ("pump_predictions", {"machine": "p1"}, "on", 123),
        ("pump_predictions", {"machine": "p2"}, "off", 124),
    ]


def test_writes_load_the_stored_model_when_the_cache_is_empty():
    model = plugin.train_sefr(HAND_ROWS, ["a", "b"], "state")
    influx = FakeInflux([{"model_json": json.dumps(model)}])
    batches = [{"table_name": "pump", "rows": [{"a": 4.0, "b": 15.0}]}]
    plugin.process_writes(influx, batches, {"model_name": "pump"})

    assert influx.queries[0][1] == {"model": "pump"}
    assert influx.written[0].fields["predicted"] == "on"


def test_writes_skip_the_prediction_table_itself():
    influx = FakeInflux()
    influx.cache.put(
        plugin.cache_key("pump"), plugin.train_sefr(HAND_ROWS, ["a", "b"], "state")
    )
    batches = [{"table_name": "pump_predictions", "rows": [{"a": 4.0, "b": 15.0}]}]
    plugin.process_writes(influx, batches, {"model_name": "pump"})
    assert not influx.written
