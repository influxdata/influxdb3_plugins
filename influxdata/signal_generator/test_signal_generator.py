"""Unit tests for the Signal Generator plugin.

Mocks only the engine runtime (`influxdb3_local`, `LineBuilder`, `current_time`);
the real `influxdata-plugin-utils` package is used.
"""

import builtins
import json
import math
import random
import re
import sys
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent))

import signal_generator as sg  # noqa: E402
from signal_generator import (  # noqa: E402
    CACHE_KEY,
    GAP_SEED_CACHE_KEY,
    ConfigError,
    apply_gaps,
    apply_timestamp_jitter,
    build_gap_config,
    combine,
    count_gap_windows,
    count_grid_points_left,
    gap_window,
    get_last_time,
    grid_index,
    grid_time,
    in_gap,
    iter_grid,
    load_settings,
    make_constant,
    make_noise,
    make_sawtooth,
    make_sine,
    make_spike,
    make_square,
    make_triangle,
    parse_compact_tags,
    parse_compact_waveforms,
    process_scheduled_call,
    resolve_gap_seed,
    run_generation,
    set_last_time,
    structured_value_form,
    validate_field_name,
    validate_measurement_name,
    validate_tags,
    validate_waveforms,
)

BASE_TIME = 1_700_000_000.0
SETTING_ENV_NAMES = [f"{sg.ENV_PREFIX}{name.upper()}" for name in (*sg.SCHEDULED_NAMES, "config_file_path")]
TASK_ID = "tid"
IGNORED_CALL_TIME = datetime(2001, 1, 1, 12, 0, 0)
SAMPLE_CONFIG = Path(__file__).parent / "signal_generator_scheduled_config.toml"


# ---------------------------------------------------------------------------
# Fakes for the InfluxDB 3 Processing Engine runtime
# ---------------------------------------------------------------------------

class FakeCache:
    def __init__(self):
        self.values = {}
        self.history = []

    def get(self, key, default=None, use_global=None):
        return self.values.get(key, default)

    def put(self, key, value, ttl=None, use_global=None):
        self.values[key] = value
        self.history.append((key, value))

    def last_time_history(self):
        return [value for key, value in self.history if key == CACHE_KEY]


class FakeLocal:
    """Records logs in order and every write call; `fail_on` maps a 1-based write call to an exception."""

    def __init__(self):
        self.cache = FakeCache()
        self.log = []
        self.writes = []
        self.write_calls = 0
        self.fail_on = {}

    def info(self, *args):
        self.log.append(("info", " ".join(str(a) for a in args)))

    def warn(self, *args):
        self.log.append(("warn", " ".join(str(a) for a in args)))

    def error(self, *args):
        self.log.append(("error", " ".join(str(a) for a in args)))

    def messages(self, level):
        return [text for lvl, text in self.log if lvl == level]

    def write_sync(self, payload, no_sync):
        self._record(None, payload, no_sync)

    def write_sync_to_db(self, database, payload, no_sync):
        self._record(database, payload, no_sync)

    def _record(self, database, payload, no_sync):
        self.write_calls += 1
        if self.write_calls in self.fail_on:
            raise self.fail_on[self.write_calls]
        rows = [json.loads(line) for line in payload.build().split("\n")]
        self.writes.append({"database": database, "no_sync": no_sync, "rows": rows})


class FakeLineBuilder:
    def __init__(self, measurement):
        self.row = {"measurement": measurement, "tags": {}, "fields": {}, "time": None}

    def tag(self, key, value):
        self.row["tags"][key] = value
        return self

    def float64_field(self, key, value):
        self.row["fields"][key] = ["float64", float(value)]
        return self

    def int64_field(self, key, value):
        self.row["fields"][key] = ["int64", int(value)]
        return self

    def time_ns(self, value):
        self.row["time"] = value
        return self

    def build(self):
        return json.dumps(self.row)


class RejectingLineBuilder(FakeLineBuilder):
    def __init__(self, measurement):
        raise ValueError("invalid measurement name")


builtins.LineBuilder = FakeLineBuilder


class Clock:
    def __init__(self, now):
        self.now = now

    def __call__(self):
        return self.now


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    for name in (*SETTING_ENV_NAMES, "PLUGIN_DIR", "INFLUXDB3_PLUGIN_DIR"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def clock(monkeypatch):
    fake_clock = Clock(BASE_TIME)
    monkeypatch.setattr(sg, "current_time", fake_clock)
    return fake_clock


@pytest.fixture
def small_chunks(monkeypatch):
    monkeypatch.setattr(sg, "GENERATION_CHUNK_SIZE", 4)


def quiet_args(**overrides):
    """Constant waveform, no jitter, no gaps: written values and times are exact."""
    args = {
        "waveforms": "constant:value=1",
        "jitter_amplitude_seconds": "0",
        "gap_enabled": "false",
    }
    args.update({key: str(value) for key, value in overrides.items()})
    return args


def run(local, args, last_time, now):
    """Run one generation window; the cache keeps `last_time` between calls."""
    set_last_time(local.cache, last_time)
    return run_generation(local, load_settings(args), last_time, now, TASK_ID)


def resume(local, args, now):
    return run_generation(local, load_settings(args), get_last_time(local.cache), now, TASK_ID)


def written_rows(local):
    return [row for write in local.writes for row in write["rows"]]


def written_times_ns(local):
    return [row["time"] for row in written_rows(local)]


def written_values(local):
    return [row["fields"]["value"][1] for row in written_rows(local)]


def nominal_ns(t):
    return int(t * 1_000_000_000)


def make_gap_config(seed=123, **overrides):
    args = {"gap_seed": str(seed), **{key: str(value) for key, value in overrides.items()}}
    return build_gap_config(load_settings(args), FakeCache())


ALL_GAP_OVERRIDES = {
    "gap_min_duration_seconds": 30,
    "gap_max_duration_seconds": 30,
    "gap_min_interval_seconds": 30,
    "gap_max_interval_seconds": 30,
}


# ---------------------------------------------------------------------------
# Waveform factories
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("factory, kwargs, t, expected", [
    (make_constant, {}, 100.0, 0.0),
    (make_constant, {"value": 30.0}, 999.9, 30.0),
    (make_sine, {}, 0.0, 0.0),
    (make_sine, {}, 5.0, 1.0),
    (make_sine, {"frequency": 1.0, "amplitude": 5.0, "offset": 10.0}, 0.25, 15.0),
    (make_sine, {"offset": 100.0}, 0.0, 100.0),
    (make_square, {}, 5.0, 1.0),
    (make_square, {}, 15.0, -1.0),
    (make_square, {"frequency": 1.0, "duty_cycle": 0.25}, 0.1, 1.0),
    (make_square, {"frequency": 1.0, "duty_cycle": 0.25}, 0.3, -1.0),
    (make_square, {"offset": 5.0}, 0.0, 6.0),
    (make_square, {"offset": 5.0}, 10.0, 4.0),
    (make_triangle, {}, 0.0, -1.0),
    (make_triangle, {}, 5.0, 0.0),
    (make_triangle, {}, 10.0, 1.0),
    (make_triangle, {}, 15.0, 0.0),
    (make_triangle, {"frequency": 1.0, "amplitude": 10.0}, 0.5, 10.0),
    (make_sawtooth, {}, 0.0, -1.0),
    (make_sawtooth, {}, 10.0, 0.0),
    (make_sawtooth, {}, 19.0, 0.9),
    (make_sawtooth, {"frequency": 1.0, "amplitude": 5.0, "offset": 10.0}, 0.75, 12.5),
])
def test_deterministic_waveform_values(factory, kwargs, t, expected):
    assert factory(**kwargs)(t) == pytest.approx(expected, abs=1e-10)


def test_noise_statistics_and_type():
    fn = make_noise(mean=10.0, stddev=1.0, seed=42)
    samples = [fn(i) for i in range(10000)]
    assert isinstance(samples[0], float)
    assert sum(samples) / len(samples) == pytest.approx(10.0, abs=0.1)


def test_spike_probability_bounds_and_signs():
    assert all(make_spike(probability=0.0, seed=42)(i) == 0.0 for i in range(1000))
    values = [make_spike(probability=1.0, min_amplitude=5.0, max_amplitude=10.0, seed=42)(i) for i in range(100)]
    assert all(5.0 <= abs(value) <= 10.0 for value in values)
    assert any(value > 0 for value in values) and any(value < 0 for value in values)


def test_combine_sums_waveforms():
    assert combine([make_constant(10.0), make_constant(20.0)])(0.0) == 30.0
    assert combine([])(0.0) == 0.0
    fn = combine([make_constant(100.0), make_sine(frequency=1.0, amplitude=1.0)])
    assert fn(0.25) == pytest.approx(101.0)


def test_registry_and_default_preset():
    assert set(sg.WAVEFORM_REGISTRY) == {"constant", "sine", "square", "triangle", "sawtooth", "noise", "spike"}
    assert all(item["type"] in sg.WAVEFORM_REGISTRY for item in sg.DEFAULT_WAVEFORMS)
    assert validate_waveforms(sg.DEFAULT_WAVEFORMS) is sg.DEFAULT_WAVEFORMS


def test_build_waveform_sums_configured_waveforms():
    fn = sg.build_waveform([{"type": "constant", "value": 5}, {"type": "sine", "frequency": 1.0, "amplitude": 2.0}])
    assert fn(0.25) == pytest.approx(7.0)


# ---------------------------------------------------------------------------
# F6: seeded noise and spike depend only on (seed, time)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("factory", [make_noise, make_spike], ids=["noise", "spike"])
def test_f6_seeded_value_depends_only_on_seed_and_time(factory):
    times = [BASE_TIME + i for i in range(1, 6)]
    kwargs = {"seed": 7} if factory is make_noise else {"seed": 7, "probability": 1.0}
    first = [factory(**kwargs)(t) for t in times]
    reordered = factory(**kwargs)
    assert [reordered(t) for t in reversed(times)] == first[::-1]
    assert reordered(times[0]) == reordered(times[0]) == first[0]
    assert len(set(first)) == len(times)
    other_seed = {**kwargs, "seed": 8}
    assert factory(**other_seed)(times[0]) != first[0]


def test_f6_seeded_pinned_values_and_wave_kinds_differ():
    assert make_noise(seed=7)(BASE_TIME + 1) == pytest.approx(0.1607815491035818, abs=1e-12)
    assert make_noise(seed=7)(BASE_TIME + 2) == pytest.approx(0.05107461266662965, abs=1e-12)
    assert make_spike(probability=1.0, seed=7)(BASE_TIME + 1) == pytest.approx(5.706657103898765, abs=1e-12)
    noise_draw = sg._rng_for_waveform_point(7, "noise", 0, BASE_TIME + 1).random()
    spike_draw = sg._rng_for_waveform_point(7, "spike", 0, BASE_TIME + 1).random()
    assert noise_draw != spike_draw


def build_two_seeded_noises():
    return sg.build_waveform([{"type": "noise", "seed": 3}, {"type": "noise", "seed": 3}])


def test_f6_equal_seeded_noises_at_different_positions_are_independent():
    single = sg.build_waveform([{"type": "noise", "seed": 3}])
    both = build_two_seeded_noises()
    assert both(BASE_TIME + 1) != 2 * single(BASE_TIME + 1)
    assert make_noise(seed=3, _index=0)(BASE_TIME + 1) != make_noise(seed=3, _index=1)(BASE_TIME + 1)
    assert both(BASE_TIME + 1) == pytest.approx(
        make_noise(seed=3, _index=0)(BASE_TIME + 1) + make_noise(seed=3, _index=1)(BASE_TIME + 1))


def test_f6_same_list_builds_identical_values():
    times = [BASE_TIME + i for i in range(1, 6)]
    assert [build_two_seeded_noises()(t) for t in times] == [build_two_seeded_noises()(t) for t in times]


def test_f6_moving_a_waveform_in_the_list_changes_its_values():
    noise = {"type": "noise", "seed": 3}
    zero = {"type": "constant", "value": 0}
    first = sg.build_waveform([noise, zero])
    second = sg.build_waveform([zero, noise])
    assert first(BASE_TIME + 1) == make_noise(seed=3)(BASE_TIME + 1)
    assert second(BASE_TIME + 1) == make_noise(seed=3, _index=1)(BASE_TIME + 1) != first(BASE_TIME + 1)


@pytest.mark.parametrize("factory, kwargs", [
    (make_noise, {"seed": 3}),
    (make_spike, {"seed": 3, "probability": 1.0}),
], ids=["noise", "spike"])
def test_f6_direct_factory_calls_default_to_index_zero(factory, kwargs):
    t = BASE_TIME + 1
    assert factory(**kwargs)(t) == factory(**kwargs, _index=0)(t) != factory(**kwargs, _index=1)(t)


def test_f6_index_is_rejected_as_a_configurable_parameter(tmp_path):
    with pytest.raises(ValueError, match=r"unknown parameter '_index' for 'noise' \(allowed: stddev, mean, seed\)"):
        parse_compact_waveforms("noise:_index=1")
    with pytest.raises(ValueError, match=r"unknown parameter '_index' \(allowed: stddev, mean, seed\)"):
        validate_waveforms([{"type": "noise", "_index": 1}])
    path = tmp_path / "cfg.toml"
    path.write_text('[[waveforms]]\ntype = "spike"\n_index = 1\n')
    with pytest.raises(ConfigError, match="waveforms.0. \\(spike\\): unknown parameter '_index'"):
        load_settings({"config_file_path": str(path)})


@pytest.mark.parametrize("factory", [make_noise, make_spike], ids=["noise", "spike"])
def test_f6_unseeded_values_are_independent(factory):
    kwargs = {} if factory is make_noise else {"probability": 1.0}
    fn = factory(**kwargs)
    assert fn(5.0) != fn(5.0)
    assert factory(**kwargs)(5.0) != factory(**kwargs)(5.0)


def test_f6_seeded_noise_repeats_across_runs_for_the_same_time(small_chunks):
    args = quiet_args(waveforms="noise:stddev=1:seed=7")
    local = FakeLocal()
    run(local, args, BASE_TIME, BASE_TIME + 6)
    first_run = written_values(local)
    local.writes.clear()
    run(local, args, BASE_TIME, BASE_TIME + 6)
    assert written_values(local) == first_run
    assert first_run[0] == pytest.approx(make_noise(stddev=1.0, seed=7)(BASE_TIME + 1))
    assert len(set(first_run)) == 6


# ---------------------------------------------------------------------------
# Structured values: forms and compact parsers
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("value, form", [
    ('{"a": 1}', "json"),
    ('  [1]', "json"),
    ("host:a", "compact"),
    ("constant:value=1", "compact"),
    ({"a": 1}, "native"),
    ([{"type": "sine"}], "native"),
])
def test_structured_value_form(value, form):
    assert structured_value_form(value) == form


@pytest.mark.parametrize("value", [5, None, 1.5])
def test_structured_value_form_rejects_other_types(value):
    with pytest.raises(ValueError, match="expected a string, object or list"):
        structured_value_form(value)


def test_compact_tags_parse():
    assert parse_compact_tags("host:server01 env:prod") == {"host": "server01", "env": "prod"}
    assert parse_compact_tags("url:http://x:80") == {"url": "http://x:80"}
    assert parse_compact_tags("") == {}


@pytest.mark.parametrize("text, message", [
    ("host", "token 'host' must look like key:value"),
    (":v", "token ':v' must look like key:value"),
    ("k:", "token 'k:' must look like key:value"),
    ("a:1 a:2", "duplicate key 'a'"),
])
def test_compact_tags_errors(text, message):
    with pytest.raises(ValueError, match=message):
        parse_compact_tags(text)


def test_compact_waveforms_parse():
    parsed = parse_compact_waveforms("constant:value=30 sine:frequency=0.005:amplitude=10 noise:stddev=0.5:seed=3 spike")
    assert parsed == [
        {"type": "constant", "value": 30.0},
        {"type": "sine", "frequency": 0.005, "amplitude": 10.0},
        {"type": "noise", "stddev": 0.5, "seed": 3},
        {"type": "spike"},
    ]
    assert isinstance(parsed[2]["seed"], int)


@pytest.mark.parametrize("text, message", [
    ("foo", "unknown type 'foo'"),
    ("sine:x=1", "unknown parameter 'x' for 'sine'"),
    ("sine:frequency", "'frequency' in 'sine:frequency' must look like param=value"),
    ("sine:frequency=", "must look like param=value"),
    ("sine:frequency=a", "is not a number"),
    ("noise:seed=1.5", "is not an integer"),
    ("sine:frequency=1:frequency=2", "duplicate parameter 'frequency'"),
    ("sine:frequency=nan", "must be finite"),
    ("constant:value=inf", "must be finite"),
])
def test_compact_waveforms_errors(text, message):
    with pytest.raises(ValueError, match=message):
        parse_compact_waveforms(text)


@pytest.mark.parametrize("setting, compact, as_json, expected", [
    ("tags", "host:a env:prod", '{"host": "a", "env": "prod"}', {"host": "a", "env": "prod"}),
    ("waveforms", "constant:value=30 sine:frequency=0.1",
     '[{"type": "constant", "value": 30.0}, {"type": "sine", "frequency": 0.1}]',
     [{"type": "constant", "value": 30.0}, {"type": "sine", "frequency": 0.1}]),
])
def test_compact_and_json_forms_load_the_same(setting, compact, as_json, expected):
    assert getattr(load_settings({setting: compact}), setting) == expected
    assert getattr(load_settings({setting: as_json}), setting) == expected


def test_native_structures_come_from_toml(tmp_path):
    path = tmp_path / "cfg.toml"
    path.write_text(
        '[[waveforms]]\ntype = "constant"\nvalue = 5\n[[waveforms]]\ntype = "sine"\nfrequency = 0.1\n'
        '[tags]\nhost = "a"\nn = 5\n'
    )
    settings = load_settings({"config_file_path": str(path)})
    assert settings.waveforms == [{"type": "constant", "value": 5}, {"type": "sine", "frequency": 0.1}]
    assert settings.tags == {"host": "a", "n": 5}


def test_toml_string_values_use_the_compact_form(tmp_path):
    path = tmp_path / "cfg.toml"
    path.write_text('waveforms = "constant:value=1"\ntags = "a:1"\n')
    settings = load_settings({"config_file_path": str(path)})
    assert (settings.waveforms, settings.tags) == ([{"type": "constant", "value": 1.0}], {"a": "1"})


@pytest.mark.parametrize("args, message", [
    ({"tags": "{bad"}, "tags: is not valid JSON"),
    ({"tags": "[1]"}, "tags: expected an object of key:value pairs"),
    ({"tags": "[]"}, "tags: expected an object"),
    ({"waveforms": "{}"}, "waveforms: expected a list of waveform objects"),
    ({"waveforms": "[]x"}, "waveforms: is not valid JSON"),
])
def test_structured_value_shape_errors(args, message):
    with pytest.raises(ConfigError, match=message):
        load_settings(args)


# ---------------------------------------------------------------------------
# F2 and F14: waveform validation
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("waveforms, message", [
    ([], "at least one waveform is required"),
    ({"type": "sine"}, "expected a list of waveform objects"),
    ("sine", "expected a list of waveform objects"),
    ([1], r"waveforms\[0\]: must be an object with a 'type' key"),
    ([{"frequency": 1}], "'type' must be one of"),
    ([{"type": "bogus"}], "'type' must be one of constant, sine, square, triangle, sawtooth, noise, spike, got 'bogus'"),
    ([{"type": ["a"]}], "'type' must be one of"),
    ([{"type": {"a": 1}}], "'type' must be one of"),
    ([{"type": "sine", "bogus": 1}], r"unknown parameter 'bogus' \(allowed: frequency, amplitude, offset, phase\)"),
    ([{"type": "sine", "frequency": "x"}], "frequency must be a finite number, got 'x'"),
    ([{"type": "constant", "value": None}], "value must be a finite number, got None"),
    ([{"type": "constant", "value": True}], "value must be a finite number, got True"),
    ([{"type": "constant", "value": float("nan")}], "value must be a finite number"),
    ([{"type": "constant", "value": float("inf")}], "value must be a finite number"),
    ([{"type": "constant", "value": float("-inf")}], "value must be a finite number"),
    ([{"type": "noise", "seed": "7"}], "seed must be an integer from"),
    ([{"type": "noise", "seed": 1.5}], "seed must be an integer from"),
    ([{"type": "noise", "seed": True}], "seed must be an integer from"),
    ([{"type": "noise", "seed": 2**64}], "seed must be an integer from"),
    ([{"type": "noise", "seed": -(2**63) - 1}], "seed must be an integer from"),
    ([{"type": "noise", "seed": 10**50}], "seed must be an integer from"),
    ([{"type": "sine", "frequency": -1}], r"waveforms\[0\] \(sine\): frequency=-1 is out of range"),
    ([{"type": "sine", "amplitude": -5}], "amplitude=-5 is out of range"),
    ([{"type": "noise", "stddev": -0.5}], "stddev=-0.5 is out of range"),
    ([{"type": "spike", "probability": 1.5}], "probability=1.5 is out of range"),
    ([{"type": "spike", "probability": -0.1}], "probability=-0.1 is out of range"),
    ([{"type": "square", "duty_cycle": 1.5}], "duty_cycle=1.5 is out of range"),
    ([{"type": "spike", "min_amplitude": 10, "max_amplitude": 5}], "min_amplitude must not exceed max_amplitude"),
    ([{"type": "sine"}, {"type": "square", "frequency": "x"}], r"waveforms\[1\] \(square\)"),
])
def test_f2_waveform_validation_errors(waveforms, message):
    with pytest.raises(ValueError, match=message):
        validate_waveforms(waveforms)


def test_f2_valid_edge_waveforms_are_accepted():
    accepted = [
        {"type": "spike", "min_amplitude": 20},
        {"type": "spike", "min_amplitude": 5, "max_amplitude": 5},
        {"type": "noise", "seed": -(2**63)},
        {"type": "noise", "seed": 2**64 - 1},
        {"type": "constant", "value": 3},
        {"type": "square", "duty_cycle": 0},
        {"type": "square", "duty_cycle": 1},
    ]
    assert validate_waveforms(accepted) is accepted


def test_f2_bad_waveforms_reach_the_log_as_configuration_errors():
    local = FakeLocal()
    process_scheduled_call(local, IGNORED_CALL_TIME, {"waveforms": "[1]"})
    process_scheduled_call(local, IGNORED_CALL_TIME, {"waveforms": '[{"type":"constant","value":NaN}]'})
    errors = local.messages("error")
    assert len(errors) == 2
    assert all(re.fullmatch(r"\[[0-9a-f]{8}\] Configuration error: waveforms\[0\].*", text) for text in errors)
    assert local.writes == [] and local.cache.values == {}


@pytest.mark.parametrize("waveforms, message", [
    ([{"type": "sine", "frequency": 1e308}], r"waveforms\[0\] \(sine\): cannot be evaluated: ValueError: math domain error"),
    ([{"type": "constant", "value": 1e308}, {"type": "constant", "value": 1e308}],
     "waveforms: the sum of the waveforms is not finite"),
])
def test_f14_finiteness_probe_rejects_non_finite_sums(waveforms, message):
    with pytest.raises(ValueError, match=message):
        validate_waveforms(waveforms)
    with pytest.raises(ConfigError, match=message):
        load_settings({"waveforms": json.dumps(waveforms)})


def test_f14_probe_skips_random_waveforms():
    accepted = [{"type": "noise", "mean": 1e300, "stddev": 0}, {"type": "constant", "value": 1e308}]
    assert validate_waveforms(accepted) is accepted
    assert validate_waveforms([{"type": "constant", "value": 1e308}])


WORST_CASE_MESSAGE = (
    "waveforms: the largest possible sum of the waveforms is not finite; "
    "lower the amplitudes, offsets and stddev values"
)


@pytest.mark.parametrize("waveforms", [
    sg.DEFAULT_WAVEFORMS,
    [{"type": "noise", "stddev": 1e300}],
    [{"type": "sine", "amplitude": 1e300}] * 5,
    [{"type": "noise", "stddev": 1e300}, {"type": "spike", "max_amplitude": 1e300}, {"type": "constant", "value": -1e300}],
], ids=["default-preset", "noise-1e300", "five-sines", "mixed"])
def test_worst_case_sum_accepts_finite_extremes(waveforms):
    assert validate_waveforms(waveforms) is waveforms


@pytest.mark.parametrize("waveforms", [
    [{"type": "noise", "stddev": 1e308}],
    [{"type": "sine", "amplitude": 1e308, "offset": 1e308}],
    [{"type": "spike", "min_amplitude": 0, "max_amplitude": 1e308}] * 2,
], ids=["noise", "sine", "spikes"])
def test_worst_case_sum_rejects_non_finite_totals(waveforms):
    with pytest.raises(ValueError) as direct:
        validate_waveforms(waveforms)
    assert str(direct.value) == WORST_CASE_MESSAGE
    with pytest.raises(ConfigError) as loaded:
        load_settings({"waveforms": json.dumps(waveforms)})
    assert str(loaded.value).count(WORST_CASE_MESSAGE) == 1


def test_worst_case_sum_uses_the_largest_spike_bound_and_factory_defaults():
    assert sg._max_waveform_magnitude({"type": "spike"}) == 10.0
    assert sg._max_waveform_magnitude({"type": "spike", "min_amplitude": 2, "max_amplitude": 3}) == 3.0
    assert sg._max_waveform_magnitude({"type": "noise", "mean": -1, "stddev": 0.5}) == 21.0
    assert sg._max_waveform_magnitude({"type": "square", "offset": -2, "amplitude": 3}) == 5.0
    assert sg._max_waveform_magnitude({"type": "constant", "value": -7}) == 7.0


def test_worst_case_check_consumes_no_random_numbers(monkeypatch):
    configs = [{"type": "noise", "seed": 3}, {"type": "noise", "stddev": 2}, {"type": "spike"}]
    before = [make_noise(seed=3)(BASE_TIME + i) for i in range(5)]

    def noise_must_not_be_built(stddev=0.1, mean=0.0, seed=None, *, _index=0):
        raise AssertionError("noise was built")

    def spike_must_not_be_built(probability=0.01, min_amplitude=5.0, max_amplitude=10.0, seed=None, *, _index=0):
        raise AssertionError("spike was built")

    monkeypatch.setitem(sg.WAVEFORM_REGISTRY, "noise", noise_must_not_be_built)
    monkeypatch.setitem(sg.WAVEFORM_REGISTRY, "spike", spike_must_not_be_built)
    assert validate_waveforms(configs) is configs
    assert [make_noise(seed=3)(BASE_TIME + i) for i in range(5)] == before


# ---------------------------------------------------------------------------
# F3: names by the database rules
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name, message", [
    ("", "measurement: must be a non-empty string"),
    (None, "measurement: must be a non-empty string"),
    ("#metrics", "measurement: must not start with '#'"),
    ("cpu\\", "measurement: must not end with a backslash"),
    ("a\nb", "measurement: must not contain a line break"),
    ("a\rb", "measurement: must not contain a line break"),
])
def test_f3_measurement_name_rejected(name, message):
    with pytest.raises(ValueError, match=re.escape(message)):
        validate_measurement_name(name)


@pytest.mark.parametrize("name", ["cpu", "my signal", "a,b", "a=b", "сигнал", "c#", "time", "1abc", "a\\b"])
def test_f3_measurement_name_accepted(name):
    validate_measurement_name(name)


@pytest.mark.parametrize("name, message", [
    ("", "field: must be a non-empty string"),
    ("time", "field: 'time' is reserved"),
    ("a\\", "field: must not end with a backslash"),
    ("a\nb", "field: must not contain a line break"),
    ("a\rb", "field: must not contain a line break"),
])
def test_f3_field_name_rejected(name, message):
    with pytest.raises(ValueError, match=re.escape(message)):
        validate_field_name(name)


@pytest.mark.parametrize("name", ["value", "my field", "a,b", "a=b", "#x"])
def test_f3_field_name_accepted(name):
    validate_field_name(name)


@pytest.mark.parametrize("tags, field, message", [
    ([1], None, "tags: expected an object"),
    ({"": "x"}, None, "must be a non-empty string"),
    ({"time": "x"}, None, "'time' is reserved"),
    ({"a\nb": "x"}, None, "must not contain a line break"),
    ({"a\\": "x"}, None, "must not end with a backslash"),
    ({"value": "x"}, "value", "tags: key 'value' must differ from the field name"),
    ({"host": ""}, None, "tags: value of 'host' must not be empty"),
    ({"host": "a\nb"}, None, "tags: value of 'host' must not contain a line break"),
    ({"host": "a\rb"}, None, "must not contain a line break"),
])
def test_f3_tags_rejected(tags, field, message):
    with pytest.raises(ValueError, match=re.escape(message)):
        validate_tags(tags, field)


def test_f3_tags_accepted_cases():
    tags = {"my tag": "x y", "a,b": "c=d", "n": 5, "skipped": None, "#k": "v"}
    assert validate_tags(tags, "value") is tags


def test_f3_names_are_refused_at_the_input():
    for args, message in [
        ({"measurement": "#x"}, "measurement: must not start with '#'"),
        ({"field": "time"}, "field: 'time' is reserved"),
        ({"tags": '{"a": ""}'}, "tags: value of 'a' must not be empty"),
        ({"field": "x", "tags": "x:1"}, "tags: key 'x' must differ from the field name"),
    ]:
        with pytest.raises(ConfigError, match=re.escape(message)):
            load_settings(args)


def test_f3_spaces_commas_and_equals_pass_configuration():
    settings = load_settings({"measurement": "my signal,x=y", "field": "my field", "tags": '{"a b,c=d": "x y"}'})
    assert (settings.measurement, settings.field) == ("my signal,x=y", "my field")
    assert settings.tags == {"a b,c=d": "x y"}


def test_f3_null_tag_is_skipped_when_writing():
    local = FakeLocal()
    run(local, quiet_args(tags='{"a": null, "b": "x"}'), BASE_TIME, BASE_TIME + 1)
    assert written_rows(local)[0]["tags"] == {"b": "x"}


# ---------------------------------------------------------------------------
# Settings: defaults, layers, config file
# ---------------------------------------------------------------------------

def test_defaults_without_arguments():
    assert load_settings(None) == sg.Settings(
        waveforms=sg.DEFAULT_WAVEFORMS,
        measurement="signal",
        field="value",
        tags={},
        target_database=None,
        points_per_second=1.0,
        jitter_amplitude_seconds=pytest.approx(0.1),
        jitter_seed=None,
        gap_enabled=True,
        gap_min_duration_seconds=10.0,
        gap_max_duration_seconds=30.0,
        gap_min_interval_seconds=120.0,
        gap_max_interval_seconds=240.0,
        gap_seed=None,
        max_points_per_run=1_000_000,
    )
    assert len(sg.SCHEDULED_NAMES) == 15


@pytest.mark.parametrize("args, expected", [
    ({"points_per_second": "1"}, 0.1),
    ({"points_per_second": "4"}, 0.025),
    ({"points_per_second": "0.5"}, 0.2),
    ({"points_per_second": "4", "jitter_amplitude_seconds": "0"}, 0.0),
    ({"points_per_second": "4", "jitter_amplitude_seconds": "0.1"}, 0.1),
])
def test_default_jitter_amplitude_is_ten_percent_of_the_interval(args, expected):
    assert load_settings(args).jitter_amplitude_seconds == pytest.approx(expected)


def test_layers_env_then_args_then_toml(monkeypatch, tmp_path):
    path = tmp_path / "cfg.toml"
    path.write_text("points_per_second = 4\n")
    monkeypatch.setenv(f"{sg.ENV_PREFIX}POINTS_PER_SECOND", "2")
    monkeypatch.setenv(f"{sg.ENV_PREFIX}MEASUREMENT", "from_env")
    assert load_settings(None).points_per_second == 2.0
    assert load_settings({"points_per_second": "3"}).points_per_second == 3.0
    merged = load_settings({"points_per_second": "3", "config_file_path": str(path)})
    assert merged.points_per_second == 4.0
    assert merged.measurement == "from_env"


def test_shipped_sample_config_overrides_nothing(monkeypatch):
    monkeypatch.setenv(f"{sg.ENV_PREFIX}MEASUREMENT", "from_env")
    args = {"points_per_second": "2", "tags": "host:from-args", "waveforms": "constant:value=2"}
    assert load_settings({**args, "config_file_path": str(SAMPLE_CONFIG)}) == load_settings(args)


def test_uncommented_sample_config_holds_the_defaults_and_valid_examples(tmp_path):
    path = tmp_path / "cfg.toml"
    path.write_text(re.sub(r"(?m)^#(?=[a-z\[])", "", SAMPLE_CONFIG.read_text()))
    examples = {"target_database": "signal_db", "jitter_amplitude_seconds": 0.05, "jitter_seed": 42,
                "gap_seed": 42, "tags": {"host": "generator-01"}}
    assert load_settings({"config_file_path": str(path)}) == replace(load_settings(None), **examples)


def test_every_setting_can_come_from_the_environment(monkeypatch):
    values = {
        "WAVEFORMS": '[{"type": "constant", "value": 2}]',
        "MEASUREMENT": "m",
        "FIELD": "f",
        "TAGS": "a:1 b:2",
        "TARGET_DATABASE": "other",
        "POINTS_PER_SECOND": "2",
        "JITTER_AMPLITUDE_SECONDS": "0.01",
        "JITTER_SEED": "5",
        "GAP_ENABLED": "no",
        "GAP_MIN_DURATION_SECONDS": "1",
        "GAP_MAX_DURATION_SECONDS": "2",
        "GAP_MIN_INTERVAL_SECONDS": "3",
        "GAP_MAX_INTERVAL_SECONDS": "4",
        "GAP_SEED": "9",
        "MAX_POINTS_PER_RUN": "77",
    }
    for name, value in values.items():
        monkeypatch.setenv(f"{sg.ENV_PREFIX}{name}", value)
    monkeypatch.setenv(f"{sg.ENV_PREFIX}BOGUS", "ignored")
    assert load_settings(None) == sg.Settings(
        waveforms=[{"type": "constant", "value": 2}], measurement="m", field="f", tags={"a": "1", "b": "2"},
        target_database="other", points_per_second=2.0, jitter_amplitude_seconds=0.01, jitter_seed=5,
        gap_enabled=False, gap_min_duration_seconds=1.0, gap_max_duration_seconds=2.0,
        gap_min_interval_seconds=3.0, gap_max_interval_seconds=4.0, gap_seed=9, max_points_per_run=77,
    )


def test_config_file_path_from_arguments_env_and_plugin_dir(monkeypatch, tmp_path):
    (tmp_path / "cfg.toml").write_text("measurement = \"from_file\"\n")
    (tmp_path / "other.toml").write_text("measurement = \"other_file\"\n")
    assert load_settings({"config_file_path": str(tmp_path / "cfg.toml")}).measurement == "from_file"

    monkeypatch.setenv(f"{sg.ENV_PREFIX}CONFIG_FILE_PATH", str(tmp_path / "other.toml"))
    assert load_settings(None).measurement == "other_file"
    assert load_settings({"config_file_path": str(tmp_path / "cfg.toml")}).measurement == "from_file"

    monkeypatch.delenv(f"{sg.ENV_PREFIX}CONFIG_FILE_PATH")
    monkeypatch.setenv("PLUGIN_DIR", str(tmp_path))
    assert load_settings({"config_file_path": "cfg.toml"}).measurement == "from_file"


@pytest.mark.parametrize("file_name, content, message", [
    ("settings.txt", "", "Invalid config file format: expected a .toml file"),
    ("missing.toml", None, "Cannot read config file"),
    ("broken.toml", "x = = 1\n", "is not valid TOML"),
    ("self.toml", 'config_file_path = "x.toml"\n', "Config file may not set 'config_file_path'"),
    ("unknown.toml", "bogus = 1\n", "Config file may not set 'bogus'"),
])
def test_config_file_errors(tmp_path, file_name, content, message):
    path = tmp_path / file_name
    if content is not None:
        path.write_text(content)
    with pytest.raises(ConfigError, match=message):
        load_settings({"config_file_path": str(path)})


def test_unknown_trigger_argument_is_refused_with_the_accepted_keys():
    with pytest.raises(ConfigError, match=r"Trigger arguments may not set 'bogus'; accepted keys: \["):
        load_settings({"bogus": "1"})


def test_blank_values_are_dropped_so_defaults_apply(monkeypatch, tmp_path):
    path = tmp_path / "cfg.toml"
    path.write_text('measurement = ""\ntags = ""\nwaveforms = ""\n')
    monkeypatch.setenv(f"{sg.ENV_PREFIX}POINTS_PER_SECOND", "")
    settings = load_settings({"field": "", "target_database": "", "config_file_path": str(path)})
    assert (settings.measurement, settings.field, settings.tags) == ("signal", "value", {})
    assert settings.waveforms == sg.DEFAULT_WAVEFORMS and settings.target_database is None
    assert settings.points_per_second == 1.0


def test_zero_and_false_are_kept_not_dropped(tmp_path):
    path = tmp_path / "cfg.toml"
    path.write_text("gap_enabled = false\njitter_amplitude_seconds = 0\njitter_seed = 0\npoints_per_second = 2\n")
    settings = load_settings({"config_file_path": str(path)})
    assert (settings.gap_enabled, settings.jitter_amplitude_seconds, settings.jitter_seed) == (False, 0.0, 0)


# ---------------------------------------------------------------------------
# Settings: bounds and error text `<setting>: <reason>`
# ---------------------------------------------------------------------------

BOUND_ERRORS = [
    ("points_per_second", "0", "must be greater than 0, got '0'"),
    ("points_per_second", "-1", "must be greater than 0"),
    ("points_per_second", "1000001", "must be at most 1000000, got '1000001'"),
    ("points_per_second", "nan", "must be a finite number, got 'nan'"),
    ("points_per_second", "inf", "must be a finite number"),
    ("points_per_second", "abc", "must be a finite number, got 'abc'"),
    ("points_per_second", "1e-320", "the step 1/points_per_second must be finite"),
    ("jitter_amplitude_seconds", "-1", "must be at least 0, got '-1'"),
    ("jitter_amplitude_seconds", "abc", "must be a finite number"),
    ("jitter_amplitude_seconds", "nan", "must be a finite number"),
    ("jitter_seed", "1.5", "must be an integer from -9223372036854775808 to 18446744073709551615, got '1.5'"),
    ("jitter_seed", "abc", "must be an integer from"),
    ("jitter_seed", "18446744073709551616", "must be an integer from"),
    ("jitter_seed", "-9223372036854775809", "must be an integer from"),
    ("gap_seed", "x", "must be an integer from"),
    ("gap_seed", "1.5", "must be an integer from"),
    ("gap_enabled", "maybe", "must be true or false, got 'maybe'"),
    ("gap_min_duration_seconds", "-1", "must be at least 0"),
    ("gap_min_duration_seconds", "abc", "must be a finite number"),
    ("gap_max_duration_seconds", "inf", "must be a finite number"),
    ("gap_min_interval_seconds", "nan", "must be a finite number"),
    ("gap_max_interval_seconds", "abc", "must be a finite number"),
    ("max_points_per_run", "0", "must be an integer from 1 to 10000000, got '0'"),
    ("max_points_per_run", "10000001", "must be an integer from 1 to 10000000"),
    ("max_points_per_run", "1.5", "must be an integer from 1 to 10000000"),
    ("max_points_per_run", "abc", "must be an integer from 1 to 10000000"),
]


@pytest.mark.parametrize("setting, value, reason", BOUND_ERRORS)
def test_bounds_and_error_text_of_each_setting(setting, value, reason):
    with pytest.raises(ConfigError) as error:
        load_settings({setting: value})
    assert str(error.value).startswith(f"{setting}: ")
    assert reason in str(error.value)


@pytest.mark.parametrize("args, attribute, expected", [
    ({"max_points_per_run": "1"}, "max_points_per_run", 1),
    ({"max_points_per_run": "10000000"}, "max_points_per_run", 10_000_000),
    ({"points_per_second": "1000000", "jitter_amplitude_seconds": "0"}, "points_per_second", 1_000_000.0),
    ({"points_per_second": "1e-300", "jitter_amplitude_seconds": "0"}, "points_per_second", 1e-300),
    ({"jitter_seed": "18446744073709551615"}, "jitter_seed", 2**64 - 1),
    ({"jitter_seed": "-9223372036854775808"}, "jitter_seed", -(2**63)),
    ({"gap_seed": "-5"}, "gap_seed", -5),
    ({"gap_min_duration_seconds": "0"}, "gap_min_duration_seconds", 0.0),
])
def test_values_at_the_limits_are_accepted(args, attribute, expected):
    assert getattr(load_settings(args), attribute) == expected


@pytest.mark.parametrize("text, expected", [
    ("true", True), ("1", True), ("yes", True), ("on", True), ("T", True), ("Yes", True),
    ("false", False), ("0", False), ("no", False), ("off", False), ("f", False), ("FALSE", False),
])
def test_gap_enabled_accepts_parse_bool_values(text, expected):
    assert load_settings({"gap_enabled": text}).gap_enabled is expected


def test_toml_numbers_follow_the_same_casts(tmp_path):
    path = tmp_path / "cfg.toml"
    path.write_text("jitter_seed = 42.0\n")
    with pytest.raises(ConfigError, match="jitter_seed: must be an integer from"):
        load_settings({"config_file_path": str(path)})


# ---------------------------------------------------------------------------
# Settings: cross-field rules
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("args, setting, reason", [
    ({"jitter_amplitude_seconds": "0.5"}, "jitter_amplitude_seconds", "must satisfy interval (1.0s) - 2*amplitude >= 1us"),
    ({"jitter_amplitude_seconds": "0.6"}, "jitter_amplitude_seconds", "reduce jitter_amplitude_seconds or points_per_second"),
    ({"points_per_second": "1000000"}, "jitter_amplitude_seconds", "amplitude 1e-07s must satisfy interval (1e-06s)"),
    ({"gap_max_duration_seconds": "5"}, "gap_max_duration_seconds", "must be at least gap_min_duration_seconds"),
    ({"gap_min_interval_seconds": "0"}, "gap_min_interval_seconds", "must be greater than 0, got 0.0"),
    ({"gap_min_interval_seconds": "-3"}, "gap_min_interval_seconds", "must be greater than 0, got -3.0"),
    ({"gap_max_interval_seconds": "100"}, "gap_max_interval_seconds", "must be at least gap_min_interval_seconds"),
    ({"gap_min_interval_seconds": "20"}, "gap_min_interval_seconds",
     "20.0s must be at least gap_max_duration_seconds (30.0s) so outages cannot overlap"),
])
def test_cross_field_rules(args, setting, reason):
    with pytest.raises(ConfigError) as error:
        load_settings(args)
    assert str(error.value).startswith(f"{setting}: ") and reason in str(error.value)


def test_gap_rules_are_checked_when_gaps_are_disabled():
    with pytest.raises(ConfigError, match="gap_max_duration_seconds: must be at least"):
        load_settings({"gap_enabled": "false", "gap_max_duration_seconds": "5"})


def test_boundary_gap_and_jitter_values_are_valid():
    assert load_settings({"gap_min_interval_seconds": "30"}).gap_min_interval_seconds == 30.0
    assert load_settings({"jitter_amplitude_seconds": "0.499998"}).jitter_amplitude_seconds == 0.499998


def test_config_error_is_a_value_error():
    assert issubclass(ConfigError, ValueError)


# ---------------------------------------------------------------------------
# Timestamp jitter
# ---------------------------------------------------------------------------

def test_jitter_seeded_exact_offsets():
    points = [(1.0, 10.0), (2.0, 20.0), (3.0, 30.0)]
    jittered = apply_timestamp_jitter(points, 0.1, seed=7)
    expected = [0.9814723333052915, 2.031738647558769, 3.047601008781658]
    assert [value for _, value in jittered] == [10.0, 20.0, 30.0]
    for (timestamp, _), want in zip(jittered, expected):
        assert abs(timestamp - want) < 1e-12


def test_jitter_seeded_is_independent_of_batching_and_varies_by_timestamp():
    points = [(1.0, 10.0), (2.0, 20.0), (3.0, 30.0)]
    individual = [apply_timestamp_jitter([point], 0.1, seed=7)[0] for point in points]
    assert apply_timestamp_jitter(points, 0.1, seed=7) == individual
    assert len({jittered[0] - point[0] for jittered, point in zip(individual, points)}) == 3


def test_jitter_zero_is_identical_and_unseeded_stays_within_amplitude():
    points = [(1.0, 10.0), (2.0, 20.0)]
    assert apply_timestamp_jitter(points, 0.0, seed=7) == points
    unseeded = apply_timestamp_jitter([(float(i), 0.0) for i in range(200)], 0.1)
    assert all(abs(t - i) <= 0.1 for i, (t, _) in enumerate(unseeded))
    assert len({t - i for i, (t, _) in enumerate(unseeded)}) > 100


def test_jitter_preserves_strict_order_for_a_valid_config():
    points = [(t, t * 2) for t in iter_grid(0.0, 10.0, points_per_second=4)]
    timestamps = [t for t, _ in apply_timestamp_jitter(points, 0.1, seed=99)]
    assert all(earlier < later for earlier, later in zip(timestamps, timestamps[1:]))


# ---------------------------------------------------------------------------
# Simulated gaps
# ---------------------------------------------------------------------------

def test_gap_window_bounded_spacing_and_no_overlap():
    config = make_gap_config(seed=123)
    starts, previous_end = [], None
    for n in range(5000):
        start, end = gap_window(config, n)
        assert 10.0 <= end - start <= 30.0
        if previous_end is not None:
            assert start >= previous_end
        starts.append(start)
        previous_end = end
    spacings = [b - a for a, b in zip(starts, starts[1:])]
    assert min(spacings) >= 120.0 and max(spacings) <= 240.0


def test_gap_window_no_overlap_at_equality_boundary():
    config = make_gap_config(
        seed=7, gap_min_duration_seconds=5, gap_max_duration_seconds=30,
        gap_min_interval_seconds=30, gap_max_interval_seconds=90,
    )
    previous_end = None
    for n in range(5000):
        start, end = gap_window(config, n)
        if previous_end is not None:
            assert start >= previous_end - 1e-9
        previous_end = end


def test_in_gap_matches_brute_force():
    config = make_gap_config(seed=123)
    rng = random.Random(9)
    for _ in range(5000):
        t = rng.uniform(0, 5000 * config["pitch"])
        center = int(t // config["pitch"])
        brute = any(
            gap_window(config, n)[0] <= t < gap_window(config, n)[1]
            for n in range(max(0, center - 3), center + 4)
        )
        assert in_gap(config, t) == brute


def test_gap_window_reproducible_per_seed_and_pinned():
    windows = lambda seed: [gap_window(make_gap_config(seed=seed), n) for n in range(100)]  # noqa: E731
    assert windows(123) == windows(123) and windows(123) != windows(124)
    # Freezes the hash payload format and draw order (offset, then duration).
    start, end = gap_window(make_gap_config(seed=7), 1000)
    assert start == pytest.approx(180011.7885872335, abs=1e-9)
    assert end == pytest.approx(180037.7907425121, abs=1e-9)
    start, end = gap_window(make_gap_config(seed=123), 50)
    assert start == pytest.approx(8983.279593904166, abs=1e-9)
    assert end == pytest.approx(9000.975331007743, abs=1e-9)


def test_apply_gaps_empty_points_and_half_open_boundaries():
    config = make_gap_config(seed=123)
    assert apply_gaps([], config) == ([], 0, 0)
    start, end = gap_window(config, 50)
    kept, removed, window_count = apply_gaps([(start, 1.0), ((start + end) / 2, 2.0), (end, 3.0)], config)
    assert kept == [(end, 3.0)] and removed == 2 and window_count >= 1


def test_apply_gaps_pinned_result_and_window_count():
    config = make_gap_config(seed=123)
    t0 = 1775822400.0
    points = [(t0 + i, 1.0) for i in range(1, 601)]
    kept, removed, window_count = apply_gaps(points, config)
    assert (len(kept), removed, window_count) == (536, 64, 4)
    assert count_gap_windows(config, t0 + 1, t0 + 600) == 4


def test_build_gap_config_derives_pitch_offset_and_seed_from_settings():
    cache = FakeCache()
    config = build_gap_config(load_settings({"gap_seed": "5"}), cache)
    assert config == {
        "enabled": True, "min_duration": 10.0, "max_duration": 30.0, "min_interval": 120.0,
        "max_interval": 240.0, "pitch": 180.0, "offset": 30.0, "seed": 5,
    }
    assert cache.values == {}
    disabled = build_gap_config(load_settings({"gap_enabled": "false"}), cache)
    assert disabled["enabled"] is False and disabled["seed"] is None and cache.values == {}


# ---------------------------------------------------------------------------
# Cache helpers
# ---------------------------------------------------------------------------

def test_last_time_cache_helpers_use_the_published_key():
    cache = FakeCache()
    assert get_last_time(cache) is None
    set_last_time(cache, 12345.678)
    assert get_last_time(cache) == 12345.678
    assert cache.values == {"signal_gen:last_time": 12345.678}
    assert (CACHE_KEY, GAP_SEED_CACHE_KEY) == ("signal_gen:last_time", "signal_gen:gap_seed")


def test_resolve_gap_seed_prefers_configured_then_cached_then_generates():
    cache = FakeCache()
    assert resolve_gap_seed(cache, 42) == 42 and cache.values == {}
    generated = resolve_gap_seed(cache, None)
    assert isinstance(generated, int) and cache.values == {GAP_SEED_CACHE_KEY: generated}
    assert resolve_gap_seed(cache, None) == generated
    cache.values[GAP_SEED_CACHE_KEY] = "77"
    assert resolve_gap_seed(cache, None) == 77


# ---------------------------------------------------------------------------
# Grid: point k at k / points_per_second seconds of Unix time, F1
# ---------------------------------------------------------------------------

def test_grid_basic_excludes_the_start_and_resumes_without_overlap():
    assert list(iter_grid(0.0, 1.0, 4)) == [0.25, 0.5, 0.75, 1.0]
    assert list(iter_grid(0.0, 0.2, 4)) == []
    first_run = list(iter_grid(0.0, 0.6, 4))
    assert first_run + list(iter_grid(first_run[-1], 1.0, 4)) == [0.25, 0.5, 0.75, 1.0]


def test_grid_points_are_index_over_rate_wherever_the_window_starts():
    index_at_base_time = 3 * 1_700_000_000
    expected = [(index_at_base_time + k) / 3 for k in range(1, 7)]
    assert list(iter_grid(BASE_TIME, BASE_TIME + 2, 3)) == expected
    assert list(iter_grid(BASE_TIME + 0.123, BASE_TIME + 2, 3)) == expected
    assert list(iter_grid(BASE_TIME + 0.5, BASE_TIME + 2.2, 3)) == expected[1:]


@pytest.mark.parametrize("last_time", [BASE_TIME, BASE_TIME + 5, 1e308], ids=["now", "ahead", "far-future"])
def test_grid_is_empty_when_last_time_is_not_before_now(last_time):
    # The index of such a last_time is never computed: for 1e308 at this rate it would overflow.
    assert list(iter_grid(last_time, BASE_TIME, 1_000_000)) == []
    assert count_grid_points_left(last_time, BASE_TIME, 1_000_000) == 0


@pytest.mark.parametrize("rate", [0.3, 3, 7, 300, 1_000_000])
def test_grid_index_is_exact_at_and_just_before_every_grid_point(rate):
    # floor(moment * rate) alone is one short at some points of 300/s and one over just before some of 3, 7 and 1e6/s.
    first = grid_index(BASE_TIME, rate)
    for index in range(first, first + 3000):
        moment = grid_time(index, rate)
        assert grid_index(moment, rate) == index
        assert grid_index(math.nextafter(moment, 0), rate) == index - 1


@pytest.mark.parametrize("now_offset, expected", [(5.5, 0), (6.0, 1), (12.0, 4)])
def test_count_grid_points_left(now_offset, expected):
    assert count_grid_points_left(BASE_TIME + 5, BASE_TIME + now_offset, 0.5) == expected


@pytest.mark.parametrize("rate, window, expected", [
    (0.3, 1000, 300), (3, 100, 300), (10, 100, 1000), (1_000_000, 1 / 64, 15_625),
])
def test_exact_point_count_and_increasing_times_however_the_window_is_split(rate, window, expected):
    args = quiet_args(points_per_second=rate)
    whole, split = FakeLocal(), FakeLocal()
    run(whole, args, BASE_TIME, BASE_TIME + window)
    set_last_time(split.cache, BASE_TIME)
    for part in range(1, 8):
        resume(split, args, BASE_TIME + window * part / 7)
    times = written_times_ns(split)
    assert times == written_times_ns(whole) and len(times) == expected
    assert all(earlier < later for earlier, later in zip(times, times[1:]))


@pytest.mark.parametrize("last_time, first_second", [
    (BASE_TIME + 0.123, 1),
    (BASE_TIME + 0.5, 1),
    (math.nextafter(BASE_TIME + 1, 0), 1),
    (BASE_TIME + 1, 2),
], ids=["another-version", "another-rate", "one-float-step-before-a-grid-point", "grid-point-not-repeated"])
def test_generation_continues_at_the_first_grid_point_strictly_after_last_time(last_time, first_second):
    local = FakeLocal()
    run(local, quiet_args(), last_time, BASE_TIME + 3.5)
    assert written_times_ns(local) == [nominal_ns(BASE_TIME + k) for k in range(first_second, 4)]
    assert get_last_time(local.cache) == BASE_TIME + 3


def test_f1_low_rate_averages_the_configured_points_per_tick(clock):
    args = quiet_args(points_per_second=0.3)
    local = FakeLocal()
    process_scheduled_call(local, IGNORED_CALL_TIME, args)
    per_tick = []
    for _ in range(200):
        clock.now += 5
        before = len(written_rows(local))
        process_scheduled_call(local, IGNORED_CALL_TIME, args)
        per_tick.append(len(written_rows(local)) - before)
    assert sum(per_tick) == 300
    assert set(per_tick) == {1, 2}
    assert not any("No points to generate" in text for text in local.messages("info"))


def test_f1_same_nominal_timestamps_however_the_window_is_split(clock):
    args = quiet_args(points_per_second=0.3, waveforms="constant:value=1 noise:stddev=1:seed=3")
    split, whole = FakeLocal(), FakeLocal()
    process_scheduled_call(split, IGNORED_CALL_TIME, args)
    for _ in range(40):
        clock.now += 5
        process_scheduled_call(split, IGNORED_CALL_TIME, args)
    clock.now = BASE_TIME
    process_scheduled_call(whole, IGNORED_CALL_TIME, args)
    clock.now = BASE_TIME + 200
    process_scheduled_call(whole, IGNORED_CALL_TIME, args)
    assert written_times_ns(split) == written_times_ns(whole)
    assert written_values(split) == written_values(whole)
    assert len(written_rows(whole)) == 60


def test_f1_no_points_keeps_last_time_and_logs_the_old_text():
    local = FakeLocal()
    result = run(local, quiet_args(points_per_second=0.1), BASE_TIME, BASE_TIME + 5)
    assert local.messages("info") == ["[tid] No points to generate (interval too short)"]
    assert local.writes == [] and local.cache.last_time_history() == [BASE_TIME]
    assert get_last_time(local.cache) == BASE_TIME and result.written == 0 and not result.failed


CLOCK_BEHIND_TEXT = "[tid] Clock is 5.000 s behind the last generated point; no points until it catches up"


def test_clock_behind_the_last_point_warns_and_keeps_last_time():
    local = FakeLocal()
    result = run(local, quiet_args(), BASE_TIME + 5, BASE_TIME)
    assert local.messages("warn") == [CLOCK_BEHIND_TEXT] and local.messages("info") == []
    assert local.writes == [] and local.cache.last_time_history() == [BASE_TIME + 5]
    assert result.written == 0 and not result.failed


@pytest.mark.parametrize("args, last_time_offset, now_offset", [
    ({}, 0.0, 0.0),
    ({}, 0.5, 0.0),
    ({}, 1.0, 0.0),
    ({"points_per_second": 0.1}, 1.0, 9.0),
    ({"points_per_second": 0.1}, 5.0, 0.0),
], ids=["now", "half-interval", "exactly-interval", "slow-rate-between-grid-points", "slow-rate-within-interval"])
def test_no_points_without_a_clock_lag_logs_info(args, last_time_offset, now_offset):
    local = FakeLocal()
    run(local, quiet_args(**args), BASE_TIME + last_time_offset, BASE_TIME + now_offset)
    assert local.messages("info") == ["[tid] No points to generate (interval too short)"]
    assert local.messages("warn") == [] and get_last_time(local.cache) == BASE_TIME + last_time_offset


def test_clock_behind_warning_through_the_entry_point(clock):
    local = FakeLocal()
    process_scheduled_call(local, IGNORED_CALL_TIME, quiet_args())
    clock.now = BASE_TIME - 5
    process_scheduled_call(local, IGNORED_CALL_TIME, quiet_args())
    assert re.fullmatch(r"\[[0-9a-f]{8}\] Clock is 5\.000 s behind the last generated point; no points until it catches up",
                        local.messages("warn")[0])
    assert local.writes == [] and get_last_time(local.cache) == BASE_TIME


def test_f1_chunk_removed_entirely_by_gaps_writes_nothing_and_advances_last_time():
    local = FakeLocal()
    args = quiet_args(gap_enabled="true", gap_seed=1, **ALL_GAP_OVERRIDES)
    result = run(local, args, BASE_TIME + 10, BASE_TIME + 15)
    assert local.writes == [] and local.write_calls == 0
    assert get_last_time(local.cache) == BASE_TIME + 15
    assert (result.generated, result.written, result.removed) == (5, 0, 5)
    assert local.messages("info") == ["[tid] Wrote 0 points to signal.value (5 generated, 5 removed by 1 gap windows)"]


# ---------------------------------------------------------------------------
# Entry point: first run, window, call_time, configuration errors
# ---------------------------------------------------------------------------

def test_first_run_sets_last_time_to_the_clock_and_writes_nothing(clock):
    local = FakeLocal()
    process_scheduled_call(local, IGNORED_CALL_TIME, quiet_args(gap_enabled="true"))
    assert local.writes == [] and get_last_time(local.cache) == BASE_TIME
    assert re.fullmatch(r"\[[0-9a-f]{8}\] Signal generator initializing, first data on next execution",
                        local.messages("info")[0])
    assert isinstance(local.cache.values[GAP_SEED_CACHE_KEY], int)


def test_first_run_with_disabled_gaps_stores_no_gap_seed(clock):
    local = FakeLocal()
    process_scheduled_call(local, None, quiet_args())
    assert GAP_SEED_CACHE_KEY not in local.cache.values and get_last_time(local.cache) == BASE_TIME


def test_args_none_is_accepted(clock):
    local = FakeLocal()
    process_scheduled_call(local, IGNORED_CALL_TIME, None)
    assert local.messages("error") == [] and get_last_time(local.cache) == BASE_TIME


def test_window_ends_at_the_clock_and_call_time_is_ignored(clock):
    local = FakeLocal()
    args = quiet_args(points_per_second=2)
    process_scheduled_call(local, datetime(1999, 1, 1), args)
    clock.now = BASE_TIME + 2.7
    process_scheduled_call(local, datetime(2040, 1, 1), args)
    assert written_times_ns(local) == [nominal_ns(BASE_TIME + k * 0.5) for k in (1, 2, 3, 4, 5)]
    assert get_last_time(local.cache) == BASE_TIME + 2.5


def test_next_run_continues_from_the_last_nominal_point(clock):
    local = FakeLocal()
    args = quiet_args()
    process_scheduled_call(local, None, args)
    for now in (BASE_TIME + 3.5, BASE_TIME + 3.9, BASE_TIME + 6):
        clock.now = now
        process_scheduled_call(local, None, args)
    assert written_times_ns(local) == [nominal_ns(BASE_TIME + k) for k in range(1, 7)]
    assert sum("No points to generate" in text for text in local.messages("info")) == 1


def test_configuration_error_logs_and_returns_before_any_work(clock):
    local = FakeLocal()
    process_scheduled_call(local, IGNORED_CALL_TIME, {"points_per_second": "0"})
    process_scheduled_call(local, IGNORED_CALL_TIME, {"bogus": "1"})
    errors = local.messages("error")
    assert re.fullmatch(r"\[[0-9a-f]{8}\] Configuration error: points_per_second: must be greater than 0, got '0'",
                        errors[0])
    assert "Configuration error: Trigger arguments may not set 'bogus'" in errors[1]
    assert local.writes == [] and local.cache.values == {} and local.messages("info") == []


def test_unexpected_error_is_logged_and_never_raised(clock, monkeypatch):
    local = FakeLocal()
    set_last_time(local.cache, BASE_TIME)

    def boom(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(sg, "run_generation", boom)
    process_scheduled_call(local, IGNORED_CALL_TIME, quiet_args())
    assert re.fullmatch(r"\[[0-9a-f]{8}\] Unexpected error: RuntimeError: boom", local.messages("error")[0])


def test_keyboard_interrupt_is_not_swallowed(clock, monkeypatch):
    local = FakeLocal()
    set_last_time(local.cache, BASE_TIME)

    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(sg, "run_generation", interrupted)
    with pytest.raises(KeyboardInterrupt):
        process_scheduled_call(local, IGNORED_CALL_TIME, quiet_args())


def test_current_time_is_the_unix_clock(monkeypatch):
    monkeypatch.setattr(sg, "time", SimpleNamespace(time=lambda: 123.5))
    assert sg.current_time() == 123.5


# ---------------------------------------------------------------------------
# One grid for every trigger: same seeds, cache reset
# ---------------------------------------------------------------------------

def drive_trigger(clock, args, first_run, period, runs):
    """Run a trigger with its own cache: the first call initializes, each of the `runs` later calls generates."""
    local = FakeLocal()
    for n in range(runs + 1):
        clock.now = first_run + n * period
        process_scheduled_call(local, None, args)
    return local


def test_two_triggers_with_the_same_seeds_write_identical_rows_over_their_common_range(clock):
    args = {
        "points_per_second": "3",
        "waveforms": "noise:stddev=1:seed=3 spike:probability=0.2:seed=4",
        "jitter_seed": "5",
        "gap_seed": "6",
        "gap_min_duration_seconds": "2",
        "gap_max_duration_seconds": "4",
        "gap_min_interval_seconds": "10",
        "gap_max_interval_seconds": "20",
    }
    early = drive_trigger(clock, args, BASE_TIME + 0.123, period=5, runs=40)
    late = drive_trigger(clock, args, BASE_TIME + 35.456, period=7, runs=30)
    starts_at, ends_at = written_times_ns(late)[0], written_times_ns(early)[-1]
    common = [row for row in written_rows(early) if row["time"] >= starts_at]
    assert common == [row for row in written_rows(late) if row["time"] <= ends_at]
    # 494 grid points lie in the common range; gaps removed 102 of them.
    assert (len(written_rows(early)), len(written_rows(late)), len(common)) == (483, 499, 392)


def test_points_stay_on_the_same_grid_after_a_cache_reset(clock):
    args = quiet_args(points_per_second=2)
    before = drive_trigger(clock, args, BASE_TIME + 0.123, period=5, runs=1)
    after = drive_trigger(clock, args, BASE_TIME + 35.777, period=5, runs=1)
    assert written_times_ns(before) == [nominal_ns(BASE_TIME + k / 2) for k in range(1, 11)]
    assert written_times_ns(after) == [nominal_ns(BASE_TIME + k / 2) for k in range(72, 82)]
    # The first run stores the clock itself; only a generated point moves last_time onto the grid.
    assert after.cache.last_time_history() == [BASE_TIME + 35.777, BASE_TIME + 40.5]


# ---------------------------------------------------------------------------
# Output schema and write routing
# ---------------------------------------------------------------------------

def test_written_rows_have_the_documented_schema(clock):
    local = FakeLocal()
    args = quiet_args(measurement="sig", field="reading", tags="host:server01 env:prod", waveforms="constant:value=30")
    process_scheduled_call(local, None, args)
    clock.now = BASE_TIME + 2
    process_scheduled_call(local, None, args)
    assert written_rows(local) == [
        {"measurement": "sig", "tags": {"host": "server01", "env": "prod"},
         "fields": {"reading": ["float64", 30.0]}, "time": nominal_ns(BASE_TIME + k)}
        for k in (1, 2)
    ]
    assert local.writes[0]["no_sync"] is True


def test_integer_sum_is_written_as_a_float_field():
    local = FakeLocal()
    args = quiet_args(waveforms='[{"type":"constant","value":5}]')
    run(local, args, BASE_TIME, BASE_TIME + 2)
    assert [row["fields"] for row in written_rows(local)] == [{"value": ["float64", 5.0]}] * 2


@pytest.mark.parametrize("extra, database", [({}, None), ({"target_database": "other_db"}, "other_db")])
def test_target_database_selects_the_write_call(extra, database):
    local = FakeLocal()
    run(local, quiet_args(**extra), BASE_TIME, BASE_TIME + 2)
    assert [write["database"] for write in local.writes] == [database]
    assert local.writes[0]["no_sync"] is True


def test_seeded_jitter_moves_written_time_but_not_last_time():
    local = FakeLocal()
    run(local, quiet_args(jitter_amplitude_seconds=0.1, jitter_seed=7), BASE_TIME, BASE_TIME + 1)
    expected = apply_timestamp_jitter([(BASE_TIME + 1, 1.0)], 0.1, 7)[0][0]
    assert written_times_ns(local) == [nominal_ns(expected)] != [nominal_ns(BASE_TIME + 1)]
    assert get_last_time(local.cache) == BASE_TIME + 1


# ---------------------------------------------------------------------------
# Chunked writing, F4, build and generation failures
# ---------------------------------------------------------------------------

def test_chunk_size_is_ten_thousand_and_last_time_moves_per_chunk():
    assert sg.GENERATION_CHUNK_SIZE == 10_000
    local = FakeLocal()
    args = quiet_args(points_per_second=10000)
    result = run(local, args, BASE_TIME, BASE_TIME + 2.5)
    assert [len(write["rows"]) for write in local.writes] == [10000, 10000, 5000]
    assert local.cache.last_time_history() == [BASE_TIME, BASE_TIME + 1, BASE_TIME + 2, BASE_TIME + 2.5]
    assert result.generated == result.written == 25000
    assert local.messages("info") == ["[tid] Wrote 25000 points to signal.value"]


def test_f4_write_failure_in_the_middle_keeps_last_time_after_the_last_written_chunk(small_chunks):
    local = FakeLocal()
    local.fail_on = {2: RuntimeError("disk full")}
    result = run(local, quiet_args(), BASE_TIME, BASE_TIME + 10)
    assert len(local.writes) == 1 and len(written_rows(local)) == 4
    assert get_last_time(local.cache) == BASE_TIME + 4
    assert local.log == [
        ("info", "[tid] Wrote 4 points to signal.value"),
        ("error", "[tid] Batch write failed: disk full"),
    ]
    assert result.failed and result.written == 4

    local.fail_on = {}
    resume(local, quiet_args(), BASE_TIME + 10)
    times = written_times_ns(local)
    assert times == [nominal_ns(BASE_TIME + k) for k in range(1, 11)]
    assert get_last_time(local.cache) == BASE_TIME + 10


def test_f4_write_failure_in_the_first_chunk_writes_nothing_and_keeps_last_time(small_chunks):
    local = FakeLocal()
    local.fail_on = {1: RuntimeError("down")}
    run(local, quiet_args(), BASE_TIME, BASE_TIME + 10)
    assert local.writes == [] and get_last_time(local.cache) == BASE_TIME
    assert local.log == [("error", "[tid] Batch write failed: down")]


def test_line_builder_failure_writes_nothing_and_keeps_last_time(monkeypatch):
    monkeypatch.setattr(builtins, "LineBuilder", RejectingLineBuilder)
    local = FakeLocal()
    result = run(local, quiet_args(), BASE_TIME, BASE_TIME + 5)
    assert local.write_calls == 0 and get_last_time(local.cache) == BASE_TIME
    assert local.log == [("error", "[tid] Cannot build lines: invalid measurement name")]
    assert result.failed


def test_waveform_failure_is_reported_as_cannot_generate_points(monkeypatch):
    def broken_waveform(waveform_configs):
        def waveform(t):
            raise ZeroDivisionError("division by zero")
        return waveform

    monkeypatch.setattr(sg, "build_waveform", broken_waveform)
    local = FakeLocal()
    run(local, quiet_args(), BASE_TIME, BASE_TIME + 3)
    assert local.log == [("error", "[tid] Cannot generate points: division by zero")]
    assert local.write_calls == 0 and get_last_time(local.cache) == BASE_TIME


def test_gap_failure_is_reported_as_cannot_generate_points(monkeypatch):
    def broken_gaps(points, gap_config):
        raise RuntimeError("gap schedule failed")

    monkeypatch.setattr(sg, "apply_gaps", broken_gaps)
    local = FakeLocal()
    run(local, quiet_args(gap_enabled="true", gap_seed=1), BASE_TIME, BASE_TIME + 3)
    assert local.log == [("error", "[tid] Cannot generate points: gap schedule failed")]
    assert local.write_calls == 0 and get_last_time(local.cache) == BASE_TIME


def test_failure_after_a_written_chunk_logs_the_real_count_first(small_chunks, monkeypatch):
    calls = []

    def second_chunk_fails(points, amplitude, seed=None):
        calls.append(len(points))
        if len(calls) == 2:
            raise RuntimeError("late failure")
        return points

    monkeypatch.setattr(sg, "apply_timestamp_jitter", second_chunk_fails)
    local = FakeLocal()
    run(local, quiet_args(), BASE_TIME, BASE_TIME + 10)
    assert local.log == [
        ("info", "[tid] Wrote 4 points to signal.value"),
        ("error", "[tid] Cannot generate points: late failure"),
    ]
    assert get_last_time(local.cache) == BASE_TIME + 4


# ---------------------------------------------------------------------------
# F5: cap and backlog
# ---------------------------------------------------------------------------

def test_f5_cap_equal_to_the_window_warns_nothing():
    local = FakeLocal()
    run(local, quiet_args(max_points_per_run=5), BASE_TIME, BASE_TIME + 5)
    assert len(written_rows(local)) == 5 and local.messages("warn") == []


def test_f5_one_point_over_the_cap_warns_and_the_next_run_catches_up():
    local = FakeLocal()
    args = quiet_args(max_points_per_run=5)
    run(local, args, BASE_TIME, BASE_TIME + 6)
    assert len(written_rows(local)) == 5
    assert local.messages("warn") == ["[tid] Backlog: 1 points behind, writing 5 per run"]
    resume(local, args, BASE_TIME + 6)
    assert written_times_ns(local) == [nominal_ns(BASE_TIME + k) for k in range(1, 7)]
    assert len(local.messages("warn")) == 1


def test_f5_backlog_is_worked_off_in_slices():
    local = FakeLocal()
    args = quiet_args(max_points_per_run=5)
    run(local, args, BASE_TIME, BASE_TIME + 12)
    resume(local, args, BASE_TIME + 12)
    resume(local, args, BASE_TIME + 12)
    assert local.messages("warn") == [
        "[tid] Backlog: 7 points behind, writing 5 per run",
        "[tid] Backlog: 2 points behind, writing 5 per run",
    ]
    assert written_times_ns(local) == [nominal_ns(BASE_TIME + k) for k in range(1, 13)]


def test_f5_cap_limits_the_points_across_chunks(small_chunks):
    local = FakeLocal()
    run(local, quiet_args(max_points_per_run=6), BASE_TIME, BASE_TIME + 100)
    assert [len(write["rows"]) for write in local.writes] == [4, 2]
    assert local.messages("warn") == ["[tid] Backlog: 94 points behind, writing 6 per run"]


@pytest.mark.parametrize("rate, window, points", [(0.3, 101, 30), (3, 10.2, 30), (1_000_000, 0.125, 125_000)])
def test_f5_backlog_is_the_exact_number_of_grid_points_left(rate, window, points):
    local = FakeLocal()
    run(local, quiet_args(points_per_second=rate, max_points_per_run=4), BASE_TIME, BASE_TIME + window)
    assert local.messages("warn") == [f"[tid] Backlog: {points - 4} points behind, writing 4 per run"]
    # The next run with no cap writes exactly the announced remainder.
    resume(local, quiet_args(points_per_second=rate), BASE_TIME + window)
    assert len(written_rows(local)) == points


# ---------------------------------------------------------------------------
# Final log: N written, G generated, R removed, K gap windows
# ---------------------------------------------------------------------------

def test_final_log_without_removed_points_has_only_the_count():
    local = FakeLocal()
    run(local, quiet_args(), BASE_TIME, BASE_TIME + 3)
    assert local.messages("info") == ["[tid] Wrote 3 points to signal.value"]


def test_final_log_names_generated_removed_and_gap_windows():
    t0 = 1775822400.0
    local = FakeLocal()
    run(local, quiet_args(gap_enabled="true", gap_seed=123), t0, t0 + 600)
    assert local.messages("info") == ["[tid] Wrote 536 points to signal.value (600 generated, 64 removed by 4 gap windows)"]
    assert len(written_rows(local)) == 536


def test_gap_windows_are_counted_once_for_the_whole_run(small_chunks):
    local = FakeLocal()
    run(local, quiet_args(gap_enabled="true", gap_seed=1, **ALL_GAP_OVERRIDES), BASE_TIME + 10, BASE_TIME + 15)
    assert local.write_calls == 0
    assert local.messages("info") == ["[tid] Wrote 0 points to signal.value (5 generated, 5 removed by 1 gap windows)"]


def test_chunking_does_not_change_the_gap_result(monkeypatch):
    t0 = 1775822400.0
    chunked, whole = FakeLocal(), FakeLocal()
    args = quiet_args(gap_enabled="true", gap_seed=123)
    monkeypatch.setattr(sg, "GENERATION_CHUNK_SIZE", 100)
    run(chunked, args, t0, t0 + 600)
    monkeypatch.setattr(sg, "GENERATION_CHUNK_SIZE", 10_000)
    run(whole, args, t0, t0 + 600)
    assert written_times_ns(chunked) == written_times_ns(whole)
    assert chunked.messages("info") == whole.messages("info")
    assert get_last_time(chunked.cache) == get_last_time(whole.cache) == t0 + 600


def test_gap_schedule_survives_catch_up_split_into_runs(clock):
    t0 = 1775822400.0
    clock.now = t0
    args = quiet_args(gap_enabled="true", gap_seed=123)
    split, single = FakeLocal(), FakeLocal()
    process_scheduled_call(split, None, args)
    process_scheduled_call(single, None, args)
    for seconds in range(10, 601, 10):
        clock.now = t0 + seconds
        process_scheduled_call(split, None, args)
    clock.now = t0 + 600
    process_scheduled_call(single, None, args)
    config = make_gap_config(seed=123)
    expected = [nominal_ns(t0 + k) for k in range(1, 601) if not in_gap(config, t0 + k)]
    assert written_times_ns(split) == written_times_ns(single) == expected


def test_auto_gap_seed_is_stable_across_runs(clock):
    local = FakeLocal()
    args = quiet_args(gap_enabled="true")
    process_scheduled_call(local, None, args)
    seed = local.cache.values[GAP_SEED_CACHE_KEY]
    for seconds in (10, 20, 30):
        clock.now = BASE_TIME + seconds
        process_scheduled_call(local, None, args)
    assert local.cache.values[GAP_SEED_CACHE_KEY] == seed
