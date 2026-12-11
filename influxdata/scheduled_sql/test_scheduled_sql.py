import ast
import builtins
import json
import re
import sys
import time
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

# The repository copy of influxdata-plugin-utils, whose version the plugin requires.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "influxdata-plugin-utils" / "src"))
sys.path.insert(0, str(Path(__file__).parent))

import scheduled_sql as plugin  # noqa: E402
from scheduled_sql import ConfigError, load_settings  # noqa: E402

QUERY = "SELECT 1 WHERE time >= $start AND time < $end"
BASE = {"task_name": "daily", "query": QUERY, "interval": "1min", "target_table": "out"}


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch, tmp_path):
    """No setting leaks in from the environment; the plugin directory is a temporary one."""
    for name in plugin.SCHEDULED_NAMES:
        monkeypatch.delenv(f"{plugin.ENV_PREFIX}{name.upper()}", raising=False)
    monkeypatch.setenv("PLUGIN_DIR", str(tmp_path))


def http_settings(body=None, args=None, headers=None, params=None):
    raw = None if body is None else json.dumps(body).encode()
    return load_settings(
        BASE if args is None else args,
        request_body=raw,
        request_headers=headers,
        query_parameters=params,
        http=True,
    )


# --- settings: defaults, layers, values ---


def test_defaults_of_a_scheduled_run():
    settings, call = load_settings(BASE)

    assert call is None
    assert settings.interval == timedelta(minutes=1)
    assert settings.offset == timedelta(minutes=1)
    assert settings.chunk_size == settings.interval
    assert settings.checkpoint_lookback == timedelta(days=2)
    assert settings.max_chunks_per_run == 24 and settings.max_rows == 100_000
    assert settings.on_stale_checkpoint == "last_interval"
    assert settings.timezone is timezone.utc
    assert settings.tag_columns == () and settings.raise_on_failure is False
    assert settings.target_database is None and settings.source_database is None


def test_the_default_lookback_follows_a_long_interval():
    settings, _ = load_settings({**BASE, "interval": "7d"})

    assert settings.checkpoint_lookback == timedelta(days=14)


def test_environment_arguments_and_toml_override_each_other_in_that_order(monkeypatch, tmp_path):
    (tmp_path / "task.toml").write_text('offset = "5min"\nmax_rows = 7\n')
    monkeypatch.setenv(f"{plugin.ENV_PREFIX}OFFSET", "3min")
    assert load_settings(BASE)[0].offset == timedelta(minutes=3)

    assert load_settings({**BASE, "offset": "4min"})[0].offset == timedelta(minutes=4)

    settings, _ = load_settings({**BASE, "offset": "4min", "config_file_path": "task.toml"})
    assert settings.offset == timedelta(minutes=5) and settings.max_rows == 7


def test_the_toml_wins_over_an_argument_for_a_pinned_key_without_a_conflict(tmp_path):
    (tmp_path / "task.toml").write_text('target_table = "from_toml"\n')

    settings, _ = load_settings({**BASE, "target_table": "from_args", "config_file_path": "task.toml"})

    assert settings.target_table == "from_toml"


def test_the_config_file_path_comes_from_the_environment_and_an_argument_goes_first(monkeypatch, tmp_path):
    (tmp_path / "task.toml").write_text("max_rows = 9\n")
    (tmp_path / "other.toml").write_text("max_rows = 4\n")
    monkeypatch.setenv(plugin.CONFIG_FILE_ENV, "task.toml")

    assert load_settings(BASE)[0].max_rows == 9
    assert load_settings({**BASE, "config_file_path": "other.toml"})[0].max_rows == 4


@pytest.mark.parametrize(
    "args, text",
    [
        ({**BASE, "config_file_path": "task.json"}, ".toml"),
        ({**BASE, "nope": "1"}, "nope"),
        ({**BASE, "dry_run": "true"}, "dry_run"),
        ({**BASE, "config_file_path": "missing.toml"}, "missing.toml"),
        ({**BASE, "config_file_path": "names_itself.toml"}, "config_file_path"),
    ],
)
def test_unusable_arguments_are_refused(args, text, tmp_path):
    (tmp_path / "names_itself.toml").write_text('config_file_path = "other.toml"\n')

    with pytest.raises(ConfigError, match=text):
        load_settings(args)


@pytest.mark.parametrize(
    "override, text",
    [
        ({"interval": "1m"}, "Unknown duration unit"),
        ({"interval": "0s"}, "interval"),
        ({"interval": "1500ms"}, "interval"),
        ({"offset": "1s"}, "offset"),
        ({"chunk_size": "90s"}, "chunk_size"),
        ({"chunk_size": "30s"}, "chunk_size"),
        ({"checkpoint_lookback": "90s"}, "checkpoint_lookback"),
        ({"interval": "213504d"}, "interval must be at most 213503 days"),
        ({"offset": "213504d"}, "offset must be at most 213503 days"),
        ({"chunk_size": "213504d"}, "chunk_size must be at most 213503 days"),
        ({"checkpoint_lookback": "213504d"}, "checkpoint_lookback must be at most 213503 days"),
        ({"max_chunks_per_run": "0"}, "max_chunks_per_run"),
        ({"max_chunks_per_run": "1001"}, "max_chunks_per_run"),
        ({"max_rows": "1000001"}, "max_rows"),
        ({"max_rows": "0"}, "max_rows"),
        ({"task_name": "x" * 129}, "128"),
        ({"task_name": "a\nb"}, "line breaks"),
        ({"task_name": "a\tb"}, "tab"),
        ({"task_name": "a\\"}, "backslash"),
        ({"task_name": "a\ud800"}, "stored as UTF-8"),
        ({"query": "SELECT 1"}, r"\$start and \$end"),
        ({"query": "SELECT $start_x, $end"}, r"\$start and \$end"),
        ({"target_table": "#x"}, "target_table"),
        ({"target_table": "a\\b"}, "target_table"),
        ({"target_table": "scheduled_sql_runs"}, "scheduled_sql_runs"),
        ({"target_table": "a\nb"}, "line breaks"),
        ({"target_database": "a\nb"}, "line breaks"),
        ({"on_stale_checkpoint": "skip"}, "on_stale_checkpoint"),
        ({"timezone": "Mars/Base"}, "unknown time zone"),
        ({"timezone": "Europe/Berlin", "interval": "1h"}, "whole number of days"),
        ({"timezone": "Europe/London", "interval": "1h"}, "whole number of days"),
        ({"timezone": "Africa/Abidjan", "interval": "1h"}, "whole number of days"),
        ({"tag_columns": "host time"}, "time column"),
        ({"raise_on_failure": "maybe"}, "raise_on_failure"),
    ],
)
def test_invalid_settings_are_refused(override, text):
    with pytest.raises(ConfigError, match=text):
        load_settings({**BASE, **override})


@pytest.mark.parametrize("missing", ["task_name", "query", "interval", "target_table"])
def test_a_missing_required_setting_is_refused(missing):
    args = {key: value for key, value in BASE.items() if key != missing}

    with pytest.raises(ConfigError, match=f"{missing} is required"):
        load_settings(args)


def test_the_time_zone_rules():
    berlin, _ = load_settings({**BASE, "interval": "1d", "timezone": "Europe/Berlin"})
    assert berlin.timezone.key == "Europe/Berlin"

    names = ("UTC", "uct", "Universal", "Zulu", "GMT", "GMT0", "GMT+0", "GMT-0", "Greenwich")
    for name in (*names, *(f"Etc/{name}" for name in names)):
        settings, _ = load_settings({**BASE, "interval": "1h", "timezone": name})
        assert settings.timezone is timezone.utc
    assert not plugin.is_utc_zone(berlin.timezone)


def test_tag_columns_come_from_a_string_or_a_list(tmp_path):
    assert load_settings({**BASE, "tag_columns": "host  region"})[0].tag_columns == ("host", "region")

    (tmp_path / "task.toml").write_text('tag_columns = ["host", "region"]\n')
    toml_settings, _ = load_settings({**BASE, "config_file_path": "task.toml"})
    assert toml_settings.tag_columns == ("host", "region")

    for names, text in (("[1, 2]", "string"), ('["", "a"]', "empty names"), ('[" ", "a"]', "empty names")):
        (tmp_path / "bad.toml").write_text(f"tag_columns = {names}\n")
        with pytest.raises(ConfigError, match=text):
            load_settings({**BASE, "config_file_path": "bad.toml"})


def test_raise_on_failure_is_a_scheduled_setting_only():
    assert load_settings({**BASE, "raise_on_failure": "true"})[0].raise_on_failure is True

    with pytest.raises(ConfigError, match="raise_on_failure"):
        http_settings({"action": "run"}, args={**BASE, "raise_on_failure": "true"})


# --- HTTP: layers of a request ---


def test_a_request_supplies_the_settings_no_lower_layer_has():
    args = {"interval": "1min"}
    body = {"action": "run", "task_name": "t", "query": QUERY, "target_table": "x"}

    settings, call = http_settings(body, args=args)

    assert (settings.task_name, settings.target_table) == ("t", "x")
    assert call.action == "run"


def test_the_body_the_headers_and_the_query_string_override_each_other_in_that_order():
    args = {"interval": "1min", "query": QUERY}
    headers = {
        "x-influxdb3-scheduled-sql-task-name": "from_header",
        "x-influxdb3-scheduled-sql-offset": "8min",
        "x-influxdb3-scheduled-sql-max-rows": "6",
        "host": "x",
        "user-agent": "curl",
    }
    params = {"target_table": "from_query", "offset": "9min"}
    body = {"action": "run", "offset": "7min", "max_rows": 5}

    settings, _ = http_settings(body, args=args, headers=headers, params=params)

    assert (settings.task_name, settings.target_table) == ("from_header", "from_query")
    assert settings.offset == timedelta(minutes=9) and settings.max_rows == 6


@pytest.mark.parametrize(
    "key, value",
    [
        ("task_name", "other"),
        ("query", "SELECT $start, $end"),
        ("interval", "5min"),
        ("target_table", "other"),
        ("target_database", "other"),
        ("source_database", "other"),
        ("tag_columns", ["x"]),
        ("timezone", "UTC"),
    ],
)
@pytest.mark.parametrize("layer", ["body", "header", "query"])
def test_a_request_cannot_change_a_pinned_setting(key, value, layer):
    args = {**BASE, "target_database": "d", "source_database": "s", "tag_columns": "a", "timezone": "UTC"}
    body, headers, params = {"action": "run"}, {}, {}
    if layer == "body":
        body[key] = value
    elif layer == "header":
        headers[plugin.header_name(key).lower()] = value if isinstance(value, str) else " ".join(value)
    else:
        params[key] = value if isinstance(value, str) else " ".join(value)

    with pytest.raises(ConfigError, match="Cannot override pinned keys"):
        http_settings(body, args=args, headers=headers, params=params)


def test_a_request_may_change_an_unpinned_setting():
    settings, _ = http_settings({"action": "run", "max_rows": 5, "offset": "3min"})

    assert settings.max_rows == 5 and settings.offset == timedelta(minutes=3)


def test_a_missing_required_setting_after_all_layers_is_refused():
    with pytest.raises(ConfigError, match="task_name is required"):
        http_settings({"action": "run", "task_name": ""}, args={k: v for k, v in BASE.items() if k != "task_name"})


@pytest.mark.parametrize(
    "body, headers, params, text",
    [
        ({"action": "run", "config_file_path": "x.toml"}, None, None, "config_file_path"),
        ({"action": "run", "nope": 1}, None, None, "nope"),
        ({"action": "run"}, None, {"action": "run"}, "action"),
        ({"action": "run"}, None, {"dry_run": "true"}, "dry_run"),
        ({"action": "run"}, {"x-influxdb3-scheduled-sql-config-file-path": "x.toml"}, None, "config-file-path"),
        ({"action": "run"}, {"x-influxdb3-scheduled-sql-task-nme": "x"}, None, "task-nme"),
        ({"action": "run"}, {"x-influxdb3-scheduled-sql-task_name": "x"}, None, "task_name"),
        ({"action": "run"}, {"x-influxdb3-scheduled-sql-dry-run": "true"}, None, "dry-run"),
    ],
)
def test_a_request_with_a_key_it_may_not_set_is_refused(body, headers, params, text):
    with pytest.raises(ConfigError, match=text):
        http_settings(body, headers=headers, params=params)


def test_headers_without_the_prefix_are_ignored():
    settings, _ = http_settings({"action": "run"}, headers={"x-other": "1", "x-influxdb3-other": "2"})

    assert settings.task_name == "daily"


def test_a_request_meets_the_environment_and_the_toml_layers_below_it(monkeypatch, tmp_path):
    (tmp_path / "task.toml").write_text('target_table = "from_toml"\nmax_rows = 8\n')
    monkeypatch.setenv(f"{plugin.ENV_PREFIX}TASK_NAME", "from_env")
    args = {"interval": "1min", "query": QUERY, "config_file_path": "task.toml"}

    settings, _ = http_settings({"action": "run", "max_rows": 3}, args=args)
    assert (settings.task_name, settings.target_table, settings.max_rows) == ("from_env", "from_toml", 3)

    with pytest.raises(ConfigError, match="Cannot override pinned keys"):
        http_settings({"action": "run", "target_table": "x"}, args=args)
    with pytest.raises(ConfigError, match="Cannot override pinned keys"):
        http_settings({"action": "run", "task_name": "x"}, args=args)


@pytest.mark.parametrize(
    "override, expected_rows",
    [({"max_rows": ""}, 100_000), ({"max_rows": " "}, 100_000), ({"max_rows": 1_000_000}, 1_000_000)],
)
def test_an_empty_value_leaves_the_default_and_the_ceiling_is_allowed(override, expected_rows):
    assert load_settings({**BASE, **override})[0].max_rows == expected_rows


@pytest.mark.parametrize(
    "override",
    [{"max_rows": True}, {"max_rows": 5.5}, {"offset": 60}, {"interval": 60}],
)
def test_values_of_the_wrong_type_from_toml_or_json_are_refused(override, tmp_path):
    body = {"action": "run", **override}

    with pytest.raises(ConfigError):
        http_settings(body)


def test_the_limits_of_the_bounds_are_accepted():
    settings, _ = load_settings(
        {
            **BASE,
            "task_name": "a\\b " + "x" * 124,
            "offset": "2s",
            "max_chunks_per_run": "1",
            "chunk_size": "3min",
            "checkpoint_lookback": "2min",
        }
    )

    assert settings.task_name == "a\\b " + "x" * 124
    assert settings.offset == timedelta(seconds=2) and settings.max_chunks_per_run == 1
    assert settings.chunk_size == timedelta(minutes=3) and settings.checkpoint_lookback == timedelta(minutes=2)

    longest, _ = load_settings(
        {**BASE, "interval": "1d", "offset": "213503d", "checkpoint_lookback": "213503d", "max_chunks_per_run": "1000"}
    )
    assert longest.offset == longest.checkpoint_lookback == timedelta(days=213_503)
    assert longest.max_chunks_per_run == 1000


def test_a_blank_config_file_path_reads_nothing_and_does_not_hide_the_environment(monkeypatch, tmp_path):
    (tmp_path / "task.toml").write_text("max_rows = 9\n")
    monkeypatch.setenv(plugin.CONFIG_FILE_ENV, "task.toml")

    assert load_settings({**BASE, "config_file_path": "  "})[0].max_rows == 9


# --- HTTP: parameters of a call ---


def test_a_run_call_and_its_defaults():
    _, call = http_settings({"action": "run"})

    assert call == plugin.CallParameters(action="run")


def test_a_backfill_call_parses_its_range_and_flags():
    body = {
        "action": "backfill",
        "start": "2026-11-01T00:00:00Z",
        "end": "2026-11-02T00:00:00+00:00",
        "force": True,
        "dry_run": "true",
        "sample": 5,
    }

    _, call = http_settings(body)

    assert call.start_ns == 1_793_491_200 * 10**9
    assert call.end_ns - call.start_ns == 86_400 * 10**9
    assert call.force is True and call.dry_run is True and call.sample == 5


@pytest.mark.parametrize(
    "body, text",
    [
        ({}, "action is required"),
        ({"action": "stop"}, "action"),
        ({"action": "run", "start": "2026-11-01T00:00:00Z"}, "only with action backfill"),
        ({"action": "run", "force": False}, "only with action backfill"),
        ({"action": "backfill"}, "needs start and end"),
        ({"action": "backfill", "start": "2026-11-01T00:00:00Z"}, "needs start and end"),
        ({"action": "backfill", "start": "2026-11-02T00:00:00Z", "end": "2026-11-01T00:00:00Z"}, "before end"),
        ({"action": "backfill", "start": "yesterday", "end": "2026-11-01T00:00:00Z"}, "start"),
        ({"action": "run", "sample": 3}, "only with dry_run"),
        ({"action": "run", "sample": 0}, "only with dry_run"),
        ({"action": "run", "dry_run": True, "sample": 101}, "sample"),
        ({"action": "run", "dry_run": True, "sample": -1}, "sample"),
        ({"action": "run", "force": "maybe"}, "force|only with action backfill"),
        ({"action": "backfill", "start": 1, "end": "2026-11-01T00:00:00Z"}, "start"),
        ({"action": False}, "action"),
        (
            {"action": "backfill", "start": "1677-09-21T00:12:43Z", "end": "2026-11-01T00:00:00Z"},
            "start must be between 1677-09-21T00:12:44Z and 2262-04-11T23:47:16Z",
        ),
        ({"action": "backfill", "start": "2026-11-01T00:00:00Z", "end": "2262-04-11T23:47:17Z"}, "end must be"),
    ],
)
def test_invalid_call_parameters_are_refused(body, text):
    with pytest.raises(ConfigError, match=text):
        http_settings(body)


def test_a_backfill_range_may_span_all_the_time_influxdb_stores():
    _, call = http_settings({"action": "backfill", "start": "1677-09-21T00:12:44Z", "end": "2262-04-11T23:47:16Z"})

    assert (call.start_ns, call.end_ns) == (plugin.MIN_TIME_NS, plugin.MAX_TIME_NS)


# --- window grid ---

NS = 10**9


def ns(text: str) -> int:
    return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()) * NS


def local_grid(zone: str, days: int = 1) -> plugin.Grid:
    return plugin.Grid(timedelta(days=days), ZoneInfo(zone))


UTC_MINUTE = plugin.Grid(timedelta(minutes=1), timezone.utc)


def test_the_utc_grid_is_the_multiples_of_the_interval_from_the_epoch():
    assert UTC_MINUTE.floor(ns("2026-11-30T10:07:45Z")) == ns("2026-11-30T10:07:00Z")
    assert UTC_MINUTE.floor(ns("2026-11-30T10:07:00Z")) == ns("2026-11-30T10:07:00Z")
    assert UTC_MINUTE.advance(ns("2026-11-30T10:07:00Z"), 3) == ns("2026-11-30T10:10:00Z")
    assert UTC_MINUTE.advance(ns("2026-11-30T10:07:00Z"), -1) == ns("2026-11-30T10:06:00Z")

    five_minutes = plugin.Grid(timedelta(minutes=5), timezone.utc)
    assert five_minutes.floor(ns("2026-11-30T10:07:45Z")) == ns("2026-11-30T10:05:00Z")


def test_the_grid_of_a_zone_starts_every_window_at_local_midnight():
    berlin = local_grid("Europe/Berlin")

    assert berlin.floor(ns("2026-01-15T12:00:00Z")) == ns("2026-01-14T23:00:00Z")
    assert berlin.floor(ns("2026-07-15T12:00:00Z")) == ns("2026-07-14T22:00:00Z")
    assert berlin.floor(ns("2026-07-14T22:00:00Z")) == ns("2026-07-14T22:00:00Z")


def test_a_day_with_a_daylight_saving_change_is_23_or_25_hours_long():
    berlin = local_grid("Europe/Berlin")

    spring = berlin.floor(ns("2026-03-29T12:00:00Z"))
    assert spring == ns("2026-03-28T23:00:00Z")
    assert berlin.advance(spring, 1) == ns("2026-03-29T22:00:00Z")

    autumn = berlin.floor(ns("2026-10-25T12:00:00Z"))
    assert autumn == ns("2026-10-24T22:00:00Z")
    assert berlin.advance(autumn, 1) == ns("2026-10-25T23:00:00Z")


@pytest.mark.parametrize(
    "zone, instant, expected_start",
    [
        # midnight does not exist: the day starts at the moment of the change
        ("Africa/Cairo", "2025-04-25T12:00:00Z", "2025-04-24T22:00:00Z"),
        ("America/Santiago", "2025-09-07T12:00:00Z", "2025-09-07T04:00:00Z"),
        ("Asia/Beirut", "2025-03-30T12:00:00Z", "2025-03-29T22:00:00Z"),
        # midnight happens twice: the day starts at the first one
        ("America/Havana", "2025-11-02T05:30:00Z", "2025-11-02T04:00:00Z"),
    ],
)
def test_a_day_whose_midnight_is_missing_or_repeated_starts_at_the_first_instant(zone, instant, expected_start):
    grid = local_grid(zone)
    start = grid.floor(ns(instant))

    assert start == ns(expected_start)
    assert grid.floor(start) == start
    assert grid.advance(grid.advance(start, 1), -1) == start


def test_floor_returns_the_newest_boundary_when_the_clock_steps_back_over_midnight():
    # St. John's turned its clocks back from 00:00 to 23:00 on 1987-10-25: 02:45Z is local 23:15 of the day before
    grid = local_grid("America/St_Johns")

    start = grid.floor(ns("1987-10-25T02:45:00Z"))

    assert start == ns("1987-10-25T02:30:00Z")
    assert start <= ns("1987-10-25T02:45:00Z") < grid.advance(start, 1) == ns("1987-10-26T03:30:00Z")


@pytest.mark.parametrize("instant", ["2025-10-25T20:30:00Z", "2025-10-25T22:30:00Z", "2025-10-26T00:30:00Z"])
def test_the_boundaries_around_the_end_of_summer_time_in_beirut_cover_every_instant(instant):
    beirut = local_grid("Asia/Beirut")

    start = beirut.floor(ns(instant))

    assert start <= ns(instant) < beirut.advance(start, 1)


def test_advance_goes_back_over_a_daylight_saving_change():
    berlin = local_grid("Europe/Berlin")
    boundary = ns("2026-03-30T22:00:00Z")

    assert berlin.advance(boundary, -1) == ns("2026-03-29T22:00:00Z")
    assert berlin.advance(boundary, -2) == ns("2026-03-28T23:00:00Z")


def test_the_grid_is_built_from_the_settings():
    assert plugin.Grid.of(settings_of()) == UTC_MINUTE


def test_nanoseconds_and_negative_times_are_exact():
    assert UTC_MINUTE.floor(1_700_000_000_123_456_789) == 1_700_000_000_123_456_789 - 1_700_000_000_123_456_789 % (60 * NS)
    assert UTC_MINUTE.floor(-1) == -60 * NS


@pytest.mark.parametrize("days", [2, 3, 7])
def test_a_grid_of_several_days_counts_local_days_from_1970(days):
    berlin = local_grid("Europe/Berlin", days)
    start = berlin.floor(ns("2026-11-30T12:00:00Z"))
    local_start = datetime.fromtimestamp(start // NS, ZoneInfo("Europe/Berlin"))

    assert (local_start.date() - date(1970, 1, 1)).days % days == 0
    assert local_start.hour == local_start.minute == 0
    following = berlin.advance(start, 1)
    assert (datetime.fromtimestamp(following // NS, ZoneInfo("Europe/Berlin")).date() - local_start.date()).days == days


def test_the_last_boundary_leaves_the_offset_for_late_data():
    now = ns("2026-11-30T10:07:45Z")

    assert plugin.last_boundary(UTC_MINUTE, now, timedelta(minutes=1)) == ns("2026-11-30T10:06:00Z")
    assert plugin.last_boundary(UTC_MINUTE, now, timedelta(seconds=45)) == ns("2026-11-30T10:07:00Z")
    assert plugin.last_boundary(UTC_MINUTE, now, timedelta(seconds=46)) == ns("2026-11-30T10:06:00Z")


def test_the_last_interval_is_the_one_before_the_last_boundary():
    end = ns("2026-11-30T10:06:00Z")

    assert plugin.last_interval(UTC_MINUTE, end) == (ns("2026-11-30T10:05:00Z"), end)


def test_the_last_interval_after_a_day_missing_from_the_calendar_is_the_day_before_it():
    # Samoa skipped 2011-12-30: 29 December at -10:00 was followed by 31 December at +14:00.
    end = ns("2011-12-31T00:00:00+14:00")

    assert plugin.last_interval(local_grid("Pacific/Apia"), end) == (ns("2011-12-29T00:00:00-10:00"), end)


def test_windows_of_several_days_stay_on_the_grid_after_a_day_missing_from_the_calendar():
    # The day Samoa skipped, 2011-12-30, starts a two-day window.
    apia = local_grid("Pacific/Apia", 2)
    end = ns("2012-01-04T10:00:00Z")

    chunks, _ = plugin.split_windows(apia, ns("2011-12-28T12:00:00Z"), end, 1, 10)

    assert chunks == [
        (ns("2011-12-28T10:00:00Z"), ns("2011-12-30T10:00:00Z")),
        (ns("2011-12-30T10:00:00Z"), ns("2011-12-31T10:00:00Z")),
        (ns("2011-12-31T10:00:00Z"), ns("2012-01-02T10:00:00Z")),
        (ns("2012-01-02T10:00:00Z"), end),
    ]
    assert plugin.split_windows(apia, ns("2012-01-02T12:00:00Z"), end, 1, 10)[0] == chunks[-1:]


def test_windows_are_cut_into_chunks_oldest_first_from_a_rounded_down_start():
    start, end = ns("2026-11-30T10:00:30Z"), ns("2026-11-30T10:05:00Z")

    chunks, next_start = plugin.split_windows(UTC_MINUTE, start, end, 2, 10)

    assert chunks == [
        (ns("2026-11-30T10:00:00Z"), ns("2026-11-30T10:02:00Z")),
        (ns("2026-11-30T10:02:00Z"), ns("2026-11-30T10:04:00Z")),
        (ns("2026-11-30T10:04:00Z"), end),
    ]
    assert next_start is None


def test_the_chunk_limit_leaves_a_continuation_point():
    start, end = ns("2026-11-30T10:00:00Z"), ns("2026-11-30T10:05:00Z")

    chunks, next_start = plugin.split_windows(UTC_MINUTE, start, end, 1, 2)

    assert len(chunks) == 2
    assert next_start == ns("2026-11-30T10:02:00Z")


def test_nothing_is_cut_when_the_start_has_reached_the_end():
    end = ns("2026-11-30T10:05:00Z")

    assert plugin.split_windows(UTC_MINUTE, end, end, 1, 5) == ([], None)
    assert plugin.split_windows(UTC_MINUTE, end + 30 * NS, end, 1, 5) == ([], None)


def test_chunks_of_a_zone_follow_the_local_days():
    berlin = local_grid("Europe/Berlin")
    start, end = ns("2026-03-28T23:00:00Z"), ns("2026-03-30T22:00:00Z")

    chunks, _ = plugin.split_windows(berlin, start, end, 1, 10)

    assert [(finish - begin) // NS // 3600 for begin, finish in chunks] == [23, 24]


def test_chunks_of_a_zone_stop_at_the_limit_and_continue_at_a_local_midnight():
    berlin = local_grid("Europe/Berlin")
    off_grid = ns("2026-03-29T05:00:00Z")

    chunks, next_start = plugin.split_windows(berlin, off_grid, ns("2026-04-02T22:00:00Z"), 1, 2)

    assert chunks == [
        (ns("2026-03-28T23:00:00Z"), ns("2026-03-29T22:00:00Z")),
        (ns("2026-03-29T22:00:00Z"), ns("2026-03-30T22:00:00Z")),
    ]
    assert next_start == ns("2026-03-30T22:00:00Z")


def test_a_backfill_range_is_rounded_down_and_capped_at_the_last_boundary():
    newest = ns("2026-11-30T10:06:00Z")

    assert plugin.align_range(UTC_MINUTE, ns("2026-11-30T10:00:30Z"), ns("2026-11-30T10:03:45Z"), newest) == (
        ns("2026-11-30T10:00:00Z"),
        ns("2026-11-30T10:03:00Z"),
    )
    assert plugin.align_range(UTC_MINUTE, ns("2026-11-30T10:00:00Z"), ns("2026-11-30T11:00:00Z"), newest)[1] == newest
    start, end = plugin.align_range(UTC_MINUTE, ns("2026-11-30T10:00:10Z"), ns("2026-11-30T10:00:50Z"), newest)
    assert start == end
    start, end = plugin.align_range(UTC_MINUTE, ns("2026-11-30T11:00:00Z"), ns("2026-11-30T12:00:00Z"), newest)
    assert start > end


# --- reads: history, tables, source and target ---


def catalog_row(schema, table, kind="BASE TABLE"):
    return {"table_catalog": "public", "table_schema": schema, "table_name": table, "table_type": kind}


class FakeEngine:
    """influxdb3_local with canned answers for the queries of the plugin.

    ``plans`` gives the tables the query scans in the window that starts at a key;
    every other window scans ``plan_tables``.
    """

    def __init__(
        self,
        tables=(),
        checkpoint=None,
        history_rows=1,
        count=0,
        plan_tables=(),
        plans=None,
        time_type="Timestamp(ns)",
        missing_databases=(),
    ):
        self.tables = list(tables)
        self.checkpoint = checkpoint
        self.history_rows = history_rows
        self.count = count
        self.plan_tables = list(plan_tables)
        self.plans = plans or {}
        self.time_type = time_type
        self.missing_databases = set(missing_databases)
        self.calls = []

    def query(self, sql, args=None, database=None):
        self.calls.append({"sql": sql, "args": args, "database": database})
        if database in self.missing_databases:
            raise RuntimeError(f"Cannot query: database not found: {database}")
        if sql == "SHOW TABLES":
            scanned = [table for plan in self.plans.values() for table in plan]
            return [
                *(catalog_row("iox", table) for table in dict.fromkeys([*self.tables, *self.plan_tables, *scanned])),
                catalog_row("system", "queries"),
                catalog_row("information_schema", "tables", "VIEW"),
            ]
        if sql.startswith("EXPLAIN"):
            tables = self.plans.get(args["start"], self.plan_tables)
            scans = [{"Node Type": "TableScan", "Relation Name": table, "Plans": []} for table in tables]
            return [{"plan_type": "logical_plan", "plan": json.dumps([{"Plan": scan} for scan in scans])}]
        if sql.startswith("SELECT arrow_cast(arrow_typeof(max(time))"):
            return [{"type": self.time_type}]
        if f'FROM "{plugin.HISTORY_TABLE}"' in sql:
            if plugin.HISTORY_TABLE not in self.tables:
                raise RuntimeError("table not found")
            if "max(window_end)" in sql:
                return [{"checkpoint": self.checkpoint}]
            return [{"one": 1}] * self.history_rows
        if sql.startswith("SELECT count(*)"):
            if not any(plugin.quote_identifier(table) in sql for table in self.tables):
                raise RuntimeError("table not found")
            return [{"n": self.count}]
        raise AssertionError(f"unexpected query: {sql}")

    def queries(self, prefix):
        return [call for call in self.calls if call["sql"].startswith(prefix)]


def settings_of(**overrides):
    return replace(load_settings(BASE)[0], **overrides)


NOW = ns("2026-11-30T10:07:45Z")
END = ns("2026-11-30T10:06:00Z")


def test_sql_is_normalized_and_identifiers_are_quoted():
    assert plugin.normalize_sql("  SELECT 1 ;; \n") == "SELECT 1"
    assert plugin.normalize_sql("SELECT 1 ; ;\t;\n") == "SELECT 1"
    assert plugin.normalize_sql("SELECT 1 -- note;") == "SELECT 1 -- note"
    assert plugin.quote_identifier('my "t"') == '"my ""t"""'


def test_a_window_becomes_rfc_3339_parameters():
    assert plugin.format_utc(ns("2026-11-30T10:07:00Z")) == "2026-11-30T10:07:00Z"
    assert plugin.format_utc(0) == "1970-01-01T00:00:00Z"
    assert plugin.format_utc(-NS) == "1969-12-31T23:59:59Z"
    assert plugin.format_utc(ns("2026-11-30T10:07:00Z") + 999_999_999) == "2026-11-30T10:07:00Z"
    assert plugin.window_parameters((ns("2026-11-30T10:00:00Z"), END)) == {
        "start": "2026-11-30T10:00:00Z",
        "end": "2026-11-30T10:06:00Z",
    }


def test_a_query_names_a_database_only_when_one_is_set_and_an_engine_that_cannot_is_refused():
    class EngineBefore310:
        def query(self, sql, args=None):
            if "broken" in sql:
                raise TypeError("unsupported operand")
            return [sql, args]

    old = EngineBefore310()

    assert plugin.run_query(old, "SELECT 1") == ["SELECT 1", None]
    assert plugin.run_query(old, "SELECT 1", {"a": "b"}) == ["SELECT 1", {"a": "b"}]
    with pytest.raises(ConfigError, match="Reading the database 'other' needs InfluxDB 3.10.0 or later"):
        plugin.run_query(old, "SELECT 1", {"a": "b"}, "other")
    with pytest.raises(TypeError, match="unsupported operand"):
        plugin.run_query(old, "broken")

    engine = FakeEngine(tables=["t"], count=1)
    plugin.run_query(engine, 'SELECT count(*) FROM "t"', {"a": "b"}, "other")
    assert engine.calls[0]["database"] == "other"


def test_the_checkpoint_is_the_newest_success_window_end_of_the_lookback():
    engine = FakeEngine(tables=[plugin.HISTORY_TABLE], checkpoint=END)

    assert plugin.read_checkpoint(engine, settings_of(), NOW) == END

    call = engine.queries("SELECT max(window_end)")[0]
    assert call["args"] == {"task": "daily", "since": "2026-11-28T10:07:45Z"}
    assert call["sql"] == (
        'SELECT max(window_end) AS checkpoint FROM "scheduled_sql_runs" '
        "WHERE task = $task AND status = 'success' AND mode IN ('scheduled', 'run_now') AND time >= $since"
    )


def test_a_lookback_past_the_oldest_time_influxdb_stores_searches_from_that_time():
    engine = FakeEngine(tables=[plugin.HISTORY_TABLE])

    plugin.read_checkpoint(engine, settings_of(checkpoint_lookback=timedelta(days=213_503)), NOW)

    assert engine.queries("SELECT max(window_end)")[0]["args"]["since"] == "1677-09-21T00:12:44Z"


def test_there_is_no_checkpoint_when_nothing_matches_or_the_history_table_is_missing():
    assert plugin.read_checkpoint(FakeEngine(tables=[plugin.HISTORY_TABLE]), settings_of(), NOW) is None
    assert plugin.read_checkpoint(FakeEngine(tables=[]), settings_of(), NOW) is None


@pytest.mark.parametrize("value", ["x", 1.5, True])
def test_a_window_end_that_is_not_an_integer_refuses_the_run(value):
    engine = FakeEngine(tables=[plugin.HISTORY_TABLE], checkpoint=value)

    with pytest.raises(ConfigError, match=f"window_end of type {type(value).__name__} for task 'daily'"):
        plugin.read_checkpoint(engine, settings_of(), NOW)


def test_an_error_while_the_history_table_exists_is_not_a_missing_history():
    class Broken(FakeEngine):
        def query(self, sql, args=None, database=None):
            if "max(window_end)" in sql:
                raise RuntimeError("memory pool exhausted")
            return super().query(sql, args, database)

    with pytest.raises(RuntimeError, match="memory pool"):
        plugin.read_checkpoint(Broken(tables=[plugin.HISTORY_TABLE]), settings_of(), NOW)


def test_the_history_is_read_from_the_trigger_database_whatever_the_databases_of_the_task():
    engine = FakeEngine(tables=[plugin.HISTORY_TABLE], checkpoint=END)

    plugin.read_checkpoint(engine, settings_of(source_database="s", target_database="t"), NOW)

    assert {call["database"] for call in engine.calls} == {None}


WINDOW = (ns("2026-11-30T10:05:00Z"), END)


@pytest.mark.parametrize(
    "source, target, plan, expected, explained",
    [
        (None, None, ["out", "src"], True, True),
        (None, None, ["src"], False, True),
        ("db", "db", ["out"], True, True),
        ("db", "other", ["out"], False, False),
        (None, "db", ["out"], False, False),
        ("db", None, ["out"], False, False),
    ],
)
def test_the_query_reading_the_target_table_is_found_only_when_the_database_is_known(
    source, target, plan, expected, explained
):
    engine = FakeEngine(plan_tables=plan)
    settings = settings_of(source_database=source, target_database=target)

    assert plugin.reads_target_table(engine, settings, WINDOW) is expected
    assert bool(engine.queries("EXPLAIN")) is explained


def test_the_plan_of_the_query_is_read_with_the_window_and_the_source_database():
    engine = FakeEngine(plan_tables=["src"])
    settings = settings_of(query=f"{QUERY} ;\n", source_database="db", target_database="db")

    plugin.reads_target_table(engine, settings, WINDOW)

    call = engine.queries("EXPLAIN")[0]
    assert call["sql"] == f"EXPLAIN FORMAT pgjson {QUERY}"
    assert call["args"] == plugin.window_parameters(WINDOW) and call["database"] == "db"


def test_target_rows_are_counted_in_the_window_and_in_the_target_database():
    engine = FakeEngine(tables=['a"b'], count=3)

    assert plugin.count_target_rows(engine, settings_of(target_table='a"b', target_database="d"), WINDOW) == 3

    [call] = engine.calls
    assert call["sql"] == 'SELECT count(*) AS n FROM "a""b" WHERE time >= $start AND time < $end'
    assert call["database"] == "d" and call["args"] == plugin.window_parameters(WINDOW)


@pytest.mark.parametrize(
    "engine_options, target_table",
    [
        ({}, "out"),
        ({}, "queries"),
        ({"missing_databases": ["d"]}, "out"),
    ],
    ids=["no table", "only a system table has the name", "no database"],
)
def test_a_target_table_or_database_that_does_not_exist_yet_has_no_rows(engine_options, target_table):
    engine = FakeEngine(**engine_options)
    settings = settings_of(target_table=target_table, target_database="d")

    assert plugin.count_target_rows(engine, settings, WINDOW) == 0
    assert [call["database"] for call in engine.queries("SHOW TABLES")] == ["d"]


@pytest.mark.parametrize("failing", ["SELECT count(*)", "SHOW TABLES"])
def test_a_count_that_fails_is_a_refusal_that_names_the_cause(failing):
    class Broken(FakeEngine):
        def query(self, sql, args=None, database=None):
            if sql.startswith(failing):
                raise RuntimeError("memory pool exhausted")
            return super().query(sql, args, database)

    engine = Broken(tables=["out"] if failing == "SELECT count(*)" else [])

    with pytest.raises(ConfigError) as refusal:
        plugin.count_target_rows(engine, settings_of(), WINDOW)

    assert str(refusal.value) == (
        "Cannot count the rows of the target table 'out': memory pool exhausted; "
        "fix the cause or use force to skip the check"
    )


# --- one chunk: query, convert, write ---


class FakeLine:
    """The LineBuilder of the engine, recording what is added to it."""

    def __init__(self, measurement):
        self.data = {"measurement": measurement, "tags": {}, "fields": {}, "time": None}

    def tag(self, key, value):
        self.data["tags"][key] = value
        return self

    def _field(self, kind, key, value):
        self.data["fields"][key] = [kind, value]
        return self

    def int64_field(self, key, value):
        return self._field("int", key, value)

    def uint64_field(self, key, value):
        return self._field("uint", key, value)

    def float64_field(self, key, value):
        return self._field("float", key, value)

    def string_field(self, key, value):
        return self._field("string", key, value)

    def bool_field(self, key, value):
        return self._field("bool", key, value)

    def time_ns(self, value):
        self.data["time"] = value
        return self

    def build(self):
        return json.dumps(self.data)


@pytest.fixture(autouse=True)
def runtime_line_builder(monkeypatch):
    monkeypatch.setattr(builtins, "LineBuilder", FakeLine, raising=False)


class RowsEngine:
    """influxdb3_local that answers every query with fixed rows and records the writes."""

    def __init__(self, rows=(), query_error=None, write_error=None):
        self.rows = list(rows)
        self.query_error = query_error
        self.write_error = write_error
        self.queries = []
        self.writes = []

    def query(self, sql, args=None, database=None):
        if self.query_error:
            raise self.query_error
        self.queries.append({"sql": sql, "args": args, "database": database})
        return self.rows

    def write_sync(self, payload, no_sync):
        self._write(None, payload, no_sync)

    def write_sync_to_db(self, database, payload, no_sync):
        self._write(database, payload, no_sync)

    def _write(self, database, payload, no_sync):
        if self.write_error:
            raise self.write_error
        lines = [json.loads(text) for text in payload.build().split("\n")]
        self.writes.append({"database": database, "no_sync": no_sync, "lines": lines})


CHUNK = (ns("2026-11-30T10:05:00Z"), END)
T0 = ns("2026-11-30T10:05:00Z")


def run_chunk(rows, settings=None, **kwargs):
    engine = RowsEngine(rows)
    result = plugin.process_chunk(engine, settings or settings_of(tag_columns=("host",)), CHUNK, **kwargs)
    return engine, result


def test_the_query_is_wrapped_to_the_window_and_one_row_over_the_limit():
    assert plugin.wrap_query("SELECT 1 -- note;\n", 5) == (
        "SELECT * FROM (\nSELECT 1 -- note\n) AS q WHERE time >= $start AND time < $end LIMIT 6"
    )


def test_the_type_of_the_time_column_is_asked_without_reading_rows():
    engine = FakeEngine()

    plugin.check_time_column(engine, settings_of(query=f"{QUERY} ;\n", source_database="db"), WINDOW)

    [call] = engine.calls
    assert call["sql"] == (
        f"SELECT arrow_cast(arrow_typeof(max(time)), 'Utf8') AS type FROM (\n{QUERY}\n) AS q WHERE false"
    )
    assert call["args"] == plugin.window_parameters(WINDOW) and call["database"] == "db"


@pytest.mark.parametrize(
    "time_type, accepted",
    [
        ("Timestamp(ns)", True),
        ('Timestamp(ns, "Europe/Berlin")', True),
        ("Timestamp(Nanosecond, None)", True),
        ('Timestamp(Nanosecond, Some("Europe/Berlin"))', True),
        ("Timestamp(s)", False),
        ("Timestamp(Second, None)", False),
        ("Int64", False),
        ("Utf8", False),
    ],
)
def test_the_time_column_must_hold_nanosecond_timestamps_in_the_spelling_of_any_engine(time_type, accepted):
    engine = FakeEngine(time_type=time_type)

    if accepted:
        plugin.check_time_column(engine, settings_of(), WINDOW)
    else:
        with pytest.raises(plugin.ChunkError) as failure:
            plugin.check_time_column(engine, settings_of(), WINDOW)
        assert str(failure.value) == f"the time column must hold nanosecond timestamps, got {time_type}"


def test_a_chunk_is_queried_and_written_as_one_batch():
    rows = [
        {"time": T0, "host": "a", "v": 1, "w": 2.5, "s": "ok", "b": True},
        {"time": T0 + NS, "host": 7, "v": 2, "w": None, "s": None, "b": None},
    ]

    engine, result = run_chunk(rows)

    assert (result.status, result.rows, result.skipped, result.error) == ("success", 2, 0, None)
    query = engine.queries[0]
    assert query["args"] == plugin.window_parameters(CHUNK) and query["database"] is None
    assert query["sql"].endswith("LIMIT 100001")
    [write] = engine.writes
    assert write["database"] is None and write["no_sync"] is False
    assert write["lines"] == [
        {
            "measurement": "out",
            "tags": {"host": "a"},
            "fields": {"v": ["int", 1], "w": ["float", 2.5], "s": ["string", "ok"], "b": ["bool", True]},
            "time": T0,
        },
        {"measurement": "out", "tags": {"host": "7"}, "fields": {"v": ["int", 2]}, "time": T0 + NS},
    ]


def test_the_source_and_target_databases_are_used_when_set():
    engine, _ = run_chunk(
        [{"time": T0, "host": "a", "v": 1}],
        settings_of(tag_columns=("host",), source_database="src", target_database="dst"),
    )

    assert engine.queries[0]["database"] == "src" and engine.writes[0]["database"] == "dst"


def test_nan_infinity_and_null_are_missing_values_and_a_row_without_fields_is_skipped():
    rows = [
        {"time": T0, "host": "a", "v": float("nan"), "w": float("inf"), "x": None},
        {"time": T0 + NS, "host": "a", "v": 1, "w": float("-inf")},
    ]

    engine, result = run_chunk(rows)

    assert (result.rows, result.skipped) == (1, 1)
    assert engine.writes[0]["lines"][0]["fields"] == {"v": ["int", 1]}

    nothing_left, skipped = run_chunk([{"time": T0 + n, "host": "a", "v": None} for n in range(3)])
    assert (skipped.status, skipped.rows, skipped.skipped) == ("success", 0, 3)
    assert nothing_left.writes == []


def test_tag_values_are_text_and_an_empty_one_is_left_out_like_null():
    rows = [
        {"time": T0, "host": True, "v": 1},
        {"time": T0 + NS, "host": 1.5, "v": 1},
        {"time": T0 + 2 * NS, "host": "", "v": 1},
        {"time": T0 + 3 * NS, "host": None, "v": 1},
        {"time": T0 + 4 * NS, "host": float("nan"), "v": 1},
        {"time": T0 + 5 * NS, "host": float("inf"), "v": 1},
    ]

    engine, _ = run_chunk(rows)

    assert [line["tags"] for line in engine.writes[0]["lines"]] == [{"host": "True"}, {"host": "1.5"}, {}, {}, {}, {}]


def test_the_same_time_with_different_tags_is_not_a_duplicate():
    engine, result = run_chunk([{"time": T0, "host": "a", "v": 1}, {"time": T0, "host": "b", "v": 1}])

    assert result.status == "success" and result.rows == 2


def test_the_row_limit_and_the_int64_bounds_are_inclusive():
    rows = [{"time": T0 + n, "host": "a", "v": value} for n, value in enumerate((2**63 - 1, -(2**63)))]

    engine, result = run_chunk(rows, settings_of(tag_columns=("host",), max_rows=2))

    assert (result.status, result.rows) == ("success", 2)


def test_a_cancelled_trigger_is_not_a_failed_chunk():
    engine = RowsEngine(query_error=KeyboardInterrupt())

    with pytest.raises(KeyboardInterrupt):
        plugin.process_chunk(engine, settings_of(), CHUNK)


@pytest.mark.parametrize(
    "rows, error",
    [
        ([{"host": "a", "v": 1}], "no time column"),
        ([{"time": "10:05", "host": "a", "v": 1}], "must hold timestamps"),
        ([{"time": True, "host": "a", "v": 1}], "must hold timestamps"),
        ([{"time": T0, "v": 1}], "'host' from tag_columns is missing"),
        ([{"time": T0, "host": "a", "v": 1}] * 2, "share the time"),
        ([{"time": T0, "host": "a\nb", "v": 1}], "'host' contains a line break"),
        ([{"time": T0, "host": "a", "v": "x\ry"}], "'v' contains a line break"),
        ([{"time": T0, "host": "a", "bad\nname": 1}], "column name"),
        ([{"time": T0, "host": "a", "v": 2**70}], "int64 range"),
        ([{"time": T0 + n, "host": "a", "v": 1} for n in range(3)], "more than max_rows"),
    ],
)
def test_a_chunk_that_cannot_be_written_fails_and_writes_nothing(rows, error):
    engine, result = run_chunk(rows, settings_of(tag_columns=("host",), max_rows=2))

    assert result.status == "failed" and error in result.error
    assert engine.writes == []


def test_a_failing_query_line_builder_or_write_is_a_failed_chunk(monkeypatch):
    monkeypatch.setattr("influxdata_plugin_utils.write.time.sleep", lambda seconds: None)
    settings = settings_of(tag_columns=("host",))
    rows = [{"time": T0, "host": "a", "v": 1}]

    failed_query = plugin.process_chunk(RowsEngine(query_error=RuntimeError("bad sql")), settings, CHUNK)
    assert (failed_query.status, failed_query.error) == ("failed", "bad sql")

    broken = RowsEngine(rows, write_error=RuntimeError("type conflict"))
    failed_write = plugin.process_chunk(broken, settings, CHUNK)
    assert (failed_write.status, failed_write.error) == ("failed", "type conflict")

    class RefusingLine(FakeLine):
        def __init__(self, measurement):
            raise ValueError("Measurement name cannot contain spaces")

    monkeypatch.setattr(builtins, "LineBuilder", RefusingLine)
    refused = RowsEngine(rows)
    failed_line = plugin.process_chunk(refused, settings, CHUNK)
    assert failed_line.status == "failed" and "cannot contain spaces" in failed_line.error
    assert refused.writes == []


def test_a_failure_without_text_names_its_type_and_a_long_one_is_cut_to_one_line():
    assert plugin.describe_error(KeyError()) == "KeyError"
    text = plugin.describe_error(RuntimeError("first\nsecond\r\nthird " + "x" * 600))
    assert "\n" not in text and "\r" not in text and len(text) == plugin.MAX_ERROR_LENGTH
    assert text.startswith("first second third")


def test_a_dry_run_changes_and_records_nothing_but_still_finds_the_failures():
    rows = [{"time": T0 + n * NS, "host": "a", "v": n} for n in range(3)]

    engine, result = run_chunk(rows, dry_run=True, sample=2)

    assert (result.status, result.rows) == ("success", 3)
    assert engine.writes == []
    assert result.sample == [
        {"time": "2026-11-30T10:05:00Z", "tags": {"host": "a"}, "fields": {"v": 0}},
        {"time": "2026-11-30T10:05:01Z", "tags": {"host": "a"}, "fields": {"v": 1}},
    ]
    _, failed = run_chunk([{"time": T0, "v": 1}], dry_run=True)
    assert failed.status == "failed"


def test_a_sample_takes_the_first_rows_by_time_then_tags_whatever_the_result_order():
    rows = [{"time": T0 + n * NS, "host": host, "v": n} for host in ("b", "a") for n in range(3)]

    _, result = run_chunk(rows, dry_run=True, sample=3)

    assert [(row["time"], row["tags"]["host"]) for row in result.sample] == [
        ("2026-11-30T10:05:00Z", "a"),
        ("2026-11-30T10:05:00Z", "b"),
        ("2026-11-30T10:05:01Z", "a"),
    ]


def test_a_sample_is_empty_unless_asked_for_and_keeps_the_fraction_of_a_second():
    _, result = run_chunk([{"time": T0 + 500_000_000, "host": "a", "v": 1}], dry_run=True)
    assert result.sample == []

    assert plugin.format_time_ns(T0 + 500_000_000) == "2026-11-30T10:05:00.5Z"
    assert plugin.format_time_ns(T0 + 1) == "2026-11-30T10:05:00.000000001Z"
    assert plugin.format_time_ns(T0) == "2026-11-30T10:05:00Z"


def test_a_chunk_is_recorded_in_the_history_of_the_trigger_database():
    engine = RowsEngine()
    settings = settings_of(target_database="elsewhere")
    result = plugin.ChunkResult(CHUNK, "failed", rows=0, error="boom\nline two " + "x" * 600)

    plugin.write_history(engine, settings, "run_now", result, duration_ms=12, recorded_ns=T0)

    [write] = engine.writes
    assert write["database"] is None and write["no_sync"] is False
    [line] = write["lines"]
    assert line["measurement"] == plugin.HISTORY_TABLE and line["time"] == T0
    assert line["tags"] == {"task": "daily", "mode": "run_now", "status": "failed"}
    assert line["fields"]["window_start"] == ["int", CHUNK[0]] and line["fields"]["window_end"] == ["int", CHUNK[1]]
    assert line["fields"]["rows"] == ["int", 0] and line["fields"]["duration_ms"] == ["int", 12]
    kind, error = line["fields"]["error"]
    assert kind == "string" and "\n" not in error and len(error) == plugin.MAX_ERROR_LENGTH


# --- one run ---


class CoreEngine(FakeEngine):
    """A whole engine: history, tables, the query of the task, writes and logs."""

    def __init__(
        self,
        rows=None,
        counts=None,
        fail_windows=(),
        history_error=None,
        explain_error=None,
        time_type_error=None,
        **kwargs,
    ):
        kwargs.setdefault("tables", [plugin.HISTORY_TABLE])
        super().__init__(**kwargs)
        self.rows = rows or {}
        self.counts = counts
        self.fail_windows = set(fail_windows)
        self.history_error = history_error
        self.explain_error = explain_error
        self.time_type_error = time_type_error
        self.writes = []
        self.write_databases = []
        self.logs = []

    def query(self, sql, args=None, database=None):
        if sql.startswith("SELECT * FROM ("):
            self.calls.append({"sql": sql, "args": args, "database": database})
            if args["start"] in self.fail_windows:
                raise RuntimeError("bad window")
            return self.rows.get(args["start"], [{"time": ns(args["start"]), "host": "a", "v": 1}])
        if sql.startswith("SELECT count(*)") and self.counts is not None:
            self.calls.append({"sql": sql, "args": args, "database": database})
            return [{"n": self.counts.get(args["start"], 0)}]
        if sql.startswith("EXPLAIN") and self.explain_error:
            raise self.explain_error
        if sql.startswith("SELECT arrow_cast(arrow_typeof(max(time))") and self.time_type_error:
            raise self.time_type_error
        return super().query(sql, args, database)

    def write_sync(self, payload, no_sync):
        self.write_sync_to_db(None, payload, no_sync)

    def write_sync_to_db(self, database, payload, no_sync):
        lines = [json.loads(text) for text in payload.build().split("\n")]
        if self.history_error and lines[0]["measurement"] == plugin.HISTORY_TABLE:
            raise self.history_error
        self.writes.append(lines)
        self.write_databases.append(database)

    def info(self, text):
        self.logs.append(("info", text))

    def warn(self, text):
        self.logs.append(("warn", text))

    def error(self, text):
        self.logs.append(("error", text))

    def log(self, level):
        return [text for kind, text in self.logs if kind == level]

    def chunk_queries(self):
        return self.queries("SELECT * FROM (")

    def targets(self):
        return [lines for lines in self.writes if lines[0]["measurement"] == "out"]

    def histories(self):
        return [lines[0] for lines in self.writes if lines[0]["measurement"] == plugin.HISTORY_TABLE]


@pytest.fixture
def no_retry_sleep(monkeypatch):
    monkeypatch.setattr("influxdata_plugin_utils.write.time.sleep", lambda seconds: None)


def start_of(text):
    return ns(f"2026-11-30T{text}Z")


def run(engine, mode="scheduled", call=None, **overrides):
    return plugin.run_task(
        engine, settings_of(tag_columns=("host",), **overrides), mode, "tid", call, now_ns=NOW
    )


def backfill_call(start, end, **flags):
    return plugin.CallParameters(action="backfill", start_ns=start_of(start), end_ns=start_of(end), **flags)


def test_a_scheduled_run_continues_from_the_checkpoint_oldest_window_first():
    engine = CoreEngine(checkpoint=start_of("10:03:00"))

    result = run(engine)

    assert [chunk.window for chunk in result.chunks] == [
        (start_of("10:03:00"), start_of("10:04:00")),
        (start_of("10:04:00"), start_of("10:05:00")),
        (start_of("10:05:00"), start_of("10:06:00")),
    ]
    assert not result.failed and result.next_start is None and result.mode == "scheduled"
    assert [lines[0]["measurement"] for lines in engine.writes] == ["out", plugin.HISTORY_TABLE] * 3
    history = engine.histories()
    assert [h["fields"]["window_end"][1] for h in history] == [
        start_of("10:04:00"), start_of("10:05:00"), start_of("10:06:00")
    ]
    assert {h["tags"]["status"] for h in history} == {"success"} and {h["tags"]["mode"] for h in history} == {"scheduled"}
    assert all(h["fields"]["error"] == ["string", ""] for h in history)
    assert [call["args"]["start"] for call in engine.queries("EXPLAIN")] == [
        "2026-11-30T10:03:00Z", "2026-11-30T10:04:00Z", "2026-11-30T10:05:00Z"
    ]
    assert engine.log("error") == []


@pytest.mark.parametrize("tables", [[plugin.HISTORY_TABLE], []], ids=["empty history", "no history table"])
@pytest.mark.parametrize("policy", ["last_interval", "fail"])
def test_a_first_run_processes_the_last_complete_interval_with_a_warning(tables, policy):
    engine = CoreEngine(tables=tables, history_rows=0)

    result = run(engine, on_stale_checkpoint=policy)

    assert [chunk.window for chunk in result.chunks] == [(start_of("10:05:00"), start_of("10:06:00"))]
    assert any("last complete interval" in text for text in engine.log("warn"))


@pytest.mark.parametrize(
    "checkpoint, warnings",
    [
        ("10:06:00", []),
        ("10:07:45", []),
        ("10:07:46", ["[tid] The checkpoint 2026-11-30T10:07:46Z is in the future; nothing is processed until then"]),
    ],
    ids=["at the newest boundary", "ahead of it up to now", "later than now"],
)
def test_a_run_with_nothing_new_writes_nothing_and_warns_about_a_checkpoint_in_the_future(checkpoint, warnings):
    engine = CoreEngine(checkpoint=start_of(checkpoint))

    result = run(engine)

    assert result.chunks == [] and result.next_start is None
    assert engine.writes == [] and engine.chunk_queries() == []
    assert engine.log("info") == ["[tid] Nothing to process"] and engine.log("warn") == warnings


def test_the_chunk_limit_stops_a_run_and_names_the_continuation():
    engine = CoreEngine(checkpoint=start_of("10:03:00"))

    result = run(engine, max_chunks_per_run=2)

    assert len(result.chunks) == 2 and result.next_start == start_of("10:05:00")


def test_a_chunk_spans_several_intervals_when_chunk_size_says_so():
    engine = CoreEngine(checkpoint=start_of("10:03:00"))

    result = run(engine, chunk_size=timedelta(minutes=2))

    assert [chunk.window for chunk in result.chunks] == [
        (start_of("10:03:00"), start_of("10:05:00")),
        (start_of("10:05:00"), start_of("10:06:00")),
    ]


def test_a_failed_chunk_is_recorded_and_stops_the_run_at_that_chunk():
    engine = CoreEngine(checkpoint=start_of("10:03:00"), fail_windows=["2026-11-30T10:04:00Z"])

    result = run(engine)

    assert [chunk.status for chunk in result.chunks] == ["success", "failed"]
    assert result.failed and result.next_start == start_of("10:04:00")
    assert len(engine.chunk_queries()) == 2
    failed = engine.histories()[1]
    assert failed["tags"]["status"] == "failed" and failed["fields"]["error"] == ["string", "bad window"]
    assert any("failed: bad window" in text for text in engine.log("error"))


def test_a_history_row_that_cannot_be_written_stops_the_run(no_retry_sleep):
    engine = CoreEngine(checkpoint=start_of("10:03:00"), history_error=RuntimeError("history broken"))

    result = run(engine)

    assert len(result.chunks) == 1 and result.history_error == "history broken" and result.failed
    assert result.next_start == start_of("10:03:00")
    assert len(engine.targets()) == 1 and engine.histories() == []
    assert any("history row" in text for text in engine.log("error"))


def test_a_run_now_is_recorded_under_its_mode_and_only_its_rows_go_to_the_target_database():
    engine = CoreEngine(checkpoint=start_of("10:05:00"))

    run(engine, mode="run_now", call=plugin.CallParameters(action="run"), target_database="dst")

    assert engine.histories()[0]["tags"]["mode"] == "run_now"
    assert engine.write_databases == ["dst", None]


def test_a_stale_checkpoint_follows_the_policy():
    skipping = CoreEngine(history_rows=1)

    result = run(skipping)

    assert [chunk.window for chunk in result.chunks] == [(start_of("10:05:00"), start_of("10:06:00"))]
    assert any("last complete interval" in text for text in skipping.log("warn"))
    assert skipping.queries("SELECT 1") == []

    refusing = CoreEngine(history_rows=1)
    with pytest.raises(ConfigError, match="older than checkpoint_lookback"):
        run(refusing, on_stale_checkpoint="fail")

    assert refusing.writes == [] and refusing.chunk_queries() == []
    [any_history] = refusing.queries("SELECT 1")
    assert any_history["args"] == {"task": "daily"} and any_history["database"] is None
    assert any_history["sql"] == (
        'SELECT 1 AS one FROM "scheduled_sql_runs" '
        "WHERE task = $task AND status = 'success' AND mode IN ('scheduled', 'run_now') LIMIT 1"
    )


def test_a_checkpoint_off_the_grid_recomputes_the_window_it_falls_in():
    engine = CoreEngine(checkpoint=start_of("10:04:30"))

    result = run(engine)

    assert [chunk.window[0] for chunk in result.chunks] == [start_of("10:04:00"), start_of("10:05:00")]


def test_a_chunk_without_rows_is_recorded_as_a_success_with_no_rows():
    engine = CoreEngine(checkpoint=start_of("10:05:00"), rows={"2026-11-30T10:05:00Z": []})

    result = run(engine)

    assert result.chunks[0].rows == 0 and engine.targets() == []
    history = engine.histories()[0]
    assert history["tags"]["status"] == "success" and history["fields"]["rows"] == ["int", 0]
    assert history["fields"]["duration_ms"][0] == "int" and isinstance(history["fields"]["duration_ms"][1], int)


def test_a_run_logs_a_summary_and_marks_a_dry_run():
    engine = CoreEngine(checkpoint=start_of("10:04:00"))
    run(engine, max_chunks_per_run=1)
    assert engine.log("info")[-1] == "[tid] scheduled: 1 windows, 1 rows; continue at 2026-11-30T10:05:00Z"

    dry = CoreEngine(checkpoint=start_of("10:05:00"))
    run(dry, "run_now", plugin.CallParameters(action="run", dry_run=True))
    assert any("(dry run)" in text for text in dry.log("info"))


def test_rows_without_a_field_are_left_out_of_the_count_and_reported_in_the_log():
    rows = [{"time": T0, "host": "a", "v": None}, {"time": T0 + NS, "host": "a", "v": 1}]
    engine = CoreEngine(checkpoint=start_of("10:05:00"), rows={"2026-11-30T10:05:00Z": rows})

    result = run(engine)

    assert (result.chunks[0].rows, result.chunks[0].skipped) == (1, 1)
    assert engine.histories()[0]["fields"]["rows"] == ["int", 1]
    assert any("without a field" in text for text in engine.log("warn"))


def test_a_backfill_takes_its_range_from_the_call_and_leaves_the_checkpoint_alone():
    engine = CoreEngine(counts={})
    call = backfill_call("09:00:30", "09:03:10")

    result = run(engine, "backfill", call)

    assert [chunk.window[0] for chunk in result.chunks] == [start_of("09:00:00"), start_of("09:01:00"), start_of("09:02:00")]
    assert {h["tags"]["mode"] for h in engine.histories()} == {"backfill"}
    assert engine.queries("SELECT max(window_end)") == []
    assert len(engine.queries("SELECT count(*)")) == 3
    assert [lines[0]["measurement"] for lines in engine.writes[:2]] == ["out", plugin.HISTORY_TABLE]


def test_a_backfill_is_capped_at_the_last_boundary():
    engine = CoreEngine(counts={})

    result = run(engine, "backfill", backfill_call("10:04:00", "12:00:00"))

    assert [chunk.window[1] for chunk in result.chunks] == [start_of("10:05:00"), start_of("10:06:00")]


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_backfill_over_written_windows_is_refused_before_any_write(dry_run):
    engine = CoreEngine(counts={"2026-11-30T09:01:00Z": 2})

    with pytest.raises(ConfigError, match="1 of the windows: 2026-11-30T09:01:00Z \\.\\. 2026-11-30T09:02:00Z; use force"):
        run(engine, "backfill", backfill_call("09:00:00", "09:03:00", dry_run=dry_run))

    assert engine.writes == [] and engine.chunk_queries() == [] and engine.queries("EXPLAIN") == []


def test_a_refusal_lists_the_first_windows_and_counts_the_rest():
    counts = {f"2026-11-30T09:{minute:02d}:00Z": 1 for minute in range(12)}
    listed = ", ".join(f"2026-11-30T09:{m:02d}:00Z .. 2026-11-30T09:{m + 1:02d}:00Z" for m in range(10))

    with pytest.raises(ConfigError, match=re.escape(f"12 of the windows: {listed} and 2 more; use force")):
        run(CoreEngine(counts=counts), "backfill", backfill_call("09:00:00", "09:12:00"), max_chunks_per_run=12)


def test_force_lets_a_backfill_process_written_windows_without_counting():
    engine = CoreEngine(counts={"2026-11-30T09:01:00Z": 2})

    result = run(engine, "backfill", backfill_call("09:00:00", "09:02:00", force=True))

    assert len(result.chunks) == 2 and engine.queries("SELECT count(*)") == []


def test_a_backfill_range_without_a_complete_window_is_refused():
    with pytest.raises(ConfigError, match="shorter than one interval"):
        run(CoreEngine(counts={}), "backfill", backfill_call("09:00:10", "09:00:50"))

    with pytest.raises(ConfigError, match="starts after the newest boundary 2026-11-30T10:06:00Z"):
        run(CoreEngine(counts={}), "backfill", backfill_call("11:00:00", "12:00:00"))


@pytest.mark.parametrize(
    "mode, call, overrides",
    [
        ("scheduled", None, {"offset": timedelta(days=150_000)}),
        (
            "backfill",
            plugin.CallParameters(action="backfill", start_ns=plugin.MIN_TIME_NS, end_ns=start_of("09:00:00")),
            {"interval": timedelta(days=7)},
        ),
    ],
)
def test_windows_outside_the_time_influxdb_stores_are_refused_before_any_chunk(mode, call, overrides):
    engine = CoreEngine(checkpoint=start_of("10:03:00"), counts={})

    with pytest.raises(ConfigError, match="reach outside the time InfluxDB stores, 1677-09-21T00:12:44Z to "):
        run(engine, mode, call, **overrides)
    assert engine.chunk_queries() == [] and engine.writes == []


class QueryError(Exception):
    """What the engine raises for a query it cannot run: not a ValueError."""


@pytest.mark.parametrize(
    "mode, fault, error",
    [
        ("scheduled", {"time_type_error": QueryError("No field named time")}, "No field named time"),
        ("backfill", {"explain_error": QueryError("does not plan")}, "Cannot plan the query: does not plan"),
        ("scheduled", {"time_type": "Int64"}, "the time column must hold nanosecond timestamps, got Int64"),
    ],
    ids=["the type of time cannot be asked", "the plan cannot be read", "time is not a timestamp"],
)
def test_a_query_that_cannot_run_fails_the_first_chunk_under_its_mode(mode, fault, error):
    engine = CoreEngine(checkpoint=start_of("10:04:00"), counts={}, **fault)
    call = backfill_call("10:04:00", "10:06:00") if mode == "backfill" else None

    result = run(engine, mode, call)

    assert [chunk.status for chunk in result.chunks] == ["failed"]
    assert result.chunks[0].error == error and result.next_start == start_of("10:04:00")
    assert engine.histories()[0]["tags"] == {"task": "daily", "mode": mode, "status": "failed"}
    assert engine.chunk_queries() == []


def test_a_failed_chunk_of_a_dry_run_is_reported_but_not_recorded():
    engine = CoreEngine(checkpoint=start_of("10:05:00"), fail_windows=["2026-11-30T10:05:00Z"])

    result = run(engine, "run_now", plugin.CallParameters(action="run", dry_run=True))

    assert result.failed and engine.writes == []


@pytest.mark.parametrize(
    "plans",
    [
        {"plan_tables": ["out", "src"]},
        {"plan_tables": ["src"], "plans": {"2026-11-30T10:05:00Z": ["out", "src"]}},
    ],
    ids=["in every window", "only in the last window"],
)
def test_a_query_that_reads_its_own_target_table_in_any_window_is_refused_before_any_chunk(plans):
    engine = CoreEngine(checkpoint=start_of("10:03:00"), **plans)

    with pytest.raises(ConfigError, match="reads the target table 'out'"):
        run(engine)

    assert engine.chunk_queries() == [] and engine.writes == []


# --- entry points ---

ARGS = {**BASE, "tag_columns": "host"}


@pytest.fixture
def fixed_clock(monkeypatch):
    monkeypatch.setattr(time, "time_ns", lambda: NOW)


def call_http(engine, body, args=None, headers=None, params=None):
    raw = json.dumps(body).encode()
    return plugin.process_request(engine, params or {}, headers or {}, raw, ARGS if args is None else args)


def test_a_scheduled_call_processes_the_closed_windows(fixed_clock):
    engine = CoreEngine(checkpoint=start_of("10:04:00"))

    assert plugin.process_scheduled_call(engine, datetime(2026, 11, 30, 10, 7), ARGS) is None

    assert [lines[0]["measurement"] for lines in engine.writes] == ["out", plugin.HISTORY_TABLE] * 2
    assert {history["time"] for history in engine.histories()} == {NOW}
    assert all(text.startswith("[") and "] " in text for text in engine.log("info"))


def test_a_scheduled_call_with_a_bad_configuration_logs_and_queries_nothing(fixed_clock):
    engine = CoreEngine()

    assert plugin.process_scheduled_call(engine, None, {**ARGS, "interval": "1m"}) is None

    [message] = engine.log("error")
    assert message.startswith("[") and "interval" in message and engine.calls == []


def test_a_scheduled_call_refused_after_loading_never_raises(fixed_clock):
    engine = CoreEngine(checkpoint=start_of("10:05:00"), plan_tables=["out"])

    plugin.process_scheduled_call(engine, None, {**ARGS, "raise_on_failure": "true"})

    assert any("reads the target table" in text for text in engine.log("error")) and engine.writes == []


def test_an_unexpected_error_is_logged_not_raised_and_a_request_answers_500_without_its_text(fixed_clock):
    class Broken(CoreEngine):
        def query(self, sql, args=None, database=None):
            if "max(window_end)" in sql:
                raise RuntimeError("engine is gone")
            return super().query(sql, args, database)

    scheduled = Broken()
    plugin.process_scheduled_call(scheduled, None, {**ARGS, "raise_on_failure": "true"})
    assert any("Unexpected error: engine is gone" in text for text in scheduled.log("error"))

    requested = Broken()
    body, status = call_http(requested, {"action": "run"})
    assert status == 500 and body["error"].startswith("Unexpected error, see the log of run ")
    assert "engine is gone" not in body["error"]
    assert any("Unexpected error: engine is gone" in text for text in requested.log("error"))


def test_a_run_raises_only_on_a_failure_only_when_asked_and_after_its_history_row(fixed_clock):
    def make():
        return CoreEngine(checkpoint=start_of("10:04:00"), fail_windows=["2026-11-30T10:05:00Z"])

    successful = CoreEngine(checkpoint=start_of("10:05:00"))
    assert plugin.process_scheduled_call(successful, None, {**ARGS, "raise_on_failure": "true"}) is None
    assert [h["tags"]["status"] for h in successful.histories()] == ["success"]

    quiet = make()
    assert plugin.process_scheduled_call(quiet, None, ARGS) is None
    assert any("bad window" in text for text in quiet.log("error"))

    loud = make()
    with pytest.raises(RuntimeError, match=r"^\[\w{8}\] Window .* failed: bad window"):
        plugin.process_scheduled_call(loud, None, {**ARGS, "raise_on_failure": "true"})
    assert [h["tags"]["status"] for h in loud.histories()] == ["success", "failed"]


def test_a_history_failure_raises_when_asked_and_a_request_answers_500_and_says_so(fixed_clock, no_retry_sleep):
    def make():
        return CoreEngine(checkpoint=start_of("10:05:00"), history_error=RuntimeError("history broken"))

    with pytest.raises(RuntimeError, match="history row was not written: history broken"):
        plugin.process_scheduled_call(make(), None, {**ARGS, "raise_on_failure": "true"})

    body, status = call_http(make(), {"action": "run"})
    assert status == 500 and body["error"] == "The history row was not written: history broken"


def test_a_run_request_answers_with_its_chunks(fixed_clock):
    first = start_of("10:04:00")
    rows = [{"time": first, "host": "a", "v": 1}, {"time": first + NS, "host": "a", "v": None}]
    engine = CoreEngine(checkpoint=first, rows={"2026-11-30T10:04:00Z": rows})

    body, status = call_http(engine, {"action": "run"})

    assert status == 200 and json.dumps(body)
    assert body["task"] == "daily" and body["mode"] == "run_now" and body["dry_run"] is False
    assert body["next_start"] is None and "error" not in body
    assert body["chunks"][0] == {
        "window_start": "2026-11-30T10:04:00Z",
        "window_end": "2026-11-30T10:05:00Z",
        "status": "success",
        "rows": 1,
        "error": None,
        "sample": [],
    }
    assert {h["tags"]["mode"] for h in engine.histories()} == {"run_now"}


def test_a_backfill_request_names_where_to_continue(fixed_clock):
    engine = CoreEngine(counts={})
    body = {"action": "backfill", "start": "2026-11-30T09:00:00Z", "end": "2026-11-30T09:10:00Z"}

    answer, status = call_http(engine, body, args={**ARGS, "max_chunks_per_run": "4"})

    assert status == 200 and answer["mode"] == "backfill" and len(answer["chunks"]) == 4
    assert answer["next_start"] == "2026-11-30T09:04:00Z"


def test_a_failed_chunk_answers_500_with_the_error_and_the_window_to_retry(fixed_clock):
    engine = CoreEngine(checkpoint=start_of("10:04:00"), fail_windows=["2026-11-30T10:05:00Z"])

    body, status = call_http(engine, {"action": "run"})

    assert status == 500
    assert [chunk["status"] for chunk in body["chunks"]] == ["success", "failed"]
    assert body["chunks"][1]["error"] == "bad window" and body["next_start"] == "2026-11-30T10:05:00Z"


@pytest.mark.parametrize(
    "body, text",
    [
        ({}, "action is required"),
        ({"action": "run", "nope": 1}, "nope"),
        ({"action": "run", "interval": "5min"}, "Cannot override pinned keys"),
        ({"action": "backfill", "start": "2026-11-30T09:00:10Z", "end": "2026-11-30T09:00:40Z"}, "shorter than one interval"),
    ],
)
def test_an_unusable_request_answers_400_without_touching_the_data(fixed_clock, body, text):
    engine = CoreEngine(counts={})

    answer, status = call_http(engine, body)

    assert status == 400 and text in answer["error"]
    assert engine.writes == [] and engine.chunk_queries() == []
    assert any(text in message for message in engine.log("error"))


class CoreEngineBefore310(CoreEngine):
    """An engine whose query() has no database argument, as before InfluxDB 3.10.0."""

    def query(self, sql, args=None):
        return super().query(sql, args)


BACKFILL = {"action": "backfill", "start": "2026-11-30T09:00:00Z", "end": "2026-11-30T09:02:00Z"}


@pytest.mark.parametrize(
    "body, refused_database",
    [
        ({"action": "run", "source_database": "src"}, "src"),
        ({**BACKFILL, "target_database": "dst"}, "dst"),
        ({**BACKFILL, "target_database": "dst", "dry_run": True}, "dst"),
        ({**BACKFILL, "target_database": "dst", "force": True}, None),
    ],
    ids=["a source database", "a backfill into a target database", "its dry run", "the backfill with force"],
)
def test_an_engine_before_3_10_0_reads_only_the_database_of_the_trigger(fixed_clock, body, refused_database):
    engine = CoreEngineBefore310(checkpoint=start_of("10:04:00"))

    answer, status = call_http(engine, body)

    if refused_database is None:
        assert status == 200 and engine.write_databases == ["dst", None] * 2
    else:
        assert status == 400 and answer["error"] == (
            f"Reading the database {refused_database!r} needs InfluxDB 3.10.0 or later: on an older server leave "
            "source_database unset, and leave target_database unset when it is the trigger's database or send a "
            "backfill into it with force"
        )
        assert engine.writes == [] and engine.chunk_queries() == []


def test_a_dry_run_request_returns_samples_and_writes_nothing(fixed_clock):
    engine = CoreEngine(checkpoint=start_of("10:05:00"))

    body, status = call_http(engine, {"action": "run", "dry_run": True, "sample": 1})

    assert status == 200 and body["dry_run"] is True and engine.writes == []
    assert body["chunks"][0]["sample"] == [
        {"time": "2026-11-30T10:05:00Z", "tags": {"host": "a"}, "fields": {"v": 1}}
    ]


def test_a_request_without_headers_parameters_or_arguments_is_answered():
    answer, status = plugin.process_request(CoreEngine(), None, None, '{"action": "run"}', None)
    assert status == 400 and "task_name is required" in answer["error"]

    answer, status = plugin.process_request(CoreEngine(), None, None, "[]", ARGS)
    assert status == 400 and "error" in answer


def test_a_cancelled_trigger_is_not_swallowed_by_an_entry_point(fixed_clock):
    class Cancelled(CoreEngine):
        def query(self, sql, args=None, database=None):
            raise KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        plugin.process_scheduled_call(Cancelled(), None, ARGS)


# --- the settings agree across the code, the metadata, the README and the TOML examples ---

PLUGIN_DIR = Path(__file__).parent
README = (PLUGIN_DIR / "README.md").read_text()
DEFAULTS = {
    "offset": "`1min`",
    "chunk_size": "`interval`",
    "max_chunks_per_run": "`24`",
    "max_rows": "`100000`",
    "on_stale_checkpoint": "`last_interval`",
    "timezone": "`UTC`",
    "raise_on_failure": "`false`",
}


def docstring_metadata():
    return json.loads(ast.get_docstring(ast.parse((PLUGIN_DIR / "scheduled_sql.py").read_text()), clean=False))


def readme_rows(parent, heading):
    """The rows of a README table, parameter name -> [type, default, description]."""
    section = README.split(f"\n### {parent}\n", 1)[1].split("\n### ", 1)[0]
    block = section.split(f"\n#### {heading}\n", 1)[1].split("\n#### ", 1)[0]
    rows = {}
    for line in block.splitlines():
        match = re.match(r"\| `(\w+)` \|(.*)\|\s*$", line)
        if match:
            rows[match.group(1)] = [cell.strip() for cell in match.group(2).split("|")]
    return rows


def toml_names(path):
    text = (PLUGIN_DIR / path).read_text()
    return {name for name in re.findall(r"^#?(\w+) = ", text, flags=re.MULTILINE) if name != "config_file_path"}


def test_the_metadata_lists_the_names_and_the_required_settings_of_the_code():
    metadata = docstring_metadata()
    scheduled = {entry["name"]: entry for entry in metadata["scheduled_args_config"]}
    http = {entry["name"]: entry for entry in metadata["http_args_config"]}
    body = {entry["name"]: entry for entry in metadata["http_body_config"]}

    assert set(metadata) == {"plugin_type", "scheduled_args_config", "http_args_config", "http_body_config"}
    assert metadata["plugin_type"] == ["scheduled", "http"]
    assert list(scheduled) == plugin.SCHEDULED_NAMES
    assert list(http) == plugin.HTTP_NAMES
    assert list(body) == [*plugin.CALL_PARAMETERS, *plugin.REQUEST_NAMES]
    assert {name for name, entry in scheduled.items() if entry["required"]} == {
        "task_name", "query", "interval", "target_table"
    }
    assert not any(entry["required"] for entry in http.values())
    assert {name for name, entry in body.items() if entry["required"]} == {"action"}
    entries = [*scheduled.values(), *http.values(), *body.values()]
    assert all(set(entry) == {"name", "example", "description", "required"} for entry in entries)


def readme_tables():
    """The README parameter rows of the scheduled and of the HTTP trigger."""
    scheduled = {}
    for heading in ("Required parameters", "Optional parameters"):
        scheduled.update(readme_rows("Scheduled trigger parameters", heading))
    http = {}
    for heading in ("Call parameters (request body only)", "Required once all layers are merged", "Optional HTTP parameters"):
        http.update(readme_rows("HTTP trigger parameters", heading))
    return scheduled, http


def test_the_metadata_example_of_a_setting_with_a_fixed_default_is_that_default():
    metadata = docstring_metadata()
    scheduled, http = readme_tables()
    for section, table in (
        ("scheduled_args_config", scheduled),
        ("http_args_config", http),
        ("http_body_config", http),
    ):
        for entry in metadata[section]:
            default = re.fullmatch(r"`([^`]+)`", table[entry["name"]][1]) if entry["name"] in table else None
            if default and default.group(1) not in plugin.SCHEDULED_NAMES:
                assert entry["example"] == default.group(1), (section, entry["name"])


def test_the_readme_tables_list_the_settings_of_each_trigger():
    scheduled, http = readme_tables()

    assert set(scheduled) == set(plugin.SCHEDULED_NAMES)
    assert set(http) == set(plugin.HTTP_NAMES) | set(plugin.CALL_PARAMETERS)
    for table in (scheduled, http):
        for name, default in DEFAULTS.items():
            if name in table:
                assert table[name][1] == default, name
    assert {name for name, cells in scheduled.items() if cells[1] == "required"} == {
        "task_name", "query", "interval", "target_table"
    }


@pytest.mark.parametrize(
    "path, expected",
    [
        ("scheduled_sql_scheduled_config.toml", set(plugin.SCHEDULED_NAMES) - {"config_file_path"}),
        ("scheduled_sql_http_config.toml", set(plugin.HTTP_NAMES) - {"config_file_path"}),
    ],
)
def test_a_toml_example_sets_nothing_until_a_key_is_uncommented_and_then_names_every_setting(path, expected, tmp_path):
    assert toml_names(path) == expected
    text = (PLUGIN_DIR / path).read_text()
    assert not [line for line in text.splitlines() if re.match(r"\w+ = ", line)]
    (tmp_path / "none.toml").write_text(text)
    (tmp_path / "all.toml").write_text(re.sub(r"^#(?=\S)", "", text, flags=re.MULTILINE))
    http = "http" in path
    body = b'{"action": "run"}' if http else None
    args = {**BASE, "task_name": "from_args", "offset": "4min"}

    untouched, _ = load_settings(args, http=http, request_body=body)
    commented, _ = load_settings({**args, "config_file_path": "none.toml"}, http=http, request_body=body)
    everything, _ = load_settings({"config_file_path": "all.toml"}, http=http, request_body=body)

    assert commented == untouched
    for name in DEFAULTS:
        assert getattr(everything, name, None) == getattr(load_settings(BASE, http=http, request_body=body)[0], name, None), name
    assert everything.task_name == "requests_per_minute" and everything.target_table == "requests_per_minute"
    assert everything.target_database == "analytics" and everything.source_database == "metrics"
    assert everything.tag_columns == ("host",)
