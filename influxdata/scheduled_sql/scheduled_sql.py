"""
{
    "plugin_type": ["scheduled", "http"],
    "scheduled_args_config": [
        {
            "name": "task_name",
            "example": "requests_per_minute",
            "description": "Task identifier: the task tag of every history row and the key of the checkpoint. A non-empty string of at most 128 characters without line breaks or tabs that does not end with a backslash. Required.",
            "required": true
        },
        {
            "name": "query",
            "example": "SELECT date_bin(INTERVAL '1 minute', time) AS time, host, count(*) AS n FROM requests WHERE time >= $start AND time < $end GROUP BY 1, host",
            "description": "SQL run once per window. It must contain the placeholders $start and $end, which the plugin binds to the window bounds (RFC 3339 UTC strings); the query itself restricts time to [$start, $end). The result needs a column named time that holds nanosecond timestamps; rows whose time is outside the window are dropped. The CLI splits --trigger-arguments at commas, so set a query with commas in the TOML file or through the HTTP API. Trigger arguments are readable in system.processing_engine_trigger_arguments, so keep secrets out of the query. Required.",
            "required": true
        },
        {
            "name": "interval",
            "example": "1min",
            "description": "Window step: a whole number and us, ms, s, min, h, d or w (1min, not 1m). Window boundaries are multiples of it counted from 1970-01-01 UTC; with a timezone other than UTC they start at local midnight, counted in days from 1970-01-01. Greater than 0, at most 213503d and a whole number of seconds. With a timezone other than UTC it must be a whole number of days. Required.",
            "required": true
        },
        {
            "name": "target_table",
            "example": "requests_per_minute",
            "description": "Table the result rows are written to. Not scheduled_sql_runs; no line breaks, no leading #, no backslash. The query must not read it when the source and target databases are the same. Required.",
            "required": true
        },
        {
            "name": "target_database",
            "example": "analytics",
            "description": "Database the result rows are written to, a valid database name. Default: the trigger's database. A database that does not exist is created by the first write.",
            "required": false
        },
        {
            "name": "source_database",
            "example": "metrics",
            "description": "Database the query reads from, a valid database name. Default: the trigger's database. Setting it needs InfluxDB 3.10.0 or later.",
            "required": false
        },
        {
            "name": "tag_columns",
            "example": "host region",
            "description": "Result columns written as tags: a space-separated string in trigger arguments and environment, a list in the TOML file. Default: none, every other column is a field. A column named here that the result lacks fails the chunk. Column names must not contain line breaks and cannot be time. An empty tag value is left out like NULL. Tag values are written as strings.",
            "required": false
        },
        {
            "name": "offset",
            "example": "1min",
            "description": "How long to wait for late data: the last window ends at the newest boundary not later than now minus offset. A whole number with a unit (us, ms, s, min, h, d, w), at least 2s, at most 213503d. Default: 1min.",
            "required": false
        },
        {
            "name": "chunk_size",
            "example": "1min",
            "description": "Longest span processed by one query: a whole number with a unit (us, ms, s, min, h, d, w) that is a multiple of interval, at least interval, at most 213503d. Default: interval. A larger value changes the result of queries without time buckets, such as a percentile over the window.",
            "required": false
        },
        {
            "name": "max_chunks_per_run",
            "example": "24",
            "description": "Most chunks processed by one run: an integer from 1 to 1000. The next run continues from the checkpoint. Default: 24.",
            "required": false
        },
        {
            "name": "max_rows",
            "example": "100000",
            "description": "Most result rows per chunk: an integer from 1 to 1000000. A chunk with more rows fails and writes nothing. Default: 100000.",
            "required": false
        },
        {
            "name": "checkpoint_lookback",
            "example": "2d",
            "description": "How far back the history is searched for the checkpoint, by the time the chunk ran: a whole number with a unit (us, ms, s, min, h, d, w), at least twice interval, at most 213503d. Default: the larger of 2d and twice interval.",
            "required": false
        },
        {
            "name": "on_stale_checkpoint",
            "example": "last_interval",
            "description": "What to do when no successful chunk was recorded within checkpoint_lookback. last_interval (default): process only the last complete interval and log a warning. fail: refuse the run, unless no chunk of a scheduled run or a run request has ever succeeded (first run), which still processes the last complete interval.",
            "required": false
        },
        {
            "name": "timezone",
            "example": "UTC",
            "description": "IANA time zone whose local midnight starts a window when interval is a whole number of days. Default: UTC. A zone other than UTC needs an interval that is a whole number of days.",
            "required": false
        },
        {
            "name": "raise_on_failure",
            "example": "false",
            "description": "true or false. true raises an error after a failed chunk is recorded, or when a history row cannot be written, so the trigger's error_behavior applies. Default: false, the failure is logged and the run ends.",
            "required": false
        },
        {
            "name": "config_file_path",
            "example": "scheduled_sql_scheduled_config.toml",
            "description": "Path of a .toml file with any of these settings, absolute or relative to the plugin directory, read on every run. Set it only in trigger arguments or in the environment, never in a request.",
            "required": false
        }
    ],
    "http_args_config": [
        {
            "name": "task_name",
            "example": "requests_per_minute",
            "description": "Task identifier: the task tag of every history row and the key of the checkpoint. A non-empty string of at most 128 characters without line breaks or tabs that does not end with a backslash. Required once all layers are merged; a request may set it only if no trigger argument, environment variable or TOML setting does, and cannot change it once set. Two triggers of one task use the same name.",
            "required": false
        },
        {
            "name": "query",
            "example": "SELECT date_bin(INTERVAL '1 minute', time) AS time, host, count(*) AS n FROM requests WHERE time >= $start AND time < $end GROUP BY 1, host",
            "description": "SQL run once per window. It must contain the placeholders $start and $end, which the plugin binds to the window bounds (RFC 3339 UTC strings); the query itself restricts time to [$start, $end). The result needs a column named time that holds nanosecond timestamps; rows whose time is outside the window are dropped. The CLI splits --trigger-arguments at commas, so set a query with commas in the TOML file or through the HTTP API. Trigger arguments are readable in system.processing_engine_trigger_arguments, so keep secrets out of the query. Required once all layers are merged; a request may set it only if no lower layer does, and with it any caller of the endpoint can run SQL with the plugin's rights.",
            "required": false
        },
        {
            "name": "interval",
            "example": "1min",
            "description": "Window step: a whole number and us, ms, s, min, h, d or w (1min, not 1m). Window boundaries are multiples of it counted from 1970-01-01 UTC; with a timezone other than UTC they start at local midnight, counted in days from 1970-01-01. Greater than 0, at most 213503d and a whole number of seconds. With a timezone other than UTC it must be a whole number of days. Required once all layers are merged; a request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "target_table",
            "example": "requests_per_minute",
            "description": "Table the result rows are written to. Not scheduled_sql_runs; no line breaks, no leading #, no backslash. The query must not read it when the source and target databases are the same. Required once all layers are merged; a request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "target_database",
            "example": "analytics",
            "description": "Database the result rows are written to, a valid database name. Default: the trigger's database. A database that does not exist is created by the first write. A backfill into it without force needs InfluxDB 3.10.0 or later. A request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "source_database",
            "example": "metrics",
            "description": "Database the query reads from, a valid database name. Default: the trigger's database. Setting it needs InfluxDB 3.10.0 or later. A request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "tag_columns",
            "example": "host region",
            "description": "Result columns written as tags: a space-separated string in trigger arguments, environment, headers and query string, a list in the TOML file and the JSON body. Default: none, every other column is a field. A column named here that the result lacks fails the chunk. Column names must not contain line breaks and cannot be time. An empty tag value is left out like NULL. A request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "offset",
            "example": "1min",
            "description": "How long to wait for late data: the last window ends at the newest boundary not later than now minus offset. A whole number with a unit (us, ms, s, min, h, d, w), at least 2s, at most 213503d. Default: 1min.",
            "required": false
        },
        {
            "name": "chunk_size",
            "example": "1min",
            "description": "Longest span processed by one query: a whole number with a unit (us, ms, s, min, h, d, w) that is a multiple of interval, at least interval, at most 213503d. Default: interval. A larger value changes the result of queries without time buckets, such as a percentile over the window.",
            "required": false
        },
        {
            "name": "max_chunks_per_run",
            "example": "24",
            "description": "Most chunks processed by one request: an integer from 1 to 1000. Default: 24. A backfill that stops at the limit returns next_start.",
            "required": false
        },
        {
            "name": "max_rows",
            "example": "100000",
            "description": "Most result rows per chunk: an integer from 1 to 1000000. A chunk with more rows fails and writes nothing. Default: 100000.",
            "required": false
        },
        {
            "name": "checkpoint_lookback",
            "example": "2d",
            "description": "How far back the history is searched for the checkpoint, by the time the chunk ran: a whole number with a unit (us, ms, s, min, h, d, w), at least twice interval, at most 213503d. Default: the larger of 2d and twice interval.",
            "required": false
        },
        {
            "name": "on_stale_checkpoint",
            "example": "last_interval",
            "description": "What to do when no successful chunk was recorded within checkpoint_lookback. last_interval (default): process only the last complete interval and log a warning. fail: refuse the run, unless no chunk of a scheduled run or a run request has ever succeeded (first run), which still processes the last complete interval.",
            "required": false
        },
        {
            "name": "timezone",
            "example": "UTC",
            "description": "IANA time zone whose local midnight starts a window when interval is a whole number of days. Default: UTC. A zone other than UTC needs an interval that is a whole number of days. A request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "config_file_path",
            "example": "scheduled_sql_http_config.toml",
            "description": "Path of a .toml file with any of these settings, absolute or relative to the plugin directory, read on every request. Set it only in trigger arguments or in the environment, never in a request.",
            "required": false
        }
    ],
    "http_body_config": [
        {
            "name": "action",
            "example": "run",
            "description": "run continues from the checkpoint to the newest window boundary and moves the checkpoint. backfill processes [start, end) and leaves the checkpoint where it is. Required in every request; accepted only in the request body.",
            "required": true
        },
        {
            "name": "start",
            "example": "2026-11-01T00:00:00Z",
            "description": "Start of the range of a backfill, an RFC 3339 timestamp (read as UTC when it has no offset), rounded down to a window boundary. Between 1677-09-21T00:12:44Z and 2262-04-11T23:47:16Z. Required with backfill, not allowed with run. Accepted only in the request body.",
            "required": false
        },
        {
            "name": "end",
            "example": "2026-11-08T00:00:00Z",
            "description": "End of the range of a backfill (exclusive), an RFC 3339 timestamp (read as UTC when it has no offset), rounded down to a window boundary and capped at the newest boundary. Between 1677-09-21T00:12:44Z and 2262-04-11T23:47:16Z. A range that is empty after rounding is refused. Required with backfill, not allowed with run. Accepted only in the request body.",
            "required": false
        },
        {
            "name": "force",
            "example": "false",
            "description": "true lets a backfill process chunks whose window already has rows in the target table. Default: false. Only with backfill. Accepted only in the request body.",
            "required": false
        },
        {
            "name": "dry_run",
            "example": "false",
            "description": "true runs everything except the writes of result rows and history rows and moves no checkpoint; the response describes every chunk. Default: false. Accepted only in the request body.",
            "required": false
        },
        {
            "name": "sample",
            "example": "0",
            "description": "With dry_run, how many rows of each chunk the response returns as they would be written (time, tags, fields): the first rows by time, then by tag values; the rows contain values from the tables. An integer from 0 to 100. Default: 0. Only with dry_run. Accepted only in the request body.",
            "required": false
        },
        {
            "name": "task_name",
            "example": "requests_per_minute",
            "description": "Task identifier: the task tag of every history row and the key of the checkpoint. A non-empty string of at most 128 characters without line breaks or tabs that does not end with a backslash. Required once all layers are merged; a request may set it only if no trigger argument, environment variable or TOML setting does, and cannot change it once set. Two triggers of one task use the same name.",
            "required": false
        },
        {
            "name": "query",
            "example": "SELECT date_bin(INTERVAL '1 minute', time) AS time, host, count(*) AS n FROM requests WHERE time >= $start AND time < $end GROUP BY 1, host",
            "description": "SQL run once per window. It must contain the placeholders $start and $end, which the plugin binds to the window bounds (RFC 3339 UTC strings); the query itself restricts time to [$start, $end). The result needs a column named time that holds nanosecond timestamps; rows whose time is outside the window are dropped. Required once all layers are merged; a request may set it only if no lower layer does, and with it any caller of the endpoint can run SQL with the plugin's rights.",
            "required": false
        },
        {
            "name": "interval",
            "example": "1min",
            "description": "Window step: a whole number and us, ms, s, min, h, d or w (1min, not 1m). Window boundaries are multiples of it counted from 1970-01-01 UTC; with a timezone other than UTC they start at local midnight, counted in days from 1970-01-01. Greater than 0, at most 213503d and a whole number of seconds. With a timezone other than UTC it must be a whole number of days. Required once all layers are merged; a request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "target_table",
            "example": "requests_per_minute",
            "description": "Table the result rows are written to. Not scheduled_sql_runs; no line breaks, no leading #, no backslash. The query must not read it when the source and target databases are the same. Required once all layers are merged; a request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "target_database",
            "example": "analytics",
            "description": "Database the result rows are written to, a valid database name. Default: the trigger's database. A database that does not exist is created by the first write. A backfill into it without force needs InfluxDB 3.10.0 or later. A request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "source_database",
            "example": "metrics",
            "description": "Database the query reads from, a valid database name. Default: the trigger's database. Setting it needs InfluxDB 3.10.0 or later. A request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "tag_columns",
            "example": "host region",
            "description": "Result columns written as tags: a JSON array of column names or a space-separated string. Default: none, every other column is a field. A column named here that the result lacks fails the chunk. Column names must not contain line breaks and cannot be time. An empty tag value is left out like NULL. A request may set it only if no lower layer does.",
            "required": false
        },
        {
            "name": "offset",
            "example": "1min",
            "description": "How long to wait for late data: the last window ends at the newest boundary not later than now minus offset. A whole number with a unit (us, ms, s, min, h, d, w), at least 2s, at most 213503d. Default: 1min.",
            "required": false
        },
        {
            "name": "chunk_size",
            "example": "1min",
            "description": "Longest span processed by one query: a whole number with a unit (us, ms, s, min, h, d, w) that is a multiple of interval, at least interval, at most 213503d. Default: interval. A larger value changes the result of queries without time buckets, such as a percentile over the window.",
            "required": false
        },
        {
            "name": "max_chunks_per_run",
            "example": "24",
            "description": "Most chunks processed by one request: an integer from 1 to 1000. Default: 24. A backfill that stops at the limit returns next_start.",
            "required": false
        },
        {
            "name": "max_rows",
            "example": "100000",
            "description": "Most result rows per chunk: an integer from 1 to 1000000. A chunk with more rows fails and writes nothing. Default: 100000.",
            "required": false
        },
        {
            "name": "checkpoint_lookback",
            "example": "2d",
            "description": "How far back the history is searched for the checkpoint, by the time the chunk ran: a whole number with a unit (us, ms, s, min, h, d, w), at least twice interval, at most 213503d. Default: the larger of 2d and twice interval.",
            "required": false
        },
        {
            "name": "on_stale_checkpoint",
            "example": "last_interval",
            "description": "What to do when no successful chunk was recorded within checkpoint_lookback. last_interval (default): process only the last complete interval and log a warning. fail: refuse the run, unless no chunk of a scheduled run or a run request has ever succeeded (first run), which still processes the last complete interval.",
            "required": false
        },
        {
            "name": "timezone",
            "example": "UTC",
            "description": "IANA time zone whose local midnight starts a window when interval is a whole number of days. Default: UTC. A zone other than UTC needs an interval that is a whole number of days. A request may set it only if no lower layer does.",
            "required": false
        }
    ]
}
"""

import heapq
import math
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, time as clock_time, timedelta, timezone, tzinfo
from typing import NamedTuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from influxdata_plugin_utils.config import merge_config_layers
from influxdata_plugin_utils.introspection import get_query_tables
from influxdata_plugin_utils.parsing import (
    parse_bool,
    parse_delimited_list,
    parse_int,
    parse_timedelta,
    parse_timestamp_ns,
)
from influxdata_plugin_utils.sources import (
    KeySpec,
    parse_env,
    parse_json_body,
    parse_query_parameters,
    parse_request_headers,
    parse_toml,
    parse_trigger_args,
)
from influxdata_plugin_utils.validation import Validator, validate
from influxdata_plugin_utils.write import build_line_typed, infer_type, write_data

ENV_PREFIX = "INFLUXDB3_SCHEDULED_SQL_"
HEADER_PREFIX = "X-Influxdb3-Scheduled-Sql-"

HISTORY_TABLE = "scheduled_sql_runs"
# The schema of the tables that users write.
TABLE_SCHEMA = "iox"
# What the engine says about a query on a database that does not exist.
MISSING_DATABASE = "database not found"
# How the engine names the type of a nanosecond timestamp column of any zone; the spelling depends on its version.
NANOSECOND_TIMESTAMP_TYPES = ("Timestamp(ns", "Timestamp(Nanosecond")
HISTORY_TAG_COLUMNS = ("task", "mode", "status")

MODE_SCHEDULED = "scheduled"
MODE_RUN_NOW = "run_now"
MODE_BACKFILL = "backfill"
CHECKPOINT_MODES = (MODE_SCHEDULED, MODE_RUN_NOW)

STATUS_SUCCESS = "success"
STATUS_FAILED = "failed"

ACTION_RUN = "run"
ACTION_BACKFILL = "backfill"
ACTIONS = (ACTION_RUN, ACTION_BACKFILL)

ON_STALE_LAST_INTERVAL = "last_interval"
ON_STALE_FAIL = "fail"
ON_STALE_VALUES = (ON_STALE_LAST_INTERVAL, ON_STALE_FAIL)

DEFAULT_OFFSET = "1min"
DEFAULT_MAX_CHUNKS_PER_RUN = 24
DEFAULT_MAX_ROWS = 100_000
DEFAULT_TIMEZONE = "UTC"
DEFAULT_LOOKBACK_FLOOR = timedelta(days=2)
# checkpoint_lookback is at least this many intervals, and by default the larger of the floor and this many.
LOOKBACK_INTERVALS = 2

MIN_OFFSET = timedelta(seconds=2)
# The whole seconds a query takes as a timestamp: InfluxDB stores time as signed 64-bit nanoseconds.
MIN_TIME_NS = -9_223_372_036 * 10**9  # 1677-09-21T00:12:44Z
MAX_TIME_NS = 9_223_372_036 * 10**9  # 2262-04-11T23:47:16Z
# The span between them in whole days: the longest duration a setting may take.
MAX_DURATION = timedelta(days=213_503)
MAX_CHUNKS_PER_RUN_CEILING = 1000
MAX_ROWS_CEILING = 1_000_000
MAX_TASK_NAME_LENGTH = 128
MAX_SAMPLE = 100
MAX_ERROR_LENGTH = 500
MAX_LISTED_WINDOWS = 10

# Settings every mode reads; the scheduled run adds raise_on_failure, both read config_file_path.
SETTING_NAMES = [
    "task_name",
    "query",
    "interval",
    "target_table",
    "target_database",
    "source_database",
    "tag_columns",
    "offset",
    "chunk_size",
    "max_chunks_per_run",
    "max_rows",
    "checkpoint_lookback",
    "on_stale_checkpoint",
    "timezone",
]
SCHEDULED_NAMES = [*SETTING_NAMES, "raise_on_failure", "config_file_path"]
HTTP_NAMES = [*SETTING_NAMES, "config_file_path"]

# Only trigger arguments and environment name the config file; a request never does.
REQUEST_FORBIDDEN_SETTINGS = ("config_file_path",)
REQUEST_NAMES = [name for name in HTTP_NAMES if name not in REQUEST_FORBIDDEN_SETTINGS]

# Parameters of one call, sent only in the request body.
CALL_PARAMETERS = ("action", "start", "end", "force", "dry_run", "sample")

# A request may set these only when no trigger argument, environment variable or TOML setting did.
PINNED_SETTINGS = (
    "task_name",
    "interval",
    "timezone",
    "query",
    "source_database",
    "target_database",
    "target_table",
    "tag_columns",
)


class ConfigError(ValueError):
    """A setting, a request or a run that the plugin refuses before any write."""


@dataclass(frozen=True)
class Settings:
    """Validated settings of one run."""

    task_name: str
    query: str
    interval: timedelta
    target_table: str
    target_database: str | None
    source_database: str | None
    tag_columns: tuple[str, ...]
    offset: timedelta
    chunk_size: timedelta
    max_chunks_per_run: int
    max_rows: int
    checkpoint_lookback: timedelta
    on_stale_checkpoint: str
    timezone: tzinfo
    raise_on_failure: bool = False


@dataclass(frozen=True)
class CallParameters:
    """Validated parameters of one HTTP call."""

    action: str
    start_ns: int | None = None
    end_ns: int | None = None
    force: bool = False
    dry_run: bool = False
    sample: int = 0


CONFIG_FILE_ENV = f"{ENV_PREFIX}CONFIG_FILE_PATH"
# The names of UTC, in lower case; every other zone follows its own local days.
UTC_ZONE_NAMES = frozenset(
    f"{prefix}{name}"
    for prefix in ("", "etc/")
    for name in ("utc", "uct", "universal", "zulu", "gmt", "gmt0", "gmt+0", "gmt-0", "greenwich")
)
_PLACEHOLDERS = tuple(re.compile(rf"\${name}(?![A-Za-z0-9_])") for name in ("start", "end"))


def _text(value) -> str:
    if not isinstance(value, str):
        raise ValueError(f"must be a string, got {value!r}")
    return value


def _no_line_breaks(text: str) -> str:
    if "\n" in text or "\r" in text:
        raise ValueError("must not contain line breaks")
    return text


def parse_task_name(value) -> str:
    """A task name: at most 128 characters and a tag value the database accepts."""
    text = _no_line_breaks(_text(value))
    if len(text) > MAX_TASK_NAME_LENGTH:
        raise ValueError(f"must be at most {MAX_TASK_NAME_LENGTH} characters")
    if "\t" in text or text.endswith("\\"):
        raise ValueError("must not contain a tab or end with a backslash")
    try:
        text.encode()
    except UnicodeEncodeError:
        raise ValueError("must be text that can be stored as UTF-8") from None
    return text


def parse_query(value) -> str:
    """A query that names both window placeholders."""
    text = _text(value)
    if not all(placeholder.search(text) for placeholder in _PLACEHOLDERS):
        raise ValueError("must contain the placeholders $start and $end")
    return text


def parse_table_name(value) -> str:
    """A target table the line protocol can carry and that is not the history table."""
    text = _no_line_breaks(_text(value))
    if text.startswith("#") or "\\" in text:
        raise ValueError("must not start with # or contain a backslash")
    if text == HISTORY_TABLE:
        raise ValueError(f"must not be {HISTORY_TABLE}, the table of the run history")
    return text


def parse_database_name(value) -> str:
    return _no_line_breaks(_text(value))


def parse_tag_columns(value) -> tuple[str, ...]:
    """Column names from a space-separated string or a list."""
    items = parse_delimited_list(value, sep=" ") if isinstance(value, str) else value
    if not isinstance(items, (list, tuple)):
        raise ValueError(f"must be a space-separated string or a list, got {value!r}")
    names = tuple(_no_line_breaks(_text(item)) for item in items)
    if not all(name.strip() for name in names):
        raise ValueError("must not contain empty names")
    if "time" in names:
        raise ValueError("must not name the time column, which is the timestamp of the row")
    return names


def parse_zone(value) -> tzinfo:
    """A time zone by IANA name; UTC needs no time zone database."""
    name = _text(value).strip()
    if name.lower() in UTC_ZONE_NAMES:
        return timezone.utc
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError) as error:
        raise ValueError(f"unknown time zone {name!r} (is the tzdata package installed?)") from error


def is_utc_zone(zone: tzinfo) -> bool:
    """Is the zone UTC? ``parse_zone`` gives it for every name of UTC; a zone with a zero offset today is not."""
    return zone == timezone.utc


def _whole_seconds(value: timedelta) -> bool:
    return value % timedelta(seconds=1) == timedelta(0)


VALIDATORS = [
    Validator("task_name", required=True, cast=parse_task_name),
    Validator("query", required=True, cast=parse_query),
    Validator(
        "interval",
        required=True,
        cast=parse_timedelta,
        gt=timedelta(0),
        lte=MAX_DURATION,
        condition=_whole_seconds,
    ),
    Validator("target_table", required=True, cast=parse_table_name),
    Validator("target_database", "source_database", cast=parse_database_name),
    Validator("tag_columns", default=(), cast=parse_tag_columns),
    Validator("offset", default=DEFAULT_OFFSET, cast=parse_timedelta, gte=MIN_OFFSET, lte=MAX_DURATION),
    Validator("chunk_size", cast=parse_timedelta, gt=timedelta(0), lte=MAX_DURATION),
    Validator(
        "max_chunks_per_run",
        default=DEFAULT_MAX_CHUNKS_PER_RUN,
        cast=parse_int,
        gte=1,
        lte=MAX_CHUNKS_PER_RUN_CEILING,
    ),
    Validator("max_rows", default=DEFAULT_MAX_ROWS, cast=parse_int, gte=1, lte=MAX_ROWS_CEILING),
    Validator("checkpoint_lookback", cast=parse_timedelta, gt=timedelta(0), lte=MAX_DURATION),
    Validator("on_stale_checkpoint", default=ON_STALE_LAST_INTERVAL, is_in=ON_STALE_VALUES),
    Validator("timezone", default=DEFAULT_TIMEZONE, cast=parse_zone),
    Validator("raise_on_failure", default=False, cast=parse_bool),
]

CALL_VALIDATORS = [
    Validator("action", required=True, is_in=ACTIONS),
    Validator("start", "end", cast=lambda value: parse_timestamp_ns(value, "datetime")),
    Validator("force", "dry_run", default=False, cast=parse_bool),
    Validator("sample", default=0, cast=parse_int, gte=0, lte=MAX_SAMPLE),
]


def env_spec(names) -> KeySpec:
    """Settings read from ``INFLUXDB3_SCHEDULED_SQL_<SETTING>``."""
    rename = {f"{ENV_PREFIX}{name.upper()}": name for name in names}
    return KeySpec(allowlist=tuple(rename), rename=rename)


def header_name(name: str) -> str:
    """The header a setting is spelled as, prefixed and hyphenated."""
    return HEADER_PREFIX + name.replace("_", "-").title()


def header_spec(names) -> KeySpec:
    """Settings read from request headers; headers outside the list are dropped."""
    return KeySpec(
        allowlist=tuple(header_name(name) for name in names),
        rename={header_name(name): name for name in names},
    )


def refuse_unusable_headers(request_headers) -> None:
    """Refuse a header with the plugin's prefix that names no setting a request may set."""
    prefix = HEADER_PREFIX.lower()
    accepted = {header_name(name).lower() for name in REQUEST_NAMES}
    for key in request_headers or {}:
        lowered = str(key).strip().lower()
        if lowered.startswith(prefix) and lowered not in accepted:
            raise ConfigError(
                f"Header {key!r} is not a setting a request may set; "
                f"accepted: {', '.join(header_name(name) for name in REQUEST_NAMES)}"
            )


def parse_call_parameters(raw: dict) -> CallParameters:
    """Check the parameters of one HTTP call, which only the request body carries."""
    try:
        values = validate(raw, CALL_VALIDATORS)
    except ValueError as error:
        raise ConfigError(str(error)) from error
    action = values["action"]
    start_ns, end_ns = values.get("start"), values.get("end")
    for key, ns in (("start", start_ns), ("end", end_ns)):
        if ns is not None and not MIN_TIME_NS <= ns <= MAX_TIME_NS:
            raise ConfigError(f"{key} must be between {format_utc(MIN_TIME_NS)} and {format_utc(MAX_TIME_NS)}")
    if action == ACTION_RUN:
        for key in ("start", "end", "force"):
            if key in raw:
                raise ConfigError(f"{key} is allowed only with action {ACTION_BACKFILL}")
    elif start_ns is None or end_ns is None:
        raise ConfigError(f"action {ACTION_BACKFILL} needs start and end")
    elif start_ns >= end_ns:
        raise ConfigError("start must be before end")
    if "sample" in raw and not values["dry_run"]:
        raise ConfigError("sample is allowed only with dry_run")
    return CallParameters(
        action=action,
        start_ns=start_ns,
        end_ns=end_ns,
        force=values["force"],
        dry_run=values["dry_run"],
        sample=values["sample"],
    )


def build_settings(config: dict) -> Settings:
    """Apply the defaults that depend on interval and the rules between settings.

    Raises:
        ConfigError: A rule between settings is broken.
    """
    interval = config["interval"]
    chunk_size = config.get("chunk_size", interval)
    if chunk_size < interval or chunk_size % interval:
        raise ConfigError("chunk_size must be a multiple of interval and at least interval")
    minimum_lookback = LOOKBACK_INTERVALS * interval
    lookback = config.get("checkpoint_lookback", max(DEFAULT_LOOKBACK_FLOOR, minimum_lookback))
    if lookback < minimum_lookback:
        raise ConfigError(f"checkpoint_lookback must be at least {LOOKBACK_INTERVALS} times interval")
    zone = config["timezone"]
    if not is_utc_zone(zone) and interval % timedelta(days=1):
        raise ConfigError("timezone other than UTC needs an interval that is a whole number of days")
    return Settings(
        task_name=config["task_name"],
        query=config["query"],
        interval=interval,
        target_table=config["target_table"],
        target_database=config.get("target_database"),
        source_database=config.get("source_database"),
        tag_columns=config["tag_columns"],
        offset=config["offset"],
        chunk_size=chunk_size,
        max_chunks_per_run=config["max_chunks_per_run"],
        max_rows=config["max_rows"],
        checkpoint_lookback=lookback,
        on_stale_checkpoint=config["on_stale_checkpoint"],
        timezone=zone,
        raise_on_failure=config["raise_on_failure"],
    )


def load_settings(
    args,
    *,
    request_body=None,
    request_headers=None,
    query_parameters=None,
    http: bool = False,
) -> tuple[Settings, CallParameters | None]:
    """Load the settings of one run from every layer.

    Priority, lowest first: environment variables, trigger arguments, TOML file,
    and for an HTTP call the request body, headers and query string. A request
    may set ``PINNED_SETTINGS`` only when no lower layer has; it never sets
    ``config_file_path``. The HTTP-only call parameters come from the body.

    Returns:
        The settings and, for an HTTP call, its parameters (``None`` otherwise).

    Raises:
        ConfigError: An unknown key, an unusable value or a refused combination.
    """
    args = args or {}
    names = HTTP_NAMES if http else SCHEDULED_NAMES
    stored_names = [name for name in names if name != "config_file_path"]
    try:
        config_file_path = str(args.get("config_file_path") or "").strip() or os.environ.get(CONFIG_FILE_ENV, "").strip()
        base = merge_config_layers(
            parse_env(env_spec(stored_names)),
            parse_trigger_args(args, KeySpec(allowlist=names, unknown="reject")),
            parse_toml(config_file_path, KeySpec(allowlist=stored_names, unknown="reject")),
        )
        base.pop("config_file_path", None)
        merged, call = base, None
        if http:
            refuse_unusable_headers(request_headers)
            body = parse_json_body(
                request_body,
                KeySpec(allowlist=[*REQUEST_NAMES, *CALL_PARAMETERS], unknown="reject"),
            )
            call_raw = {key: body.pop(key) for key in CALL_PARAMETERS if key in body}
            request_keys = KeySpec(allowlist=REQUEST_NAMES, unknown="reject")
            request_layers = [
                body,
                parse_request_headers(request_headers, header_spec(REQUEST_NAMES)),
                parse_query_parameters(query_parameters, request_keys),
            ]
            pinned = [key for key in PINNED_SETTINGS if key in base]
            merged = merge_config_layers(base, *request_layers, pinned=pinned)
            call = parse_call_parameters(call_raw)
        return build_settings(validate(merged, VALIDATORS)), call
    except ConfigError:
        raise
    except (ValueError, OverflowError) as error:
        raise ConfigError(str(error)) from error


# --- window grid ---

NS_PER_SECOND = 10**9
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_EPOCH_DATE = date(1970, 1, 1)
_ONE_DAY = timedelta(days=1)

Window = tuple[int, int]


def _to_ns(moment: datetime) -> int:
    """An aware datetime as integer nanoseconds since the epoch."""
    return (moment - _EPOCH_UTC) // timedelta(microseconds=1) * 1000


@dataclass(frozen=True)
class Grid:
    """Window boundaries, all in integer nanoseconds.

    In UTC they are the multiples of the interval counted from 1970-01-01. In
    another zone the interval must be a whole number of days N and a boundary is
    the first instant of every Nth local day, counted from 1970-01-01.
    """

    interval: timedelta
    zone: tzinfo

    @classmethod
    def of(cls, settings: Settings) -> "Grid":
        return cls(settings.interval, settings.timezone)

    @property
    def _local(self) -> bool:
        return not is_utc_zone(self.zone)

    @property
    def _interval_ns(self) -> int:
        return self.interval // timedelta(microseconds=1) * 1000

    @property
    def _days(self) -> int:
        return self.interval // _ONE_DAY

    def _day_start(self, day_index: int) -> int:
        """The first instant of a local day: the moment of the change when midnight is skipped, the earlier one when it repeats."""
        day = _EPOCH_DATE + timedelta(days=day_index)
        return _to_ns(datetime.combine(day, clock_time(0), tzinfo=self.zone))

    def _day_index(self, ns: int) -> int:
        local = (_EPOCH_UTC + timedelta(microseconds=ns // 1000)).astimezone(self.zone)
        return (local.date() - _EPOCH_DATE).days

    def _window_day(self, ns: int) -> int:
        """The index of the local day that starts the window holding ``ns``."""
        step = self._days
        index = self._day_index(ns)
        index -= index % step
        while self._day_start(index + step) <= ns:
            index += step
        while self._day_start(index) > ns:
            index -= step
        return index

    def floor(self, ns: int) -> int:
        """The newest boundary not after ``ns``."""
        if not self._local:
            return ns - ns % self._interval_ns
        return self._day_start(self._window_day(ns))

    def advance(self, boundary: int, count: int) -> int:
        """The boundary ``count`` intervals after ``boundary`` (before it when negative)."""
        if not self._local:
            return boundary + count * self._interval_ns
        # Counted from the day of the window: a day missing from the calendar starts at the instant of the next one.
        return self._day_start(self._window_day(boundary) + count * self._days)


def last_boundary(grid: Grid, now_ns: int, offset: timedelta) -> int:
    """The newest boundary not later than now minus the offset."""
    return grid.floor(now_ns - offset // timedelta(microseconds=1) * 1000)


def last_interval(grid: Grid, end_boundary: int) -> Window:
    """The last complete interval: the one that ends at ``end_boundary``."""
    # The boundary before, found by time: a local day missing from the calendar has no boundary of its own.
    return grid.floor(end_boundary - 1), end_boundary


def split_windows(
    grid: Grid,
    start_ns: int,
    end_ns: int,
    chunk_intervals: int,
    max_chunks: int,
) -> tuple[list[Window], int | None]:
    """Cut ``[start, end)`` into chunks of ``chunk_intervals`` intervals, oldest first.

    ``start`` is rounded down to a boundary and ``end`` is a boundary. At most
    ``max_chunks`` chunks are returned; when more remain, the second value is
    where the next call continues.
    """
    chunks: list[Window] = []
    cursor = grid.floor(start_ns)
    while cursor < end_ns and len(chunks) < max_chunks:
        following = min(grid.advance(cursor, chunk_intervals), end_ns)
        chunks.append((cursor, following))
        cursor = following
    return chunks, (cursor if cursor < end_ns else None)


def align_range(grid: Grid, start_ns: int, end_ns: int, newest_boundary: int) -> Window:
    """Round a backfill range down to boundaries and cap its end; empty when ``start >= end``."""
    return grid.floor(start_ns), min(grid.floor(end_ns), newest_boundary)


# --- reads: history, tables, source and target ---


def format_utc(ns: int) -> str:
    """Nanoseconds since the epoch as an RFC 3339 UTC string of whole seconds."""
    return (_EPOCH_UTC + timedelta(seconds=ns // NS_PER_SECOND)).strftime("%Y-%m-%dT%H:%M:%SZ")


def window_parameters(window: Window) -> dict[str, str]:
    """The ``$start`` and ``$end`` parameters of a window; query parameters must be strings."""
    return {"start": format_utc(window[0]), "end": format_utc(window[1])}


def normalize_sql(sql: str) -> str:
    """The query without surrounding whitespace and trailing semicolons."""
    body = sql.strip()
    end = len(body)
    while end and (body[end - 1] == ";" or body[end - 1].isspace()):
        end -= 1
    return body[:end]


def quote_identifier(name: str) -> str:
    """A SQL identifier in double quotes, with embedded quotes doubled."""
    return '"' + name.replace('"', '""') + '"'


def run_query(influxdb3_local, sql: str, args: dict | None = None, database: str | None = None) -> list[dict]:
    """Run a query; the database argument is passed only when one is set.

    Raises:
        ConfigError: The engine cannot query a database other than the trigger's.
    """
    kwargs = {"database": database} if database else {}
    try:
        if args is None:
            return influxdb3_local.query(sql, **kwargs)
        return influxdb3_local.query(sql, args, **kwargs)
    except TypeError as error:
        # An engine before 3.10.0 has no database argument and refuses the call itself.
        if not kwargs or "database" not in str(error):
            raise
        raise ConfigError(
            f"Reading the database {database!r} needs InfluxDB 3.10.0 or later: on an older server leave "
            "source_database unset, and leave target_database unset when it is the trigger's database or send a "
            "backfill into it with force"
        ) from error


def table_exists(influxdb3_local, table: str, database: str | None = None) -> bool:
    """Does the database hold the user table? A database that does not exist yet holds none."""
    try:
        rows = run_query(influxdb3_local, "SHOW TABLES", None, database)
    except Exception as error:
        if MISSING_DATABASE in str(error):
            return False
        raise
    return any(row["table_schema"] == TABLE_SCHEMA and row["table_name"] == table for row in rows)


def _read_or_none(influxdb3_local, table: str, database: str | None, sql: str, args: dict) -> list[dict] | None:
    """The rows of a query over ``table``, or ``None`` when the table does not exist."""
    try:
        return run_query(influxdb3_local, sql, args, database)
    except ConfigError:
        raise
    except Exception:
        if table_exists(influxdb3_local, table, database):
            raise
        return None


def read_checkpoint(influxdb3_local, settings: Settings, now_ns: int) -> int | None:
    """The newest ``window_end`` of a successful scheduled or run-now chunk within the lookback.

    Raises:
        ConfigError: The history table holds a ``window_end`` that is not an integer.
    """
    modes = ", ".join(f"'{mode}'" for mode in CHECKPOINT_MODES)
    sql = (
        f"SELECT max(window_end) AS checkpoint FROM {quote_identifier(HISTORY_TABLE)} "
        f"WHERE task = $task AND status = '{STATUS_SUCCESS}' AND mode IN ({modes}) AND time >= $since"
    )
    since = max(now_ns - settings.checkpoint_lookback // timedelta(microseconds=1) * 1000, MIN_TIME_NS)
    args = {"task": settings.task_name, "since": format_utc(since)}
    rows = _read_or_none(influxdb3_local, HISTORY_TABLE, None, sql, args)
    checkpoint = rows[0]["checkpoint"] if rows else None
    if checkpoint is not None and type(checkpoint) is not int:
        raise ConfigError(
            f"The history table {HISTORY_TABLE} holds a window_end of type {type(checkpoint).__name__} for task "
            f"{settings.task_name!r}; the column must hold integers: delete the table to start a new history"
        )
    return checkpoint


def history_exists(influxdb3_local, settings: Settings) -> bool:
    """Has the task ever recorded a successful scheduled or run-now chunk, however long ago?"""
    modes = ", ".join(f"'{mode}'" for mode in CHECKPOINT_MODES)
    sql = (
        f"SELECT 1 AS one FROM {quote_identifier(HISTORY_TABLE)} "
        f"WHERE task = $task AND status = '{STATUS_SUCCESS}' AND mode IN ({modes}) LIMIT 1"
    )
    rows = _read_or_none(influxdb3_local, HISTORY_TABLE, None, sql, {"task": settings.task_name})
    return bool(rows)


def resolve_start(
    influxdb3_local, settings: Settings, grid: Grid, end_boundary: int, now_ns: int
) -> tuple[int, str | None]:
    """Where a run continues, and a warning when it falls back to the last interval or has to wait.

    Raises:
        ConfigError: No checkpoint within the lookback, older history exists and
            ``on_stale_checkpoint`` is ``fail``.
    """
    checkpoint = read_checkpoint(influxdb3_local, settings, now_ns)
    if checkpoint is not None:
        if checkpoint > now_ns:
            return checkpoint, f"The checkpoint {format_utc(checkpoint)} is in the future; nothing is processed until then"
        return checkpoint, None
    if settings.on_stale_checkpoint == ON_STALE_FAIL and history_exists(influxdb3_local, settings):
        raise ConfigError(
            "The checkpoint is older than checkpoint_lookback; raise checkpoint_lookback, or process the gap "
            "with a backfill and then run once with on_stale_checkpoint set to last_interval"
        )
    warning = "No checkpoint within checkpoint_lookback; processing the last complete interval"
    return last_interval(grid, end_boundary)[0], warning


def same_database_known(settings: Settings) -> bool:
    """Do the source and target databases certainly match? The trigger's own name is not known."""
    source, target = settings.source_database, settings.target_database
    return (source is None and target is None) or (source is not None and source == target)


def reads_target_table(influxdb3_local, settings: Settings, window: Window) -> bool:
    """Does the query read the target table of a database it also writes to?"""
    if not same_database_known(settings):
        return False
    tables, _ = get_query_tables(
        influxdb3_local,
        normalize_sql(settings.query),
        window_parameters(window),
        database=settings.source_database,
    )
    return settings.target_table in tables


def count_target_rows(influxdb3_local, settings: Settings, window: Window) -> int:
    """How many rows the target table holds in the window; 0 when the table does not exist.

    Raises:
        ConfigError: The rows cannot be counted.
    """
    sql = (
        f"SELECT count(*) AS n FROM {quote_identifier(settings.target_table)} "
        "WHERE time >= $start AND time < $end"
    )
    try:
        rows = _read_or_none(
            influxdb3_local, settings.target_table, settings.target_database, sql, window_parameters(window)
        )
    except ConfigError:
        raise
    except Exception as error:
        raise ConfigError(
            f"Cannot count the rows of the target table {settings.target_table!r}: {describe_error(error)}; "
            "fix the cause or use force to skip the check"
        ) from error
    return rows[0]["n"] if rows else 0


# --- one chunk: query, convert, write ---


class ChunkError(ValueError):
    """A chunk that cannot be written; the text goes to the history and the log."""


class Record(NamedTuple):
    """One result row as the point it is written as."""

    time_ns: int
    tags: dict
    fields: dict


@dataclass
class ChunkResult:
    """The outcome of one chunk."""

    window: Window
    status: str
    rows: int = 0
    skipped: int = 0
    error: str | None = None
    sample: list[dict] = field(default_factory=list)


def wrap_query(sql: str, max_rows: int) -> str:
    """The query limited to the window and to one row more than the row limit."""
    return (
        f"SELECT * FROM (\n{normalize_sql(sql)}\n) AS q "
        f"WHERE time >= $start AND time < $end LIMIT {max_rows + 1}"
    )


def check_time_column(influxdb3_local, settings: Settings, window: Window) -> None:
    """Ask the engine for the type of the result's ``time`` column; the query reads no rows.

    Raises:
        ChunkError: The column does not hold nanosecond timestamps.
        ConfigError: The engine cannot query the source database.
    """
    sql = (
        "SELECT arrow_cast(arrow_typeof(max(time)), 'Utf8') AS type "
        f"FROM (\n{normalize_sql(settings.query)}\n) AS q WHERE false"
    )
    rows = run_query(influxdb3_local, sql, window_parameters(window), settings.source_database)
    time_type = rows[0]["type"]
    if not time_type.startswith(NANOSECOND_TIMESTAMP_TYPES):
        raise ChunkError(f"the time column must hold nanosecond timestamps, got {time_type}")


def one_line(text: str) -> str:
    """The text on one line of at most ``MAX_ERROR_LENGTH`` characters."""
    return " ".join(text.splitlines())[:MAX_ERROR_LENGTH]


def describe_error(error: Exception) -> str:
    """The text of an error on one line; the type name when the error has no text."""
    return one_line(str(error) or type(error).__name__)


def _text_of(column: str, value) -> str:
    text = str(value)
    if "\n" in text or "\r" in text:
        raise ChunkError(f"a value of column {column!r} contains a line break")
    return text


def _is_missing(value) -> bool:
    """NULL, NaN and infinity are left out of a row."""
    return value is None or (isinstance(value, float) and not math.isfinite(value))


def convert_rows(rows: list[dict], settings: Settings) -> tuple[list[Record], int]:
    """Turn result rows into points; the second value counts rows left without a field.

    Raises:
        ChunkError: The result cannot be written as it is.
    """
    if not rows:
        return [], 0
    columns = list(rows[0])
    for column in columns:
        if "\n" in column or "\r" in column:
            raise ChunkError(f"the column name {column!r} contains a line break")
    if "time" not in columns:
        raise ChunkError("the result has no time column")
    for column in settings.tag_columns:
        if column not in columns:
            raise ChunkError(f"the column {column!r} from tag_columns is missing from the result")
    tag_columns = set(settings.tag_columns)
    records: list[Record] = []
    skipped = 0
    seen: set = set()
    for row in rows:
        time_ns = row["time"]
        if isinstance(time_ns, bool) or not isinstance(time_ns, int):
            raise ChunkError(f"the time column must hold timestamps, got {type(time_ns).__name__}")
        tags = {
            name: _text_of(name, row[name])
            for name in settings.tag_columns
            if not _is_missing(row[name]) and row[name] != ""
        }
        fields = {}
        for column, value in row.items():
            if column == "time" or column in tag_columns:
                continue
            if _is_missing(value):
                continue
            fields[column] = _text_of(column, value) if isinstance(value, str) else value
        if not fields:
            skipped += 1
            continue
        key = (time_ns, tuple(sorted(tags.items())))
        if key in seen:
            raise ChunkError(f"two rows share the time {time_ns} and the same tag values")
        seen.add(key)
        records.append(Record(time_ns, tags, fields))
    return records, skipped


def build_lines(settings: Settings, records: list[Record]) -> list:
    """One typed line per record, for the target table."""
    return [
        build_line_typed(
            LineBuilder,
            settings.target_table,
            tags=record.tags,
            typed_fields={name: (value, infer_type(value)) for name, value in record.fields.items()},
            time_ns=record.time_ns,
        )
        for record in records
    ]


def format_time_ns(ns: int) -> str:
    """Nanoseconds since the epoch as an RFC 3339 UTC string, with the fraction when there is one."""
    seconds, fraction = divmod(ns, NS_PER_SECOND)
    text = format_utc(seconds * NS_PER_SECOND)
    if not fraction:
        return text
    return f"{text[:-1]}.{fraction:09d}".rstrip("0") + "Z"


def sample_records(records: list[Record], count: int) -> list[dict]:
    """The first ``count`` records by time, then by tags, as they are written, for the answer of a dry run."""
    # The engine drops an ORDER BY of the wrapped query, so the result comes in storage order.
    first = heapq.nsmallest(count, records, key=lambda record: (record.time_ns, sorted(record.tags.items())))
    return [{"time": format_time_ns(record.time_ns), "tags": record.tags, "fields": record.fields} for record in first]


def process_chunk(
    influxdb3_local, settings: Settings, window: Window, *, dry_run: bool = False, sample: int = 0
) -> ChunkResult:
    """Query one window and write its rows; a failure is returned, not raised."""
    try:
        rows = run_query(
            influxdb3_local,
            wrap_query(settings.query, settings.max_rows),
            window_parameters(window),
            settings.source_database,
        )
        if len(rows) > settings.max_rows:
            raise ChunkError(f"the result has more than max_rows ({settings.max_rows}) rows")
        records, skipped = convert_rows(rows, settings)
        del rows
        lines = build_lines(settings, records)
        if lines and not dry_run:
            write_data(
                influxdb3_local,
                lines,
                batch=True,
                retries=1,
                no_sync=False,
                database=settings.target_database,
            )
        return ChunkResult(window, STATUS_SUCCESS, len(records), skipped, None, sample_records(records, sample))
    except Exception as error:
        return ChunkResult(window, STATUS_FAILED, error=describe_error(error))


def write_history(
    influxdb3_local, settings: Settings, mode: str, result: ChunkResult, duration_ms: int, recorded_ns: int
) -> None:
    """Record a chunk in the history table of the trigger's database."""
    line = build_line_typed(
        LineBuilder,
        HISTORY_TABLE,
        tags=dict(zip(HISTORY_TAG_COLUMNS, (settings.task_name, mode, result.status))),
        typed_fields={
            "window_start": (result.window[0], "int"),
            "window_end": (result.window[1], "int"),
            "rows": (result.rows, "int"),
            "duration_ms": (duration_ms, "int"),
            "error": (one_line(result.error or ""), "string"),
        },
        time_ns=recorded_ns,
    )
    write_data(influxdb3_local, [line], batch=False, retries=1, no_sync=False)


# --- one run ---


@dataclass
class RunResult:
    """The outcome of one run: the chunks it processed and where it would continue."""

    task: str
    mode: str
    dry_run: bool
    chunks: list[ChunkResult] = field(default_factory=list)
    next_start: int | None = None
    history_error: str | None = None

    @property
    def failed(self) -> bool:
        return self.history_error is not None or any(chunk.status == STATUS_FAILED for chunk in self.chunks)


def _span(window: Window) -> str:
    return f"{format_utc(window[0])} .. {format_utc(window[1])}"


def refuse_written_windows(influxdb3_local, settings: Settings, windows: list[Window]) -> None:
    """Refuse a backfill over windows whose rows are already in the target table.

    Raises:
        ConfigError: At least one window already has rows.
    """
    written = [window for window in windows if count_target_rows(influxdb3_local, settings, window) > 0]
    if written:
        listed = ", ".join(_span(window) for window in written[:MAX_LISTED_WINDOWS])
        more = len(written) - MAX_LISTED_WINDOWS
        raise ConfigError(
            f"The target table already has rows in {len(written)} of the windows: {listed}"
            f"{f' and {more} more' if more > 0 else ''}; use force to process them anyway"
        )


def record_chunk(
    influxdb3_local, settings: Settings, result: RunResult, chunk: ChunkResult, duration_ms: int, task_id: str
) -> bool:
    """Add a chunk to the result, log it and write its history row; False when the row could not be written."""
    result.chunks.append(chunk)
    dry = " (dry run)" if result.dry_run else ""
    if chunk.skipped:
        influxdb3_local.warn(f"[{task_id}] {chunk.skipped} rows without a field were skipped in {_span(chunk.window)}")
    if chunk.status == STATUS_FAILED:
        influxdb3_local.error(f"[{task_id}] Window {_span(chunk.window)} failed{dry}: {chunk.error}")
    else:
        influxdb3_local.info(f"[{task_id}] Window {_span(chunk.window)}{dry}: {chunk.rows} rows")
    if result.dry_run:
        return True
    try:
        write_history(influxdb3_local, settings, result.mode, chunk, duration_ms, time.time_ns())
    except Exception as error:
        result.history_error = describe_error(error)
        influxdb3_local.error(f"[{task_id}] The history row of {_span(chunk.window)} was not written: {result.history_error}")
        return False
    return True


def run_task(
    influxdb3_local,
    settings: Settings,
    mode: str,
    task_id: str,
    call: CallParameters | None = None,
    now_ns: int | None = None,
) -> RunResult:
    """Process the windows of one run, oldest first, and stop at the first failure.

    A scheduled or run-now run continues from the checkpoint; a backfill takes the
    range of the call and leaves the checkpoint where it is. A refusal that comes
    before any chunk is raised; a failure of a chunk is part of the result.

    Raises:
        ConfigError: The run is refused before any chunk: a stale checkpoint under
            ``fail``, a backfill range without a complete window, windows outside
            the time InfluxDB stores, rows already in the target table or rows that
            cannot be counted, a query that reads its own target table in one of the
            windows, or an engine that cannot read another database. An error while
            reading the history is raised as it is.
    """
    now_ns = time.time_ns() if now_ns is None else now_ns
    dry_run = bool(call and call.dry_run)
    sample = call.sample if call else 0
    grid = Grid.of(settings)
    newest = end = last_boundary(grid, now_ns, settings.offset)
    if mode == MODE_BACKFILL:
        start, end = align_range(grid, call.start_ns, call.end_ns, newest)
        if start >= end:
            raise ConfigError(
                "The range holds no complete window: it is shorter than one interval once rounded to window "
                f"boundaries, or it starts after the newest boundary {format_utc(newest)}"
            )
    else:
        start, warning = resolve_start(influxdb3_local, settings, grid, end, now_ns)
        if warning:
            influxdb3_local.warn(f"[{task_id}] {warning}")
    if not (MIN_TIME_NS <= start <= MAX_TIME_NS and MIN_TIME_NS <= end <= MAX_TIME_NS):
        raise ConfigError(
            f"The windows from {format_utc(start)} to {format_utc(end)} reach outside the time InfluxDB stores, "
            f"{format_utc(MIN_TIME_NS)} to {format_utc(MAX_TIME_NS)}: lower interval or offset, or move the range"
        )
    windows, continuation = split_windows(
        grid, start, end, settings.chunk_size // settings.interval, settings.max_chunks_per_run
    )
    result = RunResult(settings.task_name, mode, dry_run, next_start=continuation)
    if not windows:
        influxdb3_local.info(f"[{task_id}] Nothing to process")
        return result
    if mode == MODE_BACKFILL and not (call and call.force):
        refuse_written_windows(influxdb3_local, settings, windows)
    started = time.monotonic()
    try:
        check_time_column(influxdb3_local, settings, windows[0])
        # The plan depends on the window: a constant condition on $start or $end can leave a table out of it.
        reads_itself = any(reads_target_table(influxdb3_local, settings, window) for window in windows)
    except ConfigError:
        raise
    except Exception as error:
        failure = ChunkResult(windows[0], STATUS_FAILED, error=describe_error(error))
        result.next_start = windows[0][0]
        record_chunk(influxdb3_local, settings, result, failure, round((time.monotonic() - started) * 1000), task_id)
        return result
    if reads_itself:
        raise ConfigError(f"The query reads the target table {settings.target_table!r} that the run writes to")
    for window in windows:
        started = time.monotonic()
        chunk = process_chunk(influxdb3_local, settings, window, dry_run=dry_run, sample=sample)
        duration_ms = round((time.monotonic() - started) * 1000)
        if not record_chunk(influxdb3_local, settings, result, chunk, duration_ms, task_id):
            result.next_start = window[0]
            break
        if chunk.status == STATUS_FAILED:
            result.next_start = window[0]
            break
    where = "" if result.next_start is None else f"; continue at {format_utc(result.next_start)}"
    influxdb3_local.info(
        f"[{task_id}] {mode}: {len(result.chunks)} windows, {sum(c.rows for c in result.chunks)} rows{where}"
    )
    return result


# --- entry points ---


def failure_text(result: RunResult) -> str:
    """Why a run failed: the error of the first failed chunk, or of the history row."""
    for chunk in result.chunks:
        if chunk.status == STATUS_FAILED:
            return f"Window {_span(chunk.window)} failed: {chunk.error}"
    return f"The history row was not written: {result.history_error}"


def response_body(result: RunResult) -> dict:
    """The HTTP answer for a run: its chunks, where to continue and a history error if any."""
    body = {
        "task": result.task,
        "mode": result.mode,
        "dry_run": result.dry_run,
        "chunks": [
            {
                "window_start": format_utc(chunk.window[0]),
                "window_end": format_utc(chunk.window[1]),
                "status": chunk.status,
                "rows": chunk.rows,
                "error": chunk.error,
                "sample": chunk.sample,
            }
            for chunk in result.chunks
        ],
        "next_start": None if result.next_start is None else format_utc(result.next_start),
    }
    if result.history_error is not None:
        body["error"] = f"The history row was not written: {result.history_error}"
    return body


def process_scheduled_call(influxdb3_local, call_time, args=None):
    """Process the windows that have closed since the checkpoint."""
    task_id = uuid.uuid4().hex[:8]
    try:
        settings, _ = load_settings(args)
        result = run_task(influxdb3_local, settings, MODE_SCHEDULED, task_id)
    except ConfigError as error:
        influxdb3_local.error(f"[{task_id}] {error}")
        return
    except Exception as error:
        influxdb3_local.error(f"[{task_id}] Unexpected error: {describe_error(error)}")
        return
    if result.failed and settings.raise_on_failure:
        raise RuntimeError(f"[{task_id}] {failure_text(result)}")


def process_request(influxdb3_local, query_parameters, request_headers, request_body, args=None):
    """Run the task now (``run``) or process a given range (``backfill``)."""
    task_id = uuid.uuid4().hex[:8]
    try:
        settings, call = load_settings(
            args,
            request_body=request_body,
            request_headers=request_headers,
            query_parameters=query_parameters,
            http=True,
        )
        mode = MODE_RUN_NOW if call.action == ACTION_RUN else MODE_BACKFILL
        result = run_task(influxdb3_local, settings, mode, task_id, call)
    except ConfigError as error:
        influxdb3_local.error(f"[{task_id}] {error}")
        return {"error": str(error)}, 400
    except Exception as error:
        influxdb3_local.error(f"[{task_id}] Unexpected error: {describe_error(error)}")
        return {"error": f"Unexpected error, see the log of run {task_id}"}, 500
    return response_body(result), 500 if result.failed else 200
