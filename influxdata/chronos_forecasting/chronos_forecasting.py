"""
{
    "plugin_type": ["scheduled", "http"],
    "scheduled_args_config": [
        {
            "name": "source_measurement",
            "example": "cpu",
            "description": "Measurement to read. Required with field unless query is set.",
            "required": false
        },
        {
            "name": "field",
            "example": "usage",
            "description": "Numeric field to forecast. Required with source_measurement unless query is set.",
            "required": false
        },
        {
            "name": "query",
            "example": "SELECT date_bin(INTERVAL '5 minutes', time) AS time, host, avg(usage) AS usage FROM cpu GROUP BY 1, host",
            "description": "SQL whose result is forecast instead of source_measurement and field. The timestamp column must be named time; text columns are series keys and each numeric column is forecast on its own. The whole result is read on every run, so bound its time range in the query. The CLI splits --trigger-arguments at commas, so set a query with commas in the TOML config.",
            "required": false
        },
        {
            "name": "source_database",
            "example": "demo",
            "description": "Database to read from. Default: the trigger's database.",
            "required": false
        },
        {
            "name": "tag_filter",
            "example": "host=server1 region=eu",
            "description": "Space-separated tag=value pairs the rows must match, one value per tag; several values per tag only through the TOML config. Not with query.",
            "required": false
        },
        {
            "name": "sql_filter",
            "example": "usage > 0",
            "description": "SQL condition without WHERE, AND-ed with tag_filter and inserted into the query as is. Not with query. The CLI splits --trigger-arguments at commas, so set a condition with commas in the TOML config.",
            "required": false
        },
        {
            "name": "group_by",
            "example": "host",
            "description": "Space-separated tags to split by; each distinct combination is its own series, otherwise all rows form one. Without sampling_interval, a series mixing tag sets that write at the same time is refused. A tag named like a stored row column (field, model, forecast, step, ...) is refused. Not with query.",
            "required": false
        },
        {
            "name": "series_limit",
            "example": "5",
            "description": "Forecast only the first N forecasts (series x fields), ordered by the series' group_by tags or query key columns as text, a missing value last, then by field name; the rest are skipped. An integer >= 1, at most max_series. Unset: every series.",
            "required": false
        },
        {
            "name": "window",
            "example": "6h",
            "description": "History as a time window starting this long before now: a whole number and s, min, h, d or w. With point_limit, the last point_limit points of the window; never more points than the model's context. Default: point_limit buckets of sampling_interval (at most 365d), or 1d of raw points; none with query.",
            "required": false
        },
        {
            "name": "point_limit",
            "example": "512",
            "description": "History as the most recent cells of each series' regular grid (its buckets with sampling_interval), an integer >= 10, at most the model's context. Default 512 when window is not set either.",
            "required": false
        },
        {
            "name": "sampling_interval",
            "example": "30s",
            "description": "Resamples history to the mean per bucket of this duration (s, min, h, d, w); empty buckets are passed as gaps, and a last bucket that ends after now is left out, as it may still be filling. Default: a grid at the median spacing of the points.",
            "required": false
        },
        {
            "name": "history_end",
            "example": "now+1h",
            "description": "Where history ends: latest (every later row too), now (the plugin's clock), or now+<duration> (s, min, h, d, w) for rows up to that long after now. With sampling_interval, now and now+<duration> end at the last full bucket. Default: latest.",
            "required": false
        },
        {
            "name": "horizon_steps",
            "example": "64",
            "description": "Forecast length in points at the data spacing, an integer >= 1. Exactly one of horizon_steps and horizon_duration is required.",
            "required": false
        },
        {
            "name": "horizon_duration",
            "example": "1h",
            "description": "Forecast length as a duration (s, min, h, d, w), converted to points by the data spacing. Exactly one of horizon_steps and horizon_duration is required.",
            "required": false
        },
        {
            "name": "levels",
            "example": "0.5 0.8",
            "description": "Space-separated interval levels, each between 0 and 1, written as lower_<percent> and upper_<percent>. A level the model cannot produce is not written. Default: 0.5 0.8.",
            "required": false
        },
        {
            "name": "model",
            "example": "amazon/chronos-3-mini",
            "description": "HuggingFace model ID: Chronos-Bolt, Chronos-2, Chronos-3 or original Chronos. Default: amazon/chronos-3-mini.",
            "required": false
        },
        {
            "name": "target_measurement",
            "example": "_forecasts.cpu",
            "description": "Measurement the forecast is written to. Default: _forecasts.<source_measurement>; required when query reads several measurements.",
            "required": false
        },
        {
            "name": "target_database",
            "example": "forecasts",
            "description": "Database the forecast is written to. Default: the trigger's database.",
            "required": false
        },
        {
            "name": "forecast_id",
            "example": "ops-1h",
            "description": "Written to every row as the tag forecast_id, so forecasts of one series with different settings do not overwrite each other. Unset: no tag.",
            "required": false
        },
        {
            "name": "covariate_fields",
            "example": "humidity pressure",
            "description": "Space-separated numeric fields of source_measurement, other than field, passed to a Chronos-2 or Chronos-3 model as past covariates. Requires a Chronos-2 or Chronos-3 model; not with query.",
            "required": false
        },
        {
            "name": "max_series",
            "example": "100",
            "description": "Most forecasts one run may produce (series x fields), an integer >= 1; more is refused unless series_limit keeps fewer. Default 100.",
            "required": false
        },
        {
            "name": "max_forecast_points",
            "example": "1024",
            "description": "Most forecast points per series, an integer >= 1; a longer horizon is refused. Default 1024.",
            "required": false
        },
        {
            "name": "notes_table",
            "example": "forecast_notes",
            "description": "Table of notes, plain-language statements about expected changes (level shifts, spikes, limits, trends, noise, cycles) that a Chronos-3 model takes into account. Read from notes_database. Unset: no notes, and the text model is not downloaded. Requires a Chronos-3 model.",
            "required": false
        },
        {
            "name": "notes_database",
            "example": "shared_notes",
            "description": "Database that holds notes_table, so one table can serve triggers of several databases. Requires source_database. Default: the database the data is read from.",
            "required": false
        },
        {
            "name": "config_file_path",
            "example": "chronos_forecasting_scheduler.toml",
            "description": "TOML config file, absolute or relative to the plugin directory. Its keys override trigger arguments.",
            "required": false
        }
    ],
    "http_args_config": [
        {
            "name": "source_measurement",
            "example": "cpu",
            "description": "Default measurement to read; a request may set it. Required with field unless query is set.",
            "required": false
        },
        {
            "name": "field",
            "example": "usage",
            "description": "Default numeric field to forecast; a request may set it.",
            "required": false
        },
        {
            "name": "query",
            "example": "SELECT date_bin(INTERVAL '5 minutes', time) AS time, host, avg(usage) AS usage FROM cpu GROUP BY 1, host",
            "description": "Default SQL whose result is forecast instead of source_measurement and field; a request may set either. The timestamp column must be named time; text columns are series keys and each numeric column is forecast on its own. The CLI splits --trigger-arguments at commas, so set a query with commas in the TOML config or the request.",
            "required": false
        },
        {
            "name": "source_database",
            "example": "demo",
            "description": "Default database to read from. Default: the trigger's database.",
            "required": false
        },
        {
            "name": "tag_filter",
            "example": "host=server1 region=eu",
            "description": "Default space-separated tag=value pairs the rows must match, one value per tag; several values per tag only through the TOML config. Not with query.",
            "required": false
        },
        {
            "name": "sql_filter",
            "example": "usage > 0",
            "description": "Default SQL condition without WHERE, AND-ed with tag_filter and inserted into the query as is. Not with query. The CLI splits --trigger-arguments at commas, so set a condition with commas in the TOML config or the request.",
            "required": false
        },
        {
            "name": "group_by",
            "example": "host",
            "description": "Default space-separated tags to split by; each distinct combination is its own series, otherwise all rows form one. Without sampling_interval, a series mixing tag sets that write at the same time is refused; when the forecast is written, a tag named like a stored row column (field, model, forecast, step, ...) is refused. Not with query.",
            "required": false
        },
        {
            "name": "series_limit",
            "example": "5",
            "description": "Default count of forecasts (series x fields) to keep: the first N, ordered by the series' group_by tags or query key columns as text, a missing value last, then by field name; the rest are skipped and series_total in the response counts them all. An integer >= 1, at most max_series. Unset: every series.",
            "required": false
        },
        {
            "name": "window",
            "example": "6h",
            "description": "Default history as a time window starting this long before now: a whole number and s, min, h, d or w. With point_limit, the last point_limit points of the window; never more points than the model's context. Default: point_limit buckets of sampling_interval (at most 365d), or 1d of raw points; none with query.",
            "required": false
        },
        {
            "name": "point_limit",
            "example": "512",
            "description": "Default history in most recent cells of each series' regular grid (its buckets with sampling_interval), an integer >= 10, at most the model's context. Default 512 when window is not set either.",
            "required": false
        },
        {
            "name": "sampling_interval",
            "example": "30s",
            "description": "Default resampling to the mean per bucket of this duration (s, min, h, d, w); empty buckets are passed as gaps, and a last bucket that ends after now is left out, as it may still be filling. Default: a grid at the median spacing of the points.",
            "required": false
        },
        {
            "name": "history_end",
            "example": "now+1h",
            "description": "Default end of history: latest (every later row too), now (the plugin's clock), or now+<duration> (s, min, h, d, w) for rows up to that long after now. With sampling_interval, now and now+<duration> end at the last full bucket. Default: latest.",
            "required": false
        },
        {
            "name": "horizon_steps",
            "example": "64",
            "description": "Default forecast length in points at the data spacing, an integer >= 1; a request may set it or horizon_duration instead. Without a default here, a request sets one of them.",
            "required": false
        },
        {
            "name": "horizon_duration",
            "example": "1h",
            "description": "Default forecast length as a duration (s, min, h, d, w), converted to points by the data spacing; a request may set it or horizon_steps instead.",
            "required": false
        },
        {
            "name": "levels",
            "example": "0.5 0.8",
            "description": "Default space-separated interval levels, each between 0 and 1. Default: 0.5 0.8.",
            "required": false
        },
        {
            "name": "model",
            "example": "amazon/chronos-3-mini",
            "description": "Default HuggingFace model ID. Default: amazon/chronos-3-mini.",
            "required": false
        },
        {
            "name": "write_results",
            "example": "false",
            "description": "Also write each forecast to target_measurement. Default: false.",
            "required": false
        },
        {
            "name": "target_measurement",
            "example": "_forecasts.cpu",
            "description": "Measurement a written forecast goes to. Default: _forecasts.<source_measurement>; required when query reads several measurements.",
            "required": false
        },
        {
            "name": "target_database",
            "example": "forecasts",
            "description": "Database a written forecast goes to. Default: the trigger's database.",
            "required": false
        },
        {
            "name": "forecast_id",
            "example": "ops-1h",
            "description": "Written to every row of a written forecast as the tag forecast_id, so forecasts of one series with different settings do not overwrite each other. Unset: no tag.",
            "required": false
        },
        {
            "name": "covariate_fields",
            "example": "humidity pressure",
            "description": "Default space-separated numeric fields of source_measurement, other than field, passed to a Chronos-2 or Chronos-3 model as past covariates. Requires a Chronos-2 or Chronos-3 model; not with query.",
            "required": false
        },
        {
            "name": "max_series",
            "example": "100",
            "description": "Most forecasts one request may produce (series x fields), an integer >= 1; more is refused unless series_limit keeps fewer. Default 100.",
            "required": false
        },
        {
            "name": "max_forecast_points",
            "example": "1024",
            "description": "Most forecast points per series, an integer >= 1; a longer horizon is refused. Default 1024.",
            "required": false
        },
        {
            "name": "backtest_points",
            "example": "12",
            "description": "Default number of latest history points to hold out: they are forecast from the points before them, and each series gets the share inside each interval and the mean absolute error. An integer >= 1, at most max_forecast_points. Unset: no backtest.",
            "required": false
        },
        {
            "name": "notes_table",
            "example": "forecast_notes",
            "description": "Default table of notes, plain-language statements about expected changes (level shifts, spikes, limits, trends, noise, cycles) that a Chronos-3 model takes into account; a request may set it. Read from notes_database. Unset: no notes from a table, and the text model is not downloaded.",
            "required": false
        },
        {
            "name": "notes_database",
            "example": "shared_notes",
            "description": "Default database that holds notes_table, so one table can serve triggers of several databases. Requires source_database, here or in the request. Default: the database the data is read from.",
            "required": false
        },
        {
            "name": "config_file_path",
            "example": "chronos_forecasting_http.toml",
            "description": "TOML config file with defaults, absolute or relative to the plugin directory. Every request key may also be set here.",
            "required": false
        }
    ],
    "http_body_config": [
        {
            "name": "source_measurement",
            "example": "cpu",
            "description": "Measurement to read. Required with field unless query is set, here or in the trigger's settings.",
            "required": false
        },
        {
            "name": "field",
            "example": "usage",
            "description": "Numeric field to forecast.",
            "required": false
        },
        {
            "name": "query",
            "example": "SELECT date_bin(INTERVAL '5 minutes', time) AS time, host, avg(usage) AS usage FROM cpu WHERE time > now() - INTERVAL '6 hours' GROUP BY 1, host",
            "description": "SQL whose result is forecast instead of source_measurement and field; sent here, it replaces those set on the trigger. The timestamp column must be named time; text columns are series keys and each numeric column is forecast on its own. The whole result is read, so bound its time range in the query.",
            "required": false
        },
        {
            "name": "source_database",
            "example": "demo",
            "description": "Database to read from. Default: the trigger's database.",
            "required": false
        },
        {
            "name": "tag_filter",
            "example": "{'host': ['server1', 'server2'], 'region': 'eu'}",
            "description": "JSON object of tag to a value or a list of values the rows must match; a host=a region=eu string is also accepted. Not with query.",
            "required": false
        },
        {
            "name": "sql_filter",
            "example": "usage > 0",
            "description": "SQL condition without WHERE, AND-ed with tag_filter and inserted into the query as is. Not with query.",
            "required": false
        },
        {
            "name": "group_by",
            "example": "['host']",
            "description": "JSON array of tags to split by; each distinct combination is its own series, otherwise all rows form one. Without sampling_interval, a series mixing tag sets that write at the same time is refused; when the forecast is written, a tag named like a stored row column (field, model, forecast, step, ...) is refused. Not with query.",
            "required": false
        },
        {
            "name": "series_limit",
            "example": "5",
            "description": "Integer >= 1, at most max_series: forecast only the first N forecasts (series x fields), ordered by the series' group_by tags or query key columns as text, a missing value last, then by field name; series_total in the response counts them all. Unset: every series.",
            "required": false
        },
        {
            "name": "window",
            "example": "6h",
            "description": "History as a time window starting this long before now: a whole number and s, min, h, d or w. With point_limit, the last point_limit points of the window; never more points than the model's context. Default: point_limit buckets of sampling_interval (at most 365d), or 1d of raw points; none with query.",
            "required": false
        },
        {
            "name": "point_limit",
            "example": "512",
            "description": "Integer >= 10: history in the most recent cells of each series' regular grid (its buckets with sampling_interval), at most the model's context. Default 512 when window is not set either.",
            "required": false
        },
        {
            "name": "sampling_interval",
            "example": "30s",
            "description": "Resample history to the mean per bucket of this duration (s, min, h, d, w); empty buckets are passed as gaps, and a last bucket that ends after now is left out, as it may still be filling. Default: a grid at the median spacing of the points.",
            "required": false
        },
        {
            "name": "history_end",
            "example": "now+1h",
            "description": "Where history ends: latest (every later row too), now (the plugin's clock), or now+<duration> (s, min, h, d, w) for rows up to that long after now. With sampling_interval, now and now+<duration> end at the last full bucket. Default: latest.",
            "required": false
        },
        {
            "name": "horizon_steps",
            "example": "64",
            "description": "Integer >= 1: forecast length in points at the data spacing. Exactly one of horizon_steps and horizon_duration, here or on the trigger; one sent here replaces the other set on the trigger.",
            "required": false
        },
        {
            "name": "horizon_duration",
            "example": "1h",
            "description": "Forecast length as a duration (s, min, h, d, w), converted to points by the data spacing. Exactly one of horizon_steps and horizon_duration.",
            "required": false
        },
        {
            "name": "levels",
            "example": "[0.5, 0.8]",
            "description": "JSON array of interval levels, each between 0 and 1; a level the model cannot produce is null in the response. Default: [0.5, 0.8].",
            "required": false
        },
        {
            "name": "model",
            "example": "amazon/chronos-3-mini",
            "description": "HuggingFace model ID or a local path. Default: amazon/chronos-3-mini.",
            "required": false
        },
        {
            "name": "write_results",
            "example": "true",
            "description": "Boolean: also write the forecast to target_measurement. Default: false.",
            "required": false
        },
        {
            "name": "target_measurement",
            "example": "_forecasts.cpu",
            "description": "Measurement a written forecast goes to. Default: _forecasts.<source_measurement>; required when query reads several measurements.",
            "required": false
        },
        {
            "name": "target_database",
            "example": "forecasts",
            "description": "Database a written forecast goes to. Default: the trigger's database.",
            "required": false
        },
        {
            "name": "forecast_id",
            "example": "ops-1h",
            "description": "Written to every row of a written forecast as the tag forecast_id, so forecasts of one series with different settings do not overwrite each other. Unset: no tag.",
            "required": false
        },
        {
            "name": "covariate_fields",
            "example": "['humidity', 'pressure']",
            "description": "JSON array of numeric fields of source_measurement, other than field, passed to a Chronos-2 or Chronos-3 model as past covariates. Requires a Chronos-2 or Chronos-3 model; not with query.",
            "required": false
        },
        {
            "name": "max_series",
            "example": "100",
            "description": "Integer >= 1: most forecasts the request may produce (series x fields); more is refused unless series_limit keeps fewer. Default 100.",
            "required": false
        },
        {
            "name": "max_forecast_points",
            "example": "1024",
            "description": "Integer >= 1: most forecast points per series; a longer horizon is refused. Default 1024.",
            "required": false
        },
        {
            "name": "backtest_points",
            "example": "12",
            "description": "Integer from 1 to max_forecast_points: hold out the latest N history points, forecast them from the points before them, and return each series' backtest (the share inside each interval and the mean absolute error). Unset: no backtest.",
            "required": false
        },
        {
            "name": "notes_table",
            "example": "forecast_notes",
            "description": "Table of notes, plain-language statements about expected changes (level shifts, spikes, limits, trends, noise, cycles) that a Chronos-3 model takes into account. Read from notes_database. Unset: no notes from a table, and the text model is not downloaded.",
            "required": false
        },
        {
            "name": "notes_database",
            "example": "shared_notes",
            "description": "Database that holds notes_table, so one table can serve triggers of several databases. Requires source_database, here or on the trigger. Default: the database the data is read from.",
            "required": false
        },
        {
            "name": "notes",
            "example": "[{\\"time\\": \\"2027-01-15T02:00:00Z\\", \\"end_time\\": \\"2027-01-15T06:00:00Z\\", \\"kind\\": \\"shift\\", \\"direction\\": \\"down\\", \\"value\\": 0, \\"host\\": \\"web-1\\"}]",
            "description": "JSON array of at most 100 note objects for this request, laid over the notes of notes_table: a note with the same key (source_database, source_measurement, field, kind, direction, data tags, time) replaces the table's, and active false cancels it. Columns: time (RFC 3339), source_database, source_measurement, field, kind (shift, anomaly, spike, limit, trend, target, noise, cycle), direction, value or change_pct, factor, end_time, until, every, ramp_up, ramp_down, shape, exact, active, comment; any other key is a tag the note applies to. A note that breaks a rule refuses the request. Requires a Chronos-3 model.",
            "required": false
        }
    ]
}
"""

import os

# Fix for Docker containers running as unmapped UIDs:
# HuggingFace Hub needs a username and writable cache directory.
if "USER" not in os.environ:
    os.environ["USER"] = "influxdb3"
if "HF_HOME" not in os.environ:
    _cache_dir = "/tmp/hf_cache"
    os.makedirs(_cache_dir, exist_ok=True)
    os.environ["HF_HOME"] = _cache_dir
if "HOME" not in os.environ or os.environ["HOME"] == "/":
    os.environ["HOME"] = "/tmp"

# Disable torch.compile / dynamo — not needed for CPU inference
# and avoids "mega-cache artifact factory" conflicts in embedded Python.
os.environ["TORCHDYNAMO_DISABLE"] = "1"

# Disable tqdm/HF progress bars.
os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
os.environ["TQDM_DISABLE"] = "1"

import dataclasses
import importlib.metadata
import itertools
import math
import re
import sys
import threading
import time as _time
import types
import uuid
from collections import namedtuple
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
# Guarded so every run logs and returns why they failed and what to do (_packages_error); the names stay None then.
try:
    import torch
    # First: on chronos-forecasting 2.x it fails with "No module named …", which Explorer reads as missing packages.
    from chronos.chronos3.text import ForecastTexts, ItemTranslation, Statement
    from chronos import BaseChronosPipeline, Chronos2Pipeline, Chronos3Pipeline
except ImportError as exc:
    PACKAGES_ERROR = exc
    torch = ForecastTexts = ItemTranslation = Statement = None
    BaseChronosPipeline = Chronos2Pipeline = Chronos3Pipeline = None
else:
    PACKAGES_ERROR = None
from influxdata_plugin_utils.config import load_config
from influxdata_plugin_utils.introspection import NUMERIC_TYPES, TAG_DATA_TYPE, get_schema
from influxdata_plugin_utils.parsing import parse_bool, parse_int
from influxdata_plugin_utils.sources import (
    KeySpec,
    parse_env,
    parse_json_body,
    parse_query_parameters,
    parse_request_headers,
    parse_toml,
    parse_trigger_args,
)
from influxdata_plugin_utils.validation import Validator
from influxdata_plugin_utils.write import write_data

DEFAULT_MODEL = "amazon/chronos-3-mini"
DEFAULT_LEVELS = (0.5, 0.8)
DEFAULT_POINT_LIMIT = 512
# Without window, measurement mode reads point_limit buckets of sampling_interval
# (at most a year) or a day of raw points, so a read never scans the whole table.
DEFAULT_WINDOW_NS = 24 * 3600 * 10**9
MAX_DEFAULT_WINDOW_NS = 365 * 24 * 3600 * 10**9
DEFAULT_MAX_SERIES = 100
DEFAULT_MAX_FORECAST_POINTS = 1024
# Fewest observed points a series needs; the manifest's min_points.
MIN_POINTS = 10
# History read per series when a model does not report its context length.
FALLBACK_CONTEXT = 8192
# Spacing assumed when a series has no two distinct timestamps.
FALLBACK_STEP_NS = 30 * 10**9

# Columns of a stored forecast row, besides lower_<level>/upper_<level>.
FORECAST_ROW_TAGS = ("field", "model", "source_measurement", "forecast_id")
FORECAST_ROW_FIELDS = ("forecast", "step", "points_read", "run_time")

HTTP_STATUS = {
    "bad_request": 400,
    "unauthorized": 401,
    "model_unavailable": 503,
    "timeout": 504,
    "packages_missing": 500,
    "restart_needed": 500,
    "packages_broken": 500,
    "internal": 500,
    "other": 400,
}


class ForecastError(Exception):
    """A failure answered with one of the contract's error codes."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

CONTRACT_KEYS = (
    "source_measurement",
    "field",
    "query",
    "source_database",
    "tag_filter",
    "sql_filter",
    "group_by",
    "series_limit",
    "window",
    "point_limit",
    "sampling_interval",
    "horizon_steps",
    "horizon_duration",
    "levels",
    "model",
    "write_results",
    "target_measurement",
    "target_database",
    "forecast_id",
    "backtest_points",
)
PLUGIN_KEYS = (
    "covariate_fields",
    "history_end",
    "max_series",
    "max_forecast_points",
    "notes_table",
    "notes_database",
)
SETTING_NAMES = CONTRACT_KEYS + PLUGIN_KEYS
# A scheduled run always writes and returns no response: no write_results, no backtest.
SCHEDULED_NAMES = tuple(
    name for name in SETTING_NAMES if name not in ("write_results", "backtest_points")
)

ENV_PREFIX = "INFLUXDB3_CHRONOS_FORECASTING_"
HEADER_PREFIX = "X-Influxdb3-Chronos-Forecasting-"

_DURATION_PATTERN = re.compile(r"(\d+)(s|min|h|d|w)")
_UNIT_NS = {
    "s": 10**9,
    "min": 60 * 10**9,
    "h": 3600 * 10**9,
    "d": 86400 * 10**9,
    "w": 604800 * 10**9,
}


def _text(raw) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"expected a non-empty string, got {raw!r}")
    return raw.strip()


def _names(raw) -> list[str]:
    """A list of names, from a list or a space-separated string."""
    if isinstance(raw, str):
        items = raw.split()
    elif isinstance(raw, list) and all(isinstance(item, str) for item in raw):
        items = [item.strip() for item in raw]
    else:
        raise ValueError(f"expected a list of names or a space-separated string, got {raw!r}")
    if not all(items):
        raise ValueError(f"names must not be empty, got {raw!r}")
    return list(dict.fromkeys(items))


def _duration_ns(raw) -> int:
    match = _DURATION_PATTERN.fullmatch(raw.strip()) if isinstance(raw, str) else None
    if not match or int(match.group(1)) == 0:
        raise ValueError(
            f"expected a whole number above 0 and a unit (s, min, h, d, w), got {raw!r}"
        )
    return int(match.group(1)) * _UNIT_NS[match.group(2)]


def _history_end(raw) -> int | None:
    """How far past now history reaches: None for latest (no end), 0 for now, else nanoseconds."""
    text = raw.strip() if isinstance(raw, str) else None
    if text == "latest":
        return None
    if text == "now":
        return 0
    if text and text.startswith("now+"):
        try:
            return _duration_ns(text[len("now+"):])
        except ValueError:
            pass
    raise ValueError(
        f"expected latest, now, or now+<duration> with a unit (s, min, h, d, w), got {raw!r}"
    )


def _duration_text(ns: int) -> str:
    """A duration in the largest unit that divides it: 86400 s -> '1d'."""
    for unit in reversed(_UNIT_NS):
        if ns % _UNIT_NS[unit] == 0:
            return f"{ns // _UNIT_NS[unit]}{unit}"
    return f"{ns}ns"


def _levels(raw) -> list[float]:
    items = raw.split() if isinstance(raw, str) else raw
    if not isinstance(items, (list, tuple)):
        raise ValueError(f"expected a list of levels, got {raw!r}")
    levels = []
    for item in items:
        if isinstance(item, bool):
            raise ValueError(f"expected a number between 0 and 1, got {item!r}")
        try:
            level = float(item)
        except (TypeError, ValueError):
            raise ValueError(f"expected a number between 0 and 1, got {item!r}") from None
        if not 0 < level < 1:
            raise ValueError(f"each level must be between 0 and 1, got {item!r}")
        levels.append(level)
    return sorted(set(levels))


def _tag_value(raw) -> str:
    if isinstance(raw, bool) or not isinstance(raw, (str, int, float)) or raw == "":
        raise ValueError(f"expected a tag value, got {raw!r}")
    return str(raw)


def _tag_filter(raw) -> dict[str, list[str]]:
    """{tag: [values]} from 'host=a region=b' or from a JSON/TOML object."""
    result: dict[str, list[str]] = {}
    if isinstance(raw, str):
        for pair in raw.split():
            tag, sep, value = pair.partition("=")
            if not sep or not tag or not value:
                raise ValueError(f"expected space-separated tag=value pairs, got {pair!r}")
            if tag in result:
                raise ValueError(
                    f"tag {tag!r} is set twice; several values per tag need the TOML "
                    f"config or the JSON body"
                )
            result[tag] = [value]
        return result
    if isinstance(raw, dict):
        for tag, value in raw.items():
            values = value if isinstance(value, list) else [value]
            if not tag or not values:
                raise ValueError(f"expected a tag and at least one value, got {tag!r}")
            result[str(tag)] = list(dict.fromkeys(_tag_value(v) for v in values))
        return result
    raise ValueError(f"expected tag=value pairs or an object, got {raw!r}")


SETTING_VALIDATORS = [
    Validator(
        "source_measurement",
        "field",
        "query",
        "source_database",
        "sql_filter",
        "target_measurement",
        "target_database",
        "forecast_id",
        "notes_table",
        "notes_database",
        cast=_text,
    ),
    Validator("tag_filter", cast=_tag_filter),
    Validator("group_by", "covariate_fields", default=[], cast=_names),
    Validator("window", "sampling_interval", "horizon_duration", cast=_duration_ns),
    Validator("history_end", default="latest", cast=_history_end),
    # A series needs MIN_POINTS points, so a shorter history is refused up front.
    Validator("point_limit", cast=lambda raw: parse_int(raw, minimum=MIN_POINTS)),
    Validator("horizon_steps", "series_limit", cast=lambda raw: parse_int(raw, minimum=1)),
    Validator("backtest_points", cast=lambda raw: parse_int(raw, minimum=1)),
    Validator(
        "max_series", default=DEFAULT_MAX_SERIES, cast=lambda raw: parse_int(raw, minimum=1)
    ),
    Validator(
        "max_forecast_points",
        default=DEFAULT_MAX_FORECAST_POINTS,
        cast=lambda raw: parse_int(raw, minimum=1),
    ),
    Validator("levels", default=list(DEFAULT_LEVELS), cast=_levels),
    Validator("model", default=DEFAULT_MODEL, cast=_text),
    Validator("write_results", default=False, cast=parse_bool),
]


def _env_spec(names) -> KeySpec:
    """Read settings from INFLUXDB3_CHRONOS_FORECASTING_<KEY>."""
    rename = {f"{ENV_PREFIX}{name.upper()}": name for name in names}
    return KeySpec(allowlist=tuple(rename), rename=rename)


def _header_name(name: str) -> str:
    return HEADER_PREFIX + name.replace("_", "-")


HEADER_KEYS = KeySpec(
    allowlist=tuple(_header_name(name) for name in SETTING_NAMES),
    rename={_header_name(name): name for name in SETTING_NAMES},
)
REQUEST_KEYS = KeySpec(allowlist=SETTING_NAMES, unknown="reject")
# `notes` is a call parameter, not a setting: only the JSON body carries it.
BODY_KEYS = KeySpec(allowlist=SETTING_NAMES + ("notes",), unknown="reject")


def _refuse_unknown_headers(request_headers) -> None:
    """A header with the plugin's prefix must name a setting, or a typo would be lost."""
    known = {_header_name(name).lower() for name in SETTING_NAMES}
    prefix = HEADER_PREFIX.lower()
    for name in request_headers or {}:
        if str(name).lower().startswith(prefix) and str(name).lower() not in known:
            raise ForecastError(
                "bad_request",
                f"unknown header {name!r}; a setting goes in {HEADER_PREFIX}<key>, "
                f"with hyphens for underscores",
            )

# Choices between keys: the side the highest source sets wins, and the other
# side from lower sources is dropped, so a request overrides a trigger default.
EXCLUSIVE_KEYS = (
    (
        ("query",),
        ("source_measurement", "field", "tag_filter", "sql_filter", "group_by", "covariate_fields"),
    ),
    (("horizon_steps",), ("horizon_duration",)),
)


def _given(value) -> bool:
    """Whether a raw value counts as set; empty text, lists and objects do not."""
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple, dict)):
        return bool(value)
    return value is not None


def _drop_overridden(layers: list) -> list:
    """Keep, for each choice in EXCLUSIVE_KEYS, only the side set highest."""
    layers = [dict(layer) for layer in layers]
    for first, second in EXCLUSIVE_KEYS:
        tops = [
            max(
                (i for i, layer in enumerate(layers) if any(_given(layer.get(k)) for k in side)),
                default=-1,
            )
            for side in (first, second)
        ]
        if tops[0] == tops[1]:
            continue  # neither side, or both in one source: _resolve decides
        loser = second if tops[0] > tops[1] else first
        for layer in layers:
            for key in loser:
                layer.pop(key, None)
    return layers


def _load_settings(args, names, request_layers=()) -> dict:
    """Merge env, trigger args, TOML and, on demand, the request; later wins."""
    args = args or {}
    config_file_path = args.get("config_file_path") or parse_env(
        _env_spec(("config_file_path",))
    ).get("config_file_path")
    layers = [
        parse_env(_env_spec(names)),
        parse_trigger_args(
            args, KeySpec(allowlist=names + ("config_file_path",), unknown="reject")
        ),
        parse_toml(config_file_path, KeySpec(allowlist=names, unknown="reject")),
        *request_layers,
    ]
    return load_config(*_drop_overridden(layers), validators=SETTING_VALIDATORS)


@dataclasses.dataclass
class ForecastRequest:
    """A validated request: the contract keys after every cross-key check."""

    source_measurement: str | None
    field: str | None
    query: str | None
    source_database: str | None
    tag_filter: dict
    sql_filter: str | None
    group_by: list
    series_limit: int | None
    window_ns: int | None
    default_window: bool
    # None only for a query without window.
    history_start_ns: int | None
    # None with history_end latest: no end.
    history_end_ns: int | None
    point_limit: int | None
    sampling_ns: int | None
    horizon_steps: int | None
    horizon_ns: int | None
    backtest_points: int | None
    levels: list
    model: str
    write_results: bool
    target_measurement: str | None
    target_database: str | None
    forecast_id: str | None
    covariate_fields: list
    max_series: int
    max_forecast_points: int
    notes_table: str | None = None
    notes_database: str | None = None
    body_notes: tuple = ()

    @property
    def notes_enabled(self) -> bool:
        """Whether the run takes notes: a notes table is set or the request carries notes."""
        return bool(self.notes_table or self.body_notes)


def _forecast_row_columns(levels: list, notes: bool) -> set:
    """Tag and field names of a stored forecast row; notes adds the notes field."""
    names = {*FORECAST_ROW_TAGS, *FORECAST_ROW_FIELDS}
    if notes:
        names.add("notes")
    for level in levels:
        key = _level_key(level)
        names.update((f"lower_{key}", f"upper_{key}"))
    return names


def _refuse_clashing_keys(keys: list, levels: list, kind: str, notes: bool) -> None:
    """Series keys are written as tags, so one named like a row column is refused."""
    columns = _forecast_row_columns(levels, notes)
    for key in keys:
        if key in columns:
            raise ForecastError(
                "bad_request",
                f"{kind} {key!r} clashes with a column of the stored forecast rows; "
                f"rename it with an alias in a query",
            )


def _horizon_points(req: ForecastRequest, step_ns: int | None) -> int:
    """Forecast points of the horizon at a data spacing of step_ns."""
    # Integer ceiling: a float quotient past 2**53 ns can round up to one point more.
    return req.horizon_steps or max(1, -(-req.horizon_ns // step_ns))


def _check_horizon(req: ForecastRequest, points: int) -> None:
    if points > req.max_forecast_points:
        raise ForecastError(
            "bad_request",
            f"the horizon is {points} points, more than max_forecast_points="
            f"{req.max_forecast_points}; shorten it or raise max_forecast_points",
        )


def _resolve(cfg: dict, scheduled: bool, body_notes: tuple = ()) -> ForecastRequest:
    """Check the keys against each other and build the request."""
    query_mode = "query" in cfg
    if query_mode:
        # These first: set with query in one source, they keep lower sources'
        # source_measurement and field, which would be named instead.
        for key in ("tag_filter", "sql_filter", "group_by", "covariate_fields"):
            if cfg.get(key):
                raise ForecastError("bad_request", f"{key} does not apply to query")
        if "source_measurement" in cfg or "field" in cfg:
            raise ForecastError(
                "bad_request", "set either query or source_measurement and field, not both"
            )
    elif "source_measurement" not in cfg or "field" not in cfg:
        raise ForecastError(
            "bad_request", "source_measurement and field are required, or query"
        )

    if ("horizon_steps" in cfg) == ("horizon_duration" in cfg):
        raise ForecastError(
            "bad_request", "set exactly one of horizon_steps and horizon_duration"
        )
    if cfg.get("field") in cfg["covariate_fields"]:
        raise ForecastError(
            "bad_request", f"covariate_fields must not include the field {cfg['field']!r}"
        )
    if cfg.get("notes_database") and not cfg.get("source_database"):
        raise ForecastError(
            "bad_request",
            "notes_database needs source_database: the plugin cannot tell its trigger's database",
        )
    notes_enabled = bool(cfg.get("notes_table") or body_notes)
    write_results = True if scheduled else cfg["write_results"]
    if write_results:
        _refuse_clashing_keys(cfg["group_by"], cfg["levels"], "group_by tag", notes_enabled)

    window_ns = cfg.get("window")
    point_limit = cfg.get("point_limit")
    if point_limit is None and window_ns is None:
        point_limit = DEFAULT_POINT_LIMIT
    sampling_ns = cfg.get("sampling_interval")
    backtest_points = cfg.get("backtest_points")
    default_window = window_ns is None and not query_mode
    if default_window:
        # The backtest's held-out buckets come on top, and one more for the bucket still
        # filling.
        buckets = point_limit + (backtest_points or 0) + 1
        window_ns = (
            min(buckets * sampling_ns, MAX_DEFAULT_WINDOW_NS) if sampling_ns else DEFAULT_WINDOW_NS
        )
    # The window counts back from now. History ends at now plus history_end's offset, or
    # nowhere with latest; with sampling_interval at the edge of the last full bucket
    # before that end.
    now_ns = _time.time_ns()
    history_end_ns = None
    if cfg["history_end"] is not None:
        history_end_ns = now_ns + cfg["history_end"]
        if sampling_ns:
            history_end_ns -= history_end_ns % sampling_ns
    history_start_ns = now_ns - window_ns if window_ns else None
    if history_start_ns is not None and sampling_ns:
        # Up to the first bucket's edge inside the window, so every bucket read is whole.
        history_start_ns += -history_start_ns % sampling_ns
    if history_start_ns is not None and history_end_ns is not None:
        # The server refuses a range that holds nothing, so a window inside the bucket
        # still filling reads one microsecond and finds no rows.
        history_start_ns = min(history_start_ns, history_end_ns - 1000)
    try:
        for bound in (history_start_ns, history_end_ns):
            if bound is not None:
                _iso(bound)
    except OverflowError:
        raise ForecastError(
            "bad_request",
            "the history reaches outside the years 1 to 9999; shorten window or history_end",
        ) from None

    req = ForecastRequest(
        source_measurement=cfg.get("source_measurement"),
        field=cfg.get("field"),
        query=cfg.get("query"),
        source_database=cfg.get("source_database"),
        tag_filter=cfg.get("tag_filter") or {},
        sql_filter=cfg.get("sql_filter"),
        group_by=cfg["group_by"],
        series_limit=cfg.get("series_limit"),
        window_ns=window_ns,
        default_window=default_window,
        history_start_ns=history_start_ns,
        history_end_ns=history_end_ns,
        point_limit=point_limit,
        sampling_ns=sampling_ns,
        horizon_steps=cfg.get("horizon_steps"),
        horizon_ns=cfg.get("horizon_duration"),
        backtest_points=backtest_points,
        levels=cfg["levels"],
        model=cfg["model"],
        write_results=write_results,
        target_measurement=cfg.get("target_measurement"),
        target_database=cfg.get("target_database"),
        forecast_id=cfg.get("forecast_id"),
        covariate_fields=cfg["covariate_fields"],
        max_series=cfg["max_series"],
        max_forecast_points=cfg["max_forecast_points"],
        notes_table=cfg.get("notes_table"),
        notes_database=cfg.get("notes_database"),
        body_notes=tuple(body_notes),
    )
    # The horizon in points is known now unless the spacing comes from the data.
    if req.horizon_steps or req.sampling_ns:
        _check_horizon(req, _horizon_points(req, req.sampling_ns))
    if backtest_points and backtest_points > req.max_forecast_points:
        raise ForecastError(
            "bad_request",
            f"backtest_points is {backtest_points}, more than max_forecast_points="
            f"{req.max_forecast_points}; lower it or raise max_forecast_points",
        )
    # Within the cap, the limit always holds, so the cap never refuses a limited request.
    if req.series_limit and req.series_limit > req.max_series:
        raise ForecastError(
            "bad_request",
            f"series_limit is {req.series_limit}, more than max_series={req.max_series}; "
            f"lower it or raise max_series",
        )
    return req


# ---------------------------------------------------------------------------
# Notes
# ---------------------------------------------------------------------------

NOTE_COLUMNS = (
    "time",
    "source_database",
    "source_measurement",
    "field",
    "kind",
    "direction",
    "end_time",
    "value",
    "change_pct",
    "exact",
    "factor",
    "every",
    "until",
    "ramp_up",
    "ramp_down",
    "shape",
    "active",
    "comment",
)
NOTE_KINDS = ("shift", "anomaly", "spike", "limit", "trend", "target", "noise", "cycle")
# Columns a kind accepts besides the ones every note has.
_KIND_COLUMNS = {
    "shift": ("end_time", "value", "change_pct", "exact", "ramp_up", "ramp_down", "shape", "every", "until"),
    "anomaly": ("end_time",),
    "spike": ("value", "change_pct", "ramp_down", "shape", "every", "until"),
    "limit": ("value", "end_time", "every", "until"),
    "trend": ("end_time", "value", "change_pct", "shape"),
    "target": ("value",),
    "noise": ("factor", "end_time"),
    "cycle": ("end_time", "every"),
}
_COMMON_COLUMNS = ("time", "source_database", "source_measurement", "field", "kind", "direction", "active", "comment")
_NOTE_SHAPES = {
    "shift": ("steady", "curve"),
    "trend": ("steady", "accelerating", "easing"),
}
_SPIKE_FADES = ("exponential", "linear")
_SPIKE_SERIES_SHAPES = ("bell", "plateau", "tent")


class NoteInvalid(ValueError):
    """A note that breaks the rules of its kind; the message starts with the column."""

    code = "invalid"


class NoteSkipped(ValueError):
    """A valid note that does not apply to the series or the window."""

    code = "not_applicable"


class NoteOutside(NoteSkipped):
    """A valid note whose event lies wholly outside the history and the forecast."""

    code = "outside_window"


@dataclasses.dataclass(frozen=True)
class Note:
    """One validated note; times are nanoseconds, tags are sorted (name, value) pairs."""

    kind: str
    direction: str
    time_ns: int | None  # None only for a limit with no time: in force since before the history
    origin: str
    source_database: str | None = None
    source_measurement: str | None = None
    field: str | None = None
    tags: tuple[tuple[str, str], ...] = ()
    end_ns: int | None = None
    until_ns: int | None = None
    every_ns: int | None = None
    ramp_up_ns: int | None = None
    ramp_down_ns: int | None = None
    value: float | None = None
    change_pct: float | None = None
    factor: float | None = None
    exact: bool = False
    shape: str | None = None
    active: bool = True

    @property
    def key(self) -> tuple:
        """What identifies a note: a body note with the same key replaces or cancels a table note."""
        return (
            self.source_database,
            self.source_measurement,
            self.field,
            self.kind,
            self.direction,
            self.tags,
            self.time_ns,
        )

    def label(self) -> dict:
        """The note as messages and a response show it."""
        time = None if self.time_ns is None else _iso(self.time_ns)
        return {"time": time, "kind": self.kind, "direction": self.direction}

    def identity(self) -> dict:
        """The note's key as a response reports it."""
        return {
            # A string: JavaScript rounds integers this large.
            "time_ns": None if self.time_ns is None else str(self.time_ns),
            "source_database": self.source_database,
            "source_measurement": self.source_measurement,
            "field": self.field,
            "kind": self.kind,
            "direction": self.direction,
            "tags": dict(self.tags),
        }


def _note_time(raw: dict, column: str, origin: str) -> int | None:
    value = raw.get(column)
    if value is None:
        return None
    if isinstance(value, int) and not isinstance(value, bool) and origin == "table":
        return value
    if not isinstance(value, str):
        raise NoteInvalid(f"{column}: expected an RFC 3339 time string, got {value!r}")
    try:
        return _exact_time_ns(value)
    except ValueError:
        raise NoteInvalid(f"{column}: expected an RFC 3339 time, got {value!r}") from None


def _exact_time_ns(text: str) -> int:
    """An ISO 8601 time as nanoseconds since the epoch, exact to the digit (naive means UTC)."""
    fraction = re.search(r"\.(\d+)", text)
    if fraction and len(fraction.group(1)) > 9:
        raise ValueError("more than 9 fractional digits")
    whole = datetime.fromisoformat(re.sub(r"\.\d+", "", text, count=1).replace("Z", "+00:00"))
    if whole.tzinfo is None:
        whole = whole.replace(tzinfo=timezone.utc)
    seconds = (whole - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(seconds=1)
    return seconds * 1_000_000_000 + (int(fraction.group(1).ljust(9, "0")) if fraction else 0)


def _note_duration(raw: dict, column: str) -> int | None:
    if raw.get(column) is None:
        return None
    try:
        return _duration_ns(raw[column])
    except ValueError as error:
        raise NoteInvalid(f"{column}: {error}") from None


def _note_number(raw: dict, column: str) -> float | None:
    value = raw.get(column)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise NoteInvalid(f"{column}: expected a finite number, got {value!r}")
    return value


def _note_flag(raw: dict, column: str, default: bool) -> bool:
    value = raw.get(column)
    if value is None:
        return default
    if not isinstance(value, bool):
        raise NoteInvalid(f"{column}: expected true or false, got {value!r}")
    return value


def _note_tag(raw: dict, column: str) -> str | None:
    value = raw.get(column)
    if value is None or value == "":
        return None
    try:
        return _tag_value(value)
    except ValueError as error:
        raise NoteInvalid(f"{column}: {error}") from None


def _note_choice(raw: dict, column: str, choices: tuple[str, ...], *, required: bool = False) -> str | None:
    value = raw.get(column)
    if value is None:
        if required:
            raise NoteInvalid(f"{column}: required")
        return None
    if value not in choices:
        raise NoteInvalid(f"{column}: expected one of {', '.join(choices)}, got {value!r}")
    return value


def _parse_note(raw: dict, origin: str) -> Note:
    """Validate one note row or body object.

    Args:
        raw: Columns by name; keys that are not note columns are data tags. None means absent.
        origin: "table" (times may be integer nanoseconds) or "body".

    Raises:
        NoteInvalid: The note breaks a rule; the message starts with the offending column.
    """
    raw = {name: value for name, value in raw.items() if value is not None}
    kind = _note_choice(raw, "kind", NOTE_KINDS, required=True)
    direction = _note_choice(raw, "direction", ("up", "down"), required=True)
    time_ns = _note_time(raw, "time", origin)
    if time_ns is None and kind != "limit":
        raise NoteInvalid("time: required")
    tags = []
    for name in sorted(set(raw) - set(NOTE_COLUMNS)):
        tag = _note_tag(raw, name)
        if tag is not None:
            tags.append((name, tag))
    identity = {
        "kind": kind,
        "direction": direction,
        "time_ns": time_ns,
        "origin": origin,
        "source_database": _note_tag(raw, "source_database"),
        "source_measurement": _note_tag(raw, "source_measurement"),
        "field": _note_tag(raw, "field"),
        "tags": tuple(tags),
    }
    if not _note_flag(raw, "active", True):
        return Note(**identity, active=False)

    for column in sorted(set(raw) & set(NOTE_COLUMNS) - set(_COMMON_COLUMNS) - set(_KIND_COLUMNS[kind])):
        raise NoteInvalid(f"{column}: does not apply to kind {kind}")

    end_ns = _note_time(raw, "end_time", origin)
    until_ns = _note_time(raw, "until", origin)
    every_ns = _note_duration(raw, "every")
    ramp_up_ns = _note_duration(raw, "ramp_up")
    ramp_down_ns = _note_duration(raw, "ramp_down")
    value = _note_number(raw, "value")
    change_pct = _note_number(raw, "change_pct")
    factor = _note_number(raw, "factor")
    exact = _note_flag(raw, "exact", False)
    shape = raw.get("shape")

    if kind in ("shift", "spike", "trend") and (value is None) == (change_pct is None):
        raise NoteInvalid("value or change_pct: exactly one is required")
    if kind in ("limit", "target") and value is None:
        raise NoteInvalid("value: required")
    if change_pct is not None and change_pct <= 0:
        raise NoteInvalid(f"change_pct: must be above 0, got {change_pct!r}")
    if exact and value is None:
        raise NoteInvalid("exact: needs value")
    if kind == "noise":
        if factor is None:
            raise NoteInvalid("factor: required")
        if factor <= 1:
            raise NoteInvalid(f"factor: must be above 1, got {factor!r}")

    if kind in ("anomaly", "trend") and end_ns is None:
        raise NoteInvalid("end_time: required")
    if time_ns is not None and end_ns is not None and end_ns <= time_ns:
        raise NoteInvalid("end_time: must be later than time")
    if time_ns is not None and until_ns is not None and until_ns <= time_ns:
        raise NoteInvalid("until: must be later than time")
    if until_ns is not None and every_ns is None:
        raise NoteInvalid("until: needs every")
    if kind == "cycle" and every_ns is None:
        raise NoteInvalid("every: required")
    if every_ns is not None:
        # The first event of a recurrence fixes its phase.
        if time_ns is None:
            raise NoteInvalid("time: required with every")
        if kind in ("shift", "limit") and end_ns is None:
            raise NoteInvalid("end_time: required with every")
        if kind == "cycle":
            if end_ns is not None and 2 * (end_ns - time_ns) >= every_ns:
                raise NoteInvalid("end_time: must last less than half of every")
        elif end_ns is not None and time_ns is not None and every_ns <= end_ns - time_ns:
            raise NoteInvalid("every: must be longer than the event")

    if shape is not None:
        if kind == "spike":
            shapes = _SPIKE_SERIES_SHAPES if every_ns is not None else _SPIKE_FADES
        else:
            shapes = _NOTE_SHAPES.get(kind, ())
        if shape not in shapes:
            raise NoteInvalid(f"shape: expected one of {', '.join(shapes)}, got {shape!r}")
        # On a shift, shape only describes the ramps, so it means nothing without one.
        if kind == "shift" and ramp_up_ns is None and ramp_down_ns is None:
            raise NoteInvalid("shape: needs ramp_up or ramp_down")
    if kind == "shift" and ramp_down_ns is not None and end_ns is None:
        raise NoteInvalid("ramp_down: a shift without end_time has no return")
    if kind == "spike" and ramp_down_ns is not None and every_ns is not None:
        raise NoteInvalid("ramp_down: a spike with every states no fade")

    return Note(
        **identity,
        end_ns=end_ns,
        until_ns=until_ns,
        every_ns=every_ns,
        ramp_up_ns=ramp_up_ns,
        ramp_down_ns=ramp_down_ns,
        value=value,
        change_pct=change_pct,
        factor=factor,
        exact=exact,
        shape=shape,
    )


# Rows read from a notes table: the newest this many, the rest dropped with a warning.
MAX_TABLE_NOTES = 10_000
# Invalid table notes a run reports one by one; the rest are counted in one line.
MAX_INVALID_NOTE_LINES = 20

# Why notes of a run were not used: a code, the text of notes_warnings, and the note's key or None.
NotesIssue = namedtuple("NotesIssue", "code message note")
# A table row that breaks a rule: its label for messages, its key and the reason.
InvalidRow = namedtuple("InvalidRow", "label identity reason")
TableNotes = namedtuple("TableNotes", "notes invalid issues")


def _table_note_label(raw: dict) -> dict:
    time = raw.get("time")
    if isinstance(time, int) and not isinstance(time, bool):
        time = _iso(time)
    return {"time": time, "kind": raw.get("kind"), "direction": raw.get("direction")}


def _table_note_identity(raw: dict) -> dict:
    """The key of a table row that did not parse, in the shape of Note.identity()."""
    # As in a parsed note, values are strings and an empty one means absent.
    given = {name: str(value) for name, value in raw.items() if value != ""}
    columns = ("source_database", "source_measurement", "field", "kind", "direction")
    return {
        "time_ns": given.get("time"),
        **{column: given.get(column) for column in columns},
        "tags": {name: given[name] for name in sorted(set(given) - set(NOTE_COLUMNS))},
    }


def _capped_invalid(lines: list[str], table: str) -> list[str]:
    """The first MAX_INVALID_NOTE_LINES lines about invalid notes, then one line counting the rest."""
    if len(lines) <= MAX_INVALID_NOTE_LINES:
        return lines
    rest = len(lines) - MAX_INVALID_NOTE_LINES
    return lines[:MAX_INVALID_NOTE_LINES] + [f"and {rest} more invalid notes in {table!r}"]


def _read_table_notes(influxdb3_local, req: ForecastRequest, span_end_ns: int) -> TableNotes:
    """Read the active notes of the notes table that start no later than span_end_ns.

    A table or row that cannot be used is reported, never raised: the run goes on without it.

    Args:
        influxdb3_local: The runtime client.
        req: The request; names the notes table and its database.
        span_end_ns: End of the forecast window, in nanoseconds.

    Returns:
        The notes, the rows that broke a rule and the run-level issues.
    """
    notes: list[Note] = []
    invalid: list[InvalidRow] = []
    issues: list[NotesIssue] = []
    table = req.notes_table
    if not table:
        return TableNotes(notes, invalid, issues)
    database = req.notes_database or req.source_database
    where = f"database {database!r}" if database else "the trigger's database"
    try:
        schema = get_schema(influxdb3_local, table, database=database, exclude_time=False, use_cache=False)
    except ValueError:
        message = (
            f"notes table {table!r} not found in {database or "the trigger's database"}; "
            "forecasting without notes"
        )
        issues.append(NotesIssue("table_not_found", message, None))
        return TableNotes(notes, invalid, issues)
    except Exception as exc:
        message = f"cannot read notes table {table!r} in {where}: {type(exc).__name__}"
        issues.append(NotesIssue("table_unreadable", message, None))
        return TableNotes(notes, invalid, issues)
    sql = f"SELECT * FROM {_quote_ident(table)} WHERE time <= $span_end ORDER BY time DESC LIMIT {MAX_TABLE_NOTES + 1}"
    try:
        rows = _run_query(influxdb3_local, sql, {"span_end": _iso(span_end_ns)}, database)
    except Exception as exc:
        message = f"cannot read notes table {table!r} in {where}: {type(exc).__name__}"
        issues.append(NotesIssue("table_unreadable", message, None))
        return TableNotes(notes, invalid, issues)
    if len(rows) > MAX_TABLE_NOTES:
        rows = rows[:MAX_TABLE_NOTES]
        message = f"notes table {table!r} has more than {MAX_TABLE_NOTES} notes; only the newest are read"
        issues.append(NotesIssue("too_many_notes", message, None))
    data_tags = {name for name, data_type in schema.items() if data_type == TAG_DATA_TYPE} - set(NOTE_COLUMNS)
    readable = set(NOTE_COLUMNS) | data_tags
    for row in rows:
        raw = {name: value for name, value in row.items() if value is not None and name in readable}
        if raw.get("active") is False:
            continue
        try:
            notes.append(_parse_note(raw, "table"))
        except NoteInvalid as exc:
            invalid.append(InvalidRow(_table_note_label(raw), _table_note_identity(raw), str(exc)))
    return TableNotes(notes, invalid, issues)


def _needs_database(note: Note, req: ForecastRequest) -> bool:
    """Whether the note names a database the request cannot compare it with."""
    return note.source_database is not None and not req.source_database


def _matches(note: Note, series: "Series", source: str | None, req: ForecastRequest) -> bool:
    """Whether the note applies to the series.

    Args:
        note: The note.
        series: The series; its tags are compared with the note's data tags.
        source: The series' table; in query mode the query's only table, or None.
        req: The request; its source_database is the series' database when set.
    """
    if note.source_database is not None and note.source_database != req.source_database:
        return False
    if note.source_measurement is not None and note.source_measurement != source:
        return False
    if note.field is not None and note.field != series.field:
        return False
    return all(name in series.tags and series.tags[name] == value for name, value in note.tags)


def _overlay(table: list[Note], body: list[Note]) -> list[Note]:
    """Lay body notes over table notes: same key replaces, a cancelling body note removes."""
    replaced = {note.key for note in body}
    return [note for note in table if note.key not in replaced] + [note for note in body if note.active]


# Ramps a sentence states, in steps (system.md TEMPLATES): shorter ones are left out, longer ones refused.
MIN_RAMP_STEPS = 2
MAX_SHIFT_RAMP_STEPS = 512
MAX_SPIKE_FADE_STEPS = 16
# A value or an anomaly within this share of the history's range of its level tells the model nothing.
NEAR_RECENT_SHARE = 0.02
NOT_RECURRING = ", and is not expected to recur"
_SHIFT_RISE = {"steady": "moving to the new level steadily", "curve": "easing into the new level"}
_SHIFT_RETURN = {"steady": "coming back steadily", "curve": "coming back gradually"}
_SPIKE_FADE = {"exponential": "decaying exponentially", "linear": "decaying linearly"}
_TREND_RATE = {
    "steady": "at a steady rate",
    "accelerating": "at an accelerating rate",
    "easing": "with the rate easing off over time",
}
_SPIKE_TRAIN_SHAPES = {"bell": "bell-shaped", "plateau": "plateau-like", "tent": "tent-shaped"}
# A limit beyond the history's extreme is stated as a share of its range, up to this one.
MAX_LIMIT_SHARE = 0.5
# Cycles one series' sentence states (system.md SEASONALITY): the shortest periods, at most this many.
MAX_CYCLES = 3
MIN_CYCLE_STEPS = 2
# A cycle the history repeats more often than this the model sees by itself.
MAX_CYCLE_REPEATS = 10
# A history whose standard deviation is below this is flat and shows no cycle.
FLAT_STD = 0.001
# Clauses placing a cycle's peak (up) or trough (down): a point and a span in the forecast window
# (a span also when in force at step 0), then the last point and span before it.
_CYCLE_WORDS = {
    "up": ("peaking", "highest", "last peaking", "last at its high"),
    "down": ("lowest", "lowest", "last at its low", "last at its low"),
}


@dataclasses.dataclass
class SeriesContext:
    """A series as its notes are measured: the history the model reads and the forecast grid."""

    values: np.ndarray  # history the model reads, NaN = gap
    t0_ns: int  # time of the first forecast step
    step_ns: int
    horizon: int
    frame: dict  # recent, range, last, min, max, std of the observed history


def _series_context(values: list, times: list, step_ns: int, horizon: int) -> SeriesContext:
    """Measure the history a model reads, as the library's context_frame does, plus std.

    Args:
        values: History the model reads, oldest first, with at least one observed value; NaN is a gap.
        times: Their times in nanoseconds.
        step_ns: Grid step.
        horizon: Forecast steps of the call.
    """
    history = np.asarray(values, dtype=np.float64)
    observed = history[np.isfinite(history)]
    frame = {
        "recent": float(np.median(observed[-max(8, observed.size // 8) :])),
        "range": float(observed.max() - observed.min()),
        "last": float(observed[-1]),
        "min": float(observed.min()),
        "max": float(observed.max()),
        "std": float(observed.std()),
    }
    return SeriesContext(history, times[-1] + step_ns, step_ns, horizon, frame)


def _figure(x: float) -> str:
    """A number as a sentence writes it: 6 significant digits, positional, never an exponent."""
    return np.format_float_positional(x, precision=6, unique=False, fractional=False, trim="-")


def _steps(count: int) -> str:
    return f"{count} step" if count == 1 else f"{count} steps"


def _position(step: int) -> str:
    """A step as a sentence places it, counted from the forecast start."""
    if step >= 0:
        return f"{_steps(step)} into the forecast window"
    return f"{_steps(-step)} before the forecast window"


def _note_steps(note: Note, ctx: SeriesContext) -> tuple[int, int | None]:
    """The first step of a note and the step it ends at, counted from the forecast start.

    The start snaps to the grid step at or before its time; a note without a time starts
    at the beginning of the history. The end snaps to the step at or after end_time, at least
    one step after the start; None without end_time.
    """
    if note.time_ns is None:
        first = -len(ctx.values)
    else:
        first = (note.time_ns - ctx.t0_ns) // ctx.step_ns
    if note.end_ns is None:
        return first, None
    return first, max(-((ctx.t0_ns - note.end_ns) // ctx.step_ns), first + 1)


def _ramp_steps(ramp_ns: int | None, column: str, ctx: SeriesContext, most: int) -> int | None:
    """A ramp in grid steps; None when it is too short for a sentence to state.

    Raises:
        NoteSkipped: The ramp is longer than `most` steps.
    """
    if ramp_ns is None:
        return None
    steps = round(ramp_ns / ctx.step_ns)
    if steps > most:
        raise NoteSkipped(f"{column}: {steps} steps, more than the {most} a sentence can state")
    return steps if steps >= MIN_RAMP_STEPS else None


def _last_step(note: Note, ctx: SeriesContext, first: int, end: int | None) -> int:
    """The last step a one-off note acts on, before clipping to the history and the horizon."""
    if note.kind == "spike":
        return first + (_ramp_steps(note.ramp_down_ns, "ramp_down", ctx, MAX_SPIKE_FADE_STEPS) or 1) - 1
    if note.kind == "target":
        return first
    return ctx.horizon - 1 if end is None else end - 1


def _value_level(ctx: SeriesContext, first: int, repeat: tuple[int, int] | None = None) -> float:
    """The level a note's value is measured against.

    The recent level for an event that starts in the forecast; for one that began in the
    history, the level before it, by the same rule (the history after its start holds the event).
    For a repeated note the rule runs over the history outside its windows, as they hold the event.

    Args:
        ctx: The series.
        first: Start step of the event, or of the first window of a repeated note.
        repeat: Steps a window of a repeated note lasts, and steps between window starts.

    Raises:
        NoteSkipped: The history has no observed point free of the event.
    """
    if first >= 0:
        return ctx.frame["recent"]
    steps = np.arange(-len(ctx.values), 0)
    held = steps >= first
    if repeat is not None:
        held &= (steps - first) % repeat[1] < repeat[0]
    free = ctx.values[~held]
    free = free[np.isfinite(free)]
    if not free.size:
        raise NoteSkipped("value: the event started before the observed history, so there is no level before it")
    return float(np.median(free[-max(8, free.size // 8) :]))


def _check_note_size(note: Note, ctx: SeriesContext, first: int, repeat: tuple[int, int] | None = None) -> None:
    """Refuse a size the series contradicts or cannot carry.

    Args:
        note: The note.
        ctx: The series.
        first: Start step of the event, or of the first window of a repeated note.
        repeat: Steps a window of a repeated note lasts, and steps between window starts.

    Raises:
        NoteInvalid: The value is on the other side of its level than direction says.
        NoteSkipped: A percent of a recent level of 0, a value about its level, or no level to
            measure the value against.
    """
    if note.change_pct is not None and ctx.frame["recent"] == 0:
        raise NoteSkipped("change_pct: the series' recent level is 0")
    if note.value is None:
        return
    level = _value_level(ctx, first, repeat)
    if first >= 0:
        level_name = "the recent level"
    else:
        level_name = "the level before the event" if repeat is None else "the level outside its windows"
    if not note.exact and abs(note.value - level) <= NEAR_RECENT_SHARE * ctx.frame["range"]:
        raise NoteSkipped(f"value: {_figure(note.value)} is about {level_name} {_figure(level)}")
    up = note.direction == "up"
    if note.value < level if up else note.value > level:
        side = "below" if up else "above"
        raise NoteInvalid(
            f"direction: {note.direction}, but value {_figure(note.value)} is {side} "
            f"{level_name} {_figure(level)}"
        )


def _change_hint(frame: dict, size: float, up: bool) -> float:
    """The value a change of `size` from the last value reaches."""
    return frame["last"] + (size if up else -size)


def _pct_hint(note: Note, frame: dict) -> float:
    """The value the written percent of the recent level reaches from the last value."""
    size = float(_figure(note.change_pct)) / 100 * abs(frame["recent"])
    return _change_hint(frame, size, note.direction == "up")


def _shift_sentence(note: Note, ctx: SeriesContext, first: int, end: int | None, last: int) -> tuple:
    up, shape = note.direction == "up", note.shape or "steady"
    rise = _ramp_steps(note.ramp_up_ns, "ramp_up", ctx, MAX_SHIFT_RAMP_STEPS)
    rise_text = f", {_SHIFT_RISE[shape]} over {rise} steps" if rise else ""
    if note.change_pct is not None:
        quantity = f"with a height about {_figure(note.change_pct)}% of its recent level"
        hint = _pct_hint(note, ctx.frame)
    elif note.exact:
        quantity, hint = f"with values at exactly {_figure(note.value)} while it lasts", float(_figure(note.value))
    elif end is None:
        quantity, hint = f"taking the series to around {_figure(note.value)}", float(_figure(note.value))
    else:
        size = _figure(abs(note.value - _value_level(ctx, first)))
        quantity, hint = f"with a height about {size}", _change_hint(ctx.frame, float(size), up)
    sign = "positive" if up else "negative"
    if end is None:
        sentence = (
            f"a lasting {sign} level shift, occurring at {_position(first)}{rise_text}, "
            f"settling at a new baseline going forward, {quantity}."
        )
        return sentence, (hint,)
    back = _ramp_steps(note.ramp_down_ns, "ramp_down", ctx, MAX_SHIFT_RAMP_STEPS)
    back_text = f", {_SHIFT_RETURN[shape]} over {back} steps" if back else ""
    past = NOT_RECURRING if last < 0 else ""
    sentence = (
        f"a temporary {sign} level shift, occurring at {_position(first)}{rise_text}, "
        f"returning to the previous baseline {_position(end)}{back_text}, {quantity}{past}."
    )
    return sentence, (hint,)


def _anomaly_sentence(note: Note, ctx: SeriesContext, first: int, end: int, last: int) -> tuple:
    history = len(ctx.values)
    window = ctx.values[history + first : history + end]
    rest = np.concatenate([ctx.values[: history + first], ctx.values[history + end :]])
    window, rest = window[np.isfinite(window)], rest[np.isfinite(rest)]
    if not window.size or not rest.size:
        raise NoteSkipped("anomaly: no data inside or outside its window")
    shift = float(np.median(window) - np.median(rest))
    up = note.direction == "up"
    if abs(shift) <= NEAR_RECENT_SHARE * ctx.frame["range"]:
        raise NoteSkipped("anomaly: the data in the window sit about the level of the rest of the history")
    if shift < 0 if up else shift > 0:
        raise NoteInvalid(
            f"direction: {note.direction}, but the data in the window are not "
            f"{'higher' if up else 'lower'} than the rest of the history"
        )
    recent = abs(ctx.frame["recent"])
    size = f"{_figure(abs(shift) / recent * 100)}% of its recent level" if recent else _figure(abs(shift))
    sentence = (
        f"a temporary {'positive' if up else 'negative'} level shift, occurring at {_position(first)}, "
        f"returning to the previous baseline {_position(end)}, with a height about {size}{NOT_RECURRING}."
    )
    return sentence, ()


def _spike_sentence(note: Note, ctx: SeriesContext, first: int, end: int | None, last: int) -> tuple:
    up, fade = note.direction == "up", last - first + 1
    fade_text = f"{_SPIKE_FADE[note.shape or 'exponential']} over {fade} steps" if fade > 1 else "a one-step impulse"
    if note.change_pct is not None:
        quantity = f"with a peak height around {_figure(note.change_pct)}% of its recent level"
        hint = _pct_hint(note, ctx.frame)
    else:
        quantity, hint = f"with its extreme at about {_figure(note.value)}", float(_figure(note.value))
    past = NOT_RECURRING if last < 0 else ""
    sentence = (
        f"a one-off {'positive' if up else 'negative'} shock, at {_position(first)}, {fade_text}, {quantity}{past}."
    )
    return sentence, (hint,)


def _trend_sentence(note: Note, ctx: SeriesContext, first: int, end: int, last: int) -> tuple:
    up = note.direction == "up"
    if note.change_pct is not None:
        extent = (
            f"ending about {_figure(note.change_pct)}% of its recent level {'above' if up else 'below'} "
            f"its start after {_steps(end - first)}"
        )
        hint = _pct_hint(note, ctx.frame)
    else:
        extent, hint = f"arriving at about {_figure(note.value)} by its end", float(_figure(note.value))
    if end > 0:
        ending = f", ending around {_position(end)}"
    else:
        ending = f", and over by {_steps(-end)} before the forecast window"
    start = f"{'starting' if first >= 0 else 'beginning'} {_position(first)}"
    sentence = (
        f"a {'rising' if up else 'falling'} drift in the mean, {start}, "
        f"{_TREND_RATE[note.shape or 'steady']}, {extent}{ending}."
    )
    return sentence, (hint,)


def _target_sentence(note: Note, ctx: SeriesContext, first: int, end: int | None, last: int) -> tuple:
    # The library reads no value hint from "sit about V".
    return f"the series is expected to sit about {_figure(note.value)}, reaching it around {_position(first)}.", ()


def _noise_sentence(note: Note, ctx: SeriesContext, first: int, end: int | None, last: int) -> tuple:
    up = note.direction == "up"
    tone = "noisier" if up else "calmer"
    volatility = f"with volatility roughly {_figure(note.factor if up else 1 / note.factor)}x the baseline"
    if end is None:
        return f"volatility steps to a {tone} level and holds, starting {_position(first)}, {volatility}.", ()
    past = NOT_RECURRING if last < 0 else ""
    sentence = (
        f"the series enters a {tone} stretch, starting {_position(first)}, {volatility}, "
        f"returning to baseline volatility {_position(end)}{past}."
    )
    return sentence, ()


# Statement type and sentence builder of each one-off kind; a builder returns (sentence, value hints).
_ONE_OFF_NOTES = {
    "shift": ("level_shift", _shift_sentence),
    "anomaly": ("level_shift", _anomaly_sentence),
    "spike": ("jump", _spike_sentence),
    "trend": ("mean_trend", _trend_sentence),
    "target": ("waypoint", _target_sentence),
    "noise": ("volatility_regime", _noise_sentence),
}


def _limit_statement(note: Note, ctx: SeriesContext) -> Statement:
    """A ceiling (up) or floor (down) without every: for a stretch, or from a step to the end.

    Raises:
        NoteOutside: The limit ended before the history or starts after the forecast.
        NoteSkipped: The limit ended before the forecast; an open-ended ceiling below the history
            or floor above it; a whole-window limit beyond the history no sentence can state.
    """
    history, horizon = len(ctx.values), ctx.horizon
    first, end = _note_steps(note, ctx)
    if first >= horizon or (end is not None and end <= -history):
        raise NoteOutside("outside the history and the forecast")
    if end is not None and end <= 0:
        raise NoteSkipped("end_time: the limit ended before the forecast window")
    if end is None and first <= 0:
        return _whole_window_limit(note, ctx)
    up, level = note.direction == "up", _figure(note.value)
    bound = {"ceiling" if up else "floor": float(level)}
    if end is None:
        _refuse_limit_past_history(note, ctx)
        holds = "a ceiling caps the values" if up else "a floor props the values up"
        sentence = (
            f"{holds}, starting {_position(first)}, holding through the end of the forecast window, "
            f"at a level about {level}."
        )
        return Statement(
            sentence=sentence, type="censor", episodes=((first, horizon - 1),), value_hints=(float(level),), **bound
        )
    holds = "a temporary ceiling caps the values" if up else "a temporary floor props the values up"
    sentence = f"{holds}, starting {_position(first)}, lifting {_position(end)}, at a level about {level}."
    return Statement(
        sentence=sentence,
        type="censor",
        episodes=((max(first, -history), min(end - 1, horizon - 1)),),
        value_hints=(float(level),) if first >= 0 else (),
        **bound,
    )


def _refuse_limit_past_history(note: Note, ctx: SeriesContext) -> None:
    """Refuse a ceiling below the whole history or a floor above it: it states a move, not a bound.

    Raises:
        NoteSkipped: The limit lies past the history on the side it bounds.
    """
    level = _figure(note.value)
    if note.direction == "up" and note.value < ctx.frame["min"]:
        raise NoteSkipped(
            f"value: a ceiling at {level} is below the lowest value of the history, {_figure(ctx.frame['min'])}; "
            f"write a shift to {level} instead"
        )
    if note.direction == "down" and note.value > ctx.frame["max"]:
        raise NoteSkipped(
            f"value: a floor at {level} is above the highest value of the history, {_figure(ctx.frame['max'])}; "
            f"write a shift to {level} instead"
        )


def _whole_window_limit(note: Note, ctx: SeriesContext) -> Statement:
    """A limit in force over the whole forecast: at its level inside the history's range, or as a share beyond it.

    Raises:
        NoteSkipped: A ceiling below the history or a floor above it; one beyond it on a flat
            history or by more than MAX_LIMIT_SHARE of its range.
    """
    up, level = note.direction == "up", _figure(note.value)
    low, high, spread = ctx.frame["min"], ctx.frame["max"], ctx.frame["range"]
    side = "ceiling" if up else "floor"
    if low <= note.value <= high:
        holds = "a hard ceiling caps" if up else "a hard floor holds"
        sentence = f"{holds} future values inside the observed range, at a level about {level}."
        return Statement(sentence=sentence, type="censor", value_hints=(float(level),), **{side: float(level)})
    _refuse_limit_past_history(note, ctx)
    if spread == 0:
        raise NoteSkipped("value: the history has a range of 0, so a limit beyond it has no measure")
    share = (note.value - high) / spread if up else (low - note.value) / spread
    if share > MAX_LIMIT_SHARE:
        raise NoteSkipped(
            f"value: {level} lies {_figure(share)} of the history's range beyond its "
            f"{'maximum' if up else 'minimum'}; a sentence states at most {MAX_LIMIT_SHARE}"
        )
    written = _figure(share)
    if up:
        sentence = (
            "the series is capped above the highest value seen so far, "
            f"by up to {written} of the context range above it."
        )
        return Statement(sentence=sentence, type="censor", ceiling=high + float(written) * spread)
    sentence = (
        "the series is floored below the lowest value seen so far, "
        f"by up to {written} of the context range below it."
    )
    return Statement(sentence=sentence, type="censor", floor=low - float(written) * spread)


def _schedule_windows(
    first: int, duration: int, period: int, stop: int | None, ctx: SeriesContext, already_running: bool
) -> tuple[tuple[int, int], ...]:
    """The windows of a recurrence, as the library's Schedule.windows(-L, H) reads them from its sentence.

    Args:
        first: Start step of the first event.
        duration: Steps each window lasts.
        period: Steps between window starts.
        stop: Start of the first window that no longer happens; None: no end.
        ctx: The series.
        already_running: The recurrence ran before the forecast, so its windows reach back to the
            start of the history; otherwise none comes before `first`.

    Returns:
        (first, last) steps of every window that starts in the history or the forecast.
    """
    history = len(ctx.values)
    start = first - (first + history) // period * period if already_running else first
    end = ctx.horizon if stop is None else min(ctx.horizon, stop)
    return tuple((s, s + duration - 1) for s in range(start, end, period))


def _spike_train_sentence(note: Note, ctx: SeriesContext, first: int, upcoming: int, period: int, stop: str) -> tuple:
    up = note.direction == "up"
    start = f"the first from {_position(first)}" if first >= 0 else f"with a spike {_position(upcoming)}"
    if note.change_pct is not None:
        quantity = f"reaching roughly {_figure(note.change_pct)}% of its recent level in height"
        hint = _pct_hint(note, ctx.frame)
    else:
        size = _figure(abs(note.value - _value_level(ctx, first, (1, period))))
        quantity, hint = f"reaching roughly {size} in height", _change_hint(ctx.frame, float(size), up)
    sentence = (
        f"a regular {'positive' if up else 'negative'} series of spikes, {_SPIKE_TRAIN_SHAPES[note.shape or 'bell']}, "
        f"{start}, {quantity}, with a spike every {_steps(period)}{stop}."
    )
    return sentence, hint


def _recurrence_sentence(
    note: Note, ctx: SeriesContext, first: int, duration: int, start: str, period: int, stop: str
) -> tuple:
    up = note.direction == "up"
    if note.kind == "limit":
        head = f"a recurring {'upper' if up else 'lower'} limit"
        quantity, hint = f"at a level about {_figure(note.value)}", float(_figure(note.value))
    else:
        head = f"a recurring {'upward' if up else 'downward'} level shift"
        if note.change_pct is not None:
            quantity = f"with a height about {_figure(note.change_pct)}% of its recent level"
            hint = _pct_hint(note, ctx.frame)
        elif note.exact:
            quantity, hint = f"with the series at exactly {_figure(note.value)} each time", float(_figure(note.value))
        else:
            size = _figure(abs(note.value - _value_level(ctx, first, (duration, period))))
            quantity, hint = f"with a height about {size}", _change_hint(ctx.frame, float(size), up)
    sentence = f"{head}, for {_steps(duration)} every {_steps(period)}, {start}, {quantity}{stop}."
    return sentence, hint


def _recurring_statement(note: Note, ctx: SeriesContext) -> Statement:
    """A shift, limit or spike with every: windows every `every`, none from `until` on.

    Raises:
        NoteInvalid: A value on the other side of its level than direction says.
        NoteOutside: No window touches the history or the forecast.
        NoteSkipped: The period is not longer than the event on the grid, no window acts in
            the forecast before until, or a size no sentence can state.
    """
    first, end = _note_steps(note, ctx)
    duration = 1 if note.kind == "spike" else end - first
    period = round(note.every_ns / ctx.step_ns)
    if period <= duration:
        raise NoteSkipped(f"every: {_steps(period)} on the grid, not longer than the event's {_steps(duration)}")
    until = None if note.until_ns is None else -((ctx.t0_ns - note.until_ns) // ctx.step_ns)
    # The first window that ends inside the history or later.
    reach = first + max(0, -((first + duration - 1 + len(ctx.values)) // period)) * period
    if reach >= ctx.horizon or (until is not None and reach >= until):
        raise NoteOutside("outside the history and the forecast")
    upcoming = first if first >= 0 else first % period
    current = upcoming - period
    # A recurrence begun before the forecast can have a window still in force at step 0.
    running = first < 0 and current + duration > 0 and (until is None or current < until)
    if not running and upcoming >= ctx.horizon:
        raise NoteSkipped(f"every: the next occurrence, {_position(upcoming)}, is past the forecast horizon")
    if not running and until is not None and until <= upcoming:
        raise NoteSkipped("until: the recurrence ends before its next occurrence in the forecast window")
    stop = None if until is None else upcoming - (upcoming - until) // period * period
    if note.kind != "limit":
        _check_note_size(note, ctx, first, (duration, period))
    stop_text = "" if stop is None else f", with none from {_position(stop)} on"
    if note.kind == "spike":
        sentence, hint = _spike_train_sentence(note, ctx, first, upcoming, period, stop_text)
    else:
        if stop is not None and stop <= upcoming:
            start = f"the last one from {_position(current)}"
        else:
            start = f"the {'first' if first >= 0 else 'next'} from {_position(upcoming)}"
        sentence, hint = _recurrence_sentence(note, ctx, first, duration, start, period, stop_text)
    windows = _schedule_windows(first, duration, period, stop, ctx, already_running=first < 0)
    if not windows:
        # Only the running window acts, and it began before the history: the library keeps the anchor.
        windows = ((-len(ctx.values), current + duration - 1),)
    bound = {}
    if note.kind == "limit":
        bound = {"ceiling" if note.direction == "up" else "floor": float(_figure(note.value))}
    return Statement(
        sentence=sentence,
        type={"spike": "spike", "shift": "level_shift", "limit": "censor"}[note.kind],
        episodes=windows,
        # As the library: no hint when the nearest window in the forecast began before it.
        value_hints=() if running else (hint,),
        **bound,
    )


def _cycle_mark(note: Note, ctx: SeriesContext) -> tuple[int, str, tuple[tuple[int, int], ...]]:
    """The period of a cycle note, the clause placing its peak or trough, and that clause's episodes.

    The next whole peak or trough in the forecast window (two, one period apart, for a point
    the window holds twice); with none there, the one in force at step 0, or else the last one
    before the window (system.md SEASONALITY).

    Raises:
        NoteSkipped: A period under MIN_CYCLE_STEPS, one the history repeats more than
            MAX_CYCLE_REPEATS times, or a flat history.
    """
    period = round(note.every_ns / ctx.step_ns)
    if period < MIN_CYCLE_STEPS:
        raise NoteSkipped(f"every: {_steps(period)} on the grid; a cycle needs at least {MIN_CYCLE_STEPS}")
    repeats = len(ctx.values) / period
    if repeats > MAX_CYCLE_REPEATS:
        raise NoteSkipped(
            f"every: the history holds the cycle {_figure(repeats)} times, more than {MAX_CYCLE_REPEATS}; "
            "the model sees it by itself"
        )
    if ctx.frame["std"] < FLAT_STD:
        raise NoteSkipped("cycle: the history is flat")
    first, end = _note_steps(note, ctx)
    length = 1 if end is None else end - first
    start = first % period
    if start >= ctx.horizon:
        start -= period
    last = start + length - 1
    point, span, last_point, last_span = _CYCLE_WORDS[note.direction]
    if start < 0 <= last:
        return period, f"{span} between {_position(start)} and {_position(last)}", ((start, last),)
    if start < 0:
        if length == 1:
            return period, f"{last_point} {_position(start)}", ((start, last),)
        return period, f"{last_span} between {-start} and {_position(last)}", ((start, last),)
    if length > 1:
        return period, f"{span} between {start} and {_position(last)}", ((start, last),)
    if start + period < ctx.horizon:
        later = start + period
        return period, f"{point} {start} and {_position(later)}", ((start, start), (later, later))
    return period, f"{point} {_position(start)}", ((start, start),)


def _cycle_statements(
    notes: list[Note], ctx: SeriesContext
) -> tuple[list[tuple[Note, Statement]], list[tuple[Note, str]]]:
    """Turn the cycle notes of one series into seasonality statements that share one sentence.

    A peak and a trough of one period make one statement; at most MAX_CYCLES periods are
    stated, the shortest.

    Returns:
        The applied notes with their statement (the peak and trough notes of a period share
        one), and the skipped notes with the reason.
    """
    measured, skipped = [], []
    for note in notes:
        try:
            measured.append((note, *_cycle_mark(note, ctx)))
        except NoteSkipped as error:
            skipped.append((note, str(error)))
    stated = sorted({period for _, period, _, _ in measured})[:MAX_CYCLES]
    marks: dict[int, dict[str, tuple]] = {period: {} for period in stated}
    placed = []
    for note, period, clause, episodes in measured:
        if period not in marks:
            reason = f"every: the series has {MAX_CYCLES} cycles of shorter periods, the most a sentence states"
            skipped.append((note, reason))
        elif note.direction in marks[period]:
            mark = "peak" if note.direction == "up" else "trough"
            skipped.append((note, f"cycle: another note gives the {mark} of the {period}-step cycle"))
        else:
            marks[period][note.direction] = (clause, episodes)
            placed.append((note, period))
    if not placed:
        return [], skipped
    # Highs, then lows.
    clauses = {period: [marks[period][d][0] for d in ("up", "down") if d in marks[period]] for period in stated}
    if len(stated) == 1:
        sentence = f"a regular cycle, repeating every {_steps(stated[0])}, {', '.join(clauses[stated[0]])}."
    else:
        periods = ", ".join(map(str, stated[:-1])) + f" and {stated[-1]}"
        cycles = ", ".join(f"the {period}-step cycle {' and '.join(clauses[period])}" for period in stated)
        sentence = f"several overlapping cycles, with periods of {periods} steps, {cycles}."
    statements = {}
    for period in stated:
        highs = marks[period].get("up", ("", ()))[1]
        lows = marks[period].get("down", ("", ()))[1]
        statements[period] = Statement(
            sentence=sentence,
            type="seasonality",
            episodes=tuple(sorted(highs + lows)),
            period_steps=period,
            lows=tuple(start for start, _ in lows),
        )
    return [(note, statements[period]) for note, period in placed], skipped


def _note_statement(note: Note, ctx: SeriesContext) -> Statement:
    """Turn a note into the Chronos-3 statement it stands for (system.md TEMPLATES).

    A cycle is stated alone here; the cycles of one series share a sentence through
    _cycle_statements.

    Args:
        note: A note of any kind.
        ctx: The series it applies to.

    Raises:
        NoteInvalid: The note contradicts the data: a value or the window's data on the other side.
        NoteOutside: The event lies wholly outside the history and the forecast.
        NoteSkipped: The note does not apply: nothing to tell the model, or a size, ramp,
            limit, schedule or cycle no sentence can state.
    """
    if note.kind == "cycle":
        applied, skipped = _cycle_statements([note], ctx)
        if not applied:
            raise NoteSkipped(skipped[0][1])
        return applied[0][1]
    if note.every_ns is not None:
        return _recurring_statement(note, ctx)
    if note.kind == "limit":
        return _limit_statement(note, ctx)
    statement_type, sentence_for = _ONE_OFF_NOTES[note.kind]
    history, horizon = len(ctx.values), ctx.horizon
    first, end = _note_steps(note, ctx)
    last = _last_step(note, ctx, first, end)
    if last < -history or first >= horizon:
        raise NoteOutside("outside the history and the forecast")
    if note.kind == "anomaly" and (first < -history or end > 0):
        raise NoteSkipped("anomaly: its window is not inside the history")
    if note.kind == "target" and first < 0:
        raise NoteSkipped("target: its time is before the forecast window")
    # The sentence of a trend that ended before the forecast states no level.
    if note.kind == "trend" and note.value is not None and end <= 0:
        raise NoteSkipped("value: the trend has ended before the forecast; only change_pct can state it")
    _check_note_size(note, ctx, first)
    sentence, hints = sentence_for(note, ctx, first, end, last)
    return Statement(
        sentence=sentence,
        type=statement_type,
        episodes=((max(first, -history), min(last, horizon - 1)),),
        # As the library: no hint for an event that begins before the forecast.
        value_hints=hints if first >= 0 else (),
    )


# A note the model was not told about: why, as a code and a text.
SkippedNote = namedtuple("SkippedNote", "note code reason")
SeriesNotes = namedtuple("SeriesNotes", "applied skipped invalid unknown_database")
# Fewest observed points the library measures a sentence's numbers against (context_frame's MIN_VALUES).
MIN_NOTE_POINTS = 8


def _note_span(note: Note, statement: Statement, ctx: SeriesContext) -> tuple[tuple[int, int], ...]:
    """The (first, last) steps a note acts on: its statement's episodes, or for a bound without
    episodes, from its start (the history's start at the earliest) to the end of the forecast."""
    if statement.episodes:
        return statement.episodes
    first, _ = _note_steps(note, ctx)
    return ((max(first, -len(ctx.values)), ctx.horizon - 1),)


def _shared_step(first: tuple[tuple[int, int], ...], second: tuple[tuple[int, int], ...]) -> bool:
    """Whether two sets of (first, last) step spans have a common step."""
    return any(a <= d and c <= b for a, b in first for c, d in second)


def _conflict(note: Note, other: Note) -> str | None:
    """Why two notes acting on a common step cannot both hold (DESIGN 5.7), or None.

    Checks one order of the pair; the caller checks both.
    """
    if note.kind == other.kind == "shift" and note.exact and other.exact and note.value != other.value:
        return f"exact values {_figure(note.value)} and {_figure(other.value)} differ"
    if note.kind == other.kind == "limit" and (note.direction, other.direction) == ("down", "up"):
        if note.value > other.value:
            return f"a floor at {_figure(note.value)} is above a ceiling at {_figure(other.value)}"
    if note.kind == "shift" and note.exact and other.kind == "limit":
        if other.direction == "up" and note.value > other.value:
            return f"exact value {_figure(note.value)} is above a ceiling at {_figure(other.value)}"
        if other.direction == "down" and note.value < other.value:
            return f"exact value {_figure(note.value)} is below a floor at {_figure(other.value)}"
    if note.kind == other.kind == "noise" and (note.direction, note.factor) != (other.direction, other.factor):
        return "volatility of another direction or factor"
    if note.kind == other.kind == "anomaly" and note.direction != other.direction:
        return "an anomaly up and an anomaly down on the same steps"
    if note.kind == other.kind == "target" and note.value != other.value:
        return f"targets {_figure(note.value)} and {_figure(other.value)} at one moment"
    return None


def _cycle_conflict(statement: Statement) -> str | None:
    """Why the peak and trough of one cycle period, sharing `statement`, cannot both hold, or None.

    The library drops a seasonality whose episodes overlap.
    """
    if any(later[0] <= earlier[1] for earlier, later in itertools.pairwise(statement.episodes)):
        return "the peak and the trough of one cycle fall on the same steps"
    return None


def _contradictions(applied: list[tuple[Note, Statement]], ctx: SeriesContext) -> list[tuple[Note, Note, str]]:
    """Pairs of applied notes of one series that cannot both hold on a step they share (DESIGN 5.7).

    Besides the rules of 5.7, the peak and trough of one cycle period contradict each other
    when their marks overlap.

    Args:
        applied: The applied notes with their statements.
        ctx: The series the notes apply to.

    Returns:
        (note, other note, what cannot hold) for each such pair, in the order of `applied`.
    """
    found = []
    for (note, statement), (other, other_statement) in itertools.combinations(applied, 2):
        if statement is other_statement:
            conflict = _cycle_conflict(statement)
        elif _shared_step(_note_span(note, statement, ctx), _note_span(other, other_statement, ctx)):
            conflict = _conflict(note, other) or _conflict(other, note)
        else:
            conflict = None
        if conflict:
            found.append((note, other, conflict))
    return found


def _note_name(note: Note) -> str:
    """The note as the reason of another note names it."""
    when = "with no time" if note.time_ns is None else f"at {_iso(note.time_ns)}"
    return f"the {note.kind} {note.direction} note {when}"


def _body_note_error(note: Note, series: "Series", reason: str) -> ForecastError:
    return ForecastError("bad_request", f"note {note.label()} for {series.field} {series.tags}: {reason}")


def _refuse_contradictions(
    applied: list[tuple[Note, Statement]], series: "Series", ctx: SeriesContext
) -> dict[Note, str]:
    """The notes of contradicting pairs, each with the reason of its first contradiction.

    Raises:
        ForecastError: bad_request when a body note is in such a pair.
    """
    refused = {}
    for first, second, conflict in _contradictions(applied, ctx):
        for note, other in ((first, second), (second, first)):
            reason = f"contradicts {_note_name(other)}: {conflict}"
            if note.origin == "body":
                raise _body_note_error(note, series, reason)
            refused.setdefault(note, reason)
    return refused


def _series_notes(
    candidates: list[Note], series: "Series", source: str | None, req: ForecastRequest, ctx: SeriesContext
) -> SeriesNotes:
    """Turn the notes of a run into the statements of one series.

    A body note that breaks a rule or contradicts another note fails the request; such a
    table note goes to `invalid`. A note that does not apply is skipped with the reason,
    except a table note wholly outside the history and the forecast, which is left out.

    Args:
        candidates: The run's notes, body notes laid over table notes.
        series: The series.
        source: The series' table; in query mode the query's only table, or None.
        req: The request.
        ctx: The series as the model reads it.

    Returns:
        The applied (note, statement) pairs (the peak and trough of one cycle period share a
        statement), the skipped and invalid notes as SkippedNote, and the number of notes
        naming a source_database the request cannot compare.

    Raises:
        ForecastError: bad_request for a body note that breaks a rule or is in a contradiction.
    """
    unknown_database, matched = 0, []
    for note in candidates:
        if _needs_database(note, req):
            unknown_database += 1
        elif _matches(note, series, source, req):
            matched.append(note)
    if np.count_nonzero(np.isfinite(ctx.values)) < MIN_NOTE_POINTS:
        reason = f"too little history: fewer than {MIN_NOTE_POINTS} observed points"
        skipped = [SkippedNote(note, "too_little_history", reason) for note in matched]
        return SeriesNotes([], skipped, [], unknown_database)
    applied, skipped, invalid = [], [], []
    for note in matched:
        if note.kind == "cycle":
            continue
        try:
            applied.append((note, _note_statement(note, ctx)))
        except NoteInvalid as error:
            if note.origin == "body":
                raise _body_note_error(note, series, str(error)) from None
            invalid.append(SkippedNote(note, error.code, str(error)))
        except NoteSkipped as error:
            if note.origin == "body" or not isinstance(error, NoteOutside):
                skipped.append(SkippedNote(note, error.code, str(error)))
    cycles = [note for note in matched if note.kind == "cycle"]
    while True:
        cycle_applied, cycle_skipped = _cycle_statements(cycles, ctx)
        refused = _refuse_contradictions(applied + cycle_applied, series, ctx)
        invalid.extend(SkippedNote(note, "contradiction", reason) for note, reason in refused.items())
        applied = [pair for pair in applied if pair[0] not in refused]
        if not any(note.kind == "cycle" for note in refused):
            break
        # The cycles of a series share one sentence: state it again without the refused ones.
        cycles = [note for note in cycles if note not in refused]
    skipped += [SkippedNote(note, NoteSkipped.code, reason) for note, reason in cycle_skipped]
    return SeriesNotes(applied + cycle_applied, skipped, invalid, unknown_database)


# ---------------------------------------------------------------------------
# Model loading
# ---------------------------------------------------------------------------


# The engine reloads this module on every run, but the interpreter lives on, so what
# must outlive a run (the locks and loaded models) is kept in a module in sys.modules.
_STATE_MODULE = "_influxdb3_chronos_forecasting_state"
# Loaded models kept for later runs; the least recently used is dropped past this many.
_MAX_LOADED_MODELS = 2
# Why a model whose weights stayed on the meta device is refused.
_MISSING_WEIGHTS = (
    "The model loaded with weights missing. Another model loading at the same time "
    "may have broken the transformers library; restart InfluxDB."
)


def _shared_state() -> types.ModuleType:
    """The state every run shares: locks, loaded models, when each was last used, the notes model."""
    state = sys.modules.get(_STATE_MODULE)
    if state is None:
        candidate = types.ModuleType(_STATE_MODULE)
        candidate.load_lock = threading.Lock()
        candidate.pipelines = {}
        candidate.last_used = {}
        candidate.inference_locks = {}
        candidate.text_encoders = {}
        # setdefault is atomic, so two first runs agree on one state.
        state = sys.modules.setdefault(_STATE_MODULE, candidate)
    # The shared state may have been created without these.
    if not hasattr(state, "last_used"):
        state.last_used = {}
    if not hasattr(state, "text_encoders"):
        state.text_encoders = {}
    return state


def _load_model(model_id: str, influxdb3_local, task_id: str):
    """Load a model once per server and reuse it in later runs.

    `from_pretrained` is not thread-safe: two overlapping loads can switch off
    transformers' weight tying for good, and every later model then loads with
    weights on the meta device until InfluxDB restarts. So loads share one lock.
    """
    state = _shared_state()
    pipeline = state.pipelines.get(model_id)
    if pipeline is None:
        with state.load_lock:
            pipeline = state.pipelines.get(model_id)
            if pipeline is None:
                influxdb3_local.info(f"[{task_id}] Loading model {model_id}...")
                t0 = _time.time()
                pipeline = BaseChronosPipeline.from_pretrained(
                    model_id,
                    device_map="cpu",
                    dtype=torch.float32,
                )
                load_secs = _time.time() - t0
                # Another plugin loading a transformers model at the same time can still break it.
                if any(t.is_meta for t in pipeline.model.parameters()):
                    raise RuntimeError(_MISSING_WEIGHTS)
                while len(state.pipelines) >= _MAX_LOADED_MODELS:
                    unused = min(state.pipelines, key=lambda name: state.last_used.get(name, 0.0))
                    state.pipelines.pop(unused)
                    state.last_used.pop(unused, None)
                state.pipelines[model_id] = pipeline
                influxdb3_local.info(f"[{task_id}] Model loaded in {load_secs:.1f}s")
    # Only a loaded model is recorded, so a failed name does not stay behind.
    state.last_used[model_id] = _time.monotonic()
    return pipeline


def _inference_lock(pipeline) -> threading.Lock:
    """The lock that keeps forecasts on one shared model one at a time."""
    locks = _shared_state().inference_locks
    return locks.setdefault(id(pipeline), threading.Lock())


def _text_encoder(pipeline, influxdb3_local, task_id: str):
    """The notes model (Qwen3), loaded once per server and set on this Chronos-3 pipeline.

    Every Chronos-3 model with the same text settings shares one copy. It loads now,
    under the models' load lock, as its loader calls from_pretrained too.

    Raises:
        ForecastError: model_unavailable when the notes model does not load.
    """
    state = _shared_state()
    spec = pipeline.text_encoder.spec
    encoder = state.text_encoders.get(spec)
    if encoder is None:
        with state.load_lock:
            encoder = state.text_encoders.get(spec)
            if encoder is None:
                encoder = pipeline.text_encoder
                influxdb3_local.info(f"[{task_id}] Loading notes model {spec.model_id}...")
                t0 = _time.time()
                try:
                    _, model = encoder._load()
                    if any(t.is_meta for t in model.parameters()):
                        raise RuntimeError(_MISSING_WEIGHTS)
                except Exception as exc:
                    # A half-loaded encoder would be reused as loaded on the next call.
                    encoder.unload()
                    raise ForecastError(
                        "model_unavailable", f"cannot load the notes model {spec.model_id!r}: {exc}"
                    ) from exc
                state.text_encoders[spec] = encoder
                influxdb3_local.info(f"[{task_id}] Notes model loaded in {_time.time() - t0:.1f}s")
    pipeline.text_encoder = encoder
    return encoder


# ---------------------------------------------------------------------------
# Reading history
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class Series:
    """One forecast input: a field of one series, oldest point first."""

    field: str
    tags: dict
    times: list = dataclasses.field(default_factory=list)  # int ns
    values: list = dataclasses.field(default_factory=list)  # float, NaN = gap
    covariates: list = dataclasses.field(default_factory=list)  # [(name, [float|None])]
    step_ns: int = 0
    observed: int = 0  # cells of the grid that hold data
    error: str | None = None


def _quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _run_query(influxdb3_local, sql: str, params: dict | None, database: str | None):
    kwargs = {"database": database} if database else {}
    if params:
        return influxdb3_local.query(sql, params, **kwargs)
    return influxdb3_local.query(sql, **kwargs)


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _to_ns(value) -> int | None:
    """A query timestamp as integer nanoseconds."""
    if value is None or isinstance(value, int):
        return value
    if not isinstance(value, datetime):
        try:
            value = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    # Integer arithmetic: a float timestamp is off by up to a few hundred ns.
    return (value - _EPOCH) // timedelta(microseconds=1) * 1000


def _iso(ns: int) -> str:
    """Nanoseconds as an ISO 8601 UTC time, for a query parameter."""
    return (_EPOCH + timedelta(microseconds=ns // 1000)).isoformat()


def _numeric(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _too_many(cap: int) -> ForecastError:
    return ForecastError(
        "bad_request",
        f"the request produces more forecasts than max_series={cap}; "
        f"narrow it, set series_limit, or raise max_series",
    )


def _measurement_tags(influxdb3_local, req: ForecastRequest) -> list[str]:
    """Check the named columns against the schema and return the tag names."""
    try:
        schema = get_schema(
            influxdb3_local,
            req.source_measurement,
            database=req.source_database,
            use_cache=False,
        )
    except Exception as exc:
        raise ForecastError(
            "bad_request", f"cannot read measurement {req.source_measurement!r}: {exc}"
        ) from exc
    tags = [name for name, data_type in schema.items() if data_type == TAG_DATA_TYPE]
    numeric = {name for name, data_type in schema.items() if data_type in NUMERIC_TYPES}
    for name in [req.field, *req.covariate_fields]:
        if name not in numeric:
            raise ForecastError(
                "bad_request",
                f"{name!r} is not a numeric field of {req.source_measurement!r}",
            )
    for name in [*req.group_by, *req.tag_filter]:
        if name not in tags:
            raise ForecastError(
                "bad_request", f"{name!r} is not a tag of {req.source_measurement!r}"
            )
    return tags


def _where(req: ForecastRequest, params: dict) -> str:
    """The WHERE clause shared by the series and the data queries."""
    clauses = [f"{_quote_ident(req.field)} IS NOT NULL"]
    params["history_start"] = _iso(req.history_start_ns)
    clauses.append("time >= $history_start")
    if req.history_end_ns is not None:
        params["history_end"] = _iso(req.history_end_ns)
        clauses.append("time < $history_end")
    for i, (tag, values) in enumerate(req.tag_filter.items()):
        placeholders = []
        for j, value in enumerate(values):
            params[f"tf{i}_{j}"] = value
            placeholders.append(f"$tf{i}_{j}")
        if len(placeholders) == 1:
            clauses.append(f"{_quote_ident(tag)} = {placeholders[0]}")
        else:
            clauses.append(f"{_quote_ident(tag)} IN ({', '.join(placeholders)})")
    if req.sql_filter:
        # Inserted as is, by design: the README states what it can read.
        clauses.append(f"({req.sql_filter})")
    return " AND ".join(clauses)


def _series_keys(influxdb3_local, req, tags, where, params) -> tuple[list, int]:
    """Find the series, their single-valued tags and row counts, and enforce the cap.

    Returns:
        [(group values, tags, rows)] in the contract's order (group_by values, a missing
        one last), at most series_limit of them, and how many series there are in all.
        Without group_by there is always one series, empty when no row matches; with
        it, no row means no series.
    """
    others = [tag for tag in tags if tag not in req.group_by]
    columns = [f"{_quote_ident(g)} AS __g{i}" for i, g in enumerate(req.group_by)]
    for i, tag in enumerate(others):
        text = f"CAST({_quote_ident(tag)} AS VARCHAR)"
        columns.append(f"count({text}) AS __c{i}")
        columns.append(f"count(DISTINCT {text}) AS __n{i}")
        columns.append(f"min({text}) AS __v{i}")
    columns.append("count(*) AS __rows")
    limited = bool(req.group_by and req.series_limit)
    if limited:
        # Counts every group before LIMIT, so only series_limit rows come back.
        columns.append("count(*) OVER () AS __total")
    sql = f"SELECT {', '.join(columns)} FROM {_quote_ident(req.source_measurement)} WHERE {where}"
    if req.group_by:
        positions = ", ".join(str(i + 1) for i in range(len(req.group_by)))
        order = ", ".join(f"{i + 1} ASC NULLS LAST" for i in range(len(req.group_by)))
        limit = req.series_limit or req.max_series + 1
        sql += f" GROUP BY {positions} ORDER BY {order} LIMIT {limit}"
    try:
        rows = _run_query(influxdb3_local, sql, params, req.source_database)
    except Exception as exc:
        # The first query to run the filters, so a bad sql_filter fails here.
        raise ForecastError("bad_request", f"cannot read the series: {exc}") from exc
    rows = [row for row in rows if row.get("__rows")]
    if not req.group_by and not rows:
        return [((), {}, 0)], 1
    if len(rows) > req.max_series:
        raise _too_many(req.max_series)
    total = rows[0]["__total"] if limited and rows else len(rows)

    keys = []
    for row in rows:
        group = tuple(row.get(f"__g{i}") for i in range(len(req.group_by)))
        series_tags = {
            g: str(value) for g, value in zip(req.group_by, group) if value not in (None, "")
        }
        for i, tag in enumerate(others):
            # A series tag is on every row with one value; partial tags are left out.
            if (
                row.get(f"__c{i}") == row.get("__rows")
                and row.get(f"__n{i}") == 1
                and row.get(f"__v{i}") not in (None, "")
            ):
                series_tags[tag] = str(row[f"__v{i}"])
        keys.append((group, series_tags, row["__rows"]))
    return keys, total


def _chosen_series(req: ForecastRequest, keys: list, params: dict) -> str:
    """A condition matching only the rows of these series, the ones series_limit keeps."""
    alternatives = []
    for i, (group, _, _) in enumerate(keys):
        parts = []
        for j, (tag, value) in enumerate(zip(req.group_by, group)):
            if value is None:
                parts.append(f"{_quote_ident(tag)} IS NULL")
            else:
                params[f"sl{i}_{j}"] = value
                parts.append(f"{_quote_ident(tag)} = $sl{i}_{j}")
        alternatives.append(f"({' AND '.join(parts)})")
    return f"({' OR '.join(alternatives)})"


# Tag sets read to check one request for mixed series; more than this counts as mixed.
_MAX_TAG_SETS = 10_000


def _refuse_mixed_series(influxdb3_local, req, tags, where, params) -> None:
    """Refuse a series whose rows come from tag sets writing at the same time.

    Interleaved, they form a saw-tooth; a tag set that follows another in time
    (a version after an upgrade) is fine. Only the last point_limit timestamps of
    each series count, as the model reads no more; with window alone, all of it.
    """
    others = [tag for tag in tags if tag not in req.group_by]
    if not others:
        return
    groups = [f"__g{i}" for i in range(len(req.group_by))]
    keys = ", ".join(groups + [f"__o{i}" for i in range(len(others))])
    columns = [f"{_quote_ident(g)} AS __g{i}" for i, g in enumerate(req.group_by)]
    columns += [f"{_quote_ident(tag)} AS __o{i}" for i, tag in enumerate(others)]
    rows_sql = (
        f"SELECT {', '.join(columns)}, time AS __time "
        f"FROM {_quote_ident(req.source_measurement)} WHERE {where}"
    )
    if req.point_limit:
        partition = f"PARTITION BY {', '.join(groups)} " if groups else ""
        rows_sql = (
            f"SELECT * FROM (SELECT *, DENSE_RANK() OVER ({partition}ORDER BY __time DESC) "
            f"AS __rank FROM ({rows_sql}) AS __rows) AS __ranked "
            f"WHERE __rank <= {req.point_limit}"
        )
    sql = (
        f"SELECT {keys}, min(__time) AS __first, max(__time) AS __last "
        f"FROM ({rows_sql}) AS __recent GROUP BY {keys} LIMIT {_MAX_TAG_SETS + 1}"
    )
    try:
        rows = _run_query(influxdb3_local, sql, params, req.source_database)
    except Exception as exc:
        raise ForecastError("bad_request", f"cannot read the series: {exc}") from exc
    if len(rows) > _MAX_TAG_SETS:
        raise ForecastError(
            "bad_request",
            f"the rows come from more than {_MAX_TAG_SETS} tag sets; narrow them with "
            f"group_by or tag_filter, or set sampling_interval",
        )

    spans: dict[tuple, list] = {}  # group -> [(first, last, tag values)]
    for row in rows:
        group = tuple(row.get(f"__g{i}") for i in range(len(req.group_by)))
        tag_values = tuple(row.get(f"__o{i}") for i in range(len(others)))
        spans.setdefault(group, []).append(
            (_to_ns(row["__first"]) or 0, _to_ns(row["__last"]) or 0, tag_values)
        )
    for group, tag_sets in spans.items():
        latest = None  # the tag set that ends last so far
        for span in sorted(tag_sets, key=lambda span: span[0]):
            if latest and span[0] < latest[1]:
                differ = [tag for tag, a, b in zip(others, span[2], latest[2]) if a != b]
                series = f"the series {dict(zip(req.group_by, group))}" if req.group_by else "the series"
                raise ForecastError(
                    "bad_request",
                    f"rows of {series} come from several tag sets writing at the same time "
                    f"(they differ in {', '.join(differ)}); add those tags to group_by, pin "
                    f"them with tag_filter, or set sampling_interval to forecast their mean",
                )
            if latest is None or span[1] > latest[1]:
                latest = span


def _data_sql(req: ForecastRequest, where: str, limit: int) -> tuple[str, bool]:
    """The history query, at most limit points per series; the flag says rows come newest first.

    Rows of a series sharing a timestamp, or a sampling bucket, are averaged.
    """
    fields = [req.field, *req.covariate_fields]
    groups = [f"{_quote_ident(g)} AS __g{i}" for i, g in enumerate(req.group_by)]
    table = _quote_ident(req.source_measurement)
    moment = "time"
    if req.sampling_ns:
        moment = f"date_bin(INTERVAL '{req.sampling_ns // 10**9} seconds', time)"
    values = [f"avg({_quote_ident(f)}) AS __f{i}" for i, f in enumerate(fields)]
    select = [f"{moment} AS __t", *groups, *values]
    positions = ", ".join(str(i + 1) for i in range(1 + len(groups)))
    sql = f"SELECT {', '.join(select)} FROM {table} WHERE {where} GROUP BY {positions}"

    if not req.group_by:
        return f"{sql} ORDER BY __t DESC LIMIT {limit}", True
    partition = ", ".join(f"__g{i}" for i in range(len(req.group_by)))
    ranked = (
        f"SELECT *, ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY __t DESC) "
        f"AS __rn FROM ({sql}) AS __history"
    )
    return (
        f"SELECT * FROM ({ranked}) AS __ranked WHERE __rn <= {limit} ORDER BY __t",
        False,
    )


def _measurement_plan(influxdb3_local, req: ForecastRequest) -> tuple:
    """Mode A checks that need no model: the schema, the filters, the series cap, mixed series.

    Returns:
        (WHERE clause, its parameters, series keys from _series_keys, series in all).
    """
    tags = _measurement_tags(influxdb3_local, req)
    params: dict = {}
    where = _where(req, params)
    keys, total = _series_keys(influxdb3_local, req, tags, where, params)
    if len(keys) < total:
        # series_limit left series out: they are neither checked nor read.
        where = f"{where} AND {_chosen_series(req, keys, params)}"
    if not req.sampling_ns and any(rows for _, _, rows in keys):
        # With sampling_interval, a mixed series is the mean per bucket the request asks for.
        _refuse_mixed_series(influxdb3_local, req, tags, where, params)
    return where, params, keys, total


def _read_measurement(influxdb3_local, req: ForecastRequest, plan: tuple, limit: int) -> list[Series]:
    """Mode A: one series per group_by combination, or one in all."""
    where, params, keys, _ = plan
    sql, newest_first = _data_sql(req, where, limit)
    try:
        rows = _run_query(influxdb3_local, sql, params, req.source_database)
    except Exception as exc:
        raise ForecastError("internal", f"history query failed: {exc}") from exc
    if newest_first:
        rows = list(reversed(rows))

    by_key = {group: Series(field=req.field, tags=series_tags) for group, series_tags, _ in keys}
    covariate_values = {group: [[] for _ in req.covariate_fields] for group in by_key}
    for row in rows:
        group = tuple(row.get(f"__g{i}") for i in range(len(req.group_by)))
        series = by_key.get(group)
        value = row.get("__f0")
        moment = _to_ns(row.get("__t"))
        if series is None or value is None or moment is None:
            continue
        series.times.append(moment)
        series.values.append(float(value))
        for j, column in enumerate(covariate_values[group]):
            raw = row.get(f"__f{j + 1}")
            column.append(float(raw) if raw is not None else None)

    for group, series in by_key.items():
        series.covariates = list(zip(req.covariate_fields, covariate_values[group]))
        _drop_unfinished_bucket(series, req)
    return list(by_key.values())


# EXPLAIN names each scanned table unquoted, then its attributes:
# "TableScan: cpu load projection=[...], full_filters=[...]".
_TABLE_SCAN = re.compile(
    r"TableScan: (.+?)(?= projection=\[|, (?:partial_filters|full_filters|unsupported_filters|fetch)=|$)",
    re.MULTILINE,
)


def _query_measurements(influxdb3_local, req: ForecastRequest) -> list[str]:
    """The measurements a query reads, from its logical plan."""
    try:
        rows = _run_query(influxdb3_local, f"EXPLAIN {req.query}", None, req.source_database)
    except Exception as exc:
        raise ForecastError("bad_request", f"the query does not plan: {exc}") from exc
    names = set()
    for row in rows:
        if row.get("plan_type") != "logical_plan":
            continue
        for name in _TABLE_SCAN.findall(str(row.get("plan", ""))):
            for prefix in ("public.iox.", "iox."):
                if name.startswith(prefix):
                    name = name[len(prefix):]
                    break
            names.add(name)
    return sorted(names)


def _windowed_query(query: str, window_ns: int) -> str:
    """The query wrapped in a window filter the server applies.

    UTC compares a time zone aware time (tz()) by instant; the line breaks keep a
    trailing -- comment from swallowing the closing parenthesis.
    """
    body = query.strip().rstrip(";").rstrip()
    return (
        f"SELECT * FROM (\n{body}\n) AS __history WHERE time > "
        f"(now() AT TIME ZONE 'UTC') - INTERVAL '{window_ns // 10**9} seconds'"
    )


def _query_rows(influxdb3_local, req: ForecastRequest, task_id: str) -> list:
    """The query's rows; with window, filtered by the server when the query can be wrapped."""
    if req.window_ns:
        try:
            return _run_query(
                influxdb3_local,
                _windowed_query(req.query, req.window_ns),
                None,
                req.source_database,
            )
        except Exception as exc:
            if "Resources exhausted" in str(exc):
                # Unwrapped, the query would read more and fail the same way.
                raise ForecastError("internal", f"the query failed: {exc}") from exc
            # For example an integer time column; _read_query applies the window then.
            influxdb3_local.warn(
                f"[{task_id}] Window applied in the plugin, the wrapped query failed: {exc}"
            )
    try:
        return _run_query(influxdb3_local, req.query, None, req.source_database)
    except Exception as exc:
        raise ForecastError("internal", f"the query failed: {exc}") from exc


def _read_query(influxdb3_local, req: ForecastRequest, task_id: str) -> tuple[list[Series], int]:
    """Mode B: each key combination × each numeric column is a series.

    Returns:
        The series in the contract's order, at most series_limit of them, and how many
        there are in all.
    """
    rows = _query_rows(influxdb3_local, req, task_id)
    if rows and not any("time" in row for row in rows):
        raise ForecastError(
            "bad_request", "no time column in query result; alias the timestamp AS time"
        )
    # Before the split, so a series with no rows in the history does not exist.
    if req.window_ns:
        # Repeats the server's filter, or applies it when the query could not be wrapped.
        rows = [row for row in rows if (_to_ns(row.get("time")) or 0) >= req.history_start_ns]
    if req.history_end_ns is not None:
        rows = [row for row in rows if (_to_ns(row.get("time")) or 0) < req.history_end_ns]
    if not rows:
        return [], 0
    columns = list(dict.fromkeys(column for row in rows for column in row))

    keys, values = [], []
    for column in columns:
        if column == "time":
            continue
        present = [row.get(column) for row in rows if row.get(column) is not None]
        if not present:
            continue
        (values if all(_numeric(v) for v in present) else keys).append(column)
    if not values:
        raise ForecastError("bad_request", "no numeric column to forecast in query result")
    if req.write_results:
        _refuse_clashing_keys(keys, req.levels, "query column", req.notes_enabled)

    groups: dict[tuple, list] = {}
    for row in rows:
        groups.setdefault(tuple(row.get(k) for k in keys), []).append(row)
    # The contract's order: key values as text, a missing value last, then field name.
    forecasts = sorted(
        ((group, column) for group in groups for column in values),
        key=lambda pair: (tuple((v is None, str(v)) for v in pair[0]), pair[1]),
    )
    total = len(forecasts)
    if req.series_limit:
        forecasts = forecasts[: req.series_limit]
    elif total > req.max_series:
        raise _too_many(req.max_series)

    series_list = []
    for group, column in forecasts:
        series_tags = {k: str(v) for k, v in zip(keys, group) if v not in (None, "")}
        points = sorted(
            (moment, float(row[column]))
            for row in groups[group]
            if row.get(column) is not None
            and (moment := _to_ns(row.get("time"))) is not None
        )
        series = Series(field=column, tags=series_tags)
        series.times = [moment for moment, _ in points]
        series.values = [value for _, value in points]
        if req.sampling_ns:
            _bucket(series, req.sampling_ns)
            _drop_unfinished_bucket(series, req)
        series_list.append(series)
    return series_list, total


def _bucket(series: Series, step_ns: int) -> None:
    """Mean per bucket of step_ns, aligned to the epoch like date_bin."""
    sums: dict[int, list] = {}
    for moment, value in zip(series.times, series.values):
        bucket = moment - moment % step_ns
        total = sums.setdefault(bucket, [0.0, 0])
        total[0] += value
        total[1] += 1
    series.times = sorted(sums)
    series.values = [sums[t][0] / sums[t][1] for t in series.times]


def _drop_unfinished_bucket(series: Series, req: ForecastRequest) -> None:
    """Drop a last sampling bucket that ends after now: it may still be filling.

    The clock is read here, as a model load may have passed since the request was
    resolved. With history_end now, every bucket read has ended.
    """
    if not (req.sampling_ns and series.times):
        return
    if series.times[-1] + req.sampling_ns > _time.time_ns():
        series.times, series.values = series.times[:-1], series.values[:-1]
        series.covariates = [(name, column[:-1]) for name, column in series.covariates]


def _regularize(series: Series, req: ForecastRequest, limit: int) -> None:
    """Lay the series on a regular grid, as Chronos reads points as equally spaced.

    With sampling_interval the cells are its buckets; raw points go to the nearest cell
    of a grid at their spacing (_grid_anchor). Points in one cell are averaged, an empty
    cell is a gap (NaN), and the last limit cells are kept.
    """
    step = req.sampling_ns
    if not series.times:
        series.step_ns = step or FALLBACK_STEP_NS
        return
    cells: dict[int, list] = {}  # cell time -> indices of its points
    if step:
        cells = {moment: [i] for i, moment in enumerate(series.times)}
    else:
        step = _round_step(_median_step_ns(series.times))
        anchor = _grid_anchor(series.times, step)
        for i, moment in enumerate(series.times):
            cell = anchor - (anchor - moment + step // 2) // step * step
            cells.setdefault(cell, []).append(i)
    last = max(cells)
    # Only the last limit cells: sparse data on a fine grid stays bounded.
    grid = range(max(min(cells), last - (limit - 1) * step), last + step, step)
    series.values = [_mean(series.values, cells.get(t, ())) for t in grid]
    series.covariates = [
        (name, [_mean(column, cells.get(t, ())) for t in grid])
        for name, column in series.covariates
    ]
    series.times = list(grid)
    series.step_ns = step


def _mean(column: list, indices) -> float:
    """The mean of a column's values at indices; NaN, a gap, when none is there."""
    present = [column[i] for i in indices if column[i] is not None and not math.isnan(column[i])]
    return sum(present) / len(present) if present else math.nan


def _median_step_ns(times: list) -> int:
    """The median gap between consecutive distinct timestamps."""
    gaps = sorted(b - a for a, b in zip(times, times[1:]) if b > a)
    if not gaps:
        return FALLBACK_STEP_NS
    middle = len(gaps) // 2
    return gaps[middle] if len(gaps) % 2 else (gaps[middle - 1] + gaps[middle]) // 2


# Round units for a raw-point grid: its step is rounded to one about 1% of it,
# its phase to one about 10% (10 ms and 1 s for a 10 s step, 1 h for a week).
_ROUND_UNITS_NS = tuple(
    n * 10**6 for n in (1, 10, 100, 1_000, 10_000, 60_000, 600_000, 3_600_000)
)


def _round_unit(step: int, share: int) -> int:
    """The largest round unit at most step / share, or 1 ns."""
    return max((unit for unit in _ROUND_UNITS_NS if share * unit <= step), default=1)


def _round_step(gap_ns: int) -> int:
    """The median gap rounded to a unit about 1% of it, so jitter does not change it."""
    unit = _round_unit(gap_ns, 100)
    return (gap_ns + unit // 2) // unit * unit


def _grid_anchor(times: list, step: int) -> int:
    """A cell of the raw-point grid, on the rhythm most points keep.

    The last point moved by the median offset of all points, so a stray timestamp
    does not shift the grid; its phase is rounded to about a tenth of the step, so
    jitter does not move the grid between runs.
    """
    last = times[-1]
    half = step // 2
    offsets = sorted((moment - last + half) % step - half for moment in times)
    anchor = last + offsets[len(offsets) // 2]
    unit = _round_unit(step, 10)
    phase = anchor % step
    return anchor - phase + (phase + unit // 2) // unit * unit


# ---------------------------------------------------------------------------
# Inference
# ---------------------------------------------------------------------------


def _level_key(level: float) -> str:
    """0.8 -> '80', 0.975 -> '97.5'."""
    return format((Decimal(str(level)) * 100).normalize(), "f")


def _quantile_plan(pipeline, levels: list) -> tuple[list, dict]:
    """The quantiles to request and the bounds of each level.

    A level outside the quantiles the model was trained on is left out, not
    extrapolated; Chronos-T5 samples, so any level passes.
    """
    trained = getattr(pipeline, "quantiles", None)
    trained = [float(q) for q in trained] if trained is not None else None
    bounds = {}
    for level in levels:
        # Rounded so 0.8 asks for 0.1 rather than 0.09999999999999998.
        low, high = round((1 - level) / 2, 6), round((1 + level) / 2, 6)
        if trained and (low < min(trained) - 1e-9 or high > max(trained) + 1e-9):
            continue
        bounds[level] = (low, high)
    quantiles = sorted({0.5, *(q for pair in bounds.values() for q in pair)})
    return quantiles, bounds


def _model_input(series: Series, req: ForecastRequest):
    """The model's input for a series: its values, with its covariates for Chronos-2."""
    target = torch.tensor(series.values, dtype=torch.float32)
    if not req.covariate_fields:
        return target
    # A gap stays NaN, which Chronos-2 masks; an all-missing covariate is kept, as
    # Chronos-2 needs the same covariates in every input.
    covariates = {
        name: torch.tensor(column, dtype=torch.float32) for name, column in series.covariates
    }
    return {"target": target, "past_covariates": covariates}


def _predict(pipeline, inputs: list, horizon: int, quantiles: list) -> tuple[list, float]:
    """One predict_quantiles call for every series.

    Returns:
        Per input, a [horizon][len(quantiles)] list, and the milliseconds spent.
    """
    # Chronos-3 forecasts each series on its own, never learning across the batch.
    extra = {"cross_learning": False} if isinstance(pipeline, Chronos3Pipeline) else {}
    with _inference_lock(pipeline):
        t0 = _time.time()
        output, _ = pipeline.predict_quantiles(
            inputs=inputs, prediction_length=horizon, quantile_levels=quantiles, **extra
        )
        inference_ms = (_time.time() - t0) * 1000
    if isinstance(output, list):
        # Chronos-2 and Chronos-3: one (variates, horizon, quantiles) tensor per input; the
        # forecast field is the first variate.
        matrices = [tensor[0] if tensor.dim() == 3 else tensor for tensor in output]
    else:
        matrices = [output[i] for i in range(output.shape[0])]
    # Quantile heads can cross; sorted per step, a lower bound never exceeds the forecast.
    return [matrix.sort(dim=-1).values.tolist() for matrix in matrices], inference_ms


def _predict_noted(
    pipeline, encoder, items: list[tuple[Series, tuple[Statement, ...]]], length: int, quantiles: list
) -> tuple[list, float]:
    """Forecast series with notes through predict_df, one call per grid step, as it takes one freq.

    Args:
        pipeline: A Chronos3Pipeline whose text_encoder is encoder.
        encoder: The shared notes model, from _text_encoder.
        items: Each series with its statements.
        length: Steps to forecast.
        quantiles: The quantile levels, ascending.

    Returns:
        Per item, in order, a [length][len(quantiles)] list with each row sorted, and the
        milliseconds spent.
    """
    matrices: list = [None] * len(items)
    inference_ms = 0.0
    by_step: dict[int, list[int]] = {}
    for i, (series, _) in enumerate(items):
        by_step.setdefault(series.step_ns, []).append(i)
    columns = [str(q) for q in quantiles]
    for step_ns, indices in by_step.items():
        freq = pd.tseries.frequencies.to_offset(pd.Timedelta(step_ns, "ns")).freqstr
        frames, texts = [], {}
        for i in indices:
            series, statements = items[i]
            # Zero-padded, so the ids sort as text in the order of items.
            item_id = f"{i:06d}"
            frame = {
                "item_id": item_id,
                "timestamp": pd.to_datetime(series.times, unit="ns"),
                "target": series.values,
            }
            # In name order, as predict_quantiles stacks a dict of covariates; a gap is NaN.
            for j, (_, column) in enumerate(sorted(series.covariates, key=lambda pair: pair[0])):
                frame[f"__cov{j}"] = np.asarray(column, dtype=float)
            frames.append(pd.DataFrame(frame))
            texts[item_id] = ItemTranslation(
                cutoff=pd.Timestamp(series.times[-1], unit="ns"), statements=tuple(statements)
            )
        notes = ForecastTexts(freq, length, pipeline.model.text_config.text_version, items=texts)
        # The model's lock first, then the shared encoder's, always in this order.
        with _inference_lock(pipeline), _inference_lock(encoder):
            t0 = _time.time()
            output = pipeline.predict_df(
                pd.concat(frames, ignore_index=True),
                prediction_length=length,
                quantile_levels=quantiles,
                freq=freq,
                text=notes,
                cross_learning=False,
            )
            inference_ms += (_time.time() - t0) * 1000
        for i in indices:
            rows = output.loc[output["item_id"] == f"{i:06d}", columns].to_numpy(dtype=float)
            # Quantile heads can cross: sorted per step, as in _predict.
            matrices[i] = np.sort(rows, axis=1).tolist()
    return matrices, inference_ms


def _finite(value) -> float | None:
    return value if value is not None and math.isfinite(value) else None


# ---------------------------------------------------------------------------
# A forecast run
# ---------------------------------------------------------------------------


def _split_backtest(series: Series, limit: int, held_out: int) -> tuple[Series, list]:
    """Hold out the last cells of a series for the backtest, and keep limit cells for the forecast.

    Returns:
        The backtest's input, the limit cells before the held-out ones, and the
        held-out values (NaN for a gap).
    """
    cut = slice(-limit - held_out, -held_out)
    check = Series(
        field=series.field,
        tags=series.tags,
        times=series.times[cut],
        values=series.values[cut],
        covariates=[(name, column[cut]) for name, column in series.covariates],
        step_ns=series.step_ns,
    )
    check.observed = sum(1 for value in check.values if not math.isnan(value))
    actual = series.values[-held_out:]
    series.times, series.values = series.times[-limit:], series.values[-limit:]
    series.covariates = [(name, column[-limit:]) for name, column in series.covariates]
    return check, actual


def _backtest_result(matrix: list, actual: list, level_columns: list, median: int) -> dict:
    """The backtest forecast against the held-out values: the share inside each level, and the MAE."""
    pairs = [(row, value) for row, value in zip(matrix, actual) if not math.isnan(value)]
    coverage = {
        key: sum(1 for row, value in pairs if row[indices[0]] <= value <= row[indices[1]])
        / len(pairs)
        if indices
        else None
        for key, _, _, indices in level_columns
    }
    mae = sum(abs(row[median] - value) for row, value in pairs) / len(pairs)
    return {"points": len(pairs), "coverage": coverage, "mae": _finite(mae)}


def _forecast_lines(req, series, points, source, run_time, points_read, row_columns, notes):
    """The stored rows of one forecast, one per point; notes, the applied notes, is written unless None."""
    target = req.target_measurement or f"_forecasts.{source}"
    last = series.times[-1]
    lines = []
    for step, point in enumerate(points, start=1):
        line = LineBuilder(target).tag("field", series.field).tag("model", req.model)
        if source:
            line = line.tag("source_measurement", source)
        if req.forecast_id:
            line = line.tag("forecast_id", req.forecast_id)
        for tag, value in series.tags.items():
            # A series tag named like a row column is left out; such series keys were refused.
            if tag not in row_columns and value:
                line = line.tag(tag, value)
        if point["forecast"] is not None:
            line = line.float64_field("forecast", point["forecast"])
        for key, value in point.items():
            if key.startswith(("lower_", "upper_")) and value is not None:
                line = line.float64_field(key, value)
        line = (
            line.int64_field("step", step)
            .int64_field("points_read", points_read)
            .string_field("run_time", run_time)
        )
        if notes is not None:
            line = line.int64_field("notes", notes)
        lines.append(line.time_ns(last + step * series.step_ns))
    return lines


def _write(influxdb3_local, req: ForecastRequest, lines: list, task_id: str) -> None:
    if not lines:
        return
    try:
        write_data(influxdb3_local, lines, no_sync=True, database=req.target_database, retries=0)
    except Exception as exc:
        raise ForecastError("internal", f"forecast computed but the write failed: {exc}") from exc
    influxdb3_local.info(f"[{task_id}] Wrote {len(lines)} forecast rows")


def _history_limit(pipeline, req: ForecastRequest) -> int:
    """Points read per series: point_limit, never more than the model's context."""
    context = getattr(pipeline, "model_context_length", None) or FALLBACK_CONTEXT
    return min(req.point_limit, context) if req.point_limit else context


def _pipeline_for(influxdb3_local, req: ForecastRequest, task_id: str):
    """The loaded model, checked for the request's covariates."""
    try:
        pipeline = _load_model(req.model, influxdb3_local, task_id)
    except Exception as exc:
        raise ForecastError(
            "model_unavailable", f"cannot load model {req.model!r}: {exc}"
        ) from exc
    # Only Chronos-2 and Chronos-3 take covariates; the loaded class tells, whatever the model's name.
    if req.covariate_fields and not isinstance(pipeline, (Chronos2Pipeline, Chronos3Pipeline)):
        raise ForecastError(
            "bad_request",
            f"covariate_fields requires a Chronos-2 or Chronos-3 model, got {req.model!r}",
        )
    return pipeline


def _too_few_message(req: ForecastRequest, observed: int) -> str:
    message = f"need >= {MIN_POINTS} points, got {observed}"
    if req.window_ns:
        message += f" in the last {_duration_text(req.window_ns)}"
        if req.default_window and req.sampling_ns:
            message += "; set window, raise point_limit or shorten sampling_interval"
        elif req.default_window:
            message += "; set window or sampling_interval"
        elif req.sampling_ns:
            # A window set by hand may hold too few whole buckets, whatever the data.
            end = req.history_end_ns
            if end is None:
                end = _time.time_ns() - _time.time_ns() % req.sampling_ns
            whole = max(0, (end - req.history_start_ns) // req.sampling_ns)
            if whole < MIN_POINTS:
                message += (
                    f"; the window fits {whole} whole {_duration_text(req.sampling_ns)} "
                    f"bucket{'s' if whole != 1 else ''}"
                )
    return message


# A run's notes, by id of each series: its SeriesNotes and the statements of its forecast and
# backtest inputs; the run warnings and the issues behind them; the notes model, or None.
NotesRun = namedtuple("NotesRun", "per_series statements check_statements warnings issues encoder")


def _without_text_reason(
    req: ForecastRequest, pipeline, longest: int, length: int
) -> tuple[str, str] | None:
    """Why the model cannot take notes in this run, as a code and a text, or None.

    Args:
        req: The request.
        pipeline: The loaded model.
        longest: The longest forecast horizon of the run's series.
        length: Steps of the model call; more than longest when backtest_points is.
    """
    if not isinstance(pipeline, Chronos3Pipeline) or pipeline.text_encoder is None:
        return "model_not_supported", f"notes need a Chronos-3 model, got {req.model!r}"
    native = pipeline.model_prediction_length
    if longest > native:
        return "horizon_too_long", f"notes need a horizon of at most {native} points, got {longest}"
    if length > native:
        reason = f"notes need a model call of at most {native} points; backtest_points makes it {length}"
        return "horizon_too_long", reason
    return None


def _distinct_statements(applied: list[tuple[Note, Statement]]) -> tuple[Statement, ...]:
    """The statements of applied notes, each once by identity, in order of first appearance.

    The peak and trough of one cycle period share a statement, which the model reads once.
    """
    by_identity: dict[int, Statement] = {}
    for _, statement in applied:
        by_identity.setdefault(id(statement), statement)
    return tuple(by_identity.values())


def _backtest_statements(
    req: ForecastRequest, ready: list, checks: dict, per_series: dict, source: str | None
) -> dict[int, tuple[Statement, ...]]:
    """The statements of each backtest input, built again from its cut from the applied notes only.

    A backtest forecasts backtest_points steps, so a note past them does not apply.

    Returns:
        By id of the series, the statements of its backtest input, for inputs that have any.
    """
    found = {}
    for series in ready:
        applied = per_series[id(series)].applied
        if id(series) not in checks or not applied:
            continue
        check = checks[id(series)][0]
        # As table notes: one that does not hold at the cut is left out of the backtest, silently.
        notes = [dataclasses.replace(note, origin="table") for note, _ in applied]
        ctx = _series_context(check.values, check.times, check.step_ns, req.backtest_points)
        held = _series_notes(notes, check, source, req, ctx).applied
        if held:
            found[id(series)] = _distinct_statements(held)
    return found


def _plan_notes(
    influxdb3_local,
    req: ForecastRequest,
    pipeline,
    ready: list,
    checks: dict,
    horizons: dict,
    length: int,
    source: str | None,
    task_id: str,
) -> NotesRun:
    """Read the run's notes, turn them into each input's statements and load the notes model.

    Table notes the run cannot use are left out with a reason; run warnings and invalid
    table notes are logged, at most MAX_INVALID_NOTE_LINES invalid notes one by one. A
    series' notes are measured against its own horizon, which may be shorter than the model call.

    Args:
        influxdb3_local: The runtime client.
        req: The request, with notes enabled.
        pipeline: The loaded model.
        ready: The series to forecast, as the model reads them.
        checks: Backtest inputs by id of their series, from _split_backtest.
        horizons: Forecast points of each series, by id.
        length: Steps of the model call: the longest horizon, or backtest_points when longer.
        source: The series' table; in query mode the query's only table, or None.
        task_id: Prefix of the log lines.

    Returns:
        By id of each series: its notes, and the statements of its forecast and backtest
        inputs that have any; the run warnings and issues, every invalid table note among the
        issues; the notes model, when some input has statements.

    Raises:
        ForecastError: bad_request for body notes the model cannot take or that break a rule;
            model_unavailable when the notes model does not load and a body note applies.
    """
    issues: list[NotesIssue] = []
    invalid_issues: list[NotesIssue] = []
    per_series: dict[int, SeriesNotes] = {}
    without_text = _without_text_reason(req, pipeline, max(horizons.values()), length)
    if without_text:
        code, reason = without_text
        if req.body_notes:
            raise ForecastError("bad_request", reason)
        issues.append(NotesIssue(code, f"{reason}; forecasting without notes", None))
    else:
        span_end_ns = max(series.times[-1] + horizons[id(series)] * series.step_ns for series in ready)
        table = _read_table_notes(influxdb3_local, req, span_end_ns)
        issues += table.issues
        invalid_issues = [
            NotesIssue("invalid_note", f"note {row.label} in {req.notes_table!r}: {row.reason}", row.identity)
            for row in table.invalid
        ]
        candidates = _overlay(table.notes, list(req.body_notes))
        if candidates:
            for series in ready:
                ctx = _series_context(series.values, series.times, series.step_ns, horizons[id(series)])
                per_series[id(series)] = _series_notes(candidates, series, source, req, ctx)
        # Every series counts the same notes, so the count is reported once.
        unknown = max((notes.unknown_database for notes in per_series.values()), default=0)
        if unknown:
            message = f"{unknown} notes name a source_database; set source_database so the plugin can match them"
            issues.append(NotesIssue("source_database_missing", message, None))

    statements = {key: _distinct_statements(notes.applied) for key, notes in per_series.items() if notes.applied}
    check_statements, encoder = {}, None
    if statements:
        try:
            encoder = _text_encoder(pipeline, influxdb3_local, task_id)
        except ForecastError as exc:
            if any(note.origin == "body" for notes in per_series.values() for note, _ in notes.applied):
                raise
            code = "notes_model_failed"
            issues.append(NotesIssue(code, f"{exc.message}; forecasting without notes", None))
            per_series = {
                key: notes._replace(
                    applied=[],
                    skipped=notes.skipped + [SkippedNote(note, code, exc.message) for note, _ in notes.applied],
                )
                for key, notes in per_series.items()
            }
            statements = {}
        else:
            check_statements = _backtest_statements(req, ready, checks, per_series, source)

    invalid_data = [
        f"note {note.label()} for {series.field} {series.tags}: {why}"
        for series in ready
        if id(series) in per_series
        for note, _, why in per_series[id(series)].invalid
    ]
    warnings = [issue.message for issue in issues]
    invalid_rows = [issue.message for issue in invalid_issues]
    for text in warnings + _capped_invalid(invalid_rows + invalid_data, req.notes_table):
        influxdb3_local.warn(f"[{task_id}] notes: {text}")
    warnings += _capped_invalid(invalid_rows, req.notes_table)
    return NotesRun(per_series, statements, check_statements, warnings, issues + invalid_issues, encoder)


def _notes_result(notes: SeriesNotes | None) -> dict:
    """A series' notes as the response reports them: the applied, and the skipped with their reasons."""
    if notes is None:
        return {"applied": [], "skipped": []}
    return {
        "applied": [{**note.label(), "note": note.identity()} for note, _ in notes.applied],
        "skipped": [
            {**note.label(), "reason": why, "code": code, "note": note.identity()}
            for note, code, why in notes.invalid + notes.skipped
        ],
    }


def _run_forecast(influxdb3_local, req: ForecastRequest, task_id: str) -> dict:
    """Read, forecast, optionally write, and return the response of §4."""
    response = {
        "status": "ok",
        "model": req.model,
        "levels": req.levels,
        "series_total": 0,
        "results": [],
    }
    # Checks, and reading a query, need no model and come first, so a bad request loads nothing.
    plan = None
    if req.query:
        # EXPLAIN also without a write: a query that does not plan is a bad request,
        # while one that fails while running is an internal error.
        sources = _query_measurements(influxdb3_local, req)
        source = sources[0] if len(sources) == 1 else None
        if req.write_results and source is None and not req.target_measurement:
            raise ForecastError(
                "bad_request",
                f"the query reads {len(sources)} measurements {sources}; set "
                f"target_measurement",
            )
        series_list, total = _read_query(influxdb3_local, req, task_id)
        kept = len(series_list)
        enough = any(len(series.times) >= MIN_POINTS for series in series_list)
    else:
        source = req.source_measurement
        plan = _measurement_plan(influxdb3_local, req)
        kept, total = len(plan[2]), plan[3]
        enough = any(rows >= MIN_POINTS for _, _, rows in plan[2])
    response["series_total"] = total
    if not kept:
        influxdb3_local.info(f"[{task_id}] No history matches; nothing to forecast")
        return response
    if kept < total:
        influxdb3_local.info(
            f"[{task_id}] series_limit={req.series_limit} keeps {kept} of {total} forecasts"
        )

    # The model loads only when some series can be forecast; the row counts above
    # usually tell, else the read history does (rows may arrive between the two).
    pipeline = _pipeline_for(influxdb3_local, req, task_id) if enough else None
    limit = _history_limit(pipeline, req) if pipeline else req.point_limit or FALLBACK_CONTEXT
    held_out = req.backtest_points or 0
    if not req.query:
        # At most limit points per series, plus the backtest's held-out ones; with
        # sampling_interval one bucket more, as a last one still filling is dropped.
        read = limit + held_out + (1 if req.sampling_ns else 0)
        series_list = _read_measurement(influxdb3_local, req, plan, read)

    for series in series_list:
        _regularize(series, req, limit + held_out)
    if pipeline is None and any(
        sum(1 for value in series.values if not math.isnan(value)) >= MIN_POINTS
        for series in series_list
    ):
        pipeline = _pipeline_for(influxdb3_local, req, task_id)
        limit = _history_limit(pipeline, req)
        for series in series_list:
            # Keep what the model reads: its context may be shorter than the fallback.
            _regularize(series, req, limit + held_out)

    ready, checks = [], {}
    for series in series_list:
        check = _split_backtest(series, limit, held_out) if held_out else None
        series.observed = sum(1 for value in series.values if not math.isnan(value))
        if series.observed < MIN_POINTS:
            series.error = _too_few_message(req, series.observed)
            continue
        ready.append(series)
        # The backtest needs MIN_POINTS before the cut and a measured point after it.
        if check and check[0].observed >= MIN_POINTS and any(not math.isnan(v) for v in check[1]):
            checks[id(series)] = check
        for name, column in series.covariates:
            if all(math.isnan(value) for value in column):
                influxdb3_local.warn(
                    f"[{task_id}] Covariate {name!r} has no data for {series.tags}; "
                    f"passed as missing"
                )

    outputs, backtests, notes = {}, {}, None
    if ready:
        quantiles, bounds = _quantile_plan(pipeline, req.levels)
        horizons = {id(series): _horizon_points(req, series.step_ns) for series in ready}
        longest = max(horizons.values())
        _check_horizon(req, longest)
        checked = [series for series in ready if id(series) in checks]
        length = max(longest, held_out) if checked else longest
        native = getattr(pipeline, "model_prediction_length", None)
        if native and length > native:
            influxdb3_local.warn(
                f"[{task_id}] {length} forecast points are past the model's native "
                f"{native}; they are extended autoregressively, at lower quality"
            )
        if req.notes_enabled:
            notes = _plan_notes(influxdb3_local, req, pipeline, ready, checks, horizons, length, source, task_id)
        statements = notes.statements if notes else {}
        check_statements = notes.check_statements if notes else {}
        # The forecasts first, then the backtests, each with its statements: inputs with
        # statements go to one noted call, the others to one plain call.
        entries = [(series, statements.get(id(series), ())) for series in ready]
        entries += [(checks[id(series)][0], check_statements.get(id(series), ())) for series in checked]
        plain = [i for i, entry in enumerate(entries) if not entry[1]]
        noted = [i for i, entry in enumerate(entries) if entry[1]]
        inputs = [_model_input(entries[i][0], req) for i in plain]
        matrices, inference_ms = [None] * len(entries), 0.0
        try:
            if plain:
                found, spent = _predict(pipeline, inputs, length, quantiles)
                inference_ms += spent
                for i, matrix in zip(plain, found):
                    matrices[i] = matrix
            if noted:
                found, spent = _predict_noted(
                    pipeline, notes.encoder, [entries[i] for i in noted], length, quantiles
                )
                inference_ms += spent
                for i, matrix in zip(noted, found):
                    matrices[i] = matrix
        except Exception as exc:
            raise ForecastError("internal", f"inference failed: {exc}") from exc
        influxdb3_local.info(
            f"[{task_id}] Forecast {len(ready)} series"
            f"{f', {len(checked)} with a backtest,' if checked else ''} in {inference_ms:.0f}ms"
        )
        median = quantiles.index(0.5)
        # Per level, once per request: its keys and the indices of its bounds.
        level_columns = []
        for level in req.levels:
            key, pair = _level_key(level), bounds.get(level)
            indices = (quantiles.index(pair[0]), quantiles.index(pair[1])) if pair else None
            level_columns.append((key, f"lower_{key}", f"upper_{key}", indices))
        now_ns = _time.time_ns()
        for series, matrix in zip(ready, matrices):
            last = series.times[-1]
            if last + horizons[id(series)] * series.step_ns < now_ns:
                influxdb3_local.warn(
                    f"[{task_id}] {series.field} {series.tags}: the history ends at "
                    f"{datetime.fromtimestamp(last // 10**9, timezone.utc):%Y-%m-%dT%H:%M:%SZ}, "
                    f"so the whole forecast lies in the past"
                )
            points = []
            for step in range(horizons[id(series)]):
                row = matrix[step]
                point = {
                    "timestamp": (last + (step + 1) * series.step_ns) // 10**6,
                    "forecast": _finite(row[median]),
                }
                for _, lower, upper, indices in level_columns:
                    point[lower] = _finite(row[indices[0]]) if indices else None
                    point[upper] = _finite(row[indices[1]]) if indices else None
                points.append(point)
            outputs[id(series)] = points
        for series, matrix in zip(checked, matrices[len(ready):]):
            backtests[id(series)] = _backtest_result(
                matrix, checks[id(series)][1], level_columns, median
            )

    run_time = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    row_columns = _forecast_row_columns(req.levels, req.notes_enabled)
    lines = []
    for series in series_list:
        result = {"field": series.field, "tags": series.tags}
        if id(series) not in outputs:
            result.update(
                {"status": "error", "code": "too_few_points", "message": series.error}
            )
            response["results"].append(result)
            continue
        points = outputs[id(series)]
        result.update(
            {
                "points_read": series.observed,
                "step_ms": series.step_ns // 10**6,
                "forecast": points,
            }
        )
        if req.backtest_points:
            # None when the series is too short for a backtest.
            result["backtest"] = backtests.get(id(series))
        applied = None
        if req.notes_enabled:
            result["notes"] = _notes_result(notes.per_series.get(id(series)))
            applied = len(result["notes"]["applied"])
        response["results"].append(result)
        if req.write_results:
            try:
                lines.extend(
                    _forecast_lines(
                        req, series, points, source, run_time, series.observed, row_columns, applied
                    )
                )
            except Exception as exc:
                # LineBuilder refuses some names, e.g. one with a space.
                raise ForecastError(
                    "internal", f"forecast computed but its rows cannot be built: {exc}"
                ) from exc
    if notes and notes.warnings:
        response["notes_warnings"] = notes.warnings
        response["notes_issues"] = [issue._asdict() for issue in notes.issues]

    if req.write_results:
        _write(influxdb3_local, req, lines, task_id)
    return response


def _error_body(exc: ForecastError) -> dict:
    return {"status": "error", "code": exc.code, "message": exc.message}


# The plugin's requirements.txt.
REQUIRED_PACKAGES = ("chronos-forecasting>=3.0.0,<4", "torch>=2.7,<3", "influxdata-plugin-utils>=0.5.0,<1")


def _process_start() -> float:
    """When the InfluxDB process started, in epoch seconds; readable on Linux only."""
    with open("/proc/self/stat") as file:
        # The process name, in parentheses, may hold spaces; field 22 is the start in ticks since boot.
        ticks = int(file.read().rpartition(")")[2].split()[19])
    with open("/proc/stat") as file:
        boot = next(int(line.split()[1]) for line in file if line.startswith("btime "))
    return boot + ticks / os.sysconf("SC_CLK_TCK")


def _restarted_since_install() -> bool:
    """Whether InfluxDB started after the newest package was installed; False when that is unknown."""
    try:
        packages = Path(importlib.metadata.distribution("chronos-forecasting").locate_file(""))
        # ctime: unlike mtime, copying an environment does not preserve it.
        installed = max(info.stat().st_ctime for info in packages.glob("*.dist-info"))
        # A start in the future is a misread clock, as in containers that report their own boot time.
        return installed < _process_start() <= _time.time()
    except Exception:
        return False


def _packages_error() -> ForecastError | None:
    """Why the plugin's packages failed to import and what to do, or None when they imported."""
    if PACKAGES_ERROR is None:
        return None
    try:
        installed = importlib.metadata.version("chronos-forecasting")
    except importlib.metadata.PackageNotFoundError:
        installed = None
    if installed and installed.split(".")[0] == "3":
        code = "packages_broken" if _restarted_since_install() else "restart_needed"
        hint = (
            f"chronos-forecasting {installed} is installed: restart InfluxDB "
            "if packages were installed or upgraded while it was running"
        )
    else:
        code = "packages_missing"
        hint = "install " + " ".join(f'"{package}"' for package in REQUIRED_PACKAGES) + " and restart InfluxDB"
    return ForecastError(code, f"{type(PACKAGES_ERROR).__name__}: {PACKAGES_ERROR}; {hint}")


# ===========================================================================
# Entry point: HTTP trigger
# ===========================================================================


# Notes one request body may carry.
MAX_BODY_NOTES = 100


def _body_notes(raw) -> tuple:
    """The notes of a request body, each validated; one breaking a rule, or too many, refuses the request."""
    if not _given(raw):
        return ()
    if not isinstance(raw, list) or not all(isinstance(item, dict) for item in raw):
        raise ForecastError("bad_request", "notes must be a list of objects")
    if len(raw) > MAX_BODY_NOTES:
        raise ForecastError(
            "bad_request", f"notes: {len(raw)} notes, more than the {MAX_BODY_NOTES} a request may carry"
        )
    notes: list = []
    first_index: dict[tuple, int] = {}
    for index, item in enumerate(raw):
        try:
            note = _parse_note(item, "body")
        except NoteInvalid as exc:
            raise ForecastError("bad_request", f"notes[{index}]: {exc}") from exc
        earlier = first_index.setdefault(note.key, index)
        if earlier != index:
            raise ForecastError("bad_request", f"notes[{index}] repeats the key of notes[{earlier}] (twice)")
        notes.append(note)
    return tuple(notes)


def process_request(
    influxdb3_local, query_parameters, request_headers, request_body, args=None
):
    """On-demand forecast of a measurement field or of a query result.

    Args:
        influxdb3_local: Processing engine API handle for queries, writes, and logging.
        query_parameters: URL query parameters; any request key may be set here.
        request_headers: HTTP headers; a key is also read from
            X-Influxdb3-Chronos-Forecasting-<key>.
        request_body: JSON object with the request keys.
        args: Trigger arguments, used as defaults for the request.

    Returns:
        The response body and its HTTP status: 200 with the forecast, or the
        status of the error code.
    """
    task_id = str(uuid.uuid4())[:8]
    packages_error = _packages_error()
    if packages_error:
        influxdb3_local.error(f"[{task_id}] {packages_error.code}: {packages_error.message}")
        return _error_body(packages_error), HTTP_STATUS[packages_error.code]
    try:
        _refuse_unknown_headers(request_headers)
        try:
            body = parse_json_body(request_body, BODY_KEYS)
            body_notes = _body_notes(body.pop("notes", None))
            cfg = _load_settings(
                args,
                SETTING_NAMES,
                (
                    body,
                    parse_request_headers(request_headers, HEADER_KEYS),
                    parse_query_parameters(query_parameters, REQUEST_KEYS),
                ),
            )
        except ValueError as exc:
            raise ForecastError("bad_request", str(exc)) from exc
        req = _resolve(cfg, scheduled=False, body_notes=body_notes)
        influxdb3_local.info(
            f"[{task_id}] Forecast request: "
            f"{'query' if req.query else f'{req.source_measurement}.{req.field}'}, "
            f"model={req.model}"
        )
        return _run_forecast(influxdb3_local, req, task_id), 200
    except ForecastError as exc:
        log = influxdb3_local.warn if exc.code == "bad_request" else influxdb3_local.error
        log(f"[{task_id}] {exc.code}: {exc.message}")
        return _error_body(exc), HTTP_STATUS[exc.code]
    except Exception as exc:
        influxdb3_local.error(f"[{task_id}] internal: {exc}")
        return {"status": "error", "code": "internal", "message": str(exc)}, 500


# ===========================================================================
# Entry point: Scheduled trigger
# ===========================================================================


def process_scheduled_call(
    influxdb3_local, call_time: datetime, args: dict | None = None
):
    """Scheduled forecast, written to target_measurement on every run.

    Args:
        influxdb3_local: Processing engine API handle for queries, writes, and logging.
        call_time: When the trigger fired.
        args: Trigger arguments; config_file_path points at a TOML file whose
            keys override them.

    Returns:
        None. Errors go to the plugin log with their code.
    """
    task_id = str(uuid.uuid4())[:8]
    packages_error = _packages_error()
    if packages_error:
        influxdb3_local.error(f"[{task_id}] {packages_error.code}: {packages_error.message}")
        return None
    try:
        try:
            cfg = _load_settings(args, SCHEDULED_NAMES)
        except ValueError as exc:
            raise ForecastError("bad_request", str(exc)) from exc
        req = _resolve(cfg, scheduled=True)
        response = _run_forecast(influxdb3_local, req, task_id)
        for result in response["results"]:
            if result.get("status") == "error":
                influxdb3_local.warn(
                    f"[{task_id}] {result['code']} for {result['field']} "
                    f"{result['tags']}: {result['message']}"
                )
    except ForecastError as exc:
        influxdb3_local.error(f"[{task_id}] {exc.code}: {exc.message}")
    except Exception as exc:
        influxdb3_local.error(f"[{task_id}] internal: {exc}")
    return None
