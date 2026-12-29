"""
{
    "plugin_type": ["scheduled"],
    "scheduled_args_config": [
        {
            "name": "waveforms",
            "example": "constant:value=30 sine:frequency=0.005:amplitude=10 noise:stddev=0.5",
            "description": "Waveforms summed into the value. Accepts the compact form (space-separated type[:param=value]... tokens, no commas), a JSON array of objects, or a TOML array of tables. At least one waveform; types: constant, sine, square, triangle, sawtooth, noise, spike. The largest possible sum of the waveforms must be finite (per waveform: constant |value|; sine, square, triangle, sawtooth |offset|+|amplitude|; noise |mean|+40*stddev; spike the largest of |min_amplitude|, |max_amplitude| and their difference). A seeded noise or spike depends on the waveform's position in the list. Defaults to a built-in preset.",
            "required": false
        },
        {
            "name": "measurement",
            "example": "signal",
            "description": "Measurement to write to. A non-empty string without line breaks, not starting with '#', not ending with a backslash; a space is currently rejected by the engine's LineBuilder. Defaults to 'signal'.",
            "required": false
        },
        {
            "name": "field",
            "example": "value",
            "description": "Name of the float field with the generated value. A non-empty string other than 'time', without line breaks, not ending with a backslash, different from every tag key; a space, a comma and '=' are currently rejected by the engine's LineBuilder. Defaults to 'value'.",
            "required": false
        },
        {
            "name": "tags",
            "example": "host:server01 region:us-west",
            "description": "Tags written with every point. Accepts compact key:value tokens separated by spaces, a JSON object, or a TOML table. Keys follow the field name rules (including the LineBuilder restriction), values are non-empty without line breaks, a null value skips the tag. Defaults to no tags.",
            "required": false
        },
        {
            "name": "points_per_second",
            "example": "1.0",
            "description": "Point rate: a number above 0 and up to 1000000. Nominal point times lie on a fixed grid: point k at k/points_per_second seconds of Unix time, regardless of when the trigger started; jitter then offsets each timestamp. Above 800000 set jitter_amplitude_seconds explicitly. Defaults to 1.0.",
            "required": false
        },
        {
            "name": "max_points_per_run",
            "example": "1000000",
            "description": "Upper bound of grid points processed per run: an integer from 1 to 10000000. A larger window is caught up over the next runs with a backlog warning. Defaults to 1000000.",
            "required": false
        },
        {
            "name": "jitter_amplitude_seconds",
            "example": "0.2",
            "description": "Maximum timestamp offset in seconds: a number of 0 or more, 0 disables jitter. Must satisfy 1/points_per_second - 2*amplitude >= 0.000001. Defaults to 10% of the point interval.",
            "required": false
        },
        {
            "name": "jitter_seed",
            "example": "42",
            "description": "Integer from -9223372036854775808 to 18446744073709551615 that makes the per-timestamp jitter reproducible. Defaults to random.",
            "required": false
        },
        {
            "name": "gap_enabled",
            "example": "false",
            "description": "Enables simulated outage gaps: true or false (also t/f, 1/0, yes/no, on/off). The gap bounds are validated even when disabled. Defaults to true.",
            "required": false
        },
        {
            "name": "gap_min_duration_seconds",
            "example": "10",
            "description": "Shortest simulated outage in seconds: a number of 0 or more, at most gap_max_duration_seconds. Defaults to 10.",
            "required": false
        },
        {
            "name": "gap_max_duration_seconds",
            "example": "30",
            "description": "Longest simulated outage in seconds: a number at least gap_min_duration_seconds and at most gap_min_interval_seconds. Defaults to 30.",
            "required": false
        },
        {
            "name": "gap_min_interval_seconds",
            "example": "120",
            "description": "Shortest time between outage starts in seconds: a number above 0, at least gap_max_duration_seconds and at most gap_max_interval_seconds. Defaults to 120.",
            "required": false
        },
        {
            "name": "gap_max_interval_seconds",
            "example": "240",
            "description": "Longest time between outage starts in seconds: a number at least gap_min_interval_seconds. Defaults to 240.",
            "required": false
        },
        {
            "name": "gap_seed",
            "example": "123",
            "description": "Integer from -9223372036854775808 to 18446744073709551615 that makes the gap schedule reproducible. Defaults to a random seed kept in the trigger cache.",
            "required": false
        },
        {
            "name": "target_database",
            "example": "my_db",
            "description": "Database to write to: a non-empty string; created automatically when it does not exist, so a mistyped name creates a new database. Defaults to the trigger's database.",
            "required": false
        },
        {
            "name": "config_file_path",
            "example": "signal_generator_scheduled_config.toml",
            "description": "TOML file with any of the other parameters, absolute or relative to the plugin directory; must end in .toml. Values in the file override trigger arguments and environment variables. Trigger argument or INFLUXDB3_SIGNAL_GENERATOR_CONFIG_FILE_PATH only.",
            "required": false
        }
    ]
}
"""

import hashlib
import inspect
import json
import math
import random
import time
import uuid
from dataclasses import dataclass
from itertools import islice
from typing import Optional

from influxdata_plugin_utils.config import Config, Validator, load_config
from influxdata_plugin_utils.parsing import parse_bool, parse_int
from influxdata_plugin_utils.sources import (
    KeySpec,
    parse_env,
    parse_toml,
    parse_trigger_args,
)
from influxdata_plugin_utils.write import build_line_typed, write_data


# ---------------------------------------------------------------------------
# Waveform factories
# ---------------------------------------------------------------------------

def make_constant(value=0.0):
    def waveform(t):
        return value
    return waveform


def make_sine(frequency=0.05, amplitude=1.0, offset=0.0, phase=0.0):
    def waveform(t):
        return offset + amplitude * math.sin(2 * math.pi * frequency * t + phase)
    return waveform


def make_square(frequency=0.05, amplitude=1.0, offset=0.0, phase=0.0, duty_cycle=0.5):
    def waveform(t):
        cycle_position = (frequency * t + phase / (2 * math.pi)) % 1.0
        if cycle_position < duty_cycle:
            return offset + amplitude
        else:
            return offset - amplitude
    return waveform


def make_triangle(frequency=0.05, amplitude=1.0, offset=0.0, phase=0.0):
    def waveform(t):
        cycle_position = (frequency * t + phase / (2 * math.pi)) % 1.0
        if cycle_position < 0.5:
            return offset + amplitude * (4 * cycle_position - 1)
        else:
            return offset + amplitude * (3 - 4 * cycle_position)
    return waveform


def make_sawtooth(frequency=0.05, amplitude=1.0, offset=0.0, phase=0.0):
    def waveform(t):
        cycle_position = (frequency * t + phase / (2 * math.pi)) % 1.0
        return offset + amplitude * (2 * cycle_position - 1)
    return waveform


def _rng_for_waveform_point(seed, kind, index, t):
    """Return a Random seeded by (seed, wave kind, waveform index, nominal time in ns)."""
    timestamp_ns = int(round(t * 1_000_000_000))
    payload = f"{seed}:{kind}:{index}:{timestamp_ns}".encode("ascii")
    digest = hashlib.blake2b(payload, digest_size=8).digest()
    return random.Random(int.from_bytes(digest, "big"))


def make_noise(stddev=0.1, mean=0.0, seed=None, *, _index=0):
    shared_rng = random.Random(seed)
    def waveform(t):
        point_rng = shared_rng if seed is None else _rng_for_waveform_point(seed, "noise", _index, t)
        return point_rng.gauss(mean, stddev)
    return waveform


def make_spike(probability=0.01, min_amplitude=5.0, max_amplitude=10.0, seed=None, *, _index=0):
    shared_rng = random.Random(seed)
    def waveform(t):
        rng = shared_rng if seed is None else _rng_for_waveform_point(seed, "spike", _index, t)
        if rng.random() < probability:
            magnitude = rng.uniform(min_amplitude, max_amplitude)
            sign = rng.choice([-1, 1])
            return sign * magnitude
        return 0.0
    return waveform


def combine(waveform_fns):
    def combined(t):
        return sum(fn(t) for fn in waveform_fns)
    return combined


# ---------------------------------------------------------------------------
# Waveform registry and default preset
# ---------------------------------------------------------------------------

WAVEFORM_REGISTRY = {
    "constant": make_constant,
    "sine": make_sine,
    "square": make_square,
    "triangle": make_triangle,
    "sawtooth": make_sawtooth,
    "noise": make_noise,
    "spike": make_spike,
}

PARAM_CONSTRAINTS = {
    "frequency": lambda v: v >= 0,
    "amplitude": lambda v: v >= 0,
    "stddev": lambda v: v >= 0,
    "probability": lambda v: 0 <= v <= 1,
    "duty_cycle": lambda v: 0 <= v <= 1,
    "min_amplitude": lambda v: v >= 0,
    "max_amplitude": lambda v: v >= 0,
}


DEFAULT_WAVEFORMS = [
    {"type": "constant", "value": 30.0},
    {"type": "sine", "frequency": 0.005, "amplitude": 10.0},
    {"type": "noise", "stddev": 0.5},
    {"type": "spike", "probability": 0.005, "min_amplitude": 8.0, "max_amplitude": 15.0},
]

DEFAULT_JITTER_INTERVAL_FRACTION = 0.10
MIN_JITTER_GAP_SECONDS = 1e-6

DEFAULT_GAP_MIN_DURATION_SECONDS = 10.0
DEFAULT_GAP_MAX_DURATION_SECONDS = 30.0
DEFAULT_GAP_MIN_INTERVAL_SECONDS = 120.0
DEFAULT_GAP_MAX_INTERVAL_SECONDS = 240.0


# ---------------------------------------------------------------------------
# Structured settings: value forms, compact parsers, validation
# ---------------------------------------------------------------------------

DETERMINISTIC_WAVEFORM_TYPES = ("constant", "sine", "square", "triangle", "sawtooth")
PROBE_TIME_SECONDS = 1.7e9


def structured_value_form(value):
    """Return how a `waveforms` or `tags` value must be parsed.

    Args:
        value: Raw setting value: a string (trigger argument, env) or a
            native structure (TOML).

    Returns:
        "json" for a string starting with `{` or `[` after stripping,
        "compact" for any other string, "native" for a dict or list.

    Raises:
        ValueError: If the value is neither a string, a dict nor a list.
    """
    if isinstance(value, (dict, list)):
        return "native"
    if not isinstance(value, str):
        raise ValueError(f"expected a string, object or list, got {type(value).__name__}")
    return "json" if value.strip().startswith(("{", "[")) else "compact"


def parse_compact_tags(text):
    """Parse whitespace-separated `key:value` tokens into a tag dict.

    Args:
        text: Compact tags, for example "host:server01 env:prod".

    Returns:
        Dict of tag key to tag value, split at the first ':' of each token.

    Raises:
        ValueError: On a token without ':', an empty key or value, or a
            duplicate key.
    """
    tags = {}
    for token in text.split():
        key, separator, value = token.partition(":")
        if not separator or not key or not value:
            raise ValueError(f"tags: token '{token}' must look like key:value")
        if key in tags:
            raise ValueError(f"tags: duplicate key '{key}'")
        tags[key] = value
    return tags


def _waveform_param_names(waveform_type):
    """Return the configurable parameter names of a waveform (private `_` ones are skipped)."""
    parameters = inspect.signature(WAVEFORM_REGISTRY[waveform_type]).parameters
    return [name for name in parameters if not name.startswith("_")]


def _is_finite_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def parse_compact_waveforms(text):
    """Parse whitespace-separated `type[:param=value]...` tokens into waveform configs.

    Args:
        text: Compact waveforms, for example
            "constant:value=30 sine:frequency=0.005:amplitude=10 noise".

    Returns:
        List of dicts with `type` and numeric parameters (`seed` is an int,
        other values are finite floats).

    Raises:
        ValueError: On an unknown type or parameter, a duplicate parameter,
            a part without '=', or a value that is not a finite number
            (not an integer for `seed`).
    """
    configs = []
    for token in text.split():
        waveform_type, *param_parts = token.split(":")
        if waveform_type not in WAVEFORM_REGISTRY:
            raise ValueError(f"waveforms: unknown type '{waveform_type}' in '{token}'")
        allowed = _waveform_param_names(waveform_type)
        config = {"type": waveform_type}
        for part in param_parts:
            name, separator, raw = part.partition("=")
            if not separator or not name or not raw:
                raise ValueError(f"waveforms: '{part}' in '{token}' must look like param=value")
            if name not in allowed:
                raise ValueError(
                    f"waveforms: unknown parameter '{name}' for '{waveform_type}' "
                    f"(allowed: {', '.join(allowed)})"
                )
            if name in config:
                raise ValueError(f"waveforms: duplicate parameter '{name}' in '{token}'")
            try:
                number = int(raw) if name == "seed" else float(raw)
            except ValueError:
                kind = "an integer" if name == "seed" else "a number"
                raise ValueError(f"waveforms: {name}={raw} in '{token}' is not {kind}") from None
            if not _is_finite_number(number):
                raise ValueError(f"waveforms: {name}={raw} in '{token}' must be finite")
            config[name] = number
        configs.append(config)
    return configs


def _probe_deterministic_waveforms(waveform_configs):
    """Evaluate the deterministic waveforms at a fixed time and require a finite sum."""
    total = 0.0
    for index, config in enumerate(waveform_configs):
        waveform_type = config["type"]
        if waveform_type not in DETERMINISTIC_WAVEFORM_TYPES:
            continue
        label = f"waveforms[{index}] ({waveform_type})"
        params = {key: value for key, value in config.items() if key != "type"}
        try:
            value = WAVEFORM_REGISTRY[waveform_type](**params)(PROBE_TIME_SECONDS)
        except (ArithmeticError, ValueError, TypeError) as error:
            raise ValueError(f"{label}: cannot be evaluated: {type(error).__name__}: {error}") from None
        if not _is_finite_number(value):
            raise ValueError(f"{label}: produces a non-finite value")
        total += value
    if not math.isfinite(total):
        raise ValueError("waveforms: the sum of the waveforms is not finite")


def _max_waveform_magnitude(config):
    """Return the largest absolute value a validated waveform config can produce."""
    waveform_type = config["type"]
    parameters = inspect.signature(WAVEFORM_REGISTRY[waveform_type]).parameters

    def param(name):
        return float(config.get(name, parameters[name].default))

    if waveform_type == "constant":
        return abs(param("value"))
    if waveform_type == "noise":
        # Beyond 40 standard deviations a sample is unreachable in practice.
        return abs(param("mean")) + 40 * param("stddev")
    if waveform_type == "spike":
        low, high = param("min_amplitude"), param("max_amplitude")
        return max(abs(low), abs(high), abs(high - low))
    return abs(param("offset")) + abs(param("amplitude"))


def _check_worst_case_sum(waveform_configs):
    """Require the largest possible sum of all waveforms to be finite."""
    worst_case = sum(_max_waveform_magnitude(config) for config in waveform_configs)
    if not math.isfinite(worst_case):
        raise ValueError(
            "waveforms: the largest possible sum of the waveforms is not finite; "
            "lower the amplitudes, offsets and stddev values"
        )


SEED_MIN = -(2**63)
SEED_MAX = 2**64 - 1


def _shown(value):
    """Return a short repr of a value for error messages."""
    if isinstance(value, int) and not isinstance(value, bool) and value.bit_length() > 128:
        return f"<integer of {value.bit_length()} bits>"
    text = repr(value)
    return text if len(text) <= 60 else text[:57] + "..."


def validate_waveforms(waveform_configs):
    """Validate waveform configs parsed from any source.

    Args:
        waveform_configs: Parsed `waveforms` value.

    Returns:
        The same list, once every check has passed.

    Raises:
        ValueError: If the list is empty or not a list, an item is not an
            object, `type` is missing or unknown, a parameter is unknown, a
            number is not finite (or is a bool), `seed` is not an int within
            [-2**63, 2**64 - 1], a
            bound from PARAM_CONSTRAINTS is violated, min_amplitude exceeds
            max_amplitude, the deterministic waveforms give a non-finite
            sum at the probe time, or the largest possible sum of all
            waveforms is not finite.
    """
    if not isinstance(waveform_configs, list):
        raise ValueError("waveforms: expected a list of waveform objects")
    if not waveform_configs:
        raise ValueError("waveforms: at least one waveform is required")

    for index, config in enumerate(waveform_configs):
        if not isinstance(config, dict):
            raise ValueError(f"waveforms[{index}]: must be an object with a 'type' key")
        waveform_type = config.get("type")
        if not isinstance(waveform_type, str) or waveform_type not in WAVEFORM_REGISTRY:
            raise ValueError(
                f"waveforms[{index}]: 'type' must be one of {', '.join(WAVEFORM_REGISTRY)}, "
                f"got {_shown(waveform_type)}"
            )
        label = f"waveforms[{index}] ({waveform_type})"
        allowed = _waveform_param_names(waveform_type)
        params = {key: value for key, value in config.items() if key != "type"}
        for name, value in params.items():
            if name not in allowed:
                raise ValueError(
                    f"{label}: unknown parameter '{name}' (allowed: {', '.join(allowed)})"
                )
            if name == "seed":
                if isinstance(value, bool) or not isinstance(value, int) or not SEED_MIN <= value <= SEED_MAX:
                    raise ValueError(
                        f"{label}: seed must be an integer from {SEED_MIN} to {SEED_MAX}, "
                        f"got {_shown(value)}"
                    )
            elif not _is_finite_number(value):
                raise ValueError(f"{label}: {name} must be a finite number, got {_shown(value)}")
            check = PARAM_CONSTRAINTS.get(name)
            if check is not None and not check(value):
                raise ValueError(f"{label}: {name}={value} is out of range")
        if "min_amplitude" in params and "max_amplitude" in params:
            if params["min_amplitude"] > params["max_amplitude"]:
                raise ValueError(f"{label}: min_amplitude must not exceed max_amplitude")

    _probe_deterministic_waveforms(waveform_configs)
    _check_worst_case_sum(waveform_configs)
    return waveform_configs


def _check_line_protocol_name(setting, name, forbid_time=False):
    """Check a measurement, field or tag-key name against what line protocol can carry."""
    if not isinstance(name, str) or not name:
        raise ValueError(f"{setting}: must be a non-empty string")
    if "\n" in name or "\r" in name:
        raise ValueError(f"{setting}: must not contain a line break")
    if name.endswith("\\"):
        raise ValueError(f"{setting}: must not end with a backslash")
    if forbid_time and name == "time":
        raise ValueError(f"{setting}: 'time' is reserved")


def validate_measurement_name(measurement):
    """Validate the measurement name.

    Raises:
        ValueError: If empty, containing a line break, starting with '#' or
            ending with a backslash.
    """
    _check_line_protocol_name("measurement", measurement)
    if measurement.startswith("#"):
        raise ValueError("measurement: must not start with '#'")


def validate_field_name(field):
    """Validate the field name.

    Raises:
        ValueError: If empty, 'time', containing a line break or ending with
            a backslash.
    """
    _check_line_protocol_name("field", field, forbid_time=True)


def validate_tags(tags, field=None):
    """Validate tag keys and values against the database rules.

    Args:
        tags: Parsed `tags` value.
        field: Field name; a tag key must differ from it.

    Returns:
        The same dict, once every check has passed.

    Raises:
        ValueError: If tags is not an object, a key breaks the field-name
            rules or equals the field, or a value (None is skipped) is
            empty or contains a line break after str().
    """
    if not isinstance(tags, dict):
        raise ValueError("tags: expected an object of key:value pairs")
    for key, value in tags.items():
        _check_line_protocol_name(f"tags: key {key!r}", key, forbid_time=True)
        if field is not None and key == field:
            raise ValueError(f"tags: key '{key}' must differ from the field name")
        if value is None:
            continue
        text = str(value)
        if not text:
            raise ValueError(f"tags: value of '{key}' must not be empty")
        if "\n" in text or "\r" in text:
            raise ValueError(f"tags: value of '{key}' must not contain a line break")
    return tags


# ---------------------------------------------------------------------------
# Settings: validators, layered loading, cross-field checks
# ---------------------------------------------------------------------------

ENV_PREFIX = "INFLUXDB3_SIGNAL_GENERATOR_"
CONFIG_FILE_PATH_NAME = "config_file_path"

MAX_POINTS_PER_SECOND = 1_000_000
DEFAULT_MAX_POINTS_PER_RUN = 1_000_000
MAX_POINTS_PER_RUN_LIMIT = 10_000_000


class ConfigError(ValueError):
    """A setting is unknown or has an unusable value."""


def _float_cast(*, minimum=None, above=None, maximum=None):
    """Build a cast to a finite float within optional bounds; accepts str, int and float."""
    def cast(value):
        if isinstance(value, bool) or not isinstance(value, (str, int, float)):
            raise ValueError(f"must be a finite number, got {_shown(value)}")
        try:
            number = float(value)
        except (ValueError, OverflowError):
            number = math.nan
        if not math.isfinite(number):
            raise ValueError(f"must be a finite number, got {_shown(value)}")
        if minimum is not None and number < minimum:
            raise ValueError(f"must be at least {minimum}, got {_shown(value)}")
        if above is not None and number <= above:
            raise ValueError(f"must be greater than {above}, got {_shown(value)}")
        if maximum is not None and number > maximum:
            raise ValueError(f"must be at most {maximum}, got {_shown(value)}")
        return number
    return cast


def _int_cast(minimum, maximum):
    """Build a cast to an int within inclusive bounds; rejects bool and non-integral values."""
    def cast(value):
        try:
            return parse_int(value, minimum=minimum, maximum=maximum)
        except ValueError:
            raise ValueError(
                f"must be an integer from {minimum} to {maximum}, got {_shown(value)}"
            ) from None
    return cast


def _bool_cast(value):
    try:
        return parse_bool(value)
    except ValueError:
        raise ValueError(f"must be true or false, got {_shown(value)}") from None


def _string_cast(value):
    if not isinstance(value, str):
        raise ValueError(f"must be a string, got {type(value).__name__}")
    return value


_points_per_second_rate_cast = _float_cast(above=0, maximum=MAX_POINTS_PER_SECOND)


def _points_per_second_cast(value):
    rate = _points_per_second_rate_cast(value)
    if not math.isfinite(1.0 / rate):
        raise ValueError(f"the step 1/points_per_second must be finite, got {_shown(value)}")
    return rate


def _structured_cast(setting, parse_compact):
    """Build a cast for a `waveforms` or `tags` value in its JSON, compact or native form.

    Shape and content checks stay in validate_waveforms and validate_tags.
    """
    def cast(value):
        try:
            form = structured_value_form(value)
            if form == "native":
                return value
            if form == "json":
                try:
                    return json.loads(value)
                except (ValueError, RecursionError) as error:
                    raise ValueError(f"is not valid JSON: {error}") from None
            return parse_compact(value)
        except ValueError as error:
            # The Validator prefixes the setting name itself.
            raise ValueError(str(error).removeprefix(f"{setting}: ")) from None
    return cast


SETTING_VALIDATORS = [
    Validator("waveforms", default=DEFAULT_WAVEFORMS,
              cast=_structured_cast("waveforms", parse_compact_waveforms)),
    Validator("measurement", default="signal", cast=_string_cast),
    Validator("field", default="value", cast=_string_cast),
    Validator("tags", default={}, cast=_structured_cast("tags", parse_compact_tags)),
    Validator("target_database", cast=_string_cast),
    Validator("points_per_second", default=1.0, cast=_points_per_second_cast),
    Validator("jitter_amplitude_seconds", cast=_float_cast(minimum=0)),
    Validator("jitter_seed", cast=_int_cast(SEED_MIN, SEED_MAX)),
    Validator("gap_enabled", default=True, cast=_bool_cast),
    Validator("gap_min_duration_seconds", default=DEFAULT_GAP_MIN_DURATION_SECONDS,
              cast=_float_cast(minimum=0)),
    Validator("gap_max_duration_seconds", default=DEFAULT_GAP_MAX_DURATION_SECONDS,
              cast=_float_cast()),
    Validator("gap_min_interval_seconds", default=DEFAULT_GAP_MIN_INTERVAL_SECONDS,
              cast=_float_cast()),
    Validator("gap_max_interval_seconds", default=DEFAULT_GAP_MAX_INTERVAL_SECONDS,
              cast=_float_cast()),
    Validator("gap_seed", cast=_int_cast(SEED_MIN, SEED_MAX)),
    Validator("max_points_per_run", default=DEFAULT_MAX_POINTS_PER_RUN,
              cast=_int_cast(1, MAX_POINTS_PER_RUN_LIMIT)),
]

SCHEDULED_NAMES = tuple(name for rule in SETTING_VALIDATORS for name in rule.names)


def env_spec(*names):
    """Read the named settings from `INFLUXDB3_SIGNAL_GENERATOR_<SETTING>` variables.

    The prefix is stripped, so a variable merges with the same setting from the
    trigger arguments or the TOML file.
    """
    rename = {f"{ENV_PREFIX}{name.upper()}": name for name in names}
    return KeySpec(allowlist=tuple(rename), rename=rename)


@dataclass
class Settings:
    """Validated settings of one run; unset optional values are None."""

    waveforms: list
    measurement: str
    field: str
    tags: dict
    target_database: Optional[str]
    points_per_second: float
    jitter_amplitude_seconds: float
    jitter_seed: Optional[int]
    gap_enabled: bool
    gap_min_duration_seconds: float
    gap_max_duration_seconds: float
    gap_min_interval_seconds: float
    gap_max_interval_seconds: float
    gap_seed: Optional[int]
    max_points_per_run: int


def check_relations(config):
    """Check the rules that span several settings and build the Settings.

    Args:
        config: Validated Config from load_config.

    Returns:
        Settings with the jitter amplitude resolved (10 % of the point
        interval when unset).

    Raises:
        ConfigError: If waveforms, names or tags are invalid, jitter leaves
            less than 1 us between neighbouring points, or the gap bounds
            are inconsistent (checked even when gaps are disabled).
    """
    try:
        validate_waveforms(config["waveforms"])
        validate_measurement_name(config["measurement"])
        validate_field_name(config["field"])
        validate_tags(config["tags"], config["field"])
    except ValueError as error:
        raise ConfigError(str(error)) from None

    interval = 1.0 / config["points_per_second"]
    amplitude = config.get("jitter_amplitude_seconds")
    if amplitude is None:
        amplitude = DEFAULT_JITTER_INTERVAL_FRACTION * interval
    if interval - 2 * amplitude < MIN_JITTER_GAP_SECONDS:
        raise ConfigError(
            f"jitter_amplitude_seconds: amplitude {amplitude}s must satisfy "
            f"interval ({interval}s) - 2*amplitude >= 1us; reduce "
            f"jitter_amplitude_seconds or points_per_second"
        )

    min_duration = config["gap_min_duration_seconds"]
    max_duration = config["gap_max_duration_seconds"]
    min_interval = config["gap_min_interval_seconds"]
    max_interval = config["gap_max_interval_seconds"]
    if max_duration < min_duration:
        raise ConfigError("gap_max_duration_seconds: must be at least gap_min_duration_seconds")
    if min_interval <= 0:
        raise ConfigError(f"gap_min_interval_seconds: must be greater than 0, got {min_interval}")
    if max_interval < min_interval:
        raise ConfigError("gap_max_interval_seconds: must be at least gap_min_interval_seconds")
    if min_interval < max_duration:
        raise ConfigError(
            f"gap_min_interval_seconds: {min_interval}s must be at least "
            f"gap_max_duration_seconds ({max_duration}s) so outages cannot overlap"
        )

    return Settings(
        waveforms=config["waveforms"],
        measurement=config["measurement"],
        field=config["field"],
        tags=config["tags"],
        target_database=config.get("target_database"),
        points_per_second=config["points_per_second"],
        jitter_amplitude_seconds=amplitude,
        jitter_seed=config.get("jitter_seed"),
        gap_enabled=config["gap_enabled"],
        gap_min_duration_seconds=min_duration,
        gap_max_duration_seconds=max_duration,
        gap_min_interval_seconds=min_interval,
        gap_max_interval_seconds=max_interval,
        gap_seed=config.get("gap_seed"),
        max_points_per_run=config["max_points_per_run"],
    )


def load_settings(args=None):
    """Load and validate the settings from every layer.

    Precedence, lowest first: environment variables
    `INFLUXDB3_SIGNAL_GENERATOR_<SETTING>`, trigger arguments, TOML file.
    `config_file_path` comes from the trigger arguments or, when absent, from
    `INFLUXDB3_SIGNAL_GENERATOR_CONFIG_FILE_PATH`; a relative path resolves
    against the plugin directory and must end in `.toml`.

    Args:
        args: Trigger arguments (strings) or None.

    Returns:
        The validated Settings.

    Raises:
        ConfigError: On an unknown key, an unreadable TOML file or any
            invalid value or setting combination.
    """
    try:
        args_layer = parse_trigger_args(
            args,
            KeySpec(allowlist=(*SCHEDULED_NAMES, CONFIG_FILE_PATH_NAME), unknown="reject"),
        )
        config_file_path = args_layer.pop(CONFIG_FILE_PATH_NAME, None) or parse_env(
            env_spec(CONFIG_FILE_PATH_NAME)
        ).get(CONFIG_FILE_PATH_NAME)
        if isinstance(config_file_path, str):
            config_file_path = config_file_path.strip()
        config: Config = load_config(
            parse_env(env_spec(*SCHEDULED_NAMES)),
            args_layer,
            parse_toml(config_file_path, KeySpec(allowlist=SCHEDULED_NAMES, unknown="reject")),
            validators=SETTING_VALIDATORS,
        )
        return check_relations(config)
    except ConfigError:
        raise
    except ValueError as error:
        raise ConfigError(str(error)) from None


# ---------------------------------------------------------------------------
# Timestamp jitter
# ---------------------------------------------------------------------------

def _rng_for_timestamp(seed, timestamp):
    timestamp_ns = int(round(timestamp * 1_000_000_000))
    payload = f"{seed}:{timestamp_ns}".encode("ascii")
    digest = hashlib.blake2b(payload, digest_size=8).digest()
    return random.Random(int.from_bytes(digest, "big"))


def apply_timestamp_jitter(points, amplitude_seconds, seed=None):
    """Apply independent timestamp offsets to points without changing values."""
    if amplitude_seconds == 0:
        return list(points)

    if seed is None:
        rng = random.Random()
        return [
            (t + rng.uniform(-amplitude_seconds, amplitude_seconds), value)
            for t, value in points
        ]

    jittered = []
    for t, value in points:
        rng = _rng_for_timestamp(seed, t)
        jittered.append((t + rng.uniform(-amplitude_seconds, amplitude_seconds), value))
    return jittered


# ---------------------------------------------------------------------------
# Simulated gaps
# ---------------------------------------------------------------------------

def _rng_for_gap_index(seed, n):
    payload = f"{seed}:gap:{n}".encode("ascii")
    digest = hashlib.blake2b(payload, digest_size=8).digest()
    return random.Random(int.from_bytes(digest, "big"))


def gap_window(gap_config, n):
    """Gap n's half-open [start, end) window in epoch seconds.
    The draw order (start offset, then duration) and the payload format in
    _rng_for_gap_index are a reproducibility contract: changing either
    reshuffles every seeded schedule."""
    rng = _rng_for_gap_index(gap_config["seed"], n)
    start = n * gap_config["pitch"] + rng.uniform(-gap_config["offset"], gap_config["offset"])
    duration = rng.uniform(gap_config["min_duration"], gap_config["max_duration"])
    return (start, start + duration)


def in_gap(gap_config, t, window_cache=None):
    """Return True if timestamp t falls inside a gap window.
    Under the min_interval >= max_duration validation rule, only two gap
    indices can contain t, so this is O(1)."""
    n_hi = int((t + gap_config["offset"]) // gap_config["pitch"])
    for n in (n_hi, n_hi - 1):
        if n < 0:
            continue
        if window_cache is None:
            window = gap_window(gap_config, n)
        else:
            window = window_cache.get(n)
            if window is None:
                window = gap_window(gap_config, n)
                window_cache[n] = window
        start, end = window
        if start <= t < end:
            return True
    return False


def count_gap_windows(gap_config, t_min, t_max, window_cache=None):
    """Count the gap windows intersecting the time span [t_min, t_max]."""
    pitch = gap_config["pitch"]
    offset = gap_config["offset"]
    n_lo = int((t_min - offset - gap_config["max_duration"]) // pitch)
    n_hi = int((t_max + offset) // pitch)
    gap_window_count = 0
    for n in range(max(0, n_lo), n_hi + 1):
        window = None if window_cache is None else window_cache.get(n)
        if window is None:
            window = gap_window(gap_config, n)
        start, end = window
        if start <= t_max and end > t_min:
            gap_window_count += 1
    return gap_window_count


def apply_gaps(points, gap_config):
    """Remove points whose final timestamp falls inside a gap window.
    Returns (kept_points, removed_count, gap_window_count) where
    gap_window_count is the number of gap windows intersecting the time span
    of the given points."""
    if not points:
        return ([], 0, 0)

    window_cache = {}
    kept = [p for p in points if not in_gap(gap_config, p[0], window_cache)]
    removed = len(points) - len(kept)

    timestamps = [t for t, _ in points]
    gap_window_count = count_gap_windows(
        gap_config, min(timestamps), max(timestamps), window_cache
    )
    return (kept, removed, gap_window_count)


# ---------------------------------------------------------------------------
# Cache helpers
# ---------------------------------------------------------------------------

CACHE_KEY = "signal_gen:last_time"
GAP_SEED_CACHE_KEY = "signal_gen:gap_seed"


def get_last_time(cache):
    return cache.get(CACHE_KEY)


def set_last_time(cache, t):
    cache.put(CACHE_KEY, t)


def resolve_gap_seed(cache, configured_seed):
    """Return the gap seed: the configured value, else the cached auto-seed,
    else a newly generated auto-seed persisted to the cache. Cache loss means
    a new gap schedule."""
    if configured_seed is not None:
        return configured_seed
    cached = cache.get(GAP_SEED_CACHE_KEY)
    if cached is not None:
        return int(cached)
    seed = random.getrandbits(63)
    cache.put(GAP_SEED_CACHE_KEY, seed)
    return seed


# ---------------------------------------------------------------------------
# Chunked generation and writing
# ---------------------------------------------------------------------------

GENERATION_CHUNK_SIZE = 10_000


def current_time():
    """Return the current Unix time in seconds (the single clock of a run)."""
    return time.time()


def build_waveform(waveform_configs):
    """Build the summed waveform callable from validated waveform configs.

    Args:
        waveform_configs: List of dicts with `type` and the waveform parameters.

    Returns:
        A function mapping epoch seconds to the sum of all waveforms.
    """
    waveforms = []
    for index, config in enumerate(waveform_configs):
        factory = WAVEFORM_REGISTRY[config["type"]]
        params = {key: value for key, value in config.items() if key != "type"}
        if "_index" in inspect.signature(factory).parameters:
            params["_index"] = index
        waveforms.append(factory(**params))
    return combine(waveforms)


def build_gap_config(settings, cache):
    """Build the gap config dict from the settings.

    Args:
        settings: Validated Settings.
        cache: The trigger cache; holds the auto-generated gap seed.

    Returns:
        Dict with `enabled`, duration and interval bounds, `pitch`, `offset`
        and `seed`; the seed is resolved (configured, cached or newly
        generated) only when gaps are enabled.
    """
    min_interval = settings.gap_min_interval_seconds
    max_interval = settings.gap_max_interval_seconds
    seed = settings.gap_seed
    if settings.gap_enabled:
        seed = resolve_gap_seed(cache, seed)
    return {
        "enabled": settings.gap_enabled,
        "min_duration": settings.gap_min_duration_seconds,
        "max_duration": settings.gap_max_duration_seconds,
        "min_interval": min_interval,
        "max_interval": max_interval,
        "pitch": (min_interval + max_interval) / 2,
        "offset": (max_interval - min_interval) / 4,
        "seed": seed,
    }


def grid_time(index, points_per_second):
    """Return the Unix time in seconds of grid point `index`.

    Grid point `k` lies at `k / points_per_second` seconds of Unix time, so the
    grid is the same for every trigger and does not depend on when it started.

    Args:
        index: Integer number of the grid point.
        points_per_second: Point rate.

    Returns:
        The nominal time of the point in epoch seconds.
    """
    return index / points_per_second


def grid_index(moment, points_per_second):
    """Return the index of the last grid point not later than `moment`.

    Args:
        moment: Finite time in epoch seconds.
        points_per_second: Point rate.

    Returns:
        The largest integer `k` with `grid_time(k, points_per_second) <= moment`.
    """
    index = math.floor(moment * points_per_second)
    # The product is rounded, so the estimate is settled against the grid times.
    while grid_time(index + 1, points_per_second) <= moment:
        index += 1
    while grid_time(index, points_per_second) > moment:
        index -= 1
    return index


def iter_grid(last_time, now, points_per_second):
    """Yield the grid points in (last_time, now] lazily, oldest first.

    The points depend only on the grid, so the same timestamps result however
    the window is split across runs and whichever trigger generates them.

    Args:
        last_time: Start of the window, exclusive, epoch seconds.
        now: End of the window, inclusive, epoch seconds.
        points_per_second: Point rate.

    Yields:
        The nominal time of each grid point in the window, epoch seconds.
    """
    if last_time >= now:
        return
    first_index = grid_index(last_time, points_per_second) + 1
    last_index = grid_index(now, points_per_second)
    for index in range(first_index, last_index + 1):
        yield grid_time(index, points_per_second)


def count_grid_points_left(t, now, points_per_second):
    """Return the number of grid points in (t, now].

    Args:
        t: Start of the window, exclusive, epoch seconds.
        now: End of the window, inclusive, epoch seconds.
        points_per_second: Point rate.

    Returns:
        The exact number of points, 0 when `t` is not before `now`.
    """
    if t >= now:
        return 0
    return grid_index(now, points_per_second) - grid_index(t, points_per_second)


@dataclass
class GenerationResult:
    """Outcome of one run: points generated, written and removed by gaps."""

    generated: int = 0
    written: int = 0
    removed: int = 0
    failed: bool = False


def run_generation(influxdb3_local, settings, last_time, now, task_id):
    """Generate the grid points in (last_time, now] and write them in chunks.

    At most `max_points_per_run` points are processed per run. After each
    chunk is written, the cache `last_time` moves to the nominal time of the
    chunk's last point (before jitter and gap removal). A generation, build or
    write error stops the run, leaving `last_time` after the last written chunk.

    Args:
        influxdb3_local: Engine API object (cache, writes, logging).
        settings: Validated Settings.
        last_time: Start of the window, exclusive, epoch seconds: the nominal
            time of the last generated point, or the clock time of the first
            run while no point has been generated.
        now: Upper bound of the window, epoch seconds.
        task_id: Short id prefixed to every log line.

    Returns:
        GenerationResult with the counters of the run.
    """
    points_per_second = settings.points_per_second
    interval = 1.0 / points_per_second
    waveform = build_waveform(settings.waveforms)
    gap_config = build_gap_config(settings, influxdb3_local.cache)
    measurement = settings.measurement
    field = settings.field

    nominal_times = islice(
        iter_grid(last_time, now, points_per_second), settings.max_points_per_run
    )
    result = GenerationResult()
    span_start = span_end = None
    last_nominal = None
    error_message = None

    while True:
        chunk_times = list(islice(nominal_times, GENERATION_CHUNK_SIZE))
        if not chunk_times:
            break

        chunk_removed = 0
        try:
            points = [(t, waveform(t)) for t in chunk_times]
            points = apply_timestamp_jitter(
                points, settings.jitter_amplitude_seconds, settings.jitter_seed
            )
            chunk_start = min(t for t, _ in points)
            chunk_end = max(t for t, _ in points)
            if gap_config["enabled"]:
                points, chunk_removed, _ = apply_gaps(points, gap_config)
        except Exception as error:
            error_message = f"[{task_id}] Cannot generate points: {error}"
            break

        try:
            lines = [
                build_line_typed(
                    LineBuilder,
                    measurement,
                    tags=settings.tags,
                    typed_fields={field: (value, "float")},
                    time_ns=int(t * 1_000_000_000),
                )
                for t, value in points
            ]
        except Exception as error:
            error_message = f"[{task_id}] Cannot build lines: {error}"
            break

        try:
            write_data(
                influxdb3_local,
                lines,
                batch=True,
                retries=0,
                no_sync=True,
                database=settings.target_database,
            )
        except Exception as error:
            error_message = f"[{task_id}] Batch write failed: {error}"
            break

        last_nominal = chunk_times[-1]
        set_last_time(influxdb3_local.cache, last_nominal)
        result.generated += len(chunk_times)
        result.written += len(lines)
        result.removed += chunk_removed
        span_start = chunk_start if span_start is None else min(span_start, chunk_start)
        span_end = chunk_end if span_end is None else max(span_end, chunk_end)

    result.failed = error_message is not None

    if last_nominal is None and not result.failed:
        if last_time > now + interval:
            influxdb3_local.warn(
                f"[{task_id}] Clock is {last_time - now:.3f} s behind the last generated point; "
                "no points until it catches up"
            )
        else:
            influxdb3_local.info(f"[{task_id}] No points to generate (interval too short)")
        return result

    if not result.failed:
        behind = count_grid_points_left(last_nominal, now, points_per_second)
        if behind:
            influxdb3_local.warn(
                f"[{task_id}] Backlog: {behind} points behind, "
                f"writing {settings.max_points_per_run} per run"
            )

    if result.written or not result.failed:
        summary = f"[{task_id}] Wrote {result.written} points to {measurement}.{field}"
        if result.removed:
            gap_windows = count_gap_windows(gap_config, span_start, span_end)
            summary += (
                f" ({result.generated} generated, {result.removed} removed "
                f"by {gap_windows} gap windows)"
            )
        influxdb3_local.info(summary)

    if result.failed:
        influxdb3_local.error(error_message)
    return result


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def process_scheduled_call(influxdb3_local, call_time, args=None):
    """Generate the signal points elapsed since the previous run.

    Args:
        influxdb3_local: Engine API object.
        call_time: Scheduled time passed by the engine; unused because the
            window ends at the Unix clock (`current_time`).
        args: Trigger arguments (strings) or None.
    """
    task_id = uuid.uuid4().hex[:8]
    try:
        try:
            settings = load_settings(args)
        except ConfigError as error:
            influxdb3_local.error(f"[{task_id}] Configuration error: {error}")
            return

        now = current_time()
        cache = influxdb3_local.cache
        last_time = get_last_time(cache)
        if last_time is None:
            influxdb3_local.info(
                f"[{task_id}] Signal generator initializing, first data on next execution"
            )
            if settings.gap_enabled:
                resolve_gap_seed(cache, settings.gap_seed)
            set_last_time(cache, now)
            return

        run_generation(influxdb3_local, settings, last_time, now, task_id)
    except Exception as error:
        influxdb3_local.error(
            f"[{task_id}] Unexpected error: {type(error).__name__}: {error}"
        )
