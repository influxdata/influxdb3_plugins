"""
{
    "plugin_type": ["scheduled", "onwrite"],
    "scheduled_args_config": [
        {
            "name": "table",
            "example": "machine_readings",
            "description": "Table that holds the labelled training rows.",
            "required": true
        },
        {
            "name": "features",
            "example": "vibration temperature current",
            "description": "Space-separated numeric fields to learn from.",
            "required": true
        },
        {
            "name": "label",
            "example": "state",
            "description": "Tag or field that holds the class of each training row. Rows where it is empty are skipped.",
            "required": true
        },
        {
            "name": "window",
            "example": "7d",
            "description": "How far back to read training rows, as a number and a unit (s, m, h, d or w). Defaults to 1d.",
            "required": false
        },
        {
            "name": "model_name",
            "example": "pump_state",
            "description": "Name the model is stored under, so the write trigger can find it. Defaults to the table name.",
            "required": false
        },
        {
            "name": "allow_missing_classes",
            "example": "false",
            "description": "If true, a new model replaces the previous one even when a class of the previous model has no rows in the window. Defaults to false, which keeps the previous model.",
            "required": false
        },
        {
            "name": "dry_run",
            "example": "false",
            "description": "If true, trains and logs the result without storing the model. Defaults to false.",
            "required": false
        }
    ],
    "onwrite_args_config": [
        {
            "name": "model_name",
            "example": "pump_state",
            "description": "Model to predict with, as trained by the scheduled trigger.",
            "required": true
        },
        {
            "name": "target_table",
            "example": "machine_state_predictions",
            "description": "Table to write predictions to. Defaults to <source table>_predictions. If set, each prediction also gets a source_table tag.",
            "required": false
        },
        {
            "name": "tags",
            "example": "machine site",
            "description": "Space-separated columns to copy from each row to its prediction as tags. Defaults to all tag columns of the source table. Each prediction also gets a model_name tag.",
            "required": false
        },
        {
            "name": "dry_run",
            "example": "false",
            "description": "If true, logs predictions without writing them. Defaults to false.",
            "required": false
        }
    ]
}
"""

import json
import math
import re
import time
import uuid
from datetime import datetime, timezone

MODEL_TABLE = "sefr_models"
# How long a write trigger keeps a model (and a table's tag list) before it reads
# them again, so it picks up a retrained model within a minute.
CACHE_TTL_SECONDS = 60
# The newest fifth of the window is held out to measure accuracy on unseen rows.
HOLDOUT_FRACTION = 0.2
# At most this many held-out rows are read back to measure the accuracy.
HOLDOUT_ROWS = 10_000
TAG_TYPE = "Dictionary(Int32, Utf8)"
NUMERIC_TYPES = ("Int64", "UInt64", "Float64")

# Tags the write trigger sets itself, so that predictions of different models, or
# of different source tables in one target table, do not overwrite each other.
MODEL_TAG = "model_name"
SOURCE_TAG = "source_table"

_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_.\-]*$")
_WINDOW = re.compile(r"^(\d+)\s*(s|m|h|d|w)$")
_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}


# SEFR itself: https://arxiv.org/abs/2006.04620
#
# Every feature is min-max scaled to [0, 1]. For one class against the rest, with p
# and n the feature's mean over the class and over the other rows, the weight is
# (p - n) / (p + n). The threshold is the average of the two mean scores, each
# weighted by the size of the other group. Because the score is linear, the mean
# scores are the scores of the mean vectors, so the whole model comes from
# per-class counts, sums, minimums and maximums. The plugin gets those from one
# GROUP BY query and never loads the training rows. A feature that is constant in
# the window says nothing about the classes, so its weight is 0.


def empty_stats(d: int) -> dict:
    return {
        "n": 0,
        "sum": [0.0] * d,
        "min": [float("inf")] * d,
        "max": [float("-inf")] * d,
    }


def add_stats(a: dict, b: dict) -> dict:
    """Combines the statistics of two groups of rows of the same class."""
    return {
        "n": a["n"] + b["n"],
        "sum": [x + y for x, y in zip(a["sum"], b["sum"])],
        "min": [min(x, y) for x, y in zip(a["min"], b["min"])],
        "max": [max(x, y) for x, y in zip(a["max"], b["max"])],
    }


def merge_class_stats(*parts: dict) -> dict:
    """Merges several {class: stats} dicts into one."""
    merged: dict = {}
    for part in parts:
        for c, s in part.items():
            merged[c] = add_stats(merged[c], s) if c in merged else s
    return merged


def stats_from_rows(rows: list, features: list, label: str) -> dict:
    """Computes {class: stats} from rows (dicts), skipping incomplete rows."""
    stats: dict = {}
    for row in rows:
        x = feature_vector(row, features)
        y = row.get(label)
        if x is None or y is None or y == "":
            continue
        s = stats.setdefault(str(y), empty_stats(len(features)))
        s["n"] += 1
        for j, v in enumerate(x):
            s["sum"][j] += v
            s["min"][j] = min(s["min"][j], v)
            s["max"][j] = max(s["max"][j], v)
    return stats


def model_from_stats(stats: dict, features: list) -> dict:
    """Builds the SEFR model from {class: stats} and returns it as a plain dict."""
    d = len(features)
    classes = sorted(c for c, s in stats.items() if s["n"] > 0)
    if len(classes) < 2:
        raise ValueError(f"need rows from at least two classes, found {classes}")
    counts = {c: stats[c]["n"] for c in classes}
    sums = {c: stats[c]["sum"] for c in classes}
    lo = [min(stats[c]["min"][j] for c in classes) for j in range(d)]
    hi = [max(stats[c]["max"][j] for c in classes) for j in range(d)]
    n_total = sum(counts.values())
    varies = [h > m for m, h in zip(lo, hi)]
    span = [h - m if v else 1.0 for m, h, v in zip(lo, hi, varies)]
    total_sum = [sum(sums[c][j] for c in classes) for j in range(d)]

    def scaled(total: float, count: int, j: int) -> float:
        # Rounding can put a mean a hair outside [min, max], so clip it back. A
        # constant feature is 0, which gives it weight 0: its weight would otherwise
        # come from rounding errors, and a later change of its value would outweigh
        # every other feature.
        return (
            min(max((total / count - lo[j]) / span[j], 0.0), 1.0) if varies[j] else 0.0
        )

    # Two classes need one weight vector, scored for the second class.
    heads = classes[1:] if len(classes) == 2 else classes
    weights, bias = [], []
    for c in heads:
        n_pos, n_neg = counts[c], n_total - counts[c]
        p = [scaled(sums[c][j], n_pos, j) for j in range(d)]
        n = [scaled(total_sum[j] - sums[c][j], n_neg, j) for j in range(d)]
        w = [(pj - nj) / (pj + nj) if pj + nj > 0 else 0.0 for pj, nj in zip(p, n)]
        pos_score = sum(wj * pj for wj, pj in zip(w, p))
        neg_score = sum(wj * nj for wj, nj in zip(w, n))
        weights.append(w)
        bias.append((n_neg * pos_score + n_pos * neg_score) / n_total)

    return {
        "features": list(features),
        "classes": classes,
        "weights": weights,
        "bias": bias,
        "min": lo,
        "range": span,
        "samples": n_total,
        "constant": [f for f, v in zip(features, varies) if not v],
    }


def train_sefr(rows: list, features: list, label: str) -> dict:
    """Trains SEFR on rows (dicts). The plugin itself trains from SQL aggregates."""
    return model_from_stats(stats_from_rows(rows, features, label), features)


def predict_sefr(model: dict, x: list) -> tuple:
    """Returns (label, score) for one feature vector."""
    z = [(v - m) / r for v, m, r in zip(x, model["min"], model["range"])]
    scores = [
        sum(wj * zj for wj, zj in zip(w, z)) - b
        for w, b in zip(model["weights"], model["bias"])
    ]
    classes = model["classes"]
    if len(classes) == 2:
        return (classes[1] if scores[0] > 0 else classes[0]), scores[0]
    best = max(range(len(scores)), key=scores.__getitem__)
    return classes[best], scores[best]


def accuracy(model: dict, rows: list, label: str) -> tuple:
    """Returns (accuracy, number of rows scored) of the model on rows."""
    correct = scored = 0
    for row in rows:
        x = feature_vector(row, model["features"])
        y = row.get(label)
        if x is None or y is None or y == "":
            continue
        scored += 1
        correct += predict_sefr(model, x)[0] == str(y)
    return (correct / scored if scored else None), scored


def feature_vector(row: dict, features: list) -> list | None:
    """Reads the features of a row as floats, or None if one is missing."""
    x = []
    for name in features:
        v = row.get(name)
        if isinstance(v, bool) or not isinstance(v, (int, float)) or math.isnan(v):
            return None
        x.append(float(v))
    return x


def parse_names(value: str | None, what: str) -> list:
    names = (value or "").split()
    for name in names:
        if not _NAME.match(name):
            raise ValueError(f"invalid {what} name: {name!r}")
    return names


def parse_window(value: str | None) -> int:
    """Returns the window length in seconds."""
    match = _WINDOW.match((value or "1d").strip())
    if not match or int(match.group(1)) == 0:
        raise ValueError(f"invalid window {value!r}, use for example 30m, 24h or 7d")
    return int(match.group(1)) * _SECONDS[match.group(2)]


def is_true(value: str | None) -> bool:
    return str(value).strip().lower() in ("true", "1", "yes")


def sql_time(ns: int) -> str:
    """Formats a nanosecond timestamp as an RFC 3339 literal for SQL."""
    dt = datetime.fromtimestamp(ns // 1_000_000_000, tz=timezone.utc)
    return f"'{dt:%Y-%m-%dT%H:%M:%S}.{ns % 1_000_000_000:09d}Z'"


def table_schema(influxdb3_local, table: str) -> dict:
    """Returns {column: data type} for a table of the trigger's database."""
    rows = influxdb3_local.query(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'iox' AND table_name = $table",
        {"table": table},
    )
    return {r["column_name"]: r["data_type"] for r in rows}


def check_columns(schema: dict, table: str, features: list, label: str) -> None:
    """Checks the training columns against the table schema."""
    if not schema:
        raise ValueError(f"table {table!r} does not exist or has no columns")
    if len(set(features)) != len(features):
        raise ValueError(f"features must not repeat a name: {' '.join(features)}")
    if label in features:
        raise ValueError(f"the label {label!r} cannot also be a feature")
    for name in features:
        if name not in schema:
            raise ValueError(f"feature {name!r} is not a column of {table!r}")
        if schema[name] not in NUMERIC_TYPES:
            kind = "a tag" if schema[name] == TAG_TYPE else f"of type {schema[name]}"
            raise ValueError(
                f"feature {name!r} of {table!r} is {kind}, not a numeric field"
            )
    if label not in schema:
        raise ValueError(f"label {label!r} is not a column of {table!r}")


def class_stats(influxdb3_local, table, features, label, start, split) -> tuple:
    """Gets per-class statistics with one GROUP BY query.

    Returns two {class: stats} dicts, for the rows before split and from split on.
    """
    parts = []
    for j, f in enumerate(features):
        # A sum of an Int64 or UInt64 column can overflow without an error.
        parts += [
            f'sum(CAST("{f}" AS DOUBLE)) AS s{j}',
            f'min("{f}") AS lo{j}',
            f'max("{f}") AS hi{j}',
        ]
    not_null = "".join(f' AND "{f}" IS NOT NULL' for f in features)
    query = (
        f'SELECT CAST("{label}" AS VARCHAR) AS label, '
        f"CASE WHEN time >= {split} THEN 1 ELSE 0 END AS recent, "
        f"count(*) AS n, {', '.join(parts)} "
        f'FROM "{table}" WHERE time >= {start} AND "{label}" IS NOT NULL{not_null} '
        "GROUP BY 1, 2"
    )
    older: dict = {}
    recent: dict = {}
    for row in influxdb3_local.query(query):
        if row["label"] in (None, ""):
            continue
        stats = {
            "n": int(row["n"]),
            "sum": [float(row[f"s{j}"]) for j in range(len(features))],
            "min": [float(row[f"lo{j}"]) for j in range(len(features))],
            "max": [float(row[f"hi{j}"]) for j in range(len(features))],
        }
        (recent if row["recent"] else older)[row["label"]] = stats
    return older, recent


def latest_model(influxdb3_local, model_name: str) -> dict | None:
    """Reads the newest model stored under model_name, or None."""
    if not table_schema(influxdb3_local, MODEL_TABLE):
        return None  # Nothing has been trained in this database yet.
    rows = influxdb3_local.query(
        f'SELECT model_json FROM "{MODEL_TABLE}" WHERE model = $model '
        "ORDER BY time DESC LIMIT 1",
        {"model": model_name},
    )
    return json.loads(rows[0]["model_json"]) if rows else None


class BatchLines:
    """Several LineBuilders sent in one write_sync call."""

    def __init__(self, lines: list):
        self.lines = lines

    def build(self) -> str:
        return "\n".join(str(line.build()) for line in self.lines)


def process_scheduled_call(influxdb3_local, call_time, args: dict | None = None):
    """Trains a model on the labelled rows of the last window and stores it."""
    task_id = str(uuid.uuid4())
    try:
        train(influxdb3_local, args or {}, task_id)
    except Exception as e:
        influxdb3_local.error(f"[{task_id}] Training failed: {e}")


def train(influxdb3_local, args: dict, task_id: str) -> None:
    try:
        table = parse_names(args.get("table"), "table")
        features = parse_names(args.get("features"), "feature")
        label = parse_names(args.get("label"), "label")
        if len(table) != 1 or not features or len(label) != 1:
            raise ValueError("table, features and label are required")
        table, label = table[0], label[0]
        model_name = args.get("model_name") or table
        window = parse_window(args.get("window"))
        check_columns(table_schema(influxdb3_local, table), table, features, label)
    except ValueError as e:
        influxdb3_local.error(f"[{task_id}] {e}")
        return

    now = time.time_ns()
    start = sql_time(now - window * 1_000_000_000)
    split = sql_time(now - int(window * HOLDOUT_FRACTION * 1_000_000_000))
    older, recent = class_stats(influxdb3_local, table, features, label, start, split)
    model = model_from_stats(merge_class_stats(older, recent), features)

    # Accuracy on unseen rows: train on the older part of the window only and
    # score the newest part. The stored model is trained on the whole window.
    holdout, scored = None, 0
    if len(older) >= 2 and recent:
        columns = ", ".join(f'"{f}"' for f in features)
        not_null = "".join(f' AND "{f}" IS NOT NULL' for f in features)
        # The label is cast as in training, so that a boolean label compares as
        # true/false on both sides. The engine returns rows series by series, so
        # the sample is drawn at random rather than taken from the first series.
        rows = influxdb3_local.query(
            f'SELECT {columns}, CAST("{label}" AS VARCHAR) AS "{label}" '
            f'FROM "{table}" WHERE time >= {split} AND "{label}" IS NOT NULL{not_null} '
            f"ORDER BY random() LIMIT {HOLDOUT_ROWS}"
        )
        holdout, scored = accuracy(model_from_stats(older, features), rows, label)
    if holdout is not None:
        measured = f"accuracy {holdout:.3f} on {scored} held-out rows"
    elif not recent:
        measured = "no held-out accuracy (the newest fifth of the window has no rows)"
    else:
        measured = (
            "no held-out accuracy (the older four fifths of the window have fewer "
            "than two classes; rows written without a timestamp all get the time "
            "of the write)"
        )
    influxdb3_local.info(
        f"[{task_id}] Trained {model_name} on {model['samples']} rows, "
        f"classes {', '.join(model['classes'])}, {measured}"
    )
    if model["constant"]:
        influxdb3_local.info(
            f"[{task_id}] Features {model['constant']} are constant in the window "
            "and get weight 0"
        )

    previous = latest_model(influxdb3_local, model_name)
    if previous is not None:
        missing = sorted(set(previous["classes"]) - set(model["classes"]))
        added = sorted(set(model["classes"]) - set(previous["classes"]))
        if added:
            influxdb3_local.info(f"[{task_id}] New classes in {model_name}: {added}")
        if missing:
            if not is_true(args.get("allow_missing_classes")):
                influxdb3_local.warn(
                    f"[{task_id}] Classes {missing} of {model_name} have no rows in "
                    "the window, keeping the previous model "
                    "(set allow_missing_classes=true to replace it anyway)"
                )
                return
            influxdb3_local.warn(
                f"[{task_id}] Classes {missing} of {model_name} have no rows in the "
                "window and are dropped from the new model"
            )

    if is_true(args.get("dry_run")):
        return
    line = (
        LineBuilder(MODEL_TABLE)  # noqa: F821 - provided by the processing engine
        .tag("model", model_name)
        .string_field("model_json", json.dumps(model))
        .int64_field("samples", model["samples"])
        .int64_field("classes", len(model["classes"]))
        .int64_field("holdout_rows", scored)
    )
    if holdout is not None:
        line.float64_field("holdout_accuracy", holdout)
    try:
        influxdb3_local.write_sync(line, no_sync=False)
    except Exception as e:
        influxdb3_local.error(f"[{task_id}] Could not store {model_name}: {e}")


def check_target(name: str) -> str:
    """Rejects table names that line protocol would not store as written."""
    if name.startswith("#") or any(c in name for c in "\\\n\r"):
        raise ValueError(
            f"invalid target table {name!r}: it must not start with # or contain "
            "a backslash or a line break"
        )
    return name


def cached(influxdb3_local, key: str, load):
    """Returns the trigger-cached value for key, calling load() when it expired."""
    value = influxdb3_local.cache.get(key)
    if value is None:
        value = load()
        if value is not None:
            influxdb3_local.cache.put(key, value, ttl=CACHE_TTL_SECONDS)
    return value


def tag_columns(influxdb3_local, table: str) -> list:
    schema = table_schema(influxdb3_local, table)
    return sorted(name for name, data_type in schema.items() if data_type == TAG_TYPE)


def process_writes(influxdb3_local, table_batches: list, args: dict | None = None):
    """Labels each new row with the model's prediction."""
    task_id = str(uuid.uuid4())
    try:
        predict(influxdb3_local, table_batches, args or {}, task_id)
    except Exception as e:
        influxdb3_local.error(f"[{task_id}] Prediction failed: {e}")


def predict(influxdb3_local, table_batches: list, args: dict, task_id: str) -> None:
    model_name = args.get("model_name")
    if not model_name:
        influxdb3_local.error(f"[{task_id}] model_name is required")
        return
    try:
        tags = parse_names(args.get("tags"), "tag") if args.get("tags") else None
        if tags and {MODEL_TAG, SOURCE_TAG} & set(tags):
            raise ValueError(f"tags cannot include {MODEL_TAG} or {SOURCE_TAG}")
        target_table = args.get("target_table") or None
        if target_table:
            check_target(target_table)
    except ValueError as e:
        influxdb3_local.error(f"[{task_id}] {e}")
        return
    try:
        model = cached(
            influxdb3_local,
            f"model:{model_name}",
            lambda: latest_model(influxdb3_local, model_name),
        )
    except Exception as e:
        influxdb3_local.error(f"[{task_id}] Could not load model {model_name}: {e}")
        return
    if model is None:
        influxdb3_local.warn(f"[{task_id}] No model {model_name} yet, skipping")
        return

    dry_run = is_true(args.get("dry_run"))
    written = 0
    for batch in table_batches:
        source = batch["table_name"]
        target = target_table or f"{source}_predictions"
        # Never predict on our own output, or an all_tables trigger would feed itself.
        if source in (target, MODEL_TABLE) or source.endswith("_predictions"):
            continue
        # Several source tables can share one target table, so their predictions
        # need a tag that tells them apart.
        own_tags = {MODEL_TAG: model_name}
        if target_table:
            own_tags[SOURCE_TAG] = source
        try:
            check_target(target)
            written += predict_batch(
                influxdb3_local, model, batch, target, tags, own_tags, dry_run, task_id
            )
        except Exception as e:
            influxdb3_local.error(
                f"[{task_id}] Predicting rows of {source} failed: {e}"
            )
    if written:
        influxdb3_local.info(f"[{task_id}] Wrote {written} predictions")


def predict_batch(
    influxdb3_local, model, batch, target, tags, own_tags, dry_run, task_id
) -> int:
    source = batch["table_name"]
    if tags is None:
        tags = cached(
            influxdb3_local,
            f"tags:{source}",
            lambda: tag_columns(influxdb3_local, source),
        )
        # A source column with the name of one of our own tags is not copied.
        tags = [tag for tag in tags if tag not in own_tags]
    lines = []
    for row in batch["rows"]:
        x = feature_vector(row, model["features"])
        if x is None:
            continue
        predicted, score = predict_sefr(model, x)
        if dry_run:
            influxdb3_local.info(f"[{task_id}] {source}: {predicted} ({score:.3f})")
            continue
        line = LineBuilder(target)  # noqa: F821 - provided by the processing engine
        for tag in tags:
            if row.get(tag) not in (None, ""):
                line.tag(tag, str(row[tag]))
        for tag, value in own_tags.items():
            line.tag(tag, value)
        line.string_field("predicted", predicted).float64_field("score", score)
        if "time" in row:
            line.time_ns(row["time"])
        lines.append(line)
    if lines:
        influxdb3_local.write_sync(BatchLines(lines), no_sync=True)
    return len(lines)
