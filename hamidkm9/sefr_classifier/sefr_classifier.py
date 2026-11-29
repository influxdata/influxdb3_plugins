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
            "description": "Table to write predictions to. Defaults to <source table>_predictions.",
            "required": false
        },
        {
            "name": "tags",
            "example": "machine site",
            "description": "Space-separated columns to copy from each row to its prediction as tags.",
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
import re
import uuid

MODEL_TABLE = "sefr_models"
_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_.\-]*$")
_WINDOW = re.compile(r"^(\d+)\s*(s|m|h|d|w)$")
_UNITS = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days", "w": "weeks"}


# SEFR itself: https://arxiv.org/abs/2006.04620
#
# Every feature is min-max scaled to [0, 1]. For one class against the rest, with p
# and n the feature's mean over the class and over the other rows, the weight is
# (p - n) / (p + n). The threshold is the average of the two mean scores, each
# weighted by the size of the other group. All of this comes from per-class sums,
# so training reads the rows once.


def train_sefr(rows: list, features: list, label: str) -> dict:
    """Trains SEFR on rows (dicts) and returns the model as a plain dict."""
    d = len(features)
    sums: dict = {}
    counts: dict = {}
    lo = [float("inf")] * d
    hi = [float("-inf")] * d
    for row in rows:
        x = feature_vector(row, features)
        y = row.get(label)
        if x is None or y is None or y == "":
            continue
        y = str(y)
        s = sums.setdefault(y, [0.0] * d)
        counts[y] = counts.get(y, 0) + 1
        for j, v in enumerate(x):
            s[j] += v
            lo[j] = min(lo[j], v)
            hi[j] = max(hi[j], v)

    classes = sorted(counts)
    if len(classes) < 2:
        raise ValueError(f"need rows from at least two classes, found {classes}")
    n_total = sum(counts.values())
    span = [h - m if h > m else 1.0 for m, h in zip(lo, hi)]
    total_sum = [sum(sums[c][j] for c in classes) for j in range(d)]

    # Two classes need one weight vector, scored for the second class.
    heads = classes[1:] if len(classes) == 2 else classes
    weights, bias = [], []
    for c in heads:
        n_pos, n_neg = counts[c], n_total - counts[c]
        p = [(sums[c][j] / n_pos - lo[j]) / span[j] for j in range(d)]
        n = [((total_sum[j] - sums[c][j]) / n_neg - lo[j]) / span[j] for j in range(d)]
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
    }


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


def feature_vector(row: dict, features: list) -> list | None:
    """Reads the features of a row as floats, or None if one is missing."""
    x = []
    for name in features:
        v = row.get(name)
        if isinstance(v, bool) or not isinstance(v, (int, float)) or v != v:
            return None
        x.append(float(v))
    return x


def parse_names(value: str | None, what: str) -> list:
    names = (value or "").split()
    for name in names:
        if not _NAME.match(name):
            raise ValueError(f"invalid {what} name: {name!r}")
    return names


def parse_window(value: str | None) -> str:
    match = _WINDOW.match((value or "1d").strip())
    if not match:
        raise ValueError(f"invalid window {value!r}, use for example 30m, 24h or 7d")
    return f"{match.group(1)} {_UNITS[match.group(2)]}"


def is_true(value: str | None) -> bool:
    return str(value).strip().lower() in ("true", "1", "yes")


def cache_key(model_name: str) -> str:
    return f"sefr_classifier:{model_name}"


def process_scheduled_call(influxdb3_local, call_time, args: dict | None = None):
    """Trains a model on the labelled rows of the last window and stores it."""
    task_id = str(uuid.uuid4())
    args = args or {}
    try:
        table = parse_names(args.get("table"), "table")
        features = parse_names(args.get("features"), "feature")
        label = parse_names(args.get("label"), "label")
        if len(table) != 1 or not features or len(label) != 1:
            raise ValueError("table, features and label are required")
        table, label = table[0], label[0]
        model_name = args.get("model_name") or table
        interval = parse_window(args.get("window"))
    except ValueError as e:
        influxdb3_local.error(f"[{task_id}] {e}")
        return

    columns = ", ".join(f'"{c}"' for c in [*features, label])
    query = (
        f'SELECT {columns} FROM "{table}" '
        f"WHERE time >= now() - INTERVAL '{interval}' AND \"{label}\" IS NOT NULL"
    )
    try:
        rows = influxdb3_local.query(query)
        model = train_sefr(rows, features, label)
    except Exception as e:
        influxdb3_local.error(f"[{task_id}] Training on {table} failed: {e}")
        return

    correct = 0
    for row in rows:
        x = feature_vector(row, features)
        if x is not None and row.get(label) not in (None, ""):
            correct += predict_sefr(model, x)[0] == str(row[label])
    accuracy = correct / model["samples"]
    influxdb3_local.info(
        f"[{task_id}] Trained {model_name} on {model['samples']} rows, "
        f"{len(model['classes'])} classes, training accuracy {accuracy:.3f}"
    )
    if is_true(args.get("dry_run")):
        return

    influxdb3_local.cache.put(cache_key(model_name), model, use_global=True)
    line = (
        LineBuilder(MODEL_TABLE)  # noqa: F821 - provided by the processing engine
        .tag("model", model_name)
        .string_field("model_json", json.dumps(model))
        .int64_field("samples", model["samples"])
        .int64_field("classes", len(model["classes"]))
        .float64_field("train_accuracy", accuracy)
    )
    influxdb3_local.write(line)


def load_model(influxdb3_local, model_name: str) -> dict | None:
    """Gets the model from the cache, or the latest one written to sefr_models."""
    model = influxdb3_local.cache.get(cache_key(model_name), use_global=True)
    if model is not None:
        return model
    rows = influxdb3_local.query(
        f'SELECT model_json FROM "{MODEL_TABLE}" WHERE model = $model '
        "ORDER BY time DESC LIMIT 1",
        {"model": model_name},
    )
    if not rows:
        return None
    model = json.loads(rows[0]["model_json"])
    influxdb3_local.cache.put(cache_key(model_name), model, use_global=True)
    return model


def process_writes(influxdb3_local, table_batches: list, args: dict | None = None):
    """Labels each new row with the model's prediction."""
    task_id = str(uuid.uuid4())
    args = args or {}
    model_name = args.get("model_name")
    if not model_name:
        influxdb3_local.error(f"[{task_id}] model_name is required")
        return
    try:
        tags = parse_names(args.get("tags"), "tag")
        model = load_model(influxdb3_local, model_name)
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
        target = args.get("target_table") or f"{source}_predictions"
        # Never predict on our own output, or an all_tables trigger would feed itself.
        if source in (target, MODEL_TABLE) or source.endswith("_predictions"):
            continue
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
            line.string_field("predicted", predicted).float64_field("score", score)
            if "time" in row:
                line.time_ns(row["time"])
            influxdb3_local.write(line)
            written += 1
    if written:
        influxdb3_local.info(f"[{task_id}] Wrote {written} predictions")
