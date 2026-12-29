# SEFR Classifier

⚡ scheduled, data-write 🏷️ classification, machine-learning, monitoring 🔧 InfluxDB 3 Core, InfluxDB 3 Enterprise

## Description

The SEFR Classifier plugin learns to label sensor readings from rows you have already labelled, and then labels new rows as they arrive.
A scheduled trigger trains the model on a recent window of labelled data, so the model keeps up as machines and conditions change.
A data write trigger predicts a class for every new row and writes it to a predictions table.
It uses [SEFR](https://arxiv.org/abs/2006.04620), a linear classifier that trains in one pass with no hyperparameters, and needs no extra Python packages.

## Configuration

Plugin parameters may be specified as key-value pairs in the `--trigger-arguments` flag (CLI) or in the `trigger_arguments` field (API) when creating a trigger.
The two trigger types take different parameters.

### Plugin metadata

This plugin includes a JSON metadata schema in its docstring that defines supported trigger types and configuration parameters.
This metadata enables the [InfluxDB 3 Explorer](https://docs.influxdata.com/influxdb3/explorer/) UI to display and configure the plugin.

### Scheduled trigger parameters (training)

| Parameter               | Type    | Default        | Description                                                                                   |
|-------------------------|---------|----------------|-----------------------------------------------------------------------------------------------|
| `table`                 | string  | required       | Table that holds the labelled training rows                                                   |
| `features`              | string  | required       | Space-separated numeric fields to learn from, for example `vibration temperature`             |
| `label`                 | string  | required       | Tag or field that holds the class of each row; rows where it is empty are skipped             |
| `window`                | string  | `1d`           | How far back to read training rows: a number and a unit (`s`, `m`, `h`, `d` or `w`)           |
| `model_name`            | string  | the table name | Name the model is stored under, so the write trigger can find it                              |
| `allow_missing_classes` | boolean | `false`        | If `true`, replaces the previous model even when one of its classes has no rows in the window |
| `dry_run`               | boolean | `false`        | If `true`, trains and logs the result without storing the model                               |

### Data write trigger parameters (prediction)

| Parameter      | Type    | Default                             | Description                                                                                    |
|----------------|---------|-------------------------------------|------------------------------------------------------------------------------------------------|
| `model_name`   | string  | required                            | Model to predict with, as trained by the scheduled trigger                                     |
| `target_table` | string  | `<source table>_predictions`        | Table to write predictions to; it must not start with `#` or contain a backslash or line break |
| `tags`         | string  | all tag columns of the source table | Space-separated columns to copy from each row to its prediction                                |
| `dry_run`      | boolean | `false`                             | If `true`, logs predictions without writing them                                               |

## Data requirements

- The training table needs at least two classes in the `label` column within the window.
- Feature columns must be numeric fields (integer or float), each named once, and different from the label.
  The plugin checks this against the table schema before training and names the column that does not fit.
- Rows with a missing feature are skipped, both in training and in prediction.
- The label can be a tag or a field, for example a string, an integer or a boolean.
  Predictions are always written as a string field, so a boolean label is predicted as `true` or `false`.
- The scheduled trigger and the write trigger must run in the same database, because the model is stored in that database.

## How it works

SEFR scales every feature to the 0 to 1 range seen in training.
For each class, it compares the average of each feature in that class with the average in all other rows.
The weight is `(p - n) / (p + n)`, so it always lies between -1 and 1, and the threshold sits between the two groups' average scores.
A feature that is constant in the window says nothing about the classes, so it gets weight 0, and the training log names it.
Otherwise its weight would come from rounding errors, and a later change of its value, such as a new setpoint, could outweigh all other features.
With more than two classes there is one weight vector per class, and the class with the highest score wins.

The model only needs the count, sum, minimum and maximum of each feature per class.
The plugin gets these from a single `GROUP BY` query, so the training rows are never loaded into Python, and the plugin's memory use does not grow with the size of the window.

### Accuracy

The accuracy in the log and in `sefr_models` is measured on rows the model has not seen.
The plugin trains a second model on the older 80% of the window and scores it on the newest 20%, using a random sample of at most 10,000 of those rows.
The model it stores is still trained on the whole window.

If the newest 20% is empty, or the older part has fewer than two classes, no accuracy is reported and the `sefr_models` row has no `holdout_accuracy` value.
Until a run has measured one, the table has no `holdout_accuracy` column at all, so a query that names it fails.
Rows written without a timestamp get the time of the write, so write historical training data with its own timestamps, as in Example 1.

### Prediction tags

Each prediction gets a `model_name` tag with the model that made it, so write triggers with different models can share a target table without overwriting each other.
If `target_table` is set, each prediction also gets a `source_table` tag, because rows from several source tables can then end up in one table.
The source row's own tags are copied too: all tag columns by default, or the ones listed in `tags`.
A source column with the name of a tag the plugin sets is not copied, and `tags` cannot list `model_name` or `source_table`.

### Where the model is stored

Each training run writes one row to the `sefr_models` table of the trigger's database, so you can see the model's history.
The write trigger reads the newest row for its `model_name` and keeps it in its own cache for 60 seconds, so a retrained model is used within a minute.

### When a class goes missing

If a class of the previous model, such as a rare `fault`, has no rows in the window, the plugin logs a warning and keeps the previous model.
Otherwise that class would disappear from the predictions until it shows up in the window again.
Set `allow_missing_classes=true` to replace the model anyway.
New classes are added to the model and logged.

## Installation steps

1. Start InfluxDB 3.8.2 or later with the Processing Engine enabled (`--plugin-dir /path/to/plugins`):

   ```bash
   influxdb3 serve \
     --node-id node0 \
     --object-store file \
     --data-dir ~/.influxdb3 \
     --plugin-dir ~/.plugins
   ```

2. Create the database the examples use:

   ```bash
   influxdb3 create database factory
   ```

3. No extra Python packages are needed.

## Trigger setup

### Scheduled trigger

Retrain every hour on the last seven days of labelled rows:

```bash
influxdb3 create trigger \
  --database factory \
  --path "gh:hamidkm9/sefr_classifier/sefr_classifier.py" \
  --trigger-spec "every:1h" \
  --trigger-arguments 'table=pump,features=vibration temperature current,label=state,window=7d,model_name=pump_state' \
  sefr_train
```

### Data write trigger

Label every new row written to the `pump` table:

```bash
influxdb3 create trigger \
  --database factory \
  --path "gh:hamidkm9/sefr_classifier/sefr_classifier.py" \
  --trigger-spec "table:pump" \
  --trigger-arguments 'model_name=pump_state' \
  sefr_predict
```

## Example usage

### Example 1: Learn pump states and label new readings

This example trains on 300 readings from the last six days, labelled `idle`, `run` or `fault`.
Then it labels three new readings that have no label and were written at the same time.

The training rows need timestamps spread over the window, because the accuracy is measured on the newest 20% of it.
This script writes one reading every 28.8 minutes, going back from now:

```bash
# Labelled training data (the state tag is the label), 100 rows per state
python3 - > pump_train.lp <<'EOF'
import random
import time

random.seed(1)
now = int(time.time())
centers = {"idle": (0.2, 30.0, 0.5), "run": (2.0, 55.0, 8.0), "fault": (6.0, 78.0, 12.5)}
for i in range(300):
    state = ["idle", "run", "fault"][i % 3]
    vibration, temperature, current = centers[state]
    print(
        f"pump,machine=p{i % 5},state={state} "
        f"vibration={abs(random.gauss(vibration, 1.2)):.2f},"
        f"temperature={random.gauss(temperature, 10):.1f},"
        f"current={abs(random.gauss(current, 3)):.1f} "
        f"{now - i * 1728}"
    )
EOF
influxdb3 write --database factory --precision s --file pump_train.lp

# After the scheduled trigger has run, check the newest model
influxdb3 query \
  --database factory \
  "SELECT model, samples, classes, holdout_rows, round(holdout_accuracy, 3) AS holdout_accuracy FROM sefr_models ORDER BY time DESC LIMIT 1"

# New readings without a label, written together so they share a timestamp
influxdb3 write \
  --database factory \
  "pump,machine=p1 vibration=0.25,temperature=31.0,current=0.6
pump,machine=p2 vibration=2.1,temperature=54.0,current=7.8
pump,machine=p3 vibration=6.3,temperature=77.0,current=12.4"

# Read the predictions
influxdb3 query \
  --database factory \
  "SELECT machine, model_name, predicted, round(score, 3) AS score FROM pump_predictions ORDER BY machine"
```

### Expected output

The model:

```text
model      | samples | classes | holdout_rows | holdout_accuracy
-----------|---------|---------|--------------|-----------------
pump_state | 300     | 3       | 70           | 0.971
```

The 70 held-out rows are the readings of the last 1.4 days, the newest 20% of the seven-day window.
If the trigger runs a while after the write, a few of them have moved into the older part, so your count can be slightly lower.

The predictions:

```text
machine | model_name | predicted | score
--------|------------|-----------|------
p1      | pump_state | idle      | 0.284
p2      | pump_state | run       | 0.009
p3      | pump_state | fault     | 0.199
```

The `machine` tag is copied to each prediction, so readings from different machines with the same timestamp stay separate.
The `model_name` tag keeps them apart from the predictions of other models in the same table.
The score is the winning class's `w . x - b`.
A score near zero, like `p2` here, means the reading sits close to the boundary between classes.

### Example 2: Check a model before using it

Set `dry_run=true` on the scheduled trigger to see the accuracy in the logs without storing a model:

```bash
influxdb3 create trigger \
  --database factory \
  --path "gh:hamidkm9/sefr_classifier/sefr_classifier.py" \
  --trigger-spec "every:10m" \
  --trigger-arguments 'table=pump,features=vibration temperature current,label=state,dry_run=true' \
  sefr_try
```

## Code overview

### Files

- `sefr_classifier.py`: the plugin, with the training and prediction handlers
- `test_sefr_classifier.py`: unit tests with a mocked processing engine (`pytest test_sefr_classifier.py`)
- `manifest.toml`: plugin manifest

### Main functions

#### `process_scheduled_call(influxdb3_local, call_time, args)`

Checks the columns against the table schema, reads the per-class statistics of the window with one query, trains SEFR, measures the accuracy on the newest 20% of the window, and writes the model to `sefr_models` with `write_sync`.

#### `process_writes(influxdb3_local, table_batches, args)`

Loads the newest model from `sefr_models` (cached for 60 seconds) and writes one prediction per new row, tagged as described in [Prediction tags](#prediction-tags).
Each table batch is handled on its own, so an error in one batch is logged and the others are still written.
It never reads its own output: tables named `sefr_models` or ending in `_predictions` are skipped, so an `all_tables` trigger does not feed itself.

#### `model_from_stats(stats, features)` and `predict_sefr(model, x)`

The classifier itself, in plain Python.

## Troubleshooting

### Common issues

#### Issue: "No model pump_state yet, skipping"

**Solution**: The write trigger has nothing to predict with until the scheduled trigger has run once.
Check that `model_name` is the same in both triggers and that both triggers use the same database.

#### Issue: "need rows from at least two classes"

**Solution**: The window holds only one class, or the `label` column is empty.
Widen `window` or check the label name.

#### Issue: "no held-out accuracy (the older four fifths of the window have fewer than two classes; ...)"

**Solution**: The training rows probably all have the time they were written, so they all fall in the newest 20% of the window.
Write historical rows with their own timestamps, as in Example 1, or wait until the window has filled with labelled rows.

#### Issue: "invalid target table '#preds'"

**Solution**: In line protocol, a line that starts with `#` is a comment and a backslash escapes the next character, so such a table name would not be stored as written.
Choose a name without them.

#### Issue: "feature 'machine' of 'pump' is a tag, not a numeric field"

**Solution**: Features must be numeric fields.
Remove the column from `features`, or use it as the `label` instead.

#### Issue: "Classes ['fault'] of pump_state have no rows in the window, keeping the previous model"

**Solution**: The window contains no rows of a class the previous model knew.
Widen `window` so that it includes the rare class, or set `allow_missing_classes=true` if the class no longer exists.

#### Issue: Predictions are missing for some rows

**Solution**: Rows with a missing or non-numeric feature are skipped.
Check that every feature named in training is present in the new rows.

### Viewing logs

Logs are stored in the trigger's database:

```bash
influxdb3 query \
  --database factory \
  "SELECT * FROM system.processing_engine_logs WHERE trigger_name = 'sefr_train' ORDER BY event_time DESC"
```

### Performance considerations

- Training runs one aggregate query in the database and reads a random sample of at most 10,000 rows back to measure the accuracy, so memory use does not depend on the size of the window.
- Prediction is one short dot product per class for each new row.
- SEFR is a linear model.
  If your classes cannot be separated by a straight boundary, add features that can, such as a rolling mean or a frequency band.

## Questions/Comments

For questions or comments about this plugin, please open an issue in the [influxdb3_plugins repository](https://github.com/influxdata/influxdb3_plugins/issues).
