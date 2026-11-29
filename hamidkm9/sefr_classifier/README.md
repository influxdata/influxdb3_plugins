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

| Parameter    | Type    | Default        | Description                                                                         |
|--------------|---------|----------------|-------------------------------------------------------------------------------------|
| `table`      | string  | required       | Table that holds the labelled training rows                                         |
| `features`   | string  | required       | Space-separated numeric fields to learn from, for example `vibration temperature`   |
| `label`      | string  | required       | Tag or field that holds the class of each row; rows where it is empty are skipped   |
| `window`     | string  | `1d`           | How far back to read training rows: a number and a unit (`s`, `m`, `h`, `d` or `w`) |
| `model_name` | string  | the table name | Name the model is stored under, so the write trigger can find it                    |
| `dry_run`    | boolean | `false`        | If `true`, trains and logs the result without storing the model                     |

### Data write trigger parameters (prediction)

| Parameter      | Type    | Default                      | Description                                                     |
|----------------|---------|------------------------------|-----------------------------------------------------------------|
| `model_name`   | string  | required                     | Model to predict with, as trained by the scheduled trigger      |
| `target_table` | string  | `<source table>_predictions` | Table to write predictions to                                   |
| `tags`         | string  | none                         | Space-separated columns to copy from each row to its prediction |
| `dry_run`      | boolean | `false`                      | If `true`, logs predictions without writing them                |

## Data requirements

- The training table needs at least two classes in the `label` column within the window.
- Feature columns must be numeric fields.
  Rows with a missing or non-numeric feature are skipped, both in training and in prediction.
- The label can be a tag or a field.
  Predictions are always written as a string field.

## How it works

SEFR scales every feature to the 0 to 1 range seen in training.
For each class, it compares the average of each feature in that class with the average in all other rows.
The weight is `(p - n) / (p + n)`, so it always lies between -1 and 1, and the threshold sits between the two groups' average scores.
With more than two classes there is one weight vector per class, and the class with the highest score wins.

Because the model only needs per-class sums, counts and the minimum and maximum of each feature, training reads each row once.
Training on a few hundred thousand rows is fast, and a prediction is one short dot product per class.

The trained model is stored in two places:

- the processing engine's global cache, where the write trigger reads it
- a `sefr_models` table, one row per training run, so the model survives a restart and you can see its history

## Installation steps

1. Start InfluxDB 3 with the Processing Engine enabled (`--plugin-dir /path/to/plugins`):

   ```bash
   influxdb3 serve \
     --node-id node0 \
     --object-store file \
     --data-dir ~/.influxdb3 \
     --plugin-dir ~/.plugins
   ```

2. No extra Python packages are needed.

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
  --trigger-arguments 'model_name=pump_state,tags=machine' \
  sefr_predict
```

## Example usage

### Example 1: Learn pump states and label new readings

This example trains on 300 readings labelled `idle`, `run` or `fault`, then labels three new readings that have no label.

```bash
# Labelled training data (the state tag is the label)
influxdb3 write \
  --database factory \
  "pump,machine=p0,state=idle vibration=0.21,temperature=29.8,current=0.4"
# ...and so on, 100 rows per state

# After the scheduled trigger has run, check the model
influxdb3 query \
  --database factory \
  "SELECT model, samples, classes, train_accuracy FROM sefr_models"

# New readings without a label
influxdb3 write \
  --database factory \
  "pump,machine=p1 vibration=0.25,temperature=31.0,current=0.6
pump,machine=p2 vibration=2.1,temperature=54.0,current=7.8
pump,machine=p3 vibration=6.3,temperature=77.0,current=12.4"

# Read the predictions
influxdb3 query \
  --database factory \
  "SELECT machine, predicted, score FROM pump_predictions ORDER BY machine"
```

### Expected output

The model:

```text
model      | samples | classes | train_accuracy
-----------|---------|---------|---------------
pump_state | 300     | 3       | 0.957
```

The predictions:

```text
machine | predicted | score
--------|-----------|------
p1      | idle      | 0.241
p2      | run       | 0.001
p3      | fault     | 0.214
```

The score is the winning class's `w . x - b`.
A score near zero, like `p2` here, means the reading sits close to the boundary between classes.

### Example 2: Check a model before using it

Set `dry_run=true` on the scheduled trigger to see the training accuracy in the logs without storing a model:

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

Reads the labelled rows of the window, trains SEFR, logs the training accuracy and stores the model in the cache and in `sefr_models`.

#### `process_writes(influxdb3_local, table_batches, args)`

Loads the model, from the cache or else from the latest row in `sefr_models`, and writes one prediction per new row.
It never reads its own output: tables named `sefr_models` or ending in `_predictions` are skipped, so an `all_tables` trigger does not feed itself.

#### `train_sefr(rows, features, label)` and `predict_sefr(model, x)`

The classifier itself, in plain Python.

## Troubleshooting

### Common issues

#### Issue: "No model pump_state yet, skipping"

**Solution**: The write trigger has nothing to predict with until the scheduled trigger has run once.
Check that `model_name` is the same in both triggers.

#### Issue: "need rows from at least two classes"

**Solution**: The window holds only one class, or the `label` column is empty.
Widen `window` or check the label name.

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

- Training time grows linearly with the number of rows, features and classes.
- SEFR is a linear model.
  If your classes cannot be separated by a straight boundary, add features that can, such as a rolling mean or a frequency band.

## Questions/Comments

For questions or comments about this plugin, please open an issue in the [influxdb3_plugins repository](https://github.com/influxdata/influxdb3_plugins/issues).
