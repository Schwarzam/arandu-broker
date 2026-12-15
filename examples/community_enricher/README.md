# Community enricher example

Run locally:

```bash
python3 run.py
```

Run in Docker:

```bash
docker build -t community-enricher .
docker run --rm community-enricher
```

Modify `model.py` to implement your model. Modify `run.py` to change the input
schema and sample data used for local testing. The sample alert includes
current cutout bytes and previous detections. Add model dependencies to
`requirements.txt`.

## Model return value

`predict(alert, history)` must return one JSON-serializable dictionary for one
alert. Put the prediction and useful diagnostics in that dictionary:

```python
return {
    "label": "candidate",
    "score": 0.91,
    "features": {"snr": 18.0},
}
```

`predict_batch(alerts, histories)` must return one dictionary per input, in the
same order. Do not return a database row, FITS object, NumPy array, or bytes.
Convert those values to ordinary Python numbers, strings, lists, or
dictionaries first.


