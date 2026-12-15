"""Pure model code: no Arandu, Redis, Postgres, or network dependency."""


def predict(alert, history):
    source = alert["diaSource"]
    snr = float(source.get("snr") or 0.0)
    extendedness = float(source.get("extendedness") or 0.0)
    cutout = alert.get("cutoutDifference") or alert.get("cutoutScience")
    score = round(min(1.0, snr / 20.0) * (1.0 - min(1.0, extendedness)), 3)
    label = "candidate" if score >= 0.5 else "review"
    return {
        "label": label,
        "score": score,
        "previous_detections": len(history),
        "has_cutout": cutout is not None,
        "cutout_bytes": len(cutout) if cutout is not None else 0,
    }


def predict_batch(alerts, histories):
    """Replace this loop with one model-server/GPU batch call."""
    return [predict(alert, history) for alert, history in zip(alerts, histories)]
