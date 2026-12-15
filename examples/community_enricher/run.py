"""Run the example with only the Python standard library."""

from model import predict_batch


sample_alert = {
    "diaSourceId": 1001,
    "diaSource": {"snr": 18.0, "extendedness": 0.1},
    "prvDiaSources": [{"diaSourceId": 9001}, {"diaSourceId": 9002}],
    # The real pipeline supplies FITS bytes here when cutouts are enabled.
    "cutoutDifference": b"example-fits-bytes",
    "cutoutScience": b"example-fits-bytes",
    "cutoutTemplate": None,
}


def main():
    alerts = [sample_alert, {**sample_alert, "diaSourceId": 1002}]
    histories = [alert.get("prvDiaSources") or [] for alert in alerts]
    predictions = predict_batch(alerts, histories)
    for alert, prediction in zip(alerts, predictions):
        print(alert["diaSourceId"], prediction)


if __name__ == "__main__":
    main()
