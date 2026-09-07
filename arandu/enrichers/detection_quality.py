"""Detection-quality enricher based on flags and signal-to-noise."""

from arandu.enrichment import EnrichmentResult


ENRICHER_NAME = "detection-quality"
ENRICHER_VERSION = "1.0.0"


def enrich_alert(alert, context=None):
    del context
    source = alert["diaSource"]
    snr = float(source.get("snr") or 0.0)
    flags = int(source.get("flags") or 0)
    bad_pixels = any(
        source.get(key)
        for key in ("pixelFlags_bad", "pixelFlags_edge", "pixelFlags_saturated", "pixelFlags_cr")
    )
    score = round(max(0.0, min(1.0, snr / 10.0)) * (0.0 if bad_pixels or flags else 1.0), 3)
    label = "usable" if score >= 0.7 else "review" if score > 0 else "reject"
    return EnrichmentResult(
        alert=alert,
        value={"label": label, "quality_score": score},
        additionals={"snr": snr, "flags": flags, "bad_pixel_flag": bad_pixels},
    )
