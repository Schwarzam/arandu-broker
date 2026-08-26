"""Example enrichment plugin.

This classifier is intentionally simple: it derives a coarse label from the
current detection metrics and writes the result into existing alert fields so
the downstream worker can ingest without any schema changes.
"""

import time


def enrich_alert(alert, context=None):
    dia_source = dict(alert["diaSource"])
    snr = float(dia_source.get("snr") or 0.0)
    flux = float(dia_source.get("psfFlux") or 0.0)
    extendedness = float(dia_source.get("extendedness") or 0.0)
    history_count = 0
    history_mode = "none"

    if context is not None:
        history_count = context.count_selected_history(alert)
        history_mode = context.history_mode

    score = 0.0
    score += min(1.0, snr / 30.0) * 0.5
    score += min(1.0, flux / 20000.0) * 0.3
    score += max(0.0, 1.0 - extendedness) * 0.2
    if history_count >= 5:
        score += 0.1
    score = round(score, 3)

    if score >= 0.8:
        label = "high_confidence_transient"
    elif score >= 0.55:
        label = "candidate_transient"
    else:
        label = "low_confidence_candidate"

    dia_source["reliability"] = score

    enriched = dict(alert)
    enriched["diaSource"] = dia_source
    enriched["observation_reason"] = label
    enriched["target_name"] = (
        f"simple-classifier:{label}:history_mode={history_mode}:history={history_count}"
    )
    return enriched
