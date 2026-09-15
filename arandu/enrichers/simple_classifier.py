"""Simulated transient classifier with async and micro-batch interfaces."""

import asyncio

from arandu.enrichment import EnrichmentResult


ENRICHER_NAME = "simple-transient-classifier"
ENRICHER_VERSION = "1.1.0"
SIMULATED_LATENCY_SECONDS = 0.05


def _enrich(alert, context=None):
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

    return EnrichmentResult(
        alert=alert,
        value={"label": label, "score": score},
        additionals={
            "features": {
                "snr": snr,
                "psf_flux": flux,
                "extendedness": extendedness,
                "history_count": history_count,
            },
            "history_mode": history_mode,
        },
    )


async def enrich_alert(alert, context=None):
    await asyncio.sleep(SIMULATED_LATENCY_SECONDS)
    return _enrich(alert, context)


async def enrich_alert_batch(alerts, context=None):
    """Model-server style batch: one latency interval for the whole request."""
    await asyncio.sleep(SIMULATED_LATENCY_SECONDS)
    return [_enrich(alert, context) for alert in alerts]
