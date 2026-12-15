"""Simulated history-based light-curve model with batched inference."""

import asyncio

from arandu.enrichment import EnrichmentResult


ENRICHER_NAME = "lightcurve-summary"
ENRICHER_VERSION = "1.1.0"
SIMULATED_LATENCY_SECONDS = 0.6


def _enrich(alert, context=None):
    source = alert["diaSource"]
    history = context.get_selected_history(alert) if context is not None else []
    current_mjd = source.get("midpointMjd", source.get("midpointMjdTai"))
    previous_mjds = [row.get("midpointMjd", row.get("midpointMjdTai")) for row in history]
    previous_mjds = [value for value in previous_mjds if value is not None]
    previous_fluxes = [float(row["psfFlux"]) for row in history if row.get("psfFlux") is not None]
    baseline_days = (
        current_mjd - min(previous_mjds)
        if previous_mjds and current_mjd is not None
        else 0.0
    )
    mean_previous_flux = sum(previous_fluxes) / len(previous_fluxes) if previous_fluxes else None
    current_flux = source.get("psfFlux")
    flux_ratio = (
        float(current_flux) / mean_previous_flux
        if current_flux is not None and mean_previous_flux not in (None, 0.0)
        else None
    )
    return EnrichmentResult(
        alert=alert,
        value={"n_previous_detections": len(history), "baseline_days": round(baseline_days, 5)},
        additionals={"mean_previous_psf_flux": mean_previous_flux, "current_to_mean_flux_ratio": flux_ratio},
    )


async def enrich_alert(alert, context=None):
    await asyncio.sleep(SIMULATED_LATENCY_SECONDS)
    return _enrich(alert, context)


async def enrich_alert_batch(alerts, context=None):
    await asyncio.sleep(SIMULATED_LATENCY_SECONDS)
    return [_enrich(alert, context) for alert in alerts]
