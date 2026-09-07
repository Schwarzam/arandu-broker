"""
Read all .avro alert files from alerts_v100/output/, shuffle them,
and post them to the pipeline at random times within X minutes.

Usage:
    python test_stream_avro_alerts.py                          # default: spread over 0 minutes
    python test_stream_avro_alerts.py --minutes 10
    python test_stream_avro_alerts.py --minutes 1 --limit 20
    python test_stream_avro_alerts.py --category supernova     # tag all alerts with a category
    python test_stream_avro_alerts.py --category all           # matches test_listen_alerts.py default
"""
import argparse
import glob
import math
import random
import time
import threading
import requests
import fastavro
import adss

AVRO_DIR  = "/home/astrodados3/gustavo/alerts_v100/output"

BASE_URL  = "https://ai-scope.cbpf.br"
SOURCE    = "RAPID"


def make_session(token):
    s = requests.Session()
    s.verify = True
    s.headers.update({"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    return s


def _ensure_category(s, name):
    """Create the category if it doesn't exist yet. Requires alert_admin / staff."""
    resp = s.get(f"{BASE_URL}/adss/v1/alerts/categories")
    resp.raise_for_status()
    existing = {c["name"] for c in resp.json()}
    if name in existing:
        print(f"Category: {name!r}  (already registered, alerts will be broadcast live)\n")
        return
    resp = s.post(
        f"{BASE_URL}/adss/v1/alerts/categories",
        json={"name": name},
    )
    if resp.status_code == 201:
        print(f"Category: {name!r}  (created — alerts will be broadcast live)\n")
    elif resp.status_code == 409:
        print(f"Category: {name!r}  (already exists — alerts will be broadcast live)\n")
    else:
        print(f"Warning: could not create category '{name}': {resp.status_code} {resp.text}\n")


def flux_njy_to_mag(flux_njy):
    if flux_njy and flux_njy > 0:
        return -2.5 * math.log10(flux_njy / 3.631e12)
    return None


def load_all_alerts(avro_dir):
    alerts = []
    count = 0
    for path in sorted(glob.glob(f"{avro_dir}/*.avro")):
        with open(path, "rb") as f:
            for record in fastavro.reader(f):
                alerts.append(record)
        print(f"  {path.split('/')[-1]:35s}  {len(alerts):>6d} alerts total")
        count += 1 # only first two files for testing
        if count == 1:
            break
    return alerts


def record_to_payload(record, category=None):
    src = record.get("diaSource", {})
    flux = src.get("psfFlux")
    return {
        "alert_id":    str(record["diaSourceId"]),
        "source":      SOURCE,
        "category":    category,
        "ra":          src.get("ra"),
        "dec":         src.get("dec"),
        "mjd":         src.get("midpointMjdTai"),
        "magnitude":   flux_njy_to_mag(flux),
        "filter_band": src.get("band"),
        "payload": {
            "snr":          src.get("snr"),
            "psfFlux":      flux,
            "psfFluxErr":   src.get("psfFluxErr"),
            "extendedness": src.get("extendedness"),
            "sharpness":    src.get("sharpness"),
            "roundness1":   src.get("roundness1"),
            "roundness2":   src.get("roundness2"),
            "flags":        src.get("flags"),
            "sca":          src.get("sca"),
            "field":        src.get("field"),
            "hp6":          src.get("hp6"),
            "hp9":          src.get("hp9"),
        },
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes",  type=float, default=0.0,
                        help="Spread all alerts randomly within this many minutes (default: 5)")
    parser.add_argument("--limit",    type=int, default=None,
                        help="Only post this many alerts (default: all)")
    parser.add_argument("--workers",  type=int, default=8,
                        help="Concurrent HTTP workers (default: 8)")
    parser.add_argument("--chunk",    type=int, default=200,
                        help="Alerts per bulk request (default: 200, max: 1000)")
    parser.add_argument("--category", type=str, default="all",
                        help="Category tag for all alerts, e.g. transient (enables live SSE delivery)")
    args = parser.parse_args()

    cl = adss.ADSSClient(
        base_url=BASE_URL,
        username="RomanTest",
        password="asdflkjh",
    )
    token = cl.auth.token
    print(f"Logged in as: {cl.current_user.username}\n")

    if args.category:
        _ensure_category(make_session(token), args.category)
    else:
        print("No --category set — server will reject the request because live delivery requires category.\n")

    print("Loading avro files...")
    alerts = load_all_alerts(AVRO_DIR)
    random.shuffle(alerts)
    if args.limit:
        alerts = alerts[:args.limit]

    chunk_size = min(args.chunk, 1000)
    total      = len(alerts)
    window_s   = args.minutes * 60.0

    chunks     = [alerts[i:i + chunk_size] for i in range(0, total, chunk_size)]
    send_times = sorted(random.uniform(0, window_s) for _ in chunks)

    print(f"\nPosting {total} alerts in {len(chunks)} bulk requests "
          f"({chunk_size}/req) over {args.minutes} min "
          f"with {args.workers} concurrent workers...\n")

    ok = err = 0
    lock  = threading.Lock()
    start = time.monotonic()
    _local = threading.local()

    def _worker_session():
        s = requests.Session()
        s.verify = True
        s.headers["Authorization"] = f"Bearer {token}"
        s.headers["Content-Type"]  = "application/json"
        return s

    def post_chunk(args_tuple):
        nonlocal ok, err
        i, chunk, t = args_tuple

        elapsed = time.monotonic() - start
        wait = t - elapsed
        if wait > 0:
            time.sleep(wait)

        if not hasattr(_local, "session"):
            _local.session = _worker_session()

        body = {"alerts": [record_to_payload(r, category=args.category) for r in chunk]}
        try:
            resp = _local.session.post(
                f"{BASE_URL}/adss/v1/alerts/ingest/bulk", json=body, timeout=30
            )
            with lock:
                if resp.status_code == 202:
                    ok += resp.json().get("count", len(chunk))
                    print(f"  chunk {i+1:>4}/{len(chunks)}  "
                          f"{len(chunk):>4} alerts  OK  "
                          f"total so far: {ok}/{total}")
                else:
                    err += len(chunk)
                    print(f"  chunk {i+1:>4}/{len(chunks)}  ERR  "
                          f"{resp.status_code} {resp.text[:80]}")
        except Exception as e:
            with lock:
                err += len(chunk)
                print(f"  chunk {i+1:>4}/{len(chunks)}  EXC  {e}")

    from concurrent.futures import ThreadPoolExecutor, as_completed
    jobs = [(i, chunk, t) for i, (chunk, t) in enumerate(zip(chunks, send_times))]

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(post_chunk, job) for job in jobs]
        for _ in as_completed(futures):
            pass

    elapsed_total = time.monotonic() - start
    print(f"\nDone. {ok} accepted, {err} errors in {elapsed_total:.1f}s  "
          f"({ok/elapsed_total:.1f} alerts/sec)")


if __name__ == "__main__":
    main()
