# Paper Direction: Reliable Alert Brokering for Time-Domain Surveys

## Recommendation

Make the first paper about the part that this repository can genuinely prove:

> **How can an alert broker preserve low-latency triage and reliable ingest when
> enrichment stages have heterogeneous latency and downstream services fail?**

Arandu already contains the ingredients for a strong experimental baseline:
Avro alerts, Redis Streams consumer groups, delayed acknowledgements, batch
enrichers, PostgreSQL ingest, and a delivery queue isolated from the ingest
path. This supports a distributed-systems/data-management paper now. It does
**not** yet support a claim of performance-portable difference imaging; that
should be presented as the next producer-side workload, not as a completed
result.

An appropriate working title is:

> **Arandu: Failure-Isolated Alert Brokering and Asynchronous Enrichment for
> Time-Domain Surveys**

This direction covers distributed data management, scalable parallel stream
processing, astronomical transient workflows, and later gives a clean interface
for SYCL/Kokkos/Alpaka image-processing workers.

## The paper's central claim

The paper should make one falsifiable claim, rather than claiming a universal
broker or a full survey stack:

> Separating durable ingest from downstream delivery, and separating fast from
> slow enrichment, reduces alert-release tail latency and bounds the blast
> radius of failures, while retaining at-least-once processing and reproducible
> enrichment provenance.

The first half of this claim is measurable on the current architecture; the
second half requires the small changes below. Do not claim exactly-once
delivery, universal scalability, or cross-architecture imaging performance
until they are separately demonstrated.

## Research questions and hypotheses

| ID | Research question | Testable hypothesis |
|---|---|---|
| RQ1 | What is the effect of enrichment latency heterogeneity on end-to-end alert latency? | The current ordered pipeline's p99 latency follows the slowest stage; a fast/slow split releases triage results significantly earlier. |
| RQ2 | Does separating ingest and external delivery isolate downstream outages? | With the delivery queue enabled, database-ingest throughput stays near its no-outage baseline while only delivery backlog grows. |
| RQ3 | What reliability is obtained during crash and retry scenarios? | Delayed acknowledgement plus idempotent writes produces no silent loss; duplicate processing remains bounded and observable. |
| RQ4 | Which batching and concurrency settings give the best throughput/latency trade-off? | Micro-batching improves throughput for fixed-cost model calls, but excessively large batches worsen tail latency. |
| RQ5 (extension) | Does replacing inline cutouts with object-store references change the bottleneck? | References reduce broker memory/network pressure and improve sustainable throughput for large cutouts. |

## The contribution should be staged

### Minimum viable paper — recommended

Study the current Redis + PostgreSQL pipeline and add a split between:

```text
raw alert -> fast triage -> ingest + immediate triage delivery
          -> slow-enrichment result stream -> idempotent enrichment update delivery
```

The novelty is not Redis itself. It is the explicit, measured design for
failure isolation, reproducible enrichment lineage, and low-latency versus
complete-result delivery in an astronomical alert workflow.

### Stronger systems-paper version

Add a second broker configuration (for example Kafka) and compare it fairly
against Redis under the same alert envelope, payload sizes, retention policy,
worker count, failure schedule, and hardware. This expands the result from an
architecture study to a broker trade-off study. It is valuable only if the team
can operate both configurations reliably; otherwise it risks becoming a
deployment paper without a clear contribution.

### Follow-on portability paper

Implement a difference-imaging/candidate-extraction producer with a portable
backend and evaluate CPU/GPU results. Its paper can ask whether the broker
contract and data-placement strategy preserve throughput and provenance across
heterogeneous computing systems. Reuse the alert benchmark and observability
from the first paper.

## Minimum engineering work

The goal is not to rebuild the repository. Implement only changes required to
test the claim rigorously.

1. **Event envelope and timestamps**
   - Add immutable `event_id`, `trace_id`, `produced_at`, `stage_entered_at`,
     schema fingerprint, model name/version, and attempt count to stream
     messages or a well-defined sidecar.
   - Use UTC timestamps and record clock-skew assumptions. For single-host
     experiments, monotonic duration measurements are sufficient inside a
     process; cross-host latency needs synchronized clocks.

2. **Fast/slow enrichment split**
   - Retain the current ordered plugin path as baseline A.
   - Add a mode where `fast` plugins emit a triage result immediately and
     `slow` plugins publish to `rapid:alerts:enrichment-results` keyed by
     `event_id`/`diaSourceId`.
   - Upsert each result idempotently on `(event_id, enricher_name, version)`.
     Keep an append-only attempt/history record if reruns are scientifically
     relevant.

3. **Failure controls**
   - Create a dead-letter stream with error class, failing stage, original
     stream ID, timestamp, and a safe payload reference.
   - Add bounded retry with exponential backoff and an explicit replay command.
     A poison message must not remain pending forever.
   - Make duplicate counts and retry counts first-class metrics.

4. **Durability and delivery semantics**
   - For experiments that assert recovery across broker restart, enable Redis
     AOF persistence and document its fsync policy. The current Compose setup
     deliberately disables persistence, so it cannot support that claim.
   - Either implement a PostgreSQL outbox plus relay for the database-to-
     delivery transition, or state and test the present at-least-once,
     duplicate-tolerant boundary precisely.

5. **Measurements**
   - Emit structured JSON metrics per stage and per experiment run, not only
     terminal/dashboard counters.
   - Record configuration: git commit, container image digest, host CPU/GPU,
     RAM, network/storage, Redis/Postgres versions, worker counts, batch sizes,
     payload distribution, and random seed.

## Experimental design

### Baselines

| Label | Design | Purpose |
|---|---|---|
| B0 | Direct producer -> PostgreSQL, no enrichment | Establish storage ceiling and serialization cost. |
| B1 | Current ordered Arandu enrichment pipeline | Current operational baseline. |
| B2 | B1 + delivery service unavailable | Demonstrate delivery-failure isolation. |
| B3 | Fast/slow asynchronous enrichment | Evaluate the proposed architectural change. |
| B4 | B3 + fault injection | Validate loss, duplicate, recovery, and dead-letter behavior. |
| Optional B5 | Same B3 contract on a second broker | Evaluate broker trade-offs, not a benchmark of defaults. |

### Workload matrix

Vary one dimension at a time, with at least three repeated runs per point:

- arrival rate: below capacity, near capacity, and overload;
- alert size: metadata-only, representative cutouts, and large-cutout stress;
- enrichment mix: fast-only, one slow model, and several independent models;
- batch size: 1, 10, 50, 100, 250 (adjust to observed saturation);
- worker concurrency: 1, 2, 4, 8, then stop before resource contention makes
  results uninterpretable;
- availability: healthy, model timeout, worker kill, Redis restart, PostgreSQL
  restart, and delivery endpoint outage.

Use the seeded synthetic producer for controlled rate/size/seed experiments.
Add public survey packets only after validating that their schema and license
permit replay. Keep the synthetic workload because it makes failures and
experiments reproducible.

### Metrics and correctness checks

Report distributions, not just averages:

- throughput: accepted, enriched, ingested, triage-delivered, and
  fully-enriched alerts/s;
- latency: producer-to-triage, producer-to-ingest, producer-to-full-result,
  and recovery time; report median, p95, p99, and maximum;
- queue: lag, pending count, queue age, and backlog-drain time;
- reliability: emitted, committed, delivered, dead-lettered, replayed,
  duplicate-processed, and silently-lost records;
- resources: CPU, memory, Redis memory, PostgreSQL I/O, network, cutout-store
  traffic, and (where applicable) GPU utilization;
- scientific provenance: fraction of records with schema/model/config metadata
  sufficient to reproduce the enrichment.

For every run, reconcile event IDs across producer log, stream state, database,
delivery log, and dead-letter stream. An experiment is invalid if this ledger
cannot account for every emitted event.

## Suggested paper outline

1. **Introduction** — survey alert latency/reliability problem; concise claim.
2. **Background and related work** — alert-distribution systems, stream
   processing delivery semantics, scientific provenance, and portable
   astronomical pipelines. Do not conflate these distinct literatures.
3. **Design requirements** — fast triage, complete late results, no silent
   loss, replayability, schema/model provenance, operational isolation.
4. **Arandu design** — streams, consumer groups, acknowledgement boundaries,
   normalized metadata store, delivery isolation, and fast/slow result path.
5. **Implementation** — only details needed to reproduce the design.
6. **Methodology** — testbed, workload, baselines, fault schedule, and event
   reconciliation procedure.
7. **Results** — answer RQ1–RQ4; show latency distributions and failure traces.
8. **Discussion** — Redis limitations, at-least-once semantics, payload-size
   limits, deployment boundaries, and what is required for HPC portability.
9. **Conclusion** — evidence-supported contribution and next steps.

## What belongs in the paper now, and what does not

| Include now | Defer or label as future work |
|---|---|
| Redis Streams handoff/recovery semantics measured under failures | Claiming a production multi-site or exascale broker |
| PostgreSQL normalized ingest and enrichment provenance | Claiming end-to-end exactly-once semantics |
| Batch-size/concurrency/latency trade-offs | Claiming performance portability before CPU/GPU kernels exist |
| Delivery outage isolation | Claiming an LSST-scale result without LSST-scale workload/hardware evidence |
| Fast-versus-slow enrichment architecture and results | General broker comparison unless a fair second-broker experiment is completed |
| Reproducible benchmark harness and event accounting | Scientific classifier accuracy unless real validated models/data are used |

## Concrete first milestone (two-week implementation target)

1. Add a run manifest and event-level timing/identity fields.
2. Write one benchmark runner that starts a fixed configuration, emits a
   controlled number of alerts, waits for drain, and exports a CSV/JSON result.
3. Add deterministic fault injection: pause/kill an enricher, worker, or mock
   delivery endpoint at a known event count.
4. Implement the result ledger that proves emitted = committed + dead-lettered
   (and separately records delivery duplicates).
5. Run B1 and B2 across arrival rate, batch size, and worker concurrency.
6. Produce two figures before designing more features: a throughput/latency
   curve and a delivery-outage backlog/recovery curve.

If these plots do not show a meaningful limitation of the ordered pipeline,
stop and refine the workload before building the asynchronous path. If they do,
implement B3 and test whether it resolves that limitation without violating the
event ledger.

## Decision rule

Proceed with the paper if the benchmark shows all three:

1. delivery isolation maintains ingest under receiver failure;
2. slow enrichment causes measurable tail-latency or backlog pressure in the
   ordered baseline; and
3. the fast/slow design improves the relevant latency metric without unaccounted
   event loss.

Otherwise, reposition the work as an engineering report and focus the research
effort on the portable imaging stage, where a new measurable contribution may
be stronger.
