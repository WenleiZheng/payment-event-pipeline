# payment-event-pipeline: Kafka, PySpark and Airflow, checked against a known answer

![ci](https://github.com/WenleiZheng/payment-event-pipeline/actions/workflows/ci.yml/badge.svg)

A pipeline that turns a stream of payment events into daily totals. The feed has duplicates, late events and
broken messages, and the ingest job is killed half-way. The question is whether the totals are still exactly right,
so the producer computes the expected answer itself and the last step compares against it.

![Overstatement of the total by the pipeline and by a plain sum, after a crash and after a full replay](docs/reconciliation.png)

## In 30 seconds

| | |
|---|---|
| **Problem** | Payment totals must stay exact with duplicates, late events, broken messages and a crash. |
| **Approach** | Kafka into Spark, an untouched bronze layer, deduplication by event id, and a reconciliation task that fails on any difference. |
| **Finding** | No difference after killing the ingest. A plain sum of the positive amounts is 3.2% too high, and 106% too high after a full replay. |
| **Limit** | One broker and Spark in local mode: correctness logic, not scale. |

## Result

206,000 messages (synthetic): 198,972 unique valid events, 6,000 duplicates, 1,028 broken. One run on a laptop,
[results/](results/):

| check | result |
|---|---|
| ingest killed after 7 of its batches, then resumed | 0 differences from the expected result |
| total amount (cents) | 4,988,095,177 |
| plain sum of the raw feed: no deduplication or validation, only non-positive amounts dropped | 5,148,124,967, 3.2% too high |
| the whole feed sent a second time | totals unchanged; reconciliation fails on 412,000 messages against 206,000 |

Resuming the ingest, rebuilding the tables and reconciling took 31 seconds as one Airflow run.

## How it works

```mermaid
flowchart LR
    P[producer] --> K[(Kafka, 6 partitions)]
    K -->|Spark Structured Streaming| B[bronze: as received]
    B -->|Spark batch| S[silver: one row per event]
    B --> Q[quarantine: rejected, with reason]
    S --> G[gold: daily totals per merchant]
    G --> R[reconcile]
    P -. expected result .-> R
```

The Airflow DAG [`payments`](dags/payments.py) runs ingest, transform and reconcile hourly, one run at a time.

## Run

Needs Docker with about 8 GB of memory.

```bash
./scripts/demo.sh            # builds, runs the tests, the crash, the reconciliation and the replay
docker compose down -v       # removes the containers and data
```

While the containers are up, the Airflow UI is on http://localhost:8080.

## Design decisions

- **Bronze keeps everything.** No parsing on the way in, so a rule can be changed and the tables rebuilt without
  reading Kafka again.
- **Exactly once into bronze** comes from Spark's checkpoint together with the file sink's commit log. A batch that
  was half written when the process died is not visible to readers.
- **Deduplication is by event id, over all of bronze**, not inside a streaming window. A retry or a late event is
  handled however late it arrives. The price is that silver and gold are rebuilt in full on each run.
- **Reconciliation is a task that fails**, not a report. It compares message count, unique events, rejected count and
  the amount per day and currency. It does not compare amounts per merchant.

## Limitations

- One broker and Spark in local mode: this shows the correctness logic, not behaviour at scale or under node
  failure.
- The full rebuild would not last with growing history; the next step is a merge into a table format that supports
  it, such as Delta or Iceberg.
- The crash tested is a killed ingest container. Broker loss and disk loss are not tested.
- The demo starts the DAG with `airflow dags test`, which runs the tasks directly without the scheduler.
- Reconciliation groups by day and currency only. An amount booked to the wrong merchant in gold would not be
  detected.
- The plain sum used for comparison is not fully raw: it still drops non-positive amounts.
- The data is synthetic and the expected result relies on the generator being right.
