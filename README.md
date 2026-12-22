# Madad | Capstone Project

**Taleen Al-Ammar** · Modern Data Engineering for AI Systems (AE-306) · [SDAIA Academy](https://github.com/SDAIAAcademy)

Individual capstone project.

[![Open in Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/taleenalammar/-Madad-Project--Modern-Data-Engineering-for-AI-Systems-Taleen-Al-Ammar--SDAIA-Academy./blob/main/notebooks/Madad.ipynb)

A small Mini-Lakehouse built with PySpark and Delta Lake. It turns raw order events into reliable, point-in-time data that a shipping team can trust.

## The problem

A shipping team tracks orders across two warehouses. Each order goes through events: created, shipped and delivered. The team needs to answer one question:

> At 09:00 UTC, what did we actually know about each order?

But the incoming data is not clean:

- The same event can be sent twice.
- Some records have a missing ID or an unknown event type or warehouse.
- Some events happen before 09:00 but arrive after it.
- Some records look valid but make no sense, like a delivery before a shipment.

**How Madad solves it:** it keeps every raw arrival so it can be traced, publishes trusted events without duplicates, and builds snapshots that only use what was known before 09:00. If a rule blocks a bad publish, the last good Gold version stays, and only the affected day is rebuilt after the fix.

**Who uses it:**

- **Order fulfilment team:** sees what was known about each order at 09:00.
- **Data quality team:** can trace every record to its source file and see why it was rejected or counted as a replay.
- **Analytics and modelling team:** gets per-order features that can be rebuilt at a fixed time, without future information.

**Scope:** this project prepares the data only. It does not train a model, build an interface or run in production.

## Architecture

```
JSONL files ──► Bronze ──► Silver ──► Gold (09:00 UTC snapshot)
                              │
                              ├──► Quarantine (rejected records + reason)
                              └──► Replay audit (exact resends)
```

| Layer | Question it answers | What it keeps |
| --- | --- | --- |
| **Bronze** | What did we receive? | Every arrival as received, with its original text and source file |
| **Silver** | Which events can we trust? | One valid event per event ID |
| **Quarantine** | What was rejected and why? | Invalid records with a reason |
| **Gold** | What did we know at 09:00? | One row per eligible order and snapshot day |

**Cutoff rule:** an event enters the 09:00 snapshot only if it happened **and** arrived before 09:00 UTC. Arriving at exactly 09:00 is not allowed.

**Steps:**

1. Save the first 12 records in Bronze exactly as they arrived, with their file name.
2. Answer one question with ETL and ELT and compare the results.
3. Check every record with a data contract and quarantine the invalid ones with a reason.
4. Keep one valid event per event ID in Silver and record exact replays separately.
5. Publish Gold using only events that happened and arrived before 09:00.
6. Test a delivery-before-shipment case, confirm Gold did not change, and rebuild only the affected day.
7. Add two new files with Spark Structured Streaming and a checkpoint, and confirm a rerun adds nothing.
8. Compare the streaming result with a separate batch read of the same files.

## Data and tools

The data is synthetic and is created inside the notebook: a first batch of 12 records, then two small files with 5 more.

| Field | Meaning |
| --- | --- |
| `order_id` | The order. One order can have several events. |
| `event_id` | The event. The same event can be sent again under a new arrival ID. |
| `arrival_id` | One incoming record. Every arrival has its own ID. |
| `event_time` / `arrival_time` | When the event happened / when it reached the system. |
| `event_type` / `warehouse` | Checked by the data contract. Allowed: CREATED, SHIPPED, DELIVERED and N (North), S (South). |

**Tools:** Google Colab (CPU), PySpark 4.0.1, Delta Lake 4.0.0, Spark Structured Streaming.

## How to run

1. Click **Open in Colab** above, then **File → Save a copy in Drive**.
2. Use a CPU runtime. No GPU, API key or paid service is needed.
3. Run the cells in order, one by one: **Setup → Day 1 → Day 2 → Day 3 → Technical self-check**.
4. Wait for `Setup OK` and a `PASS` message under each cell.
5. If the runtime restarts, run everything again from Setup.

## My results

| Day | What I built | Result | Where to see it |
| --- | --- | --- | --- |
| 1 | Raw data in Bronze, ETL vs ELT | 12 arrivals; both paths return O1, O2, O3 | Day 1 cells |
| 2 | Data contract, Silver, Gold | 12 = 9 valid + 2 quarantined + 1 replay; 5 Gold rows | Day 2, first two cells |
| 2 | Failure and recovery test | Bad write rejected (`delivery_before_shipment: O1`), Gold unchanged, only 10 Nov rebuilt | Day 2, third cell |
| 3 | Streaming with a checkpoint | 2 then 3 new rows; rerun with the same checkpoint reads 0 | Day 3, first cell |
| 3 | Batch vs streaming check | 17 = 12 valid + 3 quarantined + 2 replays; same events and Gold values | Day 3, second cell |

**Final Gold at 09:00 UTC (after Day 3):**

| Day | Order | Known events | Shipped | Delivered |
| --- | --- | ---: | ---: | ---: |
| 10 Nov | O1 | 2 | 1 | 0 |
| 10 Nov | O2 | 2 | 1 | 0 |
| 10 Nov | O3 | 1 | 0 | 0 |
| 11 Nov | O4 | 2 | 1 | 0 |
| 11 Nov | O5 | 2 | 1 | 0 |

O3 has only one known event because its shipment arrived at exactly 09:00. O5 changed from 1 to 2 known events after Day 3, because its shipment E14 arrived at 08:59.

**Key decisions:**

- **A16 is not a second event.** It is the same shipment E04 sent again with the same details, so it is a replay and is not counted twice.
- **E15 is in Silver but not in Gold at 09:00.** It happened at 08:55 but arrived at 10:05, so it was not known at 09:00.
- **Rereading a file is not the same as a repeated event.** The checkpoint stops the stream from reading the same file twice, while Silver's rules stop a repeated event in a new file from being counted twice.

### Quality report from my run

```json
{
  "bronze": 17,
  "silver_unique": 12,
  "quarantined": 3,
  "replays": 2,
  "gold_rows": 5,
  "latest_arrival_utc": "2026-11-11T08:59:00Z",
  "late_or_equal_at_09": 2,
  "max_arrival_delay_minutes": 70.0,
  "transform_wall_seconds": 84.75,
  "batch_stream_match": true,
  "bulk_single_match": true
}
```

The technical self-check at the end of the notebook verified **65 / 65** automated technical points.

## Where to find the evidence

All evidence is visible in [`notebooks/Madad.ipynb`](notebooks/Madad.ipynb), from one clean run in a fresh Colab runtime:

- **Day 2 rejection and recovery:** output of the third Day 2 cell (`Expected failure` followed by `PASS`).
- **Day 3 rerun with zero new rows:** output of the first Day 3 cell (`streamed input rows [2, 3]; same checkpoint reread 0; 17 Bronze arrivals`).
- **Quality report:** output of the second Day 3 cell.
- **Explanations of A16, E15 and file rereads:** text cells right after Day 3.
- **Technical self-check report:** the last text cell of the notebook.

## What I learned

- Keeping the raw data in Bronze makes every wrong record traceable to its original text and file.
- A record can have the right format and still be wrong, so the data contract checks both values and meaning.
- Events should be counted by event ID, not by the number of records received.
- A snapshot must only use what was known at that time, so both the event time and the arrival time matter.
- The checkpoint makes a stream safe to run again, and Delta versions make it possible to recover from a bad write.

## Limitations

- The data is small (17 records) and synthetic.
- The stream reads local files in Colab, not a real message system, so it does not show real-time speed, cost or scale.
- Everything runs on one Colab machine, and the tables are deleted when the session ends.
- The failure test checks one rule only (delivery before shipment).
- No model is trained.

## Repository structure

```
README.md
notebooks/
└── Madad.ipynb
```

## Training program and credits

Built during the **Modern Data Engineering for AI Systems (AE-306)** program at [SDAIA Academy](https://github.com/SDAIAAcademy), December 2026. The starter notebook and synthetic data come from the [Madad workshop](https://github.com/almiyead-rgb/madad-ae306-data-engineering-labs) by Meaad Al-Marri. The notes, explanations and results are my own.
