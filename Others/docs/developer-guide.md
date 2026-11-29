# Developer guide

[README](../../README.md) | [Project report](project_report.md)

Use the README for the setup of the system and the dataset imports, and the project report for the system design and experiment results. This is an additional guide that contains some extra information, commands, interfaces and configurations.

## Start the complete local stack

Follow the [README setup](../../README.md#start-the-complete-local-stack).
If startup fails, check the service status and logs:

```sh
docker compose --env-file .env -f backend/compose.yaml ps -a
docker compose --env-file .env -f backend/compose.yaml logs --tail 50 init consumer web agent
```

If port 55432 is occupied by this project's standalone PostgreSQL instance, stop it:

```sh
python backend/scripts/local_db.py --stop
```

The Compose database is separate from `tmp/postgres-dev/`; starting Docker does not
import that database. P3 loads its imported attack references when the consumer starts.

## Command-line prompt to answer

The README shows how to submit a prompt with `backend.ask`. Use `--json` for the full
result or resume waiting for a previous submission without sending it again:

```sh
python -m backend.ask --resume PROMPT_UUID --json
```

The default wait is 180 seconds; change it with `--timeout`. A timeout does not cancel
the stored prompt. If delivery was uncertain, retry the same text with
`--prompt-id UUID`; use a new ID for different text.

## Local Python connections

For host-side commands, install the runtime dependencies in a Python environment:

```sh
pip install -r backend/requirements.txt
```

Set these values in the root `.env` to reach the Compose services:

```dotenv
DATABASE_URL=postgresql://pijd:pijd@127.0.0.1:55432/pijd
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9094
```

Containers use `db:5432` and `kafka:9092` internally. Dataset imports and the original
batch tools use the separate Python 3.13+ environment installed with
`uv sync --project Others/Models --locked`, as shown in the README.

## Dataset replay

With datasets imported and the stack running, replay stored prompts through the guard:

```sh
docker compose --env-file .env -f backend/compose.yaml exec consumer python -m backend.intake.replay --dataset neuralchemy --split test --limit 100 --rate 5 --sources 192.0.2.1,192.0.2.2
```

Use `deepset` or `jackhhao` with `--split external_test` for the external datasets.
`--label 0` or `--label 1` selects benign or malicious prompts; `--attack-group`
selects a NeurAlchemy attack family. `--rate 0` sends without intentional delays.
Each run creates new submissions. Labels are used for selection and are not sent
to the classifier.

## Batch 4 reviewed-label retraining

Save human labels on the dashboard's **P7 review queue** page. They are stored in
PostgreSQL's `prompt_reviews` table against the original prompt IDs.
Only fully scored prompts in P7's review band are eligible for export; dataset
replays and text matching imported datasets are excluded. Collect at least 20
unique eligible prompts per class so the 25% validation split has at least five per class.

With the local Python connections configured, export and compare without promotion:

```sh
python -m backend.batch.export_review_queue backend/batch/data/p7_reviewed_prompts.csv
python -m backend.batch.train_batch4 backend/batch/data/p7_reviewed_prompts.csv --no-promote
```

The candidate trains on the original NeurAlchemy training rows plus reviewed training
prompts. It replaces the current model only if review-validation macro-F1 improves
and macro-F1 does not fall on any of the NeurAlchemy test, deepset, or jackhhao sets.
These sets influence promotion, so the candidate's scores on them are not independent
final evaluation results. The review-validation set also reflects prompts the current
model found uncertain.

To allow promotion and load the result into Docker:

```sh
docker compose --env-file .env -f backend/compose.yaml stop consumer
python -m backend.batch.train_batch4 backend/batch/data/p7_reviewed_prompts.csv
docker compose --env-file .env -f backend/compose.yaml build init
docker compose --env-file .env -f backend/compose.yaml up -d --force-recreate --wait consumer
```

Reports and backups are saved under `backend/batch/models/batch4_runs/`. A promoted
classifier and its configuration are saved in `backend/batch/models/batch2/active_bundle.pkl`.
A plain container restart does not load changed host files: rebuild and recreate it.
P6 drift alerts do not start retraining automatically; check them with:

```sh
docker compose --env-file .env -f backend/compose.yaml logs --tail 50 drift
```

## Model evaluation

To evaluate the original B1/B2 snapshots on the imported external datasets:

```sh
uv run --project Others/Models --locked python -m Others.Models.evaluation --output Others/Models/evaluation.json
```

This evaluates models in `Others/Models/models/`, not a promoted active model.
It does not replace the dashboard's saved `results/evaluation.json`.

## Guard latency and throughput test

With the guard running and NeurAlchemy imported:

```sh
docker compose --env-file .env -f backend/compose.yaml exec -T consumer python -m backend.tests.guard_benchmark --output /app/guard_latency_summary.csv
docker compose --env-file .env -f backend/compose.yaml cp consumer:/app/guard_latency_summary.csv Others/results/
```

The script sends three warm-up prompts, then the same 20 prompts at 1 and 5 prompts
per second. Latency runs from Kafka submission to the final guard decision, excluding
Flask and agent execution. Throughput includes the sending intervals; this is not a
maximum-capacity test. The summary replaces `Others/results/guard_latency_summary.csv`.

## Burst detection experiment

With the guard running:

```sh
docker compose --env-file .env -f backend/compose.yaml exec -T consumer python -m backend.tests.burst_experiment --output-dir /app/burst_results
docker compose --env-file .env -f backend/compose.yaml cp consumer:/app/burst_results/burst_experiment_prompts.csv Others/results/
docker compose --env-file .env -f backend/compose.yaml cp consumer:/app/burst_results/burst_experiment_summary.csv Others/results/
```

The control sends 5 prompts at 1 per second; the attacker sends 20 at 10 per second.
The script checks that P9 detects the burst, P10 blocks the attacker, P7 applies those
blocks, and the control is not throttled. It prints PASS/FAIL and replaces the two CSVs.

## Dashboards

The dashboards use Streamlit and start with the Docker Compose stack. Open
<http://127.0.0.1:8501> and choose a page from the sidebar.

| Page | What it shows |
|---|---|
| Blendi: Prompt intake & source context | Prompt volume, preprocessing features, and source history (P1/P2). |
| Emma: Model evaluation | Saved Batch 1 and Batch 2 performance, false-positive rates, and inference latency on deepset and jackhhao. |
| Francesca: Anomaly & score drift | P5 anomaly scores and changes in P4 malicious scores over time (P6). |
| P7 review queue | Prompts held for review, with options to save human labels for Batch 4 retraining. |
| Shahed: Attack patterns & decisions | Guard decisions, predicted attack families, and repeated prompt patterns (P7/P8). |
| Nándor: Burst detection & throttling | Prompt rates by source, detected bursts, and P10 blocks. |
| Nándor: Agent tool use | Agent runs, tool calls, and response latency. |

## Checks

With the runtime dependencies installed:

```sh
python -m unittest discover -s backend/tests -p 'test_*.py' -v
```
