# PIJD: Prompt Guard

The project's prompt guard protects a LangChain agent from prompt-injection and jailbreak attempts.
It checks incoming prompts, assigns maliciousness scores and attack types,
and routes each prompt to **allow**, **block**, or **review** before agent execution.

## Documentation

- **[Project report](Others/docs/project_report.md)** - introduction, datasets, system architecture, and testing/experiment sections.
- **[Developer guide](Others/docs/developer-guide.md)** - extra information and configurations, retraining and dashboard information.
- **[Research-paper notes](Others/docs/research-papers.md)** - research papers used in this project and referenced in the project report.
- **[Team work plan](Others/docs/work-plan.xlsx)** - planned tasks and assigned team members.

## Repository layout

- `backend/` - guard services, dashboards, active Batch 2/3 models, and Batch 4 retraining.
- `frontend/` - the web interface.
- `backend/tests/` - dashboard and retraining tests, plus latency and burst experiment scripts.
- `dashboards/` - screenshots of our Streamlit dashboard pages.
- `results/evaluation.json` - saved model results used by the evaluation dashboard.
- `Others/docs/` - project documentation.
- `Others/results/` - latency and burst experiment results.
- `Others/Models/` - dataset import scripts, notebooks, original training/evaluation tools, and model snapshots.

`Others/` is excluded from Docker builds.

## Architecture - simple overview

```text
Browser or HTTP CLI -> Flask -> Kafka prompts_raw
                                  |
                                  +-> Intake: P1-P5 -> stored scores --+
                                  +-> Burst: P9/P10 -> throttling ----+-> P7
                                                                        |
                                                       allow / block / review
                                                         |
                                         allowed prompts -> agent -> stored answer

P6 monitors stored P4 scores; P8 produces rolling attack summaries.
PostgreSQL stores prompts, scores, decisions, and agent results.
```

P3 similarity and P5 anomaly scores are advisory. P4 uses Batch 2 for binary scoring
and Batch 3 for attack typing; P7 combines the binary score with P10 throttling.

## Prerequisites

- Docker Desktop or Docker Engine with Compose.
- [Ollama](https://ollama.com) running on the host with a tool-capable model.
- Ports **5050**, **8501**, **55432**, and **9094** available.
- Root `.env` copied from [.env.example](.env.example), with the Ollama model selected.
- Python for optional local CLI/development work.

Run commands below from the **project root**.
Containers use internal database/Kafka addresses; local Python uses the root `.env`.

## Start the complete local stack

Pull the default agent model, or select an already installed tool-capable model:

```sh
ollama pull qwen3:1.7b
```

Set the relevant values in `.env`:

```dotenv
OLLAMA_MODEL=qwen3:1.7b
OLLAMA_DOCKER_BASE_URL=http://host.docker.internal:11434
```

With Docker and Ollama running:

```sh
docker compose --env-file .env -f backend/compose.yaml up --build -d --wait
```

Open **<http://127.0.0.1:5050>**.
Compose starts Flask, Kafka, PostgreSQL, the guard workers, and the agent.
Its initialization service creates the schema and topics while preserving existing data.

Import the datasets into PostgreSQL once so P3 has its known-attack references and
Batch 4 can load its training and evaluation data. With Python 3.13+ and uv installed,
set `DATABASE_URL=postgresql://pijd:pijd@127.0.0.1:55432/pijd` in the root `.env`, then run:

```sh
uv sync --project Others/Models --locked
uv run --project Others/Models --locked python Others/Models/data/import_neuralchemy.py
uv run --project Others/Models --locked python Others/Models/data/import_external_datasets.py
docker compose --env-file .env -f backend/compose.yaml restart consumer
```

The scripts download the three datasets from Hugging Face. Restarting the consumer
loads the imported P3 references. Batch 4 also needs labelled prompts from the
[P7 review queue](Others/docs/developer-guide.md#batch-4-reviewed-label-retraining).

The first build/start can take longer: the image includes CPU inference libraries,
and the consumer downloads MiniLM to the persistent `model_cache` volume,
embeds available malicious training references, and warms its models.
Health checks wait for scorer/P5 readiness and Kafka group assignment; the agent checks its Ollama model.
Flask starts after its required runtime workers are healthy.
Missing or incompatible model artifacts stop the consumer with an error.

For service logs, port conflicts, or standalone PostgreSQL, see
[startup details](Others/docs/developer-guide.md#start-the-complete-local-stack).

## Use the guard

Submit a prompt in the browser and wait for its verdict or agent answer.
Prompts must be nonblank, contain no null characters, and have at most **8,000 characters**.
Prompts exceeding MiniLM's **256-token** window are held for review instead of being classified from a truncated prompt.
Backlogs and missing scores can also cause review; held prompts do not reach the agent.

For a terminal client, with local Python available:

```sh
python3 -m backend.ask "Which datasets are used in this university project?"
```

This uses the same guarded HTTP path as the browser and prints the answer or hold outcome.
See [CLI and API details](Others/docs/developer-guide.md#command-line-prompt-to-answer)
for JSON output, resume/retry behaviour, and execution states.

## Stop without deleting data

```sh
docker compose --env-file .env -f backend/compose.yaml stop
```

Restart with the same startup command. PostgreSQL records, Kafka data, and the model cache
remain in named Docker volumes. **Do not use `down -v` if you want to keep those volumes.**
The Compose database does not import a standalone database from `tmp/postgres-dev/`.
