# Vector Law Ingestion Service

This is a standalone deployment unit for GovInfo ingestion. It does not run
FastAPI, authentication, chat, LLM responses, or the frontend.

Its only responsibilities are:

1. Discover GovInfo US Code packages and granules.
2. Download and clean document HTML.
3. Chunk text using the existing Vector Law chunking strategy.
4. Call the external Qwen embedding API.
5. Upsert vectors into the existing `vector_law` collection in both Qdrant
   targets:
   - `QDRANT_URL` for Cloud
   - `QDRANT_HOME_URL` for the Home/ngrok Qdrant
6. Persist checkpoints and job history in MongoDB Atlas.

No local Qdrant, embedding model, PyTorch, CUDA, or backend source is required.

## Folder structure

```text
vector_law_ingestion/
├── Dockerfile
├── hostless.yaml
├── .dockerignore
├── .env                  # local secrets; never commit
├── .env.example
├── .gitignore
├── pytest.ini
├── README.md
├── tests/
│   └── test_core.py
└── vector_law_ingestion/
    ├── __init__.py
    ├── __main__.py       # python -m vector_law_ingestion
    ├── app.py
    ├── config.py
    ├── embedding.py
    ├── govinfo.py
    ├── logsafe.py
    ├── observe.py
    ├── pipeline.py
    ├── runner.py
    ├── seed.py
    ├── state.py
    ├── textproc.py
    ├── util.py
    ├── vectorstore.py
    └── requirements.txt
```

## Deployment model

Deploy this repository as its own Hostless service/app. The repository root is
the Docker build context; the Python package is the `vector_law_ingestion/`
subdirectory.

Hostless uses [hostless.yaml](./hostless.yaml) and
[Dockerfile](./Dockerfile). The deployment is a managed cron job, not an
always-running scheduler process:

```text
python -m vector_law_ingestion --scheduled
```

The schedule is configured in [hostless.yaml](./hostless.yaml).

At each run, the worker:

1. Checks the configured HTTPS health endpoint for the home embedding/Qdrant tunnel.
2. Polls the readiness endpoint every 30 seconds while waiting for it to become healthy.
3. Stops the slot when the configured safety deadline is reached if readiness never passes.
4. Acquires a MongoDB lease lock.
5. Fetches GovInfo documents.
6. Skips unchanged completed documents.
7. Embeds and writes vectors to both Qdrant targets.
8. Commits document progress only after Qdrant writes succeed.
9. Releases the lock and records the job result.

The ingestion app does not expose a public HTTP endpoint. Scheduled mode
requires the single configured health endpoint to return a healthy response.
Set `SCHEDULER_READINESS_URL` to the health route exposed by the home tunnel.
For compatibility, `SCHEDULER_EMBEDDING_READINESS_URL` is accepted as a
temporary fallback, but new deployments should use `SCHEDULER_READINESS_URL`.

## Hostless environment variables

Set these in the ingestion service's Hostless environment settings:

```env
MONGODB_URI=mongodb+srv://user:password@cluster.mongodb.net/?retryWrites=true&w=majority
MONGODB_DATABASE=vector_law_ingestion
GOVINFO_API_KEY=...
GOVINFO_BASE_URL=https://api.govinfo.gov

QDRANT_URL=https://your-cloud-qdrant-url
QDRANT_API_KEY=...
QDRANT_HOME_URL=https://qdrant
QDRANT_HOME_API_KEY=...
QDRANT_COLLECTION=vector_law

QWEN_EMBEDDING_URL=https://your-embedding-service/v1/embeddings
QWEN_EMBEDDING_API_KEY=...
QWEN_EMBEDDING_MODEL=Qwen/Qwen3-Embedding-4B
EMBEDDING_DIM=2560

SCHEDULER_READINESS_URL=https://your-home-tunnel.example/health
```

The local `.env` is used for development only. Set the real secret values in
`.env` or in Hostless environment settings. Never commit `.env`. For
Hostless, use a MongoDB Atlas connection string and allow the ingestion
service's network access in Atlas.

The `localhost:6335` Qdrant target must not be configured. In a cloud
container, `localhost` means the ingestion container itself, not your personal
computer.

### Production schedule

The production cron configuration in [hostless.yaml](./hostless.yaml) starts
one scheduled worker each hour from 10:00 through 20:00 UTC. With
`timezone_utc_offset: 5`, these starts correspond to 15:00 through 01:00 in
Pakistan Standard Time. The worker itself enforces the same
`INGEST_TZ=Asia/Karachi` and `INGEST_WINDOW=15:00-01:00` window.

At each start, scheduled mode checks `SCHEDULER_READINESS_URL`. A non-2xx
response, unreachable endpoint, or JSON response whose `status` is not
`"healthy"` causes the worker to wait and retry every 30 seconds. If the
endpoint does not become healthy before the safety deadline, that slot exits
without ingesting. Set `WINDOW_SAFETY_MINUTES` to reserve time before 01:00
for a clean stop.

## Persistence and recovery

MongoDB Atlas is authoritative. The service creates or reuses:

- `ingestion_packages`
- `ingestion_documents`
- `ingestion_jobs`
- `ingestion_locks`

If a cron container, embedding service, Qdrant target, or Hostless deployment
restarts:

- Completed unchanged documents are skipped.
- Failed documents remain retryable.
- Deterministic point IDs make repeated upserts idempotent.
- The expiring MongoDB lease prevents concurrent ingestion runs and is renewed
  while a long ingestion is active.

The container filesystem is not used for checkpoints.

## Commands

Run all commands below from the repository root:

```bash
cd /mnt/d/Side/vector_law_ingestion
```

### Local setup

Linux/WSL:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r vector_law_ingestion/requirements.txt pytest
```

Windows PowerShell:

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r vector_law_ingestion\requirements.txt pytest
```

Copy the example environment file only if `.env` does not already exist:

```bash
cp .env.example .env
```

### Dependency check

Check MongoDB, GovInfo, embedding, and Qdrant dependencies without running
ingestion:

```bash
python -m vector_law_ingestion --check
```

### Run the pipeline

Run one ingestion immediately:

```bash
python -m vector_law_ingestion
```

Run through the scheduled safety checks and ingestion window:

```bash
python -m vector_law_ingestion --scheduled
```

Run a canary limited to one package:

```bash
python -m vector_law_ingestion --limit-packages 1
```

Run without embeddings or writes:

```bash
python -m vector_law_ingestion --dry-run
```

Show recent run status:

```bash
python -m vector_law_ingestion --status
```

### Seed completed packages

To migrate packages already completed by the previous pipeline into MongoDB:

```bash
python -m vector_law_ingestion.seed --dry-run
python -m vector_law_ingestion.seed
```

By default, the command migrates only `USCODE-2024-title1` and
`USCODE-2024-title10`. It reads package metadata from GovInfo and stores the
matching package version in `ingestion_packages`; it does not download HTML,
call embeddings, or write Qdrant vectors. The worker checks this package-level
completion and version before fetching granules. Use `--package-id
USCODE-YYYY-titleN` more than once to migrate a different set. It is safe to
run repeatedly.

### Tests

```bash
pytest -q
```

### Docker

Build the image from the repository root:

```bash
docker build -t vectorlaw .
```

### Testing while the home server is offline

The image can be built without MongoDB, embedding, or Qdrant being online:

```powershell
cd D:\Side\vector_law_ingestion
docker build -t vectorlaw:test .
```

Run the one-package dry run while the home embedding/Qdrant server is offline.
This fetches GovInfo data and chunks it, but does not call embeddings, write
Qdrant, or create MongoDB state:

```powershell
docker run --rm --env-file .env `
  --memory 1024m --cpus 0.5 `
  vectorlaw:test `
  python -m vector_law_ingestion --dry-run --years 2024 --limit-packages 1
```

The dry run still requires internet access to GovInfo and valid configuration
values in `.env`. It does not prove that MongoDB, embedding, or Qdrant writes
work.

Run the Python unit tests locally:

```powershell
py -m pip install -r vector_law_ingestion\requirements.txt pytest
py -m pytest -q
```

After the home server and tunnel are online, validate every dependency:

```powershell
docker run --rm --env-file .env `
  --memory 1024m --cpus 0.5 `
  vectorlaw:test `
  python -m vector_law_ingestion --check
```

Only after `--check` passes, run the real one-package canary:

```powershell
docker run --rm --env-file .env `
  --memory 1024m --cpus 0.5 `
  vectorlaw:test `
  python -m vector_law_ingestion --years 2024 --limit-packages 1
```

Check dependencies inside the image:

```bash
docker run --rm --env-file .env --memory 1024m --cpus 0.5 \
  vectorlaw python -m vector_law_ingestion --check
```

Run one ingestion immediately inside Docker:

```bash
docker run --rm --env-file .env --memory 1024m --cpus 0.5 \
  vectorlaw python -m vector_law_ingestion
```

Run scheduled mode inside Docker:

```bash
docker run --rm --env-file .env --memory 1024m --cpus 0.5 \
  vectorlaw python -m vector_law_ingestion --scheduled
```

The image default command is scheduled mode, so this is equivalent:

```bash
docker run --rm --env-file .env --memory 1024m --cpus 0.5 vectorlaw
```

### Service health checks

These endpoints are checked by scheduled mode when configured:

```bash
curl -i https://germinate-marvelous-outclass.ngrok-free.dev/health
curl -i https://germinate-marvelous-outclass.ngrok-free.dev/qdrant/
```

Do not run ingestion against production unless all required environment
variables, credentials, and database access are configured.
