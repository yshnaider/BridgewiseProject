---
name: stack-up
description: Start the StockPulse Docker Compose stack (Kafka, Couchbase, Redis, api, worker) on this Windows machine and prove it is healthy. Starts Docker Desktop when the engine is down, runs `make up` from Git Bash, shows `docker compose ps` and /health as proof, and diagnoses services that don't become healthy. Use it whenever anything needs the running stack, even if the user doesn't say "start": before running pytest, make smoke, make mutation or check_cb_host.py; when docker says "failed to connect to the docker API" or a dockerDesktopLinuxEngine pipe is missing; when the API on localhost:8000 doesn't answer; or when the user says the stack, Docker, Kafka or Couchbase is down, broken or unhealthy.
---

# stack-up

Start the stack and prove it is healthy. CLAUDE.md asks for proof after each change, and every test or mutation run needs a healthy stack first, so this is the first step of most work here.

## 1. Shell setup

Use the **Bash tool** (Git Bash) for everything below. Don't run `make` from PowerShell: the Makefile sets `SHELL := bash`, and in PowerShell that resolves to the WSL launcher, which breaks the recipes.

Docker Desktop is installed per user, and shells started before the install may not have it on PATH. Shell state does not carry between Bash calls, so start **every** call with:

```bash
export PATH="$(cygpath "$LOCALAPPDATA")/Programs/DockerDesktop/resources/bin:/c/Program Files/Docker/Docker/resources/bin:$HOME/scoop/shims:$PATH"
cd /c/Git/BridgewieseProject
```

(`make` and `gh` come from scoop's shims.)

## 2. Make sure the Docker engine runs

```bash
docker info >/dev/null 2>&1 && echo "engine up" || echo "engine down"
```

If it's down ("failed to connect to the docker API ... dockerDesktopLinuxEngine"), start Docker Desktop and wait for the engine. It usually takes 30–90 seconds:

```bash
"$(cygpath "$LOCALAPPDATA")/Programs/DockerDesktop/Docker Desktop.exe" >/dev/null 2>&1 &
timeout 240 bash -c 'until docker info >/dev/null 2>&1; do sleep 3; done' && echo "engine up" || echo "engine still down after 4 min"
```

If the engine is still down after 4 minutes, stop and tell the user: Docker Desktop may be showing a dialog (an update, terms, a WSL prompt) that only they can answer.

## 3. Start the stack

```bash
make up
```

Run it with a long timeout (10 minutes). The first build, or a Couchbase that has to initialise its cluster, takes a few minutes. `make up` is safe to run when the stack is already up: it rebuilds only what changed and returns once every service is healthy. It also creates `.env` from `.env.example` if it's missing.

## 4. Proof

Show both:

```bash
docker compose ps -a --format "table {{.Service}}\t{{.Status}}"
curl -s -w "  HTTP %{http_code}\n" http://localhost:8000/health
```

The stack is up when:
- `kafka`, `couchbase`, `redis`, `api` and `worker` are `Up ... (healthy)`;
- `kafka-init` and `couchbase-init` are `Exited (0)`;
- `/health` returns `{"kafka":"ok","couchbase":"ok","redis":"ok"}` with HTTP 200.

`redpanda-console` only appears after `make tools`; it is optional, and its absence is normal.

When the task is about the pipeline itself (not just "start it"), also run `make smoke`: one POST → worker → GET round trip.

## 5. When a service isn't healthy

| Symptom | What to check |
| --- | --- |
| `couchbase ... is unhealthy` | `docker compose logs couchbase-init`. Couchbase needs memory: the Docker VM has 8 GB; if the user lowered it, that's the likely cause. |
| `kafka ... is unhealthy` | `docker compose logs kafka-init` |
| `api` or `worker` keeps restarting | `docker compose logs --tail=50 api` (or `worker`). Usually a dependency, or the `CB_URL` `?network=` parameter. |
| Port already in use | Something holds 8000, 8091–8097, 9094, 11210 or 6380. Redis is on **6380** on purpose: a Redis inside WSL Ubuntu holds 6379. Don't move it back. |
| A bind mount error | This machine's Docker Desktop doesn't share the project folder. Init scripts are baked into images with `build:`; don't add bind mounts. |
| `make: command not found` | Step 1's PATH line was skipped. |
| A `BUG SWITCH ON` warning in the api or worker log | A `BUG_*=1` is set in `.env` or the shell. Tests will fail on purpose; tell the user. |

Show the user the relevant log lines rather than only your conclusion.

**Starting over** (`make down && make up`) deletes every volume: all Couchbase documents, Kafka topics and Redis keys. The data is disposable test data, but the user may be looking at it, so ask before doing this, unless they asked for a clean start.
