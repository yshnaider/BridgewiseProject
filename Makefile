# StockPulse. On Windows run make from Git Bash (recipes use bash).
SHELL := bash
COMPOSE := docker compose

# Host virtualenv python (Windows layout first, then Linux/macOS).
PY := $(firstword $(wildcard .venv/Scripts/python.exe .venv/bin/python) python3)

.PHONY: up down logs ps check-host venv tools smoke test mutation mutation-gaps report allure

.env:
	cp .env.example .env

up: .env ## start everything; returns only when every service is healthy
	$(COMPOSE) up -d --build --wait

down: ## stop and delete all data (volumes), optional tools included
	$(COMPOSE) --profile tools down -v

logs: ## follow logs of all services
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) --profile tools ps -a

tools: ## start optional tools: Redpanda Console on http://localhost:8080
	$(COMPOSE) --profile tools up -d --wait redpanda-console

# Interpreter used to create the venv: the Windows "py" launcher if present.
BASE_PY := $(shell command -v py >/dev/null 2>&1 && echo py || echo python3)

venv: ## host virtualenv for scripts and tests
	$(BASE_PY) -m venv .venv
	$(PY) -m pip install -q -r requirements-dev.txt

check-host: ## prove host access to Couchbase, Kafka and Redis
	$(PY) scripts/check_cb_host.py

smoke: ## end-to-end curl check: POST -> worker -> GET
	bash scripts/smoke.sh

test: ## run the suite; M=<group> runs a part (M=kafka, M="cache or contract"), ARGS= adds pytest options (ARGS="-n 4")
	$(PY) -m pytest $(if $(M),-m "$(M)") $(ARGS)

mutation: ## run pytest once per bug switch (MUTATION_REPEATS=N: N seeds each) and report which ones the suite catches
	PY="$(PY)" bash scripts/mutation.sh

mutation-gaps: ## mutation check with 3 seeds per switch, then Claude explains the gaps: reports/mutation/gaps.md
	PY="$(PY)" bash scripts/mutation_gaps.sh

report: ## run the suite (-n 4), then build the Allure report; exits with pytest's code
	$(PY) -m pytest -n 4; status=$$?; $(MAKE) --no-print-directory allure; exit $$status

allure: ## build reports/allure-report/index.html from the latest run's results (any pytest run)
	@command -v allure >/dev/null || { echo "allure CLI not found: scoop install allure (Windows), brew install allure (macOS)"; exit 1; }
	@allure generate reports/allure-results -o reports/allure-report --clean --single-file >/dev/null
	@echo "Allure report: reports/allure-report/index.html"
