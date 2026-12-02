.PHONY: up down status index check seal eval topic campaign isolate-workspace

override MLFLOW_DISABLE_TELEMETRY := true
override DAGSTER_DISABLE_TELEMETRY := 1
export MLFLOW_DISABLE_TELEMETRY DAGSTER_DISABLE_TELEMETRY

OFFSET ?= 200
TOPIC ?=
CLUSTER ?= general-algorithm-search
TRACK ?= GENERAL_RESEARCH
HYPOTHESIS ?= Baseline quadratic objective convergence probe inside Monty sandbox
CODE ?= alpha * alpha + 1.0
BASELINE ?= 4.0
TRIALS ?= 3
TAGS ?= monty,optuna,baseline-probe
SLUG ?=
TITLE ?=
FOCUS ?= General-purpose SOTA autonomous research and experimentation.
INITIAL_TOPIC ?= baseline-probe
DEST ?=
ORCA ?= 1

up:
	CONVERGENCE_PORT_OFFSET=$(OFFSET) bash scripts/convergence_host.sh start

down:
	CONVERGENCE_PORT_OFFSET=$(OFFSET) bash scripts/convergence_host.sh stop

status:
	CONVERGENCE_PORT_OFFSET=$(OFFSET) bash scripts/convergence_host.sh status

index:
	CONVERGENCE_PORT_OFFSET=$(OFFSET) bash scripts/convergence_host.sh index-xerj

check:
	bash scripts/check.sh

seal:
	uv run python scripts/seal_manifest.py --write

eval:
	uv run inspect eval evals/convergence_eval.py --model mockllm/model --log-dir artifacts/inspect-logs --display plain

topic:
	@test -n "$(TOPIC)" || (echo "Usage: make topic TOPIC=<slug>" >&2; exit 2)
	@test ! -e "topics/$(TOPIC)" || (echo "topics/$(TOPIC) already exists" >&2; exit 2)
	mkdir -p "topics/$(TOPIC)"
	cp -R topics/_template/. "topics/$(TOPIC)/"
	@echo "Scaffolded topics/$(TOPIC)/ from topics/_template/"

campaign:
	@test -n "$(TOPIC)" || (echo "Usage: make campaign TOPIC=<slug> [CLUSTER=...] [TRACK=...]" >&2; exit 2)
	@MLFLOW_PORT=$$((5050 + $(OFFSET))); \
	uv run python scripts/run_convergence_campaign.py \
		--topic "$(TOPIC)" \
		--cluster "$(CLUSTER)" \
		--track "$(TRACK)" \
		--hypothesis "$(HYPOTHESIS)" \
		--code "$(CODE)" \
		--baseline "$(BASELINE)" \
		--trials "$(TRIALS)" \
		--tags "$(TAGS)" \
		--mlflow-uri "http://127.0.0.1:$${MLFLOW_PORT}"

isolate-workspace:
	@test -n "$(SLUG)" || (echo "Usage: make isolate-workspace SLUG=<slug> OFFSET=<n> [TITLE=...] [FOCUS=...] [INITIAL_TOPIC=...] [CLUSTER=...]" >&2; exit 2)
	@test -n "$(OFFSET)" || (echo "Usage: make isolate-workspace SLUG=<slug> OFFSET=<n>" >&2; exit 2)
	uv run python scripts/isolate_workspace.py \
		--slug "$(SLUG)" \
		--offset "$(OFFSET)" \
		$(if $(TITLE),--title "$(TITLE)",) \
		--focus "$(FOCUS)" \
		--initial-topic "$(INITIAL_TOPIC)" \
		--cluster "$(CLUSTER)" \
		$(if $(DEST),--dest "$(DEST)",) \
		$(if $(filter 1 true yes,$(ORCA)),--register-orca,)
