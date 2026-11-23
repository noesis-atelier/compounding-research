.PHONY: up down status index check seal eval topic campaign

OFFSET ?= 200
TOPIC ?=
CLUSTER ?= general-algorithm-search
TRACK ?= GENERAL_RESEARCH
HYPOTHESIS ?= Baseline quadratic objective convergence probe inside Monty sandbox
CODE ?= alpha * alpha + 1.0
BASELINE ?= 4.0
TRIALS ?= 3
TAGS ?= monty,optuna,baseline-probe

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
