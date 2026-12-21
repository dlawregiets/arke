SHELL := /bin/bash

.PHONY: conformance conformance-compose compose-down

conformance: ## Runs the conformance suite against an already-running Arke
	go test -v -count=1 ./...

conformance-compose: ## Brings up RabbitMQ and Arke, runs the suite, then tears them down
	$(MAKE) -C ../.. linux-nogen
	cp ../../build/linux/arke ../integration/arke
	cd ../integration && docker compose -f docker-compose-certs.yml run --rm --build gencerts
	@trap 'docker compose down' EXIT; \
		docker compose up -d --build --wait && \
		ARKE_BROKER_HOST=rabbitmq $(MAKE) conformance

compose-down: ## Stops the conformance Compose services
	docker compose down
