.PHONY: setup up down logs run test build clean clean-local bench e2e

setup:
	@test -f config.yaml || cp examples/config.example.yaml config.yaml
	@test -f users.yaml || cp examples/users.example.yaml users.yaml

up: setup
	@docker compose up --build -d

down:
	@docker compose down

logs:
	@docker compose logs -f loommq

run: setup
	@./gradlew run

test:
	@./gradlew test

build:
	@./gradlew build jmhClasses

clean:
	@docker compose down -v

clean-local:
	@./gradlew clean
	@rm -rf data

bench:
	@./gradlew jmh

e2e:
	@if [ -n "$(E2E_ARGS)" ]; then \
		./gradlew e2eLoad --args="$(E2E_ARGS)"; \
	else \
		./gradlew e2eLoad; \
	fi
