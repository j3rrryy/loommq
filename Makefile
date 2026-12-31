.PHONY: setup up down logs run test build clean clean-local bench bench-append bench-read bench-replay bench-recovery bench-smoke e2e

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

bench-append:
	@./gradlew jmh -PjmhInclude='.*WalAppendBenchmark.*'

bench-read:
	@./gradlew jmh -PjmhInclude='.*WalReadBenchmark.*'

bench-replay:
	@./gradlew jmh -PjmhInclude='.*WalReplayBenchmark.*'

bench-recovery:
	@./gradlew jmh -PjmhInclude='.*WalRecoveryBenchmark.*'

bench-smoke:
	@./gradlew jmh -PjmhInclude='.*WalAppendBenchmark.*' -PjmhSmoke=true

e2e:
	@if [ -n "$(E2E_ARGS)" ]; then \
		./gradlew e2eLoad --args="$(E2E_ARGS)"; \
	else \
		./gradlew e2eLoad; \
	fi
