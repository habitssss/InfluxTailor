.PHONY: build test integration bench
build:
	go build -trimpath -o bin/influxtailor .
test:
	go vet ./...
	go test -race -cover ./...
integration:
	bash scripts/integration.sh
bench:
	go test -run '^$$' -bench=. -benchmem .

.PHONY: matrix
matrix:
	bash scripts/matrix.sh

.PHONY: targets
targets:
	python3 scripts/targets.py
	python3 scripts/targets.py --gzip
	bash scripts/extra_targets.sh

.PHONY: recovery tsm-soak
recovery:
	python3 -B scripts/restart_test.py
tsm-soak:
	bash scripts/tsm_soak.sh

.PHONY: formats
formats:
	uv run --no-project --with pyarrow python -B scripts/columnar.py
	bash scripts/iot-smoke.sh
	bash scripts/promrw.sh
