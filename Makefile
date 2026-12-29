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
