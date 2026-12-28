.PHONY: build test test-race lint bench demo-up demo-down clean

build:
	go build -o bin/tailsieve ./cmd/proxy
	go build -o bin/loadgen ./cmd/loadgen

test:
	go test -count=1 ./...

test-race:
	go test -race -count=1 ./...

lint:
	golangci-lint run ./...

bench:
	go test -run=^$$ -bench=. -benchmem -count=6 ./internal/store

demo-up:
	docker compose -f deploy/docker-compose.yml up --build -d

demo-down:
	docker compose -f deploy/docker-compose.yml down -v

clean:
	rm -rf bin *.prof *.trace flight-*.trace coverage.txt
