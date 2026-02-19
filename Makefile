.PHONY: build test bench lint fmt clean

build:
	go build ./...

test:
	go test -race -count=1 ./...

bench:
	go test -bench=. -benchmem ./...

lint:
	golangci-lint run

fmt:
	gofmt -w .

clean:
	go clean -testcache
	rm -f coverage.out
