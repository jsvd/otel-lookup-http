.PHONY: build test tidy fmt vet lint

build:
	go build ./...

test:
	go test ./...

tidy:
	go mod tidy

fmt:
	go fmt ./...

vet:
	go vet ./...

lint: fmt vet
	@echo "Lint complete"

all: tidy lint build test
