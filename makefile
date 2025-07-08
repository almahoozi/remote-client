.PHONY: all build clean run test

all: clean test

build:
	CGO_ENABLED=0 go build -ldflags "-X main.commit=`git rev-parse HEAD` -X main.ref=`git rev-parse --abbrev-ref HEAD` -X main.version=`git describe --tags --always`" -o ./bin/remote-client .

clean:
	rm -rf ./bin

run:
	go run -ldflags "-X main.commit=`git rev-parse HEAD` -X main.ref=`git rev-parse --abbrev-ref HEAD` -X main.version=`git describe --tags --always`" .

test:
	go test -v ./...
