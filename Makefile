BINARY := c2c
PKG := ./cmd/c2c
DIST := dist

.PHONY: test race vet build build-linux-amd64 build-linux-arm64 clean

test:
	go test ./...

race:
	go test -race -cover ./...

vet:
	go vet ./...

build:
	go build -trimpath -o $(DIST)/$(BINARY) $(PKG)

build-linux-amd64:
	mkdir -p $(DIST)
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(DIST)/$(BINARY)-linux-amd64 $(PKG)

build-linux-arm64:
	mkdir -p $(DIST)
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(DIST)/$(BINARY)-linux-arm64 $(PKG)

clean:
	rm -rf $(DIST)
