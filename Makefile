BINARY := rtl2hass

.PHONY: build test vet clean install

build:
	go build -ldflags "-X main.version=$$(git describe --tags --always --dirty 2>/dev/null || echo dev)" -o $(BINARY) ./cmd/rtl2hass

test:
	go test ./...

vet:
	go vet ./...

install: build
	install -m 0755 $(BINARY) /usr/local/bin/$(BINARY)

clean:
	rm -f $(BINARY)
