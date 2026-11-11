SCYLLA_IMAGE    ?= scylladb/scylla:2026.3.5
RUNNER_IMAGE    ?= docker:29.9.3-cli
SCYLLA_SMP      ?= 4
SCYLLA_RESHARD  ?= 2
SCYLLA_NAME     ?= gocql-shardaware-scylla
DOCKER_NETWORK  ?= gocql-shardaware
GOARCH          ?= $(shell go env GOARCH)

.PHONY: test test-race lint scylla-start scylla-wait scylla-stop \
	test-integration-network test-integration-nat

test:
	go test ./...

test-race:
	go test -race ./...

lint:
	go vet ./...
	go vet -tags integration ./...
	test -z "$$(gofmt -l .)"

# Starts a single ScyllaDB node with SCYLLA_SMP shards on its own Docker network,
# publishing the CQL port, the shard-aware port and the Prometheus port.
scylla-start:
	docker network inspect $(DOCKER_NETWORK) >/dev/null 2>&1 || docker network create $(DOCKER_NETWORK)
	docker run -d --name $(SCYLLA_NAME) --network $(DOCKER_NETWORK) \
		-p 9042:9042 -p 19042:19042 -p 9180:9180 \
		$(SCYLLA_IMAGE) --smp $(SCYLLA_SMP) --memory 2G --overprovisioned 1 --developer-mode 1
	$(MAKE) scylla-wait

scylla-wait:
	@until docker exec $(SCYLLA_NAME) cqlsh -e 'SELECT now() FROM system.local' >/dev/null 2>&1; do \
		docker inspect -f '{{.State.Running}}' $(SCYLLA_NAME) | grep -q true || { docker logs --tail 50 $(SCYLLA_NAME); exit 1; }; \
		sleep 2; \
	done
	@echo "$(SCYLLA_NAME) is up"

scylla-stop:
	docker rm -f $(SCYLLA_NAME) >/dev/null 2>&1 || true
	docker network rm $(DOCKER_NETWORK) >/dev/null 2>&1 || true

# Runs the integration tests from a container on the node's network, where the
# node sees the driver's source ports, so connections can target shards. The
# container uses the Docker daemon's socket to restart the node.
test-integration-network:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go test -c -race=false -tags integration -o bin/integration.test .
	docker run --rm --network $(DOCKER_NETWORK) -v "$(CURDIR)/bin:/test:ro" \
		-v /var/run/docker.sock:/var/run/docker.sock --entrypoint /test/integration.test $(RUNNER_IMAGE) \
		-test.v -test.count=1 \
		-scylla.hosts=$(SCYLLA_NAME) -scylla.shards=$(SCYLLA_SMP) -scylla.reshard=$(SCYLLA_RESHARD) \
		-scylla.metrics=http://$(SCYLLA_NAME):9180/metrics -scylla.container=$(SCYLLA_NAME)

# Runs the integration tests from this host through Docker's port forwarding,
# which rewrites source ports like NAT does.
test-integration-nat:
	go test -race -count=1 -tags integration -v . \
		-scylla.hosts=127.0.0.1 -scylla.shards=$(SCYLLA_SMP) -scylla.nat \
		-scylla.reshard=$(SCYLLA_RESHARD) -scylla.container=$(SCYLLA_NAME)
