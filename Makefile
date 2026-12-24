SCYLLA_IMAGE    ?= scylladb/scylla:2026.4.2
RUNNER_IMAGE    ?= docker:29.10.2-cli
SCYLLA_SMP      ?= 4
SCYLLA_RESHARD  ?= 2
SCYLLA_NAME     ?= gocql-shardaware-scylla
# Host ports the node's CQL ports (9042, and 9142 with TLS) and Prometheus port
# (9180) are published at. Change them when another process holds the default.
CQL_HOST_PORT     ?= 9042
CQL_TLS_HOST_PORT ?= 9142
METRICS_HOST_PORT ?= 9180
# Host ports the node's shard-aware ports are published at. They differ from
# the node's own, so through NAT only a session that translates them reaches
# them.
SHARD_AWARE_HOST_PORT     ?= 29042
SHARD_AWARE_TLS_HOST_PORT ?= 29142
DOCKER_NETWORK  ?= gocql-shardaware
GOARCH          ?= $(shell go env GOARCH)

SCYLLA_NODES         ?= 3
SCYLLA_CLUSTER_SMP   ?= 2
SCYLLA_CLUSTER_IOCBS ?= 1000
# Whether test-integration-cluster ends with removing a node. The cluster has to
# be started again after that.
SCYLLA_DECOMMISSION  ?= false
# Seconds a node may take to accept CQL, or to join the cluster.
SCYLLA_START_TIMEOUT ?= 300

comma := ,
empty :=
space := $(empty) $(empty)
CLUSTER_HOSTS = $(subst $(space),$(comma),$(foreach i,$(shell seq 1 $(SCYLLA_NODES)),$(SCYLLA_NAME)-$(i)))

# Ends a wait for node $(1) that cannot succeed: its container has stopped,
# ScyllaDB has exited in it (a node that fails to bootstrap leaves its
# container running), or the shell's $deadline has passed.
define scylla_give_up
docker inspect -f '{{.State.Running}}' $(1) | grep -q true || { docker logs --tail 50 $(1); exit 1; }; \
if docker exec $(1) supervisorctl status scylla 2>/dev/null | grep -Eq 'FATAL|EXITED'; then docker logs --tail 50 $(1); exit 1; fi; \
if [ "$$(date +%s)" -ge "$$deadline" ]; then echo "$(1) is not up after $(SCYLLA_START_TIMEOUT)s"; docker logs --tail 50 $(1); exit 1; fi
endef

.PHONY: test test-race lint scylla-start scylla-wait scylla-stop \
	test-integration-network test-integration-nat \
	scylla-cluster-start scylla-cluster-stop test-integration-cluster

test:
	go test ./...

test-race:
	go test -race ./...

lint:
	go vet ./...
	go vet -tags integration ./...
	test -z "$$(gofmt -l .)"

# Starts a single ScyllaDB node with SCYLLA_SMP shards on its own Docker network,
# publishing the CQL ports, plaintext and TLS, at CQL_HOST_PORT and
# CQL_TLS_HOST_PORT, the shard-aware ports at SHARD_AWARE_HOST_PORT and
# SHARD_AWARE_TLS_HOST_PORT, and the Prometheus port at METRICS_HOST_PORT.
scylla-start:
	docker network inspect $(DOCKER_NETWORK) >/dev/null 2>&1 || docker network create $(DOCKER_NETWORK)
	docker run -d --name $(SCYLLA_NAME) --network $(DOCKER_NETWORK) \
		-p $(CQL_HOST_PORT):9042 -p $(CQL_TLS_HOST_PORT):9142 \
		-p $(SHARD_AWARE_HOST_PORT):19042 -p $(SHARD_AWARE_TLS_HOST_PORT):19142 -p $(METRICS_HOST_PORT):9180 \
		$(SCYLLA_IMAGE) --smp $(SCYLLA_SMP) --memory 2G --overprovisioned 1 --developer-mode 1
	$(MAKE) scylla-wait

scylla-wait:
	@deadline=$$(( $$(date +%s) + $(SCYLLA_START_TIMEOUT) )); \
	until docker exec $(SCYLLA_NAME) cqlsh -e 'SELECT now() FROM system.local' >/dev/null 2>&1; do \
		$(call scylla_give_up,$(SCYLLA_NAME)); \
		sleep 2; \
	done
	@echo "$(SCYLLA_NAME) is up"

# -v removes the node's data with its container: an anonymous volume of about
# 0.5 GB that Docker would otherwise keep.
scylla-stop:
	docker rm -f -v $(SCYLLA_NAME) >/dev/null 2>&1 || true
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
		-scylla.nat-ports=9042=$(CQL_HOST_PORT),9142=$(CQL_TLS_HOST_PORT),19042=$(SHARD_AWARE_HOST_PORT),19142=$(SHARD_AWARE_TLS_HOST_PORT) \
		-scylla.reshard=$(SCYLLA_RESHARD) -scylla.container=$(SCYLLA_NAME)

# Starts a cluster of SCYLLA_NODES nodes with SCYLLA_CLUSTER_SMP shards each on
# its own Docker network, one node at a time, as ScyllaDB requires. The nodes
# share the Docker VM's fs.aio-max-nr, so each reserves
# SCYLLA_CLUSTER_IOCBS asynchronous I/O control blocks per shard for sockets
# instead of the default 50000.
scylla-cluster-start:
	docker network inspect $(DOCKER_NETWORK) >/dev/null 2>&1 || docker network create $(DOCKER_NETWORK)
	@for i in $$(seq 1 $(SCYLLA_NODES)); do \
		docker run -d --name $(SCYLLA_NAME)-$$i --network $(DOCKER_NETWORK) \
			$(SCYLLA_IMAGE) --seeds $(SCYLLA_NAME)-1 --smp $(SCYLLA_CLUSTER_SMP) --memory 1G --overprovisioned 1 --developer-mode 1 \
			--max-networking-io-control-blocks $(SCYLLA_CLUSTER_IOCBS) --api-address 0.0.0.0 >/dev/null || exit 1; \
		deadline=$$(( $$(date +%s) + $(SCYLLA_START_TIMEOUT) )); \
		until [ "$$(docker exec $(SCYLLA_NAME)-1 nodetool status 2>/dev/null | grep -c '^UN')" = "$$i" ]; do \
			$(call scylla_give_up,$(SCYLLA_NAME)-$$i); \
			sleep 5; \
		done; \
		echo "$(SCYLLA_NAME)-$$i is up"; \
	done

scylla-cluster-stop:
	@for i in $$(seq 1 $(SCYLLA_NODES)); do docker rm -f -v $(SCYLLA_NAME)-$$i >/dev/null 2>&1 || true; done
	docker network rm $(DOCKER_NETWORK) >/dev/null 2>&1 || true

# Runs the integration tests that support several nodes from a container on the
# cluster's network.
test-integration-cluster:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go test -c -race=false -tags integration -o bin/integration.test .
	docker run --rm --network $(DOCKER_NETWORK) -v "$(CURDIR)/bin:/test:ro" --entrypoint /test/integration.test $(RUNNER_IMAGE) \
		-test.v -test.count=1 -test.run 'TestIntegration(QueriesRunOnTheirShard|TargetsEveryShardOnce|TabletRouting|TabletChanges)$$' \
		-scylla.hosts=$(CLUSTER_HOSTS) -scylla.shards=$(SCYLLA_CLUSTER_SMP) -scylla.api-port=10000 \
		-scylla.decommission=$(SCYLLA_DECOMMISSION)
