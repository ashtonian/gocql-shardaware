module github.com/ashtonian/gocql-shardaware

go 1.23

require (
	github.com/apache/cassandra-gocql-driver/v2 v2.2.0
	github.com/stretchr/testify v1.12.1
)

require (
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
)

// The driver's connection selection API is proposed upstream and not released
// yet. Until it is, build against the fork that has it, at its tag
// conn-selection-interface-2026-12-23. Go ignores the replace directives of
// dependencies, so a module that imports this one needs the same directive.
replace github.com/apache/cassandra-gocql-driver/v2 => github.com/ashtonian/cassandra-gocql-driver/v2 v2.0.0-20261223220528-d4c7e94d7fe3
