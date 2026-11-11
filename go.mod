module github.com/ashtonian/gocql-shardaware

go 1.23

require (
	github.com/apache/cassandra-gocql-driver/v2 v2.1.2
	github.com/stretchr/testify v1.12.1
)

require (
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
)

// The driver's connection selection API is not released yet; build against
// the local fork until it is.
replace github.com/apache/cassandra-gocql-driver/v2 => ../ashtonian-cassandra-gocql-driver
