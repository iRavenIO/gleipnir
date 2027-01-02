module github.com/iRavenIO/gleipnir

go 1.27.0

require (
	github.com/getkin/kin-openapi v0.154.0
	github.com/hashicorp/go-hclog v1.6.3
	github.com/hashicorp/raft v1.8.0
	github.com/iRavenIO/aviary/go/client v0.0.0-20270102171236-e535047d6482
	github.com/iRavenIO/aviary/go/core v0.0.0
	github.com/iRavenIO/aviary/go/link v0.0.0-20270102171236-e535047d6482
	github.com/iRavenIO/aviary/go/record v0.1.1-0.20270102171236-e535047d6482
	github.com/iRavenIO/aviary/go/run v0.0.0
	github.com/iRavenIO/odin v0.0.0-20270102122201-2bcf488a0ff4
	github.com/iRavenIO/vor v0.0.0-20270102122232-d8636e0e343f
	github.com/ncruces/go-sqlite3 v0.39.0
	github.com/stretchr/testify v1.12.1
)

require (
	github.com/ClickHouse/ch-go v0.76.0 // indirect
	github.com/ClickHouse/clickhouse-go/v2 v2.52.0 // indirect
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/fatih/color v1.19.0 // indirect
	github.com/go-faster/city v1.0.1 // indirect
	github.com/go-faster/errors v0.8.0 // indirect
	github.com/go-openapi/jsonpointer v0.22.5 // indirect
	github.com/go-openapi/swag/jsonname v0.25.5 // indirect
	github.com/golang-jwt/jwt/v5 v5.4.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/hashicorp/go-immutable-radix v1.3.1 // indirect
	github.com/hashicorp/go-metrics v0.7.0 // indirect
	github.com/hashicorp/go-msgpack/v2 v2.1.5 // indirect
	github.com/hashicorp/golang-lru v1.0.2 // indirect
	github.com/klauspost/compress v1.20.4 // indirect
	github.com/klauspost/cpuid/v2 v2.4.0 // indirect
	github.com/klauspost/crc32 v1.3.0 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/minio/crc64nvme v1.1.1 // indirect
	github.com/minio/md5-simd v1.1.2 // indirect
	github.com/minio/minio-go/v7 v7.4.1 // indirect
	github.com/nats-io/nats.go v1.56.0 // indirect
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/ncruces/go-sqlite3-wasm/v6 v6.8.35500 // indirect
	github.com/ncruces/julianday v1.0.0 // indirect
	github.com/oklog/ulid/v2 v2.1.2 // indirect
	github.com/paulmach/orb v0.14.0 // indirect
	github.com/philhofer/fwd v1.2.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.33 // indirect
	github.com/redis/go-redis/v9 v9.24.1 // indirect
	github.com/rs/xid v1.6.0 // indirect
	github.com/santhosh-tekuri/jsonschema/v6 v6.0.3 // indirect
	github.com/segmentio/asm v1.2.1 // indirect
	github.com/shopspring/decimal v1.6.0 // indirect
	github.com/tinylib/msgp v1.6.4 // indirect
	github.com/zeebo/xxh3 v1.1.0 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	go.yaml.in/yaml/v4 v4.0.0 // indirect
	golang.org/x/crypto v0.60.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	gopkg.in/ini.v1 v1.67.3 // indirect
)

// The base has no releases yet. Its client names the other modules by a version that is only in its own tree.
replace (
	github.com/iRavenIO/aviary/go/client => github.com/iRavenIO/aviary/go/client v0.0.0-20270102171236-e535047d6482
	github.com/iRavenIO/aviary/go/core => github.com/iRavenIO/aviary/go/core v0.0.0-20270102171236-e535047d6482
	github.com/iRavenIO/aviary/go/record => github.com/iRavenIO/aviary/go/record v0.1.1-0.20270102171236-e535047d6482
	github.com/iRavenIO/aviary/go/recordsqlite => github.com/iRavenIO/aviary/go/recordsqlite v0.0.0-20270102171236-e535047d6482
	github.com/iRavenIO/aviary/go/run => github.com/iRavenIO/aviary/go/run v0.0.0-20270102171236-e535047d6482
)
