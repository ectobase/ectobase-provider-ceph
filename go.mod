module github.com/ectobase/ectobase-provider-ceph

go 1.27.4

// The core, its ERI module and the apiserver-kit fork are local checkouts
// until they are published.
replace (
	github.com/ectobase/ectobase => ../ectobase
	github.com/ectobase/ectobase/eri => ../ectobase/eri
	go.opendefense.cloud/kit => ../apiserver-kit
)

require (
	github.com/ceph/go-ceph v0.42.1
	github.com/ectobase/ectobase/eri v0.0.0-00010101000000-000000000000
	github.com/klauspost/compress v1.20.5
	github.com/opencontainers/image-spec v1.1.1
	google.golang.org/grpc v1.83.2
	google.golang.org/protobuf v1.36.12
	oras.land/oras-go/v2 v2.7.1
)

require (
	github.com/opencontainers/go-digest v1.0.0 // indirect
	golang.org/x/net v0.58.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260803160001-6ac0973c030d // indirect
)
