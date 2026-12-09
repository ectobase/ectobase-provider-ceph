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
	github.com/klauspost/compress v1.20.5
	github.com/opencontainers/image-spec v1.1.1
	oras.land/oras-go/v2 v2.7.1
)

require (
	github.com/opencontainers/go-digest v1.0.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
)
