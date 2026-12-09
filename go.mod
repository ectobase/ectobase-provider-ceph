module github.com/ectobase/ectobase-provider-ceph

go 1.27.4

// The core, its ERI module and the apiserver-kit fork are local checkouts
// until they are published.
replace (
	github.com/ectobase/ectobase => ../ectobase
	github.com/ectobase/ectobase/eri => ../ectobase/eri
	go.opendefense.cloud/kit => ../apiserver-kit
)

require github.com/ceph/go-ceph v0.42.1

require golang.org/x/sys v0.48.0 // indirect
