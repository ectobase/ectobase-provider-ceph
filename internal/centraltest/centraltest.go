// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centraltest runs central for tests: a kube-apiserver and etcd
// (envtest, KUBEBUILDER_ASSETS) and core's aggregated apiserver
// (ectobase-apiserver) behind them, serving every *.ectobase.dev group.
// The aggregated apiserver is core's at the version this module requires
// (a tool of go.mod), or the binary ECTOBASE_APISERVER_BINARY names.
// A copy of provider-evpn's, without its CRDs.
package centraltest

import (
	"embed"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// EnvAPIServerBinary names a prebuilt ectobase-apiserver.
const EnvAPIServerBinary = "ECTOBASE_APISERVER_BINARY"

// apiservice holds core's APIServices (a copy of core's config/apiservice).
//
//go:embed apiservice/*.yaml
var apiservice embed.FS

// Scheme has client-go and core's groups.
func Scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(computev1alpha1.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	utilruntime.Must(storagev1alpha1.AddToScheme(s))
	return s
}

// Central is a running central.
type Central struct {
	Client client.Client
	Config *rest.Config
	stop   func() error
}

// Stop stops it.
func (c *Central) Stop() error { return c.stop() }

// Start boots central and waits until its API groups are served; out gets
// the aggregated apiserver's output.
func Start(out io.Writer) (_ *Central, err error) {
	manifests, err := fs.Sub(apiservice, "apiservice")
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "ectobase-apiserver-")
	if err != nil {
		return nil, err
	}
	// kube-apiserver forwards the user's UID to central, which admits a
	// provider's facts only from its registered identity by name and UID
	// (https://ectobase.dev/operate/central/#central-requirements).
	env, err := envtest.Start(envtest.Options{
		Program:     func() (string, error) { return apiServer(dir) },
		Args:        []string{"--mode=central"},
		APIServices: manifests,
		Out:         out,
	})
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	stop := func() error { return errors.Join(env.Stop(), os.RemoveAll(dir)) }
	defer func() {
		if err != nil {
			err = errors.Join(err, stop())
		}
	}()
	c, err := client.New(env.Config, client.Options{Scheme: Scheme()})
	if err != nil {
		return nil, err
	}
	return &Central{Client: c, Config: env.Config, stop: stop}, nil
}

// apiServer returns the aggregated apiserver's program: the binary
// EnvAPIServerBinary names, or core's ectobase-apiserver at the version
// this module requires (a tool of go.mod), built into dir.
func apiServer(dir string) (string, error) {
	if bin := os.Getenv(EnvAPIServerBinary); bin != "" {
		return bin, nil
	}
	bin := filepath.Join(dir, "ectobase-apiserver")
	return bin, envtest.Build(bin, "github.com/ectobase/ectobase/cmd/ectobase-apiserver", "-mod=readonly")
}
