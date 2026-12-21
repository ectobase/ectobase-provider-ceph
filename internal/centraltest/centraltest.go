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
	"context"
	"embed"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	utilsenvtest "github.com/ironcore-dev/ironcore/utils/envtest"
	utilapiserver "github.com/ironcore-dev/ironcore/utils/envtest/apiserver"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// EnvAPIServerBinary names a prebuilt ectobase-apiserver.
const EnvAPIServerBinary = "ECTOBASE_APISERVER_BINARY"

// apiservice holds core's APIServices (a copy of core's config/apiservice).
//
//go:embed apiservice/*.yaml
var apiservice embed.FS

// Scheme has client-go, apiregistration and core's groups.
func Scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(apiregistrationv1.AddToScheme(s))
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
func Start(out io.Writer) (*Central, error) {
	dir, err := os.MkdirTemp("", "apiservice-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	entries, _ := apiservice.ReadDir("apiservice")
	for _, e := range entries {
		b, _ := apiservice.ReadFile("apiservice/" + e.Name())
		if err := os.WriteFile(filepath.Join(dir, e.Name()), b, 0o644); err != nil {
			return nil, err
		}
	}
	env := &envtest.Environment{}
	// kube-apiserver forwards the user's UID to central (1.33's
	// RemoteRequestHeaderUID), which reads it only when the
	// extension-apiserver-authentication ConfigMap names the header that
	// this flag publishes: central admits a provider's facts only from its
	// registered identity, by name and UID.
	env.ControlPlane.GetAPIServer().Configure().Set("requestheader-uid-headers", "X-Remote-Uid")
	ext := &utilsenvtest.EnvironmentExtensions{APIServiceDirectoryPaths: []string{dir}, ErrorIfAPIServicePathIsMissing: true}
	cfg, err := utilsenvtest.StartWithExtensions(env, ext)
	if err != nil {
		return nil, err
	}
	stopEnv := func() error { return utilsenvtest.StopWithExtensions(env, ext) }
	scheme := Scheme()
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stopEnv())
	}
	opts := utilapiserver.Options{
		Args:        utilapiserver.EmptyProcessArgs().Set("mode", "central"),
		ETCDServers: []string{env.ControlPlane.Etcd.URL.String()},
		Host:        ext.APIServiceInstallOptions.LocalServingHost,
		Port:        ext.APIServiceInstallOptions.LocalServingPort,
		CertDir:     ext.APIServiceInstallOptions.LocalServingCertDir,
		Stdout:      out, Stderr: out,
	}
	command, removeBinary, err := apiServerCommand()
	if err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stopEnv())
	}
	opts.Command = command
	stopOnlyEnv := stopEnv
	stopEnv = func() error { defer removeBinary(); return stopOnlyEnv() }
	apiServer, err := utilapiserver.New(cfg, opts)
	if err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stopEnv())
	}
	if err := apiServer.Start(); err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stopEnv())
	}
	stop := func() error {
		err := apiServer.Stop()
		if e := stopEnv(); e != nil && err == nil {
			err = e
		}
		return err
	}
	if err := utilsenvtest.WaitUntilAPIServicesReadyWithTimeout(5*time.Minute, ext, cfg, c, centralKinds(scheme)); err != nil {
		return nil, fmt.Errorf("%w (stopping: %v)", err, stop())
	}
	return &Central{Client: c, Config: cfg, stop: stop}, nil
}

// apiServerCommand returns the aggregated apiserver's command: the binary
// EnvAPIServerBinary names, or core's ectobase-apiserver at the version
// this module requires (a tool of go.mod), built into a temporary
// directory, which remove deletes.
func apiServerCommand() (command []string, remove func(), err error) {
	if bin := os.Getenv(EnvAPIServerBinary); bin != "" {
		return []string{bin}, func() {}, nil
	}
	dir, err := os.MkdirTemp("", "ectobase-apiserver-")
	if err != nil {
		return nil, nil, err
	}
	remove = func() { _ = os.RemoveAll(dir) }
	bin := filepath.Join(dir, "ectobase-apiserver")
	build := exec.Command("go", "build", "-o", bin, "github.com/ectobase/ectobase/cmd/ectobase-apiserver")
	build.Env = append(os.Environ(), "GOFLAGS=-mod=readonly")
	if out, err := build.CombinedOutput(); err != nil {
		remove()
		return nil, nil, fmt.Errorf("building core's ectobase-apiserver: %w: %s", err, out)
	}
	return []string{bin}, remove, nil
}

// centralKinds is s without the runtime kinds only a cell serves
// (runtimeapi.CellOnlyKinds) and their lists: the readiness wait asks for
// every kind of the scheme in the APIServices' groups.
func centralKinds(s *runtime.Scheme) *runtime.Scheme {
	cellOnly := func(gvk schema.GroupVersionKind) bool {
		return gvk.GroupVersion() == runtimev1alpha1.SchemeGroupVersion &&
			slices.ContainsFunc(runtimeapi.CellOnlyKinds, func(k string) bool { return gvk.Kind == k || gvk.Kind == k+"List" })
	}
	r := runtime.NewScheme()
	for gvk, typ := range s.AllKnownTypes() {
		if cellOnly(gvk) {
			continue
		}
		obj, ok := reflect.New(typ).Interface().(runtime.Object)
		if !ok {
			continue
		}
		if unversioned, _ := s.IsUnversioned(obj); unversioned {
			r.AddUnversionedTypes(gvk.GroupVersion(), obj)
			continue
		}
		r.AddKnownTypeWithName(gvk, obj)
	}
	return r
}

// EnsureInstance returns the UID of the instance namespace/name on c,
// creating it (Active, class "small", its Machine the name before ".e")
// if there is none, and committing it to pool unless pool is empty or it
// is committed already: central creates a grant only for an existing
// instance (spec.instanceUID) and assigns it only to the pool its
// instance is committed to. Core's testenv.EnsureInstance, for plain Go
// tests.
func EnsureInstance(ctx context.Context, c client.Client, namespace, name, pool string) (types.UID, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, inst)
	if apierrors.IsNotFound(err) {
		machine, _, _ := strings.Cut(name, ".e")
		inst = &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: machine},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			},
		}
		if pool != "" {
			inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: pool}
		}
		if err := c.Create(ctx, inst); err != nil {
			return "", fmt.Errorf("creating the instance %s/%s: %w", namespace, name, err)
		}
		return inst.UID, nil
	}
	if err != nil {
		return "", err
	}
	if pool != "" && inst.Spec.PoolRef == nil {
		inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: pool}
		if err := c.Update(ctx, inst); err != nil {
			return "", fmt.Errorf("committing the instance %s/%s to %s: %w", namespace, name, pool, err)
		}
	}
	return inst.UID, nil
}
