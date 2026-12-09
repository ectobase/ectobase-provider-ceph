// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package rbdruntime

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	"google.golang.org/grpc"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// Runtime is the VolumeRuntime of one pool.
type Runtime struct {
	volumeruntimev1alpha1.UnimplementedVolumeRuntimeServer

	cfg     Config
	cluster *cluster
	store   *store
	imports *imports
	// importConf is the ceph.conf qemu-img imports with: the cluster and
	// the provider's keyring.
	importConf string
	log        *slog.Logger
	closeOnce  sync.Once
}

// New connects to Ceph and returns a Runtime. Close it.
func New(cfg Config) (*Runtime, error) {
	if err := cfg.complete(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, err
	}
	c, err := dialCluster(cfg)
	if err != nil {
		return nil, err
	}
	conf := filepath.Join(cfg.StateDir, "import.conf")
	body := fmt.Sprintf("[global]\nfsid = %s\nmon_host = %s\nauth_client_required = cephx\nkeyring = %s\n", c.fsid, c.monHost, cfg.KeyringPath)
	if err := os.WriteFile(conf, []byte(body), 0o600); err != nil {
		c.close()
		return nil, err
	}
	return &Runtime{
		cfg:        cfg,
		cluster:    c,
		store:      &store{c: c, timeout: cfg.LockTimeout},
		imports:    newImports(),
		importConf: conf,
		log:        cfg.Log,
	}, nil
}

// Register installs the VolumeRuntime and Identity services on s.
func (r *Runtime) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, r.identity())
	volumeruntimev1alpha1.RegisterVolumeRuntimeServer(s, r)
}

// Close cancels the running imports, waits for them and disconnects. An
// import cancelled this way restarts on the volume's next CreateVolume
// (Decision 13). It is idempotent.
func (r *Runtime) Close() {
	r.closeOnce.Do(func() {
		r.imports.close()
		r.cluster.close()
	})
}

// imports are the imports running in this process, by volume id.
type imports struct {
	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	running map[string]*importRun
	wg      sync.WaitGroup
}

type importRun struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func newImports() *imports {
	ctx, cancel := context.WithCancel(context.Background())
	return &imports{ctx: ctx, cancel: cancel, running: map[string]*importRun{}}
}

// start runs run for volume id, unless an import of id runs already or the
// set is closed. The import leaves the set only after run returns, that is
// after its final write.
func (im *imports) start(id string, run func(ctx context.Context)) {
	im.mu.Lock()
	defer im.mu.Unlock()
	if _, ok := im.running[id]; ok || im.ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithCancel(im.ctx)
	ir := &importRun{cancel: cancel, done: make(chan struct{})}
	im.running[id] = ir
	im.wg.Add(1)
	go func() {
		defer im.wg.Done()
		defer close(ir.done)
		defer cancel()
		run(ctx)
		im.mu.Lock()
		if im.running[id] == ir {
			delete(im.running, id)
		}
		im.mu.Unlock()
	}()
}

// stop cancels volume id's import and waits for it.
func (im *imports) stop(id string) {
	im.mu.Lock()
	ir := im.running[id]
	im.mu.Unlock()
	if ir != nil {
		ir.cancel()
		<-ir.done
	}
}

// active reports whether volume id's import runs.
func (im *imports) active(id string) bool {
	im.mu.Lock()
	defer im.mu.Unlock()
	_, ok := im.running[id]
	return ok
}

// close cancels every import and waits for them.
func (im *imports) close() {
	im.cancel()
	im.wg.Wait()
}
