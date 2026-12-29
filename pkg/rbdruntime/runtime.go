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
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// Runtime is the VolumeRuntime of one pool.
type Runtime struct {
	volumeruntimev1alpha1.UnimplementedVolumeRuntimeServer

	cfg Config
	// What needs Ceph is there once a call gets in (calls.enter), and not before:
	// cluster, store, reaper, auditor, ender and writerHandoff.
	cluster   *cluster
	store     *store
	imports   *imports
	reaper    *reaper
	auditor   *auditor
	ender     *blockEnder
	log       *slog.Logger
	calls     calls
	closeOnce sync.Once

	// sessionCache serves the repeated AuthorizeHosts (binding.go).
	sessionCache sessionCache
	// assessor serves AssessHosts (assess.go).
	assessor assessor

	// revoking, a test hook, runs before the credential of an attachment's
	// earlier binding is revoked; its error fails the revocation.
	revoking func(att string) error
	// beforeGrant, a test hook, runs in AuthorizeHost and Promote once the
	// call has decided to grant, before it checks the fence integrity; its
	// error fails the call. granting, another, runs once the integrity is
	// verified, before the grant.
	beforeGrant func() error
	granting    func()
	// passes and removals batch the changes of the OSD blocklist (entries.go).
	passes   batcher[*pass]
	removals batcher[*removal]

	// beforeRetire, a test hook, runs when a deleted volume's restriction
	// is about to be retired, with the verification's outcome, which it may
	// replace; an error fails the retirement (a crash before it).
	beforeRetire func(ok bool, check string) (bool, string, error)

	// writerHandoff: the capability is advertised
	// (Config.ExperimentalWriterHandoff, on a qualified cluster).
	writerHandoff bool
	rangeCheck    rangeCheck
	cephCheck     cephCheck
}

// connectRetry is how long Open waits after a failed try to connect.
const connectRetry = 5 * time.Second

// Open returns a Runtime at once, and connects to Ceph in the background, again and again
// until it is connected. Until then every call is Unavailable (errAway), and the Runtime is
// alive but not ready. Close it. An error is about the Config or the state directory.
//
// A try reads the ceph.conf and the keyring anew. So whatever keeps it from Ceph, also a
// wrong key or the home of another fence record, ends without a restart.
func Open(cfg Config) (*Runtime, error) {
	r, err := prepare(cfg)
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			err := r.connect()
			if err == nil {
				r.log.Info("connected to Ceph")
				return
			}
			select {
			case <-r.calls.closing:
				return
			default:
			}
			r.log.Error("connecting to Ceph; no call is served before that", "error", err, "conf", r.cfg.ConfPath, "pool", r.cfg.Pool, "retryAfter", connectRetry)
			select {
			case <-r.calls.closing:
				return
			case <-time.After(connectRetry):
			}
		}
	}()
	return r, nil
}

// New is Open, but it returns once the Runtime is connected, or with the error of the
// first try.
func New(cfg Config) (*Runtime, error) {
	r, err := prepare(cfg)
	if err != nil {
		return nil, err
	}
	if err := r.connect(); err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

// prepare returns a Runtime that is not connected.
func prepare(cfg Config) (*Runtime, error) {
	if err := cfg.complete(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, err
	}
	// The directories (scratch file, keyring, conf) of imports a crash
	// interrupted: those imports restart from scratch.
	leftovers, err := filepath.Glob(filepath.Join(cfg.StateDir, "import-*"))
	if err != nil {
		return nil, err
	}
	for _, p := range leftovers {
		if err := os.RemoveAll(p); err != nil {
			return nil, fmt.Errorf("removing a leftover import scratch file: %w", err)
		}
	}
	return &Runtime{
		cfg:     cfg,
		imports: newImports(cfg.MaxConcurrentImports),
		log:     cfg.Log,
		calls:   calls{closing: make(chan struct{})},

		sessionCache: sessionCache{maxAge: sessionsMaxAge},
	}, nil
}

// connect is one try to connect r to Ceph. If it succeeds, r serves calls from then on.
// Only one runs at a time.
func (r *Runtime) connect() (err error) {
	cfg := r.cfg
	c, err := dialCluster(cfg)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			c.close()
		}
	}()
	// The cluster's fence record: a provider configured with another
	// home than the one claimed serves nothing (home.go).
	if err := c.claimHome(cfg.FenceRecordPool); err != nil {
		return err
	}
	r.cluster, r.store = c, &store{c: c, timeout: cfg.LockTimeout}
	if err := r.startClientRange(); err != nil {
		return err
	}
	// Logs the blocklist expiry of the imports' users at startup; a
	// failure is retried at the first revocation.
	if _, err := c.blocklistExpiry(); err != nil {
		r.log.Warn("reading the blocklist expiry", "error", err)
	}
	if cfg.ExperimentalWriterHandoff {
		ok, versions, err := c.writerHandoffQualified()
		switch {
		case err != nil:
			return fmt.Errorf("reading the cluster's versions for the writer handoff: %w", err)
		case !ok:
			r.log.Warn("not advertising the writer handoff: the cluster runs a Ceph release it was not qualified on", "versions", versions, "qualified", QualifiedCephReleases)
		default:
			r.writerHandoff = true
			r.log.Warn("advertising the writer handoff (experimental): volumes of the pool may migrate live", "versions", versions)
		}
	}
	return r.calls.letIn(func() {
		r.reaper = r.startReaper()
		r.ender = newBlockEnder(r)
		r.startAuditor()
	})
}

// Register installs the VolumeRuntime and Identity services on s.
func (r *Runtime) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, r.identity())
	volumeruntimev1alpha1.RegisterVolumeRuntimeServer(s, r)
}

// Close cancels the calls in flight and the running imports, waits for
// them, and disconnects; later calls are Unavailable. An import cancelled
// this way restarts on the volume's next CreateVolume (Decision 13). It is
// idempotent.
func (r *Runtime) Close() {
	r.closeOnce.Do(func() {
		connected := r.calls.close()
		r.imports.close()
		if !connected {
			// A try to connect that still runs hangs up by itself (calls.letIn).
			return
		}
		r.reaper.stop()
		r.auditor.stop()
		r.cluster.close()
	})
}

// calls are the RPCs in flight. None is before the connection to Ceph that they use, and
// Close fences them off before it shuts that down.
type calls struct {
	mu sync.Mutex
	// connected: letIn let the calls in.
	connected bool
	closed    bool
	closing   chan struct{}
	wg        sync.WaitGroup
}

// open reports whether calls were let in.
func (c *calls) open() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

// letIn runs start and lets calls in, unless the Runtime was closed meanwhile.
func (c *calls) letIn(start func()) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errClosed
	}
	start()
	c.connected = true
	return nil
}

// enter admits a call, unless the Runtime is not connected yet (errAway) or is closing
// (errClosed), and returns its context, cancelled when Close starts, and the func that
// ends the call.
func (c *calls) enter(ctx context.Context) (context.Context, func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.closed:
		return nil, nil, errClosed
	case !c.connected:
		return nil, nil, errAway
	}
	c.wg.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-c.closing:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, func() { cancel(); c.wg.Done() }, nil
}

// errClosed answers a call after Close, errAway one before the first connection to Ceph.
// The caller repeats both.
var (
	errClosed = status.Error(codes.Unavailable, "the volume runtime is shut down")
	errAway   = status.Error(codes.Unavailable, "the provider has no connection to Ceph yet; retry")
)

// close refuses new calls, cancels those in flight and waits for them. It reports whether
// calls were ever let in.
func (c *calls) close() (connected bool) {
	c.mu.Lock()
	c.closed = true
	connected = c.connected
	close(c.closing)
	c.mu.Unlock()
	c.wg.Wait()
	return connected
}

// imports are the imports running or queued in this process, by volume
// id. At most cap(slots) run at once; the others wait for a slot.
type imports struct {
	ctx     context.Context
	cancel  context.CancelFunc
	slots   chan struct{}
	mu      sync.Mutex
	running map[string]*importRun
	wg      sync.WaitGroup
}

type importRun struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func newImports(concurrency int) *imports {
	ctx, cancel := context.WithCancel(context.Background())
	return &imports{ctx: ctx, cancel: cancel, slots: make(chan struct{}, max(concurrency, 1)), running: map[string]*importRun{}}
}

// start runs run for volume id, once a slot is free, unless an import of
// id runs or waits already or the set is closed. The import leaves the set
// only after run returns, that is after its final write; a queued one
// cancelled before it ran leaves it without running.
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
		select {
		case im.slots <- struct{}{}:
			run(ctx)
			<-im.slots
		case <-ctx.Done():
		}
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

// close cancels every import and waits for them. Cancelling under mu
// orders it with start: an import either saw the set open and was added to
// wg before the cancel, or never starts.
func (im *imports) close() {
	im.mu.Lock()
	im.cancel()
	im.mu.Unlock()
	im.wg.Wait()
}
