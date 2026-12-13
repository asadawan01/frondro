package hosts

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
)

// reload.go re-reads the host registry with no restart (L1_SCOPE.md §3.4.7; 🔶4; spec L1-M3-B14).
// Every tick it reads the named file whole and compares the bytes with the last bytes it saw; it
// never stats and never lists the directory, so a writer's temp-file siblings are invisible (D2).
// A changed file is validated by the same parser as startup (D3) and, if valid, swapped in
// atomically (D4). Membership flips first; only then is OnChange called and every per-host holder
// swept (D5). The sweep runs on every tick, changed file or not, so a holder that a racing request
// repopulated for a removed host converges within one interval (D6). A malformed or unreadable
// file keeps the previous registry. No step performs network I/O or holds a lock shared with a
// message or hook path (invariant 9).

// readWarnEvery is the read-error line's rate limit (D13; design §6.6).
const readWarnEvery = time.Minute

// Holder is a per-host structure the reload converges to the registry (L1_DESIGN.md §6.1).
type Holder interface {
	// RetainHosts drops every host for which keep is false and returns how many entries,
	// partitions or records it dropped. keep is lock-free. RetainHosts performs no I/O, holds
	// only its own lock and only for map work, and is safe alongside the holder's traffic.
	RetainHosts(keep func(hostID string) bool) int
}

// NamedHolder is a Holder with the name its count is logged under (D13, D20).
type NamedHolder struct {
	Name   string
	Holder Holder
}

// ReloadConfig configures NewReloader.
type ReloadConfig struct {
	Registry *Registry                                    // required
	Path     string                                       // for log attrs only
	Read     func() ([]byte, error)                       // required: persistence.ReadFile(path)
	Parse    func(data []byte) (persistence.Hosts, error) // required: persistence.Parse(path, …)
	Loaded   []byte                                       // required: the bytes the current store came from
	Interval time.Duration                                // required, > 0
	Holders  []NamedHolder                                // swept every tick, in order
	// OnChange runs after the swap and before the sweep, only when added or removed is non-empty.
	// added is in new-file order, removed in old-file order. Optional.
	OnChange func(added, removed []string)
	Logger   *slog.Logger     // nil → discard
	Now      func() time.Time // nil → time.Now (the read-warn limiter)
	Tick     <-chan time.Time // nil → a ticker at Interval the loop owns and stops
}

// Reloader owns the reload goroutine. Safe for concurrent use.
type Reloader struct {
	reg      *Registry
	path     string
	read     func() ([]byte, error)
	parse    func([]byte) (persistence.Hosts, error)
	interval time.Duration
	holders  []NamedHolder
	onChange func(added, removed []string)
	log      *slog.Logger
	now      func() time.Time
	tickIn   <-chan time.Time

	mu         sync.Mutex // one pass at a time: the loop's and Reload's
	last       []byte     // the last bytes read, accepted or rejected; ≤ persistence.MaxFileBytes
	readErrors uint64     // read errors since the last warn line
	lastWarn   time.Time  // zero = no warn line yet

	life     sync.Mutex // Start and Stop only
	started  bool
	stopped  bool
	cancel   context.CancelFunc
	stopTick func()
	wg       sync.WaitGroup
}

// NewReloader validates cfg. It starts nothing and performs no I/O.
func NewReloader(cfg ReloadConfig) (*Reloader, error) {
	switch {
	case cfg.Registry == nil:
		return nil, errors.New("hosts: reloader needs a registry")
	case cfg.Read == nil || cfg.Parse == nil:
		return nil, errors.New("hosts: reloader needs Read and Parse")
	case len(cfg.Loaded) == 0:
		return nil, errors.New("hosts: reloader needs the bytes the current registry was loaded from")
	case cfg.Interval <= 0:
		return nil, fmt.Errorf("hosts: reload interval must be positive, got %v", cfg.Interval)
	}
	for i, h := range cfg.Holders {
		if h.Name == "" || h.Holder == nil {
			return nil, fmt.Errorf("hosts: reloader holder %d needs a name and a holder", i)
		}
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Reloader{reg: cfg.Registry, path: cfg.Path, read: cfg.Read, parse: cfg.Parse,
		interval: cfg.Interval, holders: append([]NamedHolder(nil), cfg.Holders...), onChange: cfg.OnChange,
		log: log, now: now, tickIn: cfg.Tick, last: bytes.Clone(cfg.Loaded)}, nil
}

// Start launches the loop: one pass per tick until Stop, not until ctx ends, so main's shutdown
// order decides when it stops (D14). A second Start, a Start after Stop, or a done ctx errors.
func (l *Reloader) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.life.Lock()
	defer l.life.Unlock()
	switch {
	case l.stopped:
		return errors.New("hosts: registry reload already stopped")
	case l.started:
		return errors.New("hosts: registry reload already started")
	}
	base, cancel := context.WithCancel(context.WithoutCancel(ctx))
	tick := l.tickIn
	if tick == nil {
		ticker := time.NewTicker(l.interval)
		tick, l.stopTick = ticker.C, ticker.Stop
	}
	l.started, l.cancel = true, cancel
	l.wg.Add(1)
	go l.run(base, tick)
	l.log.Info("host registry reload started", slog.String("path", l.path), slog.String("interval", l.interval.String()))
	return nil
}

// Stop ends the loop and waits for it, bounded by ctx. It is idempotent, and a no-op before Start.
func (l *Reloader) Stop(ctx context.Context) error {
	l.life.Lock()
	if !l.started || l.stopped {
		l.life.Unlock()
		return nil
	}
	l.stopped = true
	cancel, stopTick := l.cancel, l.stopTick
	l.life.Unlock()
	cancel()
	if stopTick != nil {
		stopTick()
	}
	joined := make(chan struct{})
	go func() { l.wg.Wait(); close(joined) }()
	select {
	case <-joined:
		l.log.Info("host registry reload stopped")
		return nil
	case <-ctx.Done():
		return fmt.Errorf("hosts: registry reload stop: %w", ctx.Err())
	}
}

// run is the owned goroutine: one pass per tick, never overlapping.
func (l *Reloader) run(base context.Context, tick <-chan time.Time) {
	defer l.wg.Done()
	for {
		select {
		case <-tick:
			l.Reload(base)
		case <-base.Done():
			return
		}
	}
}

// Reload runs one pass synchronously, serialised with the loop (spec §6.3): read; if the bytes
// changed, parse and, when valid, swap, log and call OnChange; then sweep every holder.
func (l *Reloader) Reload(ctx context.Context) {
	l.mu.Lock()
	defer l.mu.Unlock()
	data, err := l.read()
	switch {
	case err != nil:
		// A transient read error (a rename in flight on the host side, spec §7 F5) is not an empty
		// registry: the previous one is kept, and the line is rate-limited.
		l.readErrors++
		if now := l.now(); l.lastWarn.IsZero() || now.Sub(l.lastWarn) >= readWarnEvery {
			l.log.LogAttrs(ctx, slog.LevelWarn, "host registry unreadable, keeping the previous registry",
				slog.String("path", l.path), slog.Uint64("read_errors", l.readErrors), slog.Any("error", err))
			l.readErrors, l.lastWarn = 0, now
		}
	case !bytes.Equal(data, l.last):
		l.last = data // a rejected content is not parsed or logged again
		l.apply(ctx, data)
	}
	l.sweep(ctx)
}

// apply parses data and, when it is valid, swaps it in and reports the change. Any parse error
// keeps the previous registry, including a users-only fault: a reload accepts exactly what a
// restart would (D3). The error text names fields, never a hash (spec MVP-M1-B03 D16).
func (l *Reloader) apply(ctx context.Context, data []byte) {
	store, err := l.parse(data)
	var next []persistence.Host
	if err == nil {
		next, err = store.ListHosts(ctx)
	}
	if err != nil {
		l.log.LogAttrs(ctx, slog.LevelError, "host registry rejected, keeping the previous registry",
			slog.String("path", l.path), slog.Any("error", err))
		return
	}
	prev, err := l.reg.swap(store).ListHosts(ctx)
	if err != nil {
		prev = nil // an unlistable old store: report nothing as removed; the sweep still converges
	}
	added, removed := diffHosts(prev, next)
	l.log.LogAttrs(ctx, slog.LevelInfo, "host registry reloaded", slog.String("path", l.path),
		slog.Int("hosts", len(next)), slog.Any("added", added), slog.Any("removed", removed),
		slog.String("users", "not reloaded"))
	if l.onChange != nil && len(added)+len(removed) > 0 {
		l.onChange(added, removed)
	}
}

// sweep drops every host the current snapshot does not hold from each holder, in order, and logs
// one line when anything was dropped.
func (l *Reloader) sweep(ctx context.Context) {
	keep := func(hostID string) bool { return l.reg.keep(ctx, hostID) }
	var dropped []slog.Attr
	for _, h := range l.holders {
		if n := h.Holder.RetainHosts(keep); n > 0 {
			dropped = append(dropped, slog.Int(h.Name, n))
		}
	}
	if len(dropped) > 0 {
		l.log.LogAttrs(ctx, slog.LevelInfo, "host registry released per-host state",
			append([]slog.Attr{slog.String("path", l.path)}, dropped...)...)
	}
}

// diffHosts returns the ids in next but not prev (in next's order) and in prev but not next (in
// prev's order). Both are non-nil, so they log as arrays.
func diffHosts(prev, next []persistence.Host) (added, removed []string) {
	in := func(hosts []persistence.Host) map[string]struct{} {
		m := make(map[string]struct{}, len(hosts))
		for _, h := range hosts {
			m[h.HostID] = struct{}{}
		}
		return m
	}
	was, now := in(prev), in(next)
	added, removed = []string{}, []string{}
	for _, h := range next {
		if _, ok := was[h.HostID]; !ok {
			added = append(added, h.HostID)
		}
	}
	for _, h := range prev {
		if _, ok := now[h.HostID]; !ok {
			removed = append(removed, h.HostID)
		}
	}
	return added, removed
}
