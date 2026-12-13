//go:build integration

package docker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/moby/moby/client"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// T15 — the hand-built frame fixtures in logs_test.go against a real daemon: the one thing the
// httptest double cannot prove is that the daemon's timestamp prefix and framing are what the
// fixtures assume. Both cases read an existing container's replayed tail; neither starts,
// stops or creates anything, and each skips when no daemon or no suitable container answers
// (AC1, AC3; spec §10 cases 23-24).
func TestOpenLogsLive(t *testing.T) {
	host := os.Getenv(EnvHost)
	if host == "" && runtime.GOOS == "windows" {
		host = "npipe:////./pipe/docker_engine"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := Open(ctx, envWith(host))
	if errors.Is(err, ErrUnavailable) {
		t.Skipf("no Docker daemon answers at %q — skipping (%v)", host, err)
	}
	if err != nil {
		t.Fatalf("Open(%q): %v", host, err)
	}
	defer func() { _ = c.Close() }()

	rows := []struct {
		name string
		tty  bool
	}{
		{"live_non_tty_container_attributes_both_streams", false},
		{"live_tty_container_reads_without_headers", true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			id := findContainer(ctx, t, c, r.tty)
			if id == "" {
				t.Skipf("no container with Tty=%v on this daemon — skipping", r.tty)
			}
			s, err := c.OpenLogs(ctx, LogOptions{HostID: "host_01", ContainerID: id, TailLines: 50})
			if err != nil {
				t.Fatalf("OpenLogs(%s): %v", id[:12], err)
			}
			defer func() { _ = s.Close() }()

			var got []*messagingv1.LogEntry
			deadline := time.After(20 * time.Second)
		collect:
			for len(got) < 20 {
				select {
				case e, ok := <-s.Entries():
					if !ok {
						break collect
					}
					got = append(got, e)
				case <-deadline:
					break collect
				}
			}
			if err := s.Err(); err != nil {
				t.Fatalf("Err() = %v, want nil: the real daemon's framing must match the fixtures", err)
			}
			if len(got) == 0 {
				t.Skipf("container %s replayed no output within the deadline — skipping", id[:12])
			}
			t.Logf("read %d entries from %s (tty=%v)", len(got), id[:12], r.tty)

			for i, e := range got {
				if e.GetSequence() != uint64(i) || e.GetContainerId() != id {
					t.Fatalf("entry %d: sequence %d, container_id %q", i, e.GetSequence(), e.GetContainerId())
				}
				if e.GetTimestampUnixNano() == 0 {
					t.Errorf("entry %d has timestamp 0: the daemon's prefix was not parsed", i)
				}
				if _, rest := splitTimestamp(e.GetData()); len(rest) != len(e.GetData()) {
					t.Errorf("entry %d still starts with a timestamp prefix", i)
				}
				switch e.GetStream() {
				case messagingv1.LogEntry_STREAM_STDOUT:
				case messagingv1.LogEntry_STREAM_STDERR:
					if r.tty {
						t.Errorf("entry %d attributed STDERR on a TTY container, which has one stream", i)
					}
				default:
					t.Errorf("entry %d attributed %v, want STDOUT or STDERR", i, e.GetStream())
				}
			}
		})
	}
}

// findContainer returns the id of the first container whose Config.Tty matches tty, or "".
func findContainer(ctx context.Context, t *testing.T, c *Client, tty bool) string {
	t.Helper()
	list, err := c.ListContainers(ctx)
	if err != nil {
		t.Fatalf("ListContainers: %v", err)
	}
	for _, summary := range list.GetContainers() {
		id := summary.GetContainerId()
		res, err := c.sdk.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
		if err != nil {
			continue
		}
		if res.Container.Config != nil && res.Container.Config.Tty == tty {
			return id
		}
	}
	return ""
}

// MVP-M5-A14 T15 — the one-shot tail against a real daemon, preferring a stopped container
// (the case a follow stream cannot serve). It reads an existing container and creates nothing.
// It also records the daemon semantics the spec could not measure: whether until is inclusive
// (R1), how tail and until combine (R2), and TTY framing with Follow false (R5) (AC1, AC3).
func TestTailLogsLive(t *testing.T) {
	host := os.Getenv(EnvHost)
	if host == "" && runtime.GOOS == "windows" {
		host = "npipe:////./pipe/docker_engine"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := Open(ctx, envWith(host))
	if errors.Is(err, ErrUnavailable) {
		t.Skipf("no Docker daemon answers at %q — skipping (%v)", host, err)
	}
	if err != nil {
		t.Fatalf("Open(%q): %v", host, err)
	}
	defer func() { _ = c.Close() }()

	for _, tty := range []bool{false, true} {
		t.Run(fmt.Sprintf("live_tail_bounded_ordered_and_until_honoured/tty=%v", tty), func(t *testing.T) {
			id, state := findTailContainer(ctx, t, c, tty)
			if id == "" {
				t.Skipf("no container with Tty=%v on this daemon — skipping", tty)
			}
			const n = 50
			resp, err := c.TailLogs(ctx, TailOptions{ContainerID: id, TailLines: n})
			if err != nil {
				t.Fatalf("TailLogs(%s, %v): %v", id[:12], state, err)
			}
			entries := resp.GetEntries()
			if len(entries) == 0 {
				t.Skipf("container %s (%v) has no output — skipping", id[:12], state)
			}
			if len(entries) > n {
				t.Errorf("%d entries, want at most %d", len(entries), n)
			}
			for i, e := range entries {
				if i > 0 && e.GetTimestampUnixNano() < entries[i-1].GetTimestampUnixNano() {
					t.Errorf("entry %d is older than entry %d: the tail must be oldest first", i, i-1)
				}
				if tty && e.GetStream() != messagingv1.LogEntry_STREAM_STDOUT {
					t.Errorf("entry %d on %v from a TTY container, want STDOUT (R5)", i, e.GetStream())
				}
			}
			k := len(entries) / 2
			until := entries[k].GetTimestampUnixNano()
			if until == 0 {
				t.Skipf("entry %d has no timestamp — the until half cannot run", k)
			}
			bounded, err := c.TailLogs(ctx, TailOptions{ContainerID: id, TailLines: n, Until: until})
			if err != nil {
				t.Fatalf("TailLogs(until %d): %v", until, err)
			}
			got := bounded.GetEntries()
			for i, e := range got {
				if e.GetTimestampUnixNano() > until {
					t.Errorf("entry %d at %d is after until %d", i, e.GetTimestampUnixNano(), until)
				}
			}
			inclusive := len(got) > 0 && got[len(got)-1].GetTimestampUnixNano() == until
			t.Logf("container %s (%v, tty=%v): %d entries; until = entry %d's timestamp → %d entries, inclusive=%v (R1, R2)",
				id[:12], state, tty, len(entries), k, len(got), inclusive)
		})
	}
}

// findTailContainer returns a container whose Config.Tty matches tty, preferring one that has
// exited, with its state; "" when none matches.
func findTailContainer(ctx context.Context, t *testing.T, c *Client, tty bool) (string, messagingv1.ContainerState) {
	t.Helper()
	list, err := c.ListContainers(ctx)
	if err != nil {
		t.Fatalf("ListContainers: %v", err)
	}
	var fallback *messagingv1.ContainerSummary
	for _, summary := range list.GetContainers() {
		res, err := c.sdk.ContainerInspect(ctx, summary.GetContainerId(), client.ContainerInspectOptions{})
		if err != nil || res.Container.Config == nil || res.Container.Config.Tty != tty {
			continue
		}
		if summary.GetState() == messagingv1.ContainerState_CONTAINER_STATE_EXITED {
			return summary.GetContainerId(), summary.GetState()
		}
		if fallback == nil {
			fallback = summary
		}
	}
	if fallback == nil {
		return "", messagingv1.ContainerState_CONTAINER_STATE_UNSPECIFIED
	}
	return fallback.GetContainerId(), fallback.GetState()
}
