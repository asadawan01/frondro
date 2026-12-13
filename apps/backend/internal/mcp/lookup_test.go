package mcp

import (
	"slices"
	"strings"
	"testing"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

type lookupJSON struct {
	HostID    string `json:"hostId"`
	Container struct {
		ContainerID string  `json:"containerId"`
		Name        string  `json:"name"`
		StartedAt   *string `json:"startedAt"`
		ExitCode    *int32  `json:"exitCode"`
	} `json:"container"`
	Unsearched []unsearchedHost `json:"unsearched"`
}

// gets returns the container ids GetContainer received, and clears the record.
func (f *fakeAgent) gets() []string {
	var ids []string
	for _, c := range f.take() {
		if c.method == "container.get" {
			ids = append(ids, c.containerID)
		}
	}
	return ids
}

func TestGetContainer(t *testing.T) {
	// T12 — exact name, /name, full id, and a 12-hex prefix in either case, with and without host;
	// each resolves to the one container and asks GetContainer once, by its full id (AC5; D6, D7).
	t.Run("resolves", func(t *testing.T) {
		webID := hexID("0123456789ab", 'c')
		f := newToolServer(t, func(f *toolFixture) {
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", exited, "")}
			f.agent.lists["h2"] = []*messagingv1.ContainerSummary{summary(hexID("fe", 'f'), "api", running, "")}
		})
		for _, v := range []string{"web", "/web", webID, webID[:12], strings.ToUpper(webID[:12])} {
			for _, host := range []string{"", "h1"} {
				args := map[string]any{"container": v}
				if host != "" {
					args["host"] = host
				}
				var out lookupJSON
				f.call(t, "get_container", args).ok(t, v, &out)
				c := out.Container
				if out.HostID != "h1" || c.ContainerID != webID || c.Name != "web" || c.StartedAt == nil || c.ExitCode == nil || *c.ExitCode != 137 {
					t.Errorf("%v: %+v; want h1's web with startedAt and exitCode 137", args, out)
				}
				if ids := f.agent.gets(); !slices.Equal(ids, []string{webID}) {
					t.Errorf("%v: GetContainer ids %v; want exactly [the full id]", args, ids)
				}
			}
		}
	})

	// T13 — an 11-hex prefix of a real id is prefix_too_short with no GetContainer; a hex-looking
	// name still resolves (D7).
	t.Run("short_prefix_refused", func(t *testing.T) {
		webID := hexID("0123456789ab", 'c')
		f := newToolServer(t, func(f *toolFixture) {
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", running, ""),
				summary(hexID("99", '9'), "cafe", running, "")}
		})
		f.call(t, "get_container", map[string]any{"container": webID[:11]}).refused(t, "11-hex prefix", "prefix_too_short")
		if ids := f.agent.gets(); len(ids) != 0 {
			t.Errorf("GetContainer %v for a short prefix; want none", ids)
		}
		var out lookupJSON
		if f.call(t, "get_container", map[string]any{"container": "cafe"}).ok(t, "cafe", &out); out.Container.Name != "cafe" {
			t.Errorf("cafe resolved to %+v", out)
		}
	})

	// T14 — a name on two hosts, one id under two hosts, and a prefix shared on one host are each
	// ambiguous, listing every match's host, name and state, with no GetContainer (D6).
	t.Run("ambiguous_lists_matches", func(t *testing.T) {
		sharedID := hexID("5a", '5')
		f := newToolServer(t, func(f *toolFixture) {
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(hexID("aaaaaaaaaaaa1", '0'), "web", running, ""),
				summary(hexID("aaaaaaaaaaaa2", '0'), "db", exited, ""), summary(sharedID, "shared", running, "")}
			f.agent.lists["h2"] = []*messagingv1.ContainerSummary{summary(hexID("bb", 'b'), "web", exited, ""),
				summary(sharedID, "twin", exited, "")}
		})
		for _, r := range []struct{ value, want string }{
			{"web", "\n- host h1, name web, state running\n- host h2, name web, state exited"},
			{sharedID, "\n- host h1, name shared, state running\n- host h2, name twin, state exited"},
			{"aaaaaaaaaaaa", "\n- host h1, name web, state running\n- host h1, name db, state exited"},
		} {
			res := f.call(t, "get_container", map[string]any{"container": r.value})
			if res.refused(t, r.value, "ambiguous_container"); !strings.HasPrefix(res.text, "ambiguous_container: 2 containers") ||
				!strings.HasSuffix(res.text, r.want) {
				t.Errorf("%s: %q; want two candidates ending %q", r.value, res.text, r.want)
			}
			if ids := f.agent.gets(); len(ids) != 0 {
				t.Errorf("%s: GetContainer %v on ambiguity; want none", r.value, ids)
			}
		}
	})

	// T15 — a denied container is never a candidate or named, and a denied host is never asked
	// (AC4, AC5; D9, D14).
	t.Run("hidden_never_named", func(t *testing.T) {
		webID, hiddenID := hexID("a1", 'a'), hexID("b1", 'b')
		lists := func(f *toolFixture) {
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", running, "")}
			f.agent.lists["h2"] = []*messagingv1.ContainerSummary{summary(hiddenID, "web", running, "")}
		}
		f := newToolServer(t, func(f *toolFixture) { lists(f); f.authz.deny[hiddenID] = true })
		var out lookupJSON
		res := f.call(t, "get_container", map[string]any{"container": "web"})
		if res.ok(t, "web with h2's denied", &out); out.HostID != "h1" || strings.Contains(res.raw, hiddenID) {
			t.Errorf("result %s; want h1's web and no trace of h2's", res.raw)
		}

		f = newToolServer(t, func(f *toolFixture) { lists(f); f.authz.deny[hiddenID], f.authz.deny[webID] = true, true })
		res = f.call(t, "get_container", map[string]any{"container": "web"})
		if res.refused(t, "both denied", "container_not_found"); strings.Contains(res.raw, webID) || strings.Contains(res.raw, hiddenID) {
			t.Errorf("body %s names a denied container", res.raw)
		}

		f = newToolServer(t, func(f *toolFixture) { lists(f); f.authz.deny["h2"] = true })
		f.call(t, "get_container", map[string]any{"container": "web"}).ok(t, "h2 denied", &out)
		for _, c := range f.agent.take() {
			if c.hostID == "h2" {
				t.Errorf("agent call %v to the denied host", c)
			}
		}
	})

	// T12 of L1-M9-B27 (AC5; D7, D8) — include_removed: same-name incarnations on one host collapse
	// to the live one, else the newest record, read from the archive; a name on two hosts and a
	// prefix stay ambiguous, naming the removed one; a host whose agent fails resolves from its
	// record with no tail read; without the flag a removed container is not found.
	t.Run("include_removed", func(t *testing.T) {
		live, old, older := hexID("aaaaaaaaaaaa1", '0'), hexID("aaaaaaaaaaaa2", '0'), hexID("cc", 'c')
		base := t0.UnixNano()
		rec := func(id, name string, last, removed int64) *messagingv1.ArchiveState_ContainerRecord {
			return archived(id, name, base+last-5, base+last-1, base+last, removed)
		}
		for _, r := range []struct {
			name      string
			setup     func(f *toolFixture)
			args      map[string]any
			wantID    string // "" for a refusal
			source    string
			removed   bool
			refused   string
			mentioned string
		}{
			{"live_wins", func(f *toolFixture) {
				f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(live, "web", running, "")}
				f.state.Put("h1", rec(live, "web", 30, 0), rec(old, "web", 10, base+12))
			}, map[string]any{"container": "web", "include_removed": true}, live, sourceTail, false, "", ""},
			{"newest_removed", func(f *toolFixture) {
				f.reader.Add(old, row(base+9, 0, "old line"))
				f.reader.Add(older, row(base+19, 0, "older line"))
				f.state.Put("h1", rec(old, "web", 10, base+12), rec(older, "web", 20, base+22))
			}, map[string]any{"container": "web", "include_removed": true}, older, sourceArchive, true, "", ""},
			{"two_hosts", func(f *toolFixture) {
				f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(live, "web", running, "")}
				f.state.Put("h2", rec(old, "web", 10, base+12))
			}, map[string]any{"container": "web", "include_removed": true}, "", "", false, codeAmbiguous, "host h2, name web, state removed"},
			{"prefix", func(f *toolFixture) {
				f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(live, "web", running, "")}
				f.state.Put("h1", rec(live, "web", 30, 0), rec(old, "db", 10, base+12))
			}, map[string]any{"container": "aaaaaaaaaaaa", "include_removed": true}, "", "", false, codeAmbiguous, "host h1, name db, state removed"},
			{"agent_down", func(f *toolFixture) {
				f.agent.errs["h1"] = errOffline
				f.reader.Add(live, row(base+29, 0, "live line"))
				f.state.Put("h1", rec(live, "web", 30, 0))
			}, map[string]any{"container": "web", "include_removed": true}, live, sourceArchive, false, "", ""},
			{"without_flag", func(f *toolFixture) {
				f.state.Put("h1", rec(old, "web", 10, base+12))
			}, map[string]any{"container": "web"}, "", "", false, codeContainerNotFound, ""},
		} {
			f := newToolServer(t, func(f *toolFixture) { withArchive(t, f); r.setup(f) })
			res := f.capped(t, "get_container_logs", r.args)
			if r.refused != "" {
				if res.refused(t, r.name, r.refused); !strings.Contains(res.text, r.mentioned) {
					t.Errorf("%s: %q; want it to name %q", r.name, res.text, r.mentioned)
				}
				continue
			}
			var out logsOut
			res.ok(t, r.name, &out)
			if out.ContainerID != r.wantID || out.Source != r.source || out.Removed != r.removed {
				t.Errorf("%s: container %s from %s (removed %v); want %s from %s (removed %v)", r.name, out.ContainerID, out.Source, out.Removed, r.wantID, r.source, r.removed)
			}
			if r.source == sourceArchive && len(f.agent.fetched()) != 0 {
				t.Errorf("%s: TailLogs %v for an archive-only container; want none", r.name, f.agent.fetched())
			}
		}
	})

	// T16 — a host-less lookup with h2 offline: a unique match comes back with h2 unsearched, and
	// no match names h2 as not searched (D16).
	t.Run("unsearched_hosts", func(t *testing.T) {
		f := newToolServer(t, func(f *toolFixture) {
			f.status.states["h2"] = offlineState()
			f.agent.errs["h2"] = errOffline
			f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(hexID("a1", 'a'), "web", running, "")}
		})
		var out lookupJSON
		f.call(t, "get_container", map[string]any{"container": "web"}).ok(t, "web", &out)
		if out.HostID != "h1" || !slices.Equal(out.Unsearched, []unsearchedHost{{HostID: "h2", Status: "offline", Error: "host_unavailable"}}) {
			t.Errorf("result %+v; want h1's web with h2 unsearched as offline, host_unavailable", out)
		}
		res := f.call(t, "get_container", map[string]any{"container": "nosuch"})
		if res.refused(t, "no match", "container_not_found"); !strings.Contains(res.text, "not searched: h2 (offline)") {
			t.Errorf("no match: %q; want h2 named as not searched", res.text)
		}
	})
}
