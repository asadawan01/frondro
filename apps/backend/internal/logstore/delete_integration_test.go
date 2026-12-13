//go:build integration

package logstore

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore/logstoretest"
)

// LS2 (L1-M9-B28 AC1, AC3; D4, D12, §7 F4–F7, F10) — on the pinned store with -delete.enable and
// -deleteAuthKey, neither Basic Auth alone nor a wrong key can delete; a delete queued behind
// another reads active; once the store stops listing it, the container's rows are gone from Page,
// Histogram, Newest and Search, while another container and the same id on another host keep
// theirs. The viewer, MCP and /history all read through these calls (D-158, D-165).
func TestDeleteRemovesOneStream(t *testing.T) {
	key := randomHex(16)
	st, blocked, err := logstoretest.Start(docker, "b28-delete-it", "-delete.enable", "-deleteAuthKey="+key)
	switch {
	case blocked != "":
		t.Skip("blocked: " + blocked)
	case err != nil:
		t.Fatalf("starting the store: %v", err)
	}
	defer st.Remove()
	s := &itStore{st}
	cfg := s.config(t, st.PassFile)
	dir := t.TempDir()
	keyFile, wrongFile := filepath.Join(dir, "key"), filepath.Join(dir, "wrong")
	for p, v := range map[string]string{keyFile: key + "\n", wrongFile: randomHex(16) + "\n"} {
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	a, b := randomHex(32), randomHex(32)
	h1a, h1b, h2a := Scope{"b28_host_01", a}, Scope{"b28_host_01", b}, Scope{"b28_host_02", a}
	t0 := time.Now().Add(-time.Hour).Truncate(time.Second)
	for sc, n := range map[Scope]int{h1a: 10, h1b: 5, h2a: 5} {
		rows := make([]Row, n)
		for i := range rows {
			rows[i] = Row{HostID: sc.HostID, ContainerID: sc.ContainerID, TimeUnixNano: t0.Add(time.Duration(i) * time.Second).UnixNano(),
				Stream: streamStdout, Ordinal: uint32(i), Message: fmt.Sprintf("b28 %s row %d", sc.HostID, i), Container: Container{Name: "b28", Image: "busybox"}}
		}
		s.write(t, sc, rows, n)
	}
	r := s.reader(t, readerOptions{})
	newest := &Cursor{Key: Key{time.Now().Add(time.Hour).UnixNano(), streamStdout, OrdMax}}
	count := func(sc Scope) int {
		p, err := r.Page(t.Context(), PageRequest{Caller: "it", Scope: sc, Limit: 100, Before: newest})
		if err != nil {
			t.Fatalf("Page %+v: %v", sc, err)
		}
		return len(p.Entries)
	}

	form := url.Values{"filter": {scopeExpr(h1a)}}.Encode()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, st.URL+deleteRunPath, strings.NewReader(form))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", formContentType)
	req.SetBasicAuth(logstoretest.User, st.Pass)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("Basic Auth without authKey: status %d, want 401", resp.StatusCode)
	}
	wrong, err := NewDeleter(cfg, wrongFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := wrong.Delete(t.Context(), h1a); !errors.Is(err, ErrAuth) {
		t.Errorf("a wrong key: %v, want ErrAuth", err)
	}
	if n := count(h1a); n != 10 {
		t.Fatalf("after the refused deletes %d rows remain, want 10", n)
	}

	d, err := NewDeleter(cfg, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range []Scope{h1b, h1a} {
		if err := d.Delete(t.Context(), sc); err != nil {
			t.Fatalf("Delete %+v: %v", sc, err)
		}
	}
	if on, err := d.Deleting(t.Context(), h1a); !on || err != nil {
		t.Fatalf("queued behind another delete: active %v, %v; want true", on, err)
	}
	if on, err := d.Deleting(t.Context(), h2a); on || err != nil {
		t.Fatalf("the same id on another host: active %v, %v; want false", on, err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		on, err := d.Deleting(t.Context(), h1a)
		if err != nil {
			t.Fatal(err)
		}
		if !on {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the delete task is still listed after 30s")
		}
	}

	if n := count(h1a); n != 0 {
		t.Errorf("Page: %d rows of the deleted stream remain (R2: stop and report)", n)
	}
	h, err := r.Histogram(t.Context(), HistogramRequest{Caller: "it", Scope: h1a, From: t0.Add(-time.Hour), To: time.Now().Add(time.Hour), Buckets: 10})
	if err != nil || h.Total != 0 {
		t.Errorf("Histogram: total %d, %v; want 0", h.Total, err)
	}
	if k, ok, err := r.Newest(t.Context(), "it", h1a, streamStdout); ok || err != nil {
		t.Errorf("Newest: %+v, %v, %v; want not found", k, ok, err)
	}
	if n := count(h2a); n != 5 {
		t.Errorf("the same id on another host: %d rows, want 5", n)
	}
	sp, err := r.Search(t.Context(), SearchRequest{Caller: "it", Scopes: []Scope{h1a, h1b, h2a}, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range sp.Entries {
		if e.Scope != h2a {
			t.Errorf("Search returned a row of %+v", e.Scope)
		}
	}
	if len(sp.Entries) != 5 {
		t.Errorf("Search: %d rows, want the 5 of %+v", len(sp.Entries), h2a)
	}
}
