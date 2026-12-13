package logstore

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// LS1 (L1-M9-B28 AC3; D5, D12, §7 F9) — the Deleter sends authKey and the stream filter only in a
// POST form body, never the URL (the store logs a URL key verbatim); it fails closed on every
// reply it cannot trust, with no reply text or key in an error; a bad scope never reaches the
// store, and a bad key file stops construction naming LOGSTORE_DELETE_KEY_FILE.
func TestDeleter(t *testing.T) {
	const key, echo = "k3y-sentinel", "SECRET-ECHO"
	dir := t.TempDir()
	file := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	keyFile := file("key", key+" \n")
	ctr := strings.Repeat("ab", 32)
	scope := Scope{HostID: "host_01", ContainerID: ctr}
	filter := `{host_id="host_01",container_id="` + ctr + `"}`
	task := func(f string) string {
		return `[{"task_id":"1","tenant_ids":["0:0"],"filter":` + strconv.Quote(f) + `,"start_time":"2026-11-22T00:00:00Z"}]`
	}
	type request struct {
		method, path, query, ctype string
		form                       url.Values
	}
	for _, c := range []struct {
		name     string
		status   bool // call Deleting, else Delete
		scope    Scope
		code     int
		body     string
		want     bool
		err      error
		requests int
	}{
		{"delete queued", false, scope, 200, `{"task_id":"1763769600000000000"}`, false, nil, 1},
		{"delete reply without a task id", false, scope, 200, `{}`, false, ErrUnavailable, 1},
		{"delete key refused", false, scope, 401, echo, false, ErrAuth, 1},
		{"delete store refusal", false, scope, 400, echo + " " + key, false, ErrUnavailable, 1},
		{"no active task", true, scope, 200, `[]`, false, nil, 1},
		{"another host's prefix", true, scope, 200, task(`{host_id="host_010",container_id="` + ctr + `"}`), false, nil, 1},
		{"this stream active", true, scope, 200, task(filter), true, nil, 1},
		{"task list at 1 MiB", true, scope, 200, "[" + strings.Repeat(" ", maxDeleteTasksBody) + "]", false, ErrUnavailable, 1},
		{"task list not JSON", true, scope, 200, echo, false, ErrUnavailable, 1},
		{"short container id", false, Scope{HostID: "host_01", ContainerID: "abc"}, 200, `{"task_id":"1"}`, false, ErrInvalidRequest, 0},
		{"empty host", true, Scope{ContainerID: ctr}, 200, `[]`, false, ErrInvalidRequest, 0},
	} {
		var got []request
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			got = append(got, request{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Content-Type"), r.PostForm})
			w.WriteHeader(c.code)
			_, _ = w.Write([]byte(c.body))
		}))
		d, err := NewDeleter(testConfig(t, srv.URL, "pw"), keyFile)
		if err != nil {
			t.Fatal(err)
		}
		active := false
		if c.status {
			active, err = d.Deleting(t.Context(), c.scope)
		} else {
			err = d.Delete(t.Context(), c.scope)
		}
		srv.Close()
		if active != c.want || !errors.Is(err, c.err) || (err != nil && (strings.Contains(err.Error(), echo) || strings.Contains(err.Error(), key))) {
			t.Errorf("%s: %v, %v; want %v, %v with no reply text or key", c.name, active, err, c.want, c.err)
		}
		if len(got) != c.requests {
			t.Errorf("%s: %d requests, want %d", c.name, len(got), c.requests)
		}
		wantPath, wantForm := deleteRunPath, url.Values{"authKey": {key}, "filter": {filter}}
		if c.status {
			wantPath, wantForm = deleteTasksPath, url.Values{"authKey": {key}}
		}
		for _, r := range got {
			if r.method != http.MethodPost || r.path != wantPath || r.query != "" || r.ctype != formContentType || r.form.Encode() != wantForm.Encode() {
				t.Errorf("%s: sent %+v; want POST %s, no query, form %v", c.name, r, wantPath, wantForm)
			}
		}
	}

	cfg := testConfig(t, "http://logstore:9428", "pw")
	for _, f := range []string{filepath.Join(dir, "missing"), dir, file("blank", "\n"), file("long", strings.Repeat("k", 1025))} {
		if _, err := NewDeleter(cfg, f); !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), EnvDeleteKeyFile) {
			t.Errorf("key file %s: %v; want ErrInvalidConfig naming %s", filepath.Base(f), err, EnvDeleteKeyFile)
		}
	}
}
