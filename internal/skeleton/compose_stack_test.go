package skeleton

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/packages/subjects"
)

// MVP-M1-I02 and MVP-M1-I03 checks. Everything here reads files or runs `docker compose
// config`, which needs neither images nor containers; no test starts, tails or stops the
// stack (spec I02 D8, I03 D6).

const composeFile = "deploy/docker-compose/docker-compose.yml"

// secretConsumers maps each env-carried credential key to the only services allowed to
// receive it. MVP-M1-B01 widened the Centrifugo API key to the backend and added its session
// key (spec B01 §6.5). MVP-M2-B08 widened the Centrifugo token secret to the backend, which now
// signs connection tokens with it (spec B08 D6; MVP-M1-B01 H7). MVP-M3-B10 added the
// subscribe-proxy secret, which reaches the same pair under two names —
// CENTRIFUGO_VAR_PROXY_SECRET on centrifugo, CENTRIFUGO_PROXY_SECRET on the backend — so one set
// without the other is 401 on every subscribe (spec B10 D7, R5). NATS credentials are files since
// L1-M1-X04, never env: stateMountViolations polices their reach. L2-M3-I02 added OPENAI_API_KEY,
// which reaches sre-agent only (L2_SCOPE.md §3.6). Each list is sorted.
var secretConsumers = map[string][]string{
	"CENTRIFUGO_API_KEY":      {"backend", "centrifugo"},
	"CENTRIFUGO_TOKEN_SECRET": {"backend", "centrifugo"},
	"CENTRIFUGO_PROXY_SECRET": {"backend", "centrifugo"},
	"SESSION_SIGNING_KEY":     {"backend"},
	"OPENAI_API_KEY":          {"sre-agent"},
}

type streamDefinition struct {
	file     string
	Name     string   `json:"name"`
	Subjects []string `json:"subjects"`
}

// streamDefinitions loosely decodes each deploy/nats/streams/*.json (MVP-M1-I03).
func streamDefinitions(t *testing.T) []streamDefinition {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(repoRoot(t), "deploy", "nats", "streams"))
	if err != nil {
		t.Fatalf("reading deploy/nats/streams: %v", err)
	}
	var defs []streamDefinition
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		def := streamDefinition{file: e.Name()}
		if err := json.Unmarshal([]byte(readRepoFile(t, "deploy/nats/streams/"+e.Name())), &def); err != nil {
			t.Fatalf("decoding deploy/nats/streams/%s: %v", e.Name(), err)
		}
		defs = append(defs, def)
	}
	if len(defs) == 0 {
		t.Fatal("deploy/nats/streams holds no *.json stream definition")
	}
	return defs
}

// TestStreamDefinitionsHonourSubjectContract is the stream JSON <-> constant cross-check
// (spec I03 D7, P04 H2): deploy/nats/ is invisible to no-subject-literals.
func TestStreamDefinitionsHonourSubjectContract(t *testing.T) {
	want := map[string][]string{
		"OBS_LOGS":             {subjects.TelemetryLogsAll},
		"OBS_EVENTS":           {subjects.TelemetryEventsAll, subjects.TelemetryStreamStatusAll},
		"OBS_ARCHIVE":          {subjects.ArchiveLogsAll},
		"KV_OBS_ARCHIVE_STATE": {subjects.ArchiveStateAll},
		"OBS_METRICS":          {subjects.MetricsStatsAll},
		"KV_OBS_METRICS_STATE": {subjects.MetricsStateAll},
	}
	seen := map[string]bool{}
	for _, def := range streamDefinitions(t) {
		if def.file != def.Name+".json" {
			t.Errorf("%s declares name %q; the name must equal the basename", def.file, def.Name)
		}
		filters, ok := want[def.Name]
		if !ok {
			t.Errorf("%s has no row here; add its packages/subjects filters", def.file)
			continue
		}
		seen[def.Name] = true
		got, exp := slices.Clone(def.Subjects), slices.Clone(filters)
		slices.Sort(got)
		slices.Sort(exp)
		if !slices.Equal(got, exp) {
			t.Errorf("%s subjects %q, want the packages/subjects filters %q", def.file, def.Subjects, filters)
		}
	}
	for name := range want {
		if !seen[name] {
			t.Errorf("deploy/nats/streams/%s.json is missing", name)
		}
	}
}

type composeService struct {
	Build struct {
		Context string             `json:"context"`
		Args    map[string]*string `json:"args"`
	} `json:"build"`
	Image       string                     `json:"image"`
	PullPolicy  string                     `json:"pull_policy"`
	Restart     string                     `json:"restart"`
	Entrypoint  []string                   `json:"entrypoint"`
	Command     []string                   `json:"command"`
	MemLimit    string                     `json:"mem_limit"`
	ReadOnly    bool                       `json:"read_only"`
	User        string                     `json:"user"`
	Tmpfs       []string                   `json:"tmpfs"`
	Cpus        float64                    `json:"cpus"`     // a number in the render; absent (or 0) renders as 0
	Networks    map[string]json.RawMessage `json:"networks"` // the render writes null or an object per network
	GroupAdd    []string                   `json:"group_add"`
	Profiles    []string                   `json:"profiles"`
	Volumes     []composeVolume            `json:"volumes"`
	Environment map[string]*string         `json:"environment"`
	Ports       []composePort              `json:"ports"`
	Expose      []string                   `json:"expose"`
	Healthcheck struct {
		Test []string `json:"test"`
	} `json:"healthcheck"`
	DependsOn map[string]composeDependency `json:"depends_on"`
}

// composeNetwork is one top-level network of the render (spec L1-M8-I12 §6.5).
type composeNetwork struct {
	Internal bool `json:"internal"`
}

type composeVolume struct {
	Type     string             `json:"type"`
	Source   string             `json:"source"`
	Target   string             `json:"target"`
	ReadOnly bool               `json:"read_only"`
	Bind     *composeBind       `json:"bind"`
	Volume   *composeVolumeOpts `json:"volume"`
}

// composeVolumeOpts is a named volume's options; nocopy would skip the image-directory copy-up
// the token store's ownership rests on (spec L1-M7-B21 D11, D12).
type composeVolumeOpts struct {
	NoCopy bool `json:"nocopy"`
}

type composeBind struct {
	CreateHostPath *bool `json:"create_host_path"` // rendered only when false; absent is compose's default, true
}

type composePort struct {
	HostIP    string `json:"host_ip"`
	Target    int    `json:"target"`
	Published string `json:"published"` // compose renders it as a string, e.g. "3000"
}

type composeDependency struct {
	Condition string `json:"condition"`
}

func sentinel(key string) string { return "i02-sentinel-" + key }

// secretReach reports, sorted, every service whose environment OR build-arg values contain value.
// A build arg is baked into an image layer, so it is a worse leak than env (spec MVP-M4-W12 D18).
func secretReach(services map[string]composeService, value string) []string {
	holds := func(values map[string]*string) bool {
		for _, v := range values {
			if v != nil && strings.Contains(*v, value) {
				return true
			}
		}
		return false
	}
	var got []string
	for name, svc := range services {
		if holds(svc.Environment) || holds(svc.Build.Args) {
			got = append(got, name)
		}
	}
	slices.Sort(got)
	return got
}

// webServiceViolations is the pure form of the web contract (spec MVP-M4-W12 D7, D11, D18, D24), so
// it is table-testable against synthetic services as well as the rendered model. inNetworkHosts are
// the compose service names the browser URL must not name (spec MVP-M5-I04 D1, D14). The inputs are
// a closed set, so a credential that secretConsumers does not know yet still fails rule 1 (invariant 2).
// L2-M3-W04 (D6, D20): SRE_AGENT_ADDR renders empty (the SRE routes are off by default), and web's one
// mount is the gRPC shared secret, a single read-only, non-creating file bind (D-294).
func webServiceViolations(web composeService, inNetworkHosts []string) []string {
	var found []string
	exactKeys := func(what string, got map[string]*string, want ...string) {
		for _, key := range slices.Sorted(maps.Keys(got)) {
			if !slices.Contains(want, key) {
				found = append(found, what+" carries "+key+", outside the closed set "+strings.Join(want, ", "))
			}
		}
		for _, key := range want {
			if _, ok := got[key]; !ok {
				found = append(found, what+" lacks "+key)
			}
		}
	}
	value := func(values map[string]*string, key string) string {
		if v := values[key]; v != nil {
			return *v
		}
		return ""
	}

	exactKeys("environment", web.Environment, "BACKEND_ORIGIN", "BROWSER_LOG_BUFFER_MAX", "CENTRIFUGO_BROWSER_URL",
		"SRE_AGENT_ADDR", "SRE_AGENT_SHARED_SECRET_FILE")
	exactKeys("build.args", web.Build.Args, "NEXT_PUBLIC_ROADMAP_UI", "WEB_VERSION") // WEB_VERSION: the image label only (L2-M4-I05 D8)
	if got := value(web.Build.Args, "NEXT_PUBLIC_ROADMAP_UI"); got != "off" {
		found = append(found, "build arg NEXT_PUBLIC_ROADMAP_UI defaults to "+strconv.Quote(got)+`, want "off" (MVP_SCOPE.md §4.1)`)
	}
	if got := value(web.Environment, "BACKEND_ORIGIN"); got != "http://backend:8080" {
		found = append(found, "BACKEND_ORIGIN is "+strconv.Quote(got)+", want the in-network http://backend:8080 (🔶6)")
	}
	browserURL := value(web.Environment, "CENTRIFUGO_BROWSER_URL")
	if u, err := url.Parse(browserURL); err != nil || (u.Scheme != "ws" && u.Scheme != "wss") ||
		u.Hostname() == "" || slices.Contains(inNetworkHosts, u.Hostname()) {
		found = append(found, "CENTRIFUGO_BROWSER_URL "+strconv.Quote(browserURL)+
			" must be a ws:// or wss:// address the browser reaches, not an in-network host (🔶8)")
	}
	if got := value(web.Environment, "SRE_AGENT_ADDR"); got != "" {
		found = append(found, "SRE_AGENT_ADDR defaults to "+strconv.Quote(got)+", want empty: the SRE routes are off by default (L2_SCOPE.md §3.8; L2-M3-W04)")
	}
	if got := value(web.Environment, "SRE_AGENT_SHARED_SECRET_FILE"); got != sreAgentSecretTarget {
		found = append(found, "SRE_AGENT_SHARED_SECRET_FILE is "+strconv.Quote(got)+", want "+sreAgentSecretTarget+" (D-294)")
	}
	if v := web.Volumes; len(v) != 1 || v[0].Type != "bind" || !v[0].ReadOnly || v[0].Target != sreAgentSecretTarget ||
		!strings.HasSuffix(normPath(v[0].Source), "/secrets/sre_agent_shared_secret") ||
		v[0].Bind == nil || v[0].Bind.CreateHostPath == nil || *v[0].Bind.CreateHostPath {
		found = append(found, fmt.Sprintf("web mounts %d volume(s); it mounts exactly one, the gRPC shared secret read-only at "+
			sreAgentSecretTarget+" (invariants 1, 2; L2-M3-W04)", len(v)))
	}
	if len(web.Healthcheck.Test) == 0 || web.Healthcheck.Test[0] != "CMD" {
		found = append(found, fmt.Sprintf("web healthcheck test %q is not exec form; the image has no shell", web.Healthcheck.Test))
	}
	if got := web.DependsOn["backend"].Condition; got != "service_healthy" {
		found = append(found, "web depends_on.backend.condition "+strconv.Quote(got)+", want service_healthy")
	}
	return found
}

// publishedPortViolations is the whole exposure policy as one exact table (🔶8; spec MVP-M5-I04
// D13; spec L1-M1-I06 D3; spec L2-M5-B12 D23): the backend's API port 8080 never leaves loopback, nats and
// the backend's enrollment listener publish on natsAddr alone, the listener as enrollPort, web and
// centrifugo share publishAddr, nothing else publishes, and 8222 or a second nats port is caught by
// exactness. Ports are compared in the file's order. Findings are sorted by service name.
func publishedPortViolations(services map[string]composeService, publishAddr, natsAddr, enrollPort string) []string {
	want := map[string][]composePort{
		// follows NATS_PUBLISH_ADDR only (L1_SCOPE §3.1.1, 🔶3); the browser is kept off NATS by
		// invariants 2 and 10 (no credentials, TLS plus .creds), not by the address (L1-M1-I06 D4)
		"nats": {{HostIP: natsAddr, Target: 4222, Published: "4222"}},
		"backend": {{HostIP: "127.0.0.1", Target: 8080, Published: "8080"}, // the API
			{HostIP: natsAddr, Target: 8443, Published: enrollPort}}, // the enrollment listener (L2_SCOPE §3.1.5)
		"centrifugo": {{HostIP: publishAddr, Target: 8000, Published: "8000"}},
		"web":        {{HostIP: publishAddr, Target: 3000, Published: "3000"}}, // one shared host IP with centrifugo
	}
	names := slices.Collect(maps.Keys(services))
	for name := range want {
		if _, ok := services[name]; !ok {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	var found []string
	for _, name := range names {
		svc, present := services[name]
		ports, policed := want[name]
		switch {
		case policed && !present:
			found = append(found, name+" is missing")
		case policed && !slices.Equal(svc.Ports, ports):
			found = append(found, fmt.Sprintf("%s ports %+v, want exactly %+v (🔶8, L2 🔶19)", name, svc.Ports, ports))
		case !policed && len(svc.Ports) != 0:
			found = append(found, fmt.Sprintf("%s publishes %+v; only nats, backend (its API and its enrollment listener), centrifugo and web publish (🔶8)", name, svc.Ports))
		}
	}
	return found
}

// browserAddressViolations checks, on a render, that the two browser-facing addresses follow
// publishAddr (spec MVP-M5-I04 D1, D3). CENTRIFUGO_CLIENT_ALLOWED_ORIGINS replaces config.json's
// list and Centrifugo splits it on a single space, so it must keep every file origin and hold no
// empty element (spec §7 F4, F5).
func browserAddressViolations(services map[string]composeService, publishAddr string, fileOrigins []string) []string {
	var found []string
	env := func(service, key string) (string, bool) {
		if v := services[service].Environment[key]; v != nil {
			return *v, true
		}
		return "", false
	}
	wantURL := "ws://" + publishAddr + ":8000/connection/websocket"
	if got, _ := env("web", "CENTRIFUGO_BROWSER_URL"); got != wantURL {
		found = append(found, "CENTRIFUGO_BROWSER_URL renders "+strconv.Quote(got)+", want the PUBLISH_ADDR default "+strconv.Quote(wantURL))
	}
	origins, ok := env("centrifugo", "CENTRIFUGO_CLIENT_ALLOWED_ORIGINS")
	if !ok {
		return append(found, "centrifugo environment lacks CENTRIFUGO_CLIENT_ALLOWED_ORIGINS, so the dashboard origin never reaches Centrifugo")
	}
	list := strings.Split(origins, " ")
	if slices.Contains(list, "") {
		found = append(found, "CENTRIFUGO_CLIENT_ALLOWED_ORIGINS "+strconv.Quote(origins)+" has an empty element; Centrifugo splits on exactly one space")
	}
	for _, o := range fileOrigins {
		if !slices.Contains(list, o) {
			found = append(found, "CENTRIFUGO_CLIENT_ALLOWED_ORIGINS "+strconv.Quote(origins)+" drops config.json's "+o+"; the env list replaces the file's")
		}
	}
	if o := "http://" + publishAddr + ":3000"; !slices.Contains(list, o) {
		found = append(found, "CENTRIFUGO_CLIENT_ALLOWED_ORIGINS "+strconv.Quote(origins)+" lacks the derived dashboard origin "+o)
	}
	return found
}

// centrifugoFileOrigins decodes client.allowed_origins from deploy/centrifugo/config.json.
func centrifugoFileOrigins(t *testing.T) []string {
	t.Helper()
	var cfg struct {
		Client struct {
			AllowedOrigins []string `json:"allowed_origins"`
		} `json:"client"`
	}
	if err := json.Unmarshal([]byte(readRepoFile(t, "deploy/centrifugo/config.json")), &cfg); err != nil {
		t.Fatalf("decoding deploy/centrifugo/config.json: %v", err)
	}
	if len(cfg.Client.AllowedOrigins) == 0 {
		t.Fatal("deploy/centrifugo/config.json has no client.allowed_origins; the superset check would be vacuous")
	}
	return cfg.Client.AllowedOrigins
}

// envExamplePinned are the non-secret keys composeModel pins to their .env.example value (empty
// when that line is commented or absent), so a developer's shell cannot change the render
// (spec MVP-M5-I04 D6). Under `:-`, empty means unset. The LOGSTORE_* keys pin the store's flags
// (spec L1-M8-I12 §6.5); the METRICSTORE_* and METRICS_ROLLUP_* keys pin the metric stores' (L2-M1-I01 §6.6).
var envExamplePinned = []string{"PUBLISH_ADDR", "NATS_PUBLISH_ADDR", "DASHBOARD_ORIGIN", "CENTRIFUGO_BROWSER_URL", "NEXT_PUBLIC_ROADMAP_UI",
	"LOGSTORE_MAX_DISK", "LOGSTORE_DISK_FLAG", "LOGSTORE_DISK_VALUE", "LOGSTORE_RETENTION", "LOGSTORE_MEMORY_PERCENT",
	"LOGSTORE_MEMORY_LIMIT", "LOGSTORE_USERNAME", "LOGSTORE_QUERY_TIMEOUT",
	"METRICSTORE_RAW_RETENTION", "METRICSTORE_ROLLUP_RETENTION", "METRICSTORE_MEMORY_PERCENT", "METRICSTORE_MEMORY_LIMIT",
	"METRICSTORE_MIN_FREE_DISK_BYTES", "METRICSTORE_USERNAME", "METRICSTORE_QUERY_TIMEOUT", "METRICS_ROLLUP_RESOLUTION",
	"METRICS_ROLLUP_MAX_DISK", "OBS_METRICS_MAX_AGE", "SRE_AGENT_CPUS", "SRE_AGENT_MEMORY_LIMIT", // L2-M3-I02 D19
	"SRE_AGENT_ADDR",                                          // L2-M3-W04 D20: commented in .env.example, so the render is off whatever the shell says
	"STACK_VERSION",                                           // L2-M4-I05: commented in .env.example, so the render stamps dev whatever the shell says
	"ENROLLMENT_TOKEN_TTL", "ISSUER_HTTP_ADDR", "ISSUER_USER", // L2-M5-B11 §6.8
	"ENROLLMENT_PUBLISH_PORT"} // L2-M5-B12 §6.6

// composeModel renders the compose file with every profile enabled and each credential
// forced to a sentinel through the process env, which beats --env-file (spec §7 gotcha 2).
// overrides come last, so they win (exec.Cmd.Env keeps the last duplicate), COMPOSE_PROFILES included.
func composeModel(t *testing.T, overrides ...string) map[string]composeService {
	t.Helper()
	services, _ := composeRender(t, overrides...)
	return services
}

// composeRender is composeModel plus the render's top-level networks (spec L1-M8-I12 §6.5).
func composeRender(t *testing.T, overrides ...string) (map[string]composeService, map[string]composeNetwork) {
	t.Helper()
	requireTool(t, "docker")
	example := readRepoFile(t, ".env.example")
	env := []string{"COMPOSE_PROFILES=*"}
	for _, key := range envExamplePinned {
		value := ""
		if m := regexp.MustCompile(`(?m)^` + key + `=([^\s#]*)`).FindStringSubmatch(example); m != nil {
			value = m[1]
		}
		env = append(env, key+"="+value)
	}
	for key := range secretConsumers {
		env = append(env, key+"="+sentinel(key))
	}
	env = append(env, overrides...)
	out, code := runCmd(t, repoRoot(t), env, "docker", "compose", "-f", composeFile,
		"--env-file", ".env.example", "config", "--format", "json")
	if code != 0 {
		t.Fatalf("`docker compose config --format json` exited %d\n%s", code, out)
	}
	start := strings.Index(out, "{")
	if start < 0 {
		t.Fatalf("no JSON in `docker compose config` output\n%s", out)
	}
	var model struct {
		Services map[string]composeService `json:"services"`
		Networks map[string]composeNetwork `json:"networks"`
	}
	if err := json.NewDecoder(strings.NewReader(out[start:])).Decode(&model); err != nil {
		t.Fatalf("decoding the compose model: %v\n%s", err, out)
	}
	return model.Services, model.Networks
}

// agentServiceName names the agent services (invariant 1, amended): agent and agent_<n>.
var agentServiceName = regexp.MustCompile(`^agent(_[0-9]+)?$`)

// agentHosts maps each agent service in services to its HOST_ID ("" when unset).
func agentHosts(services map[string]composeService) map[string]string {
	hosts := map[string]string{}
	for name, svc := range services {
		if agentServiceName.MatchString(name) {
			hosts[name] = ""
			if v := svc.Environment["HOST_ID"]; v != nil {
				hosts[name] = *v
			}
		}
	}
	return hosts
}

// socketMountViolations is invariant 1 (amended) over a model (spec L1-M1-I07 D9): each agent
// service mounts the Docker socket exactly once and every other service never. Findings are
// sorted, each prefixed "<service> ".
func socketMountViolations(services map[string]composeService) []string {
	var found []string
	if _, ok := services["agent"]; !ok {
		found = append(found, "agent is missing; the socket check needs the agent service")
	}
	for name, svc := range services {
		n := 0
		for _, v := range svc.Volumes {
			if strings.Contains(v.Source+" "+v.Target, "docker.sock") || strings.Contains(v.Source+" "+v.Target, "docker_engine") {
				n++
			}
		}
		switch agent := agentServiceName.MatchString(name); {
		case agent && n != 1:
			found = append(found, fmt.Sprintf("%s mounts the Docker socket %d times; each agent service mounts it exactly once (invariant 1)", name, n))
		case !agent && n != 0:
			found = append(found, name+" mounts the Docker socket; only agent services (agent, agent_<n>) may (invariant 1)")
		}
	}
	slices.Sort(found)
	return found
}

// agentServiceViolations is what the agent services share and must not share (spec L1-M1-I07 D9).
// Each has no port and no expose, carries HOST_ID, NATS_URL and NATS_CREDS_FILE, and a HOST_ID no
// other agent service has (invariant 7; the later service in sorted order is named). Each
// agent_<n> runs agent's image with no build of its own and pull_policy never, and agent's
// environment apart from HOST_ID and NATS_CREDS_FILE. Findings are sorted, each prefixed "<service> ".
func agentServiceViolations(services map[string]composeService) []string {
	str := func(v *string) string {
		if v == nil {
			return ""
		}
		return *v
	}
	agent := services["agent"]
	var found []string
	owner := map[string]string{} // HOST_ID -> the first agent service carrying it
	for _, name := range slices.Sorted(maps.Keys(services)) {
		svc := services[name]
		if !agentServiceName.MatchString(name) {
			continue
		}
		if len(svc.Ports) != 0 || len(svc.Expose) != 0 {
			found = append(found, fmt.Sprintf("%s publishes %v and exposes %q; an agent has no inbound port (MVP_SCOPE.md §6.1)", name, svc.Ports, svc.Expose))
		}
		for _, key := range []string{"HOST_ID", "NATS_URL", "NATS_CREDS_FILE"} {
			if svc.Environment[key] == nil {
				found = append(found, name+" environment lacks "+key+" (spec MVP-M1-A01 D15)")
			}
		}
		if host := str(svc.Environment["HOST_ID"]); host != "" {
			if first, taken := owner[host]; taken {
				found = append(found, fmt.Sprintf("%s HOST_ID %q is already %s's; one identity, one host (invariant 7)", name, host, first))
			} else {
				owner[host] = name
			}
		}
		if name == "agent" {
			continue
		}
		if svc.Image == "" || svc.Image != agent.Image || svc.Build.Context != "" || svc.PullPolicy != "never" {
			found = append(found, fmt.Sprintf("%s image %q, build context %q, pull_policy %q; want agent's image %q, no build of its own, pull_policy never (spec I07 D5)",
				name, svc.Image, svc.Build.Context, svc.PullPolicy, agent.Image))
		}
		keys := map[string]bool{}
		for k := range agent.Environment {
			keys[k] = true
		}
		for k := range svc.Environment {
			keys[k] = true
		}
		for _, key := range slices.Sorted(maps.Keys(keys)) {
			a, inAgent := agent.Environment[key]
			b, inSvc := svc.Environment[key]
			if key != "HOST_ID" && key != "NATS_CREDS_FILE" && (inAgent != inSvc || str(a) != str(b)) {
				found = append(found, fmt.Sprintf("%s environment %s is %q (set %v), agent's is %q (set %v); only HOST_ID and NATS_CREDS_FILE may differ (spec I07 D9)",
					name, key, str(b), inSvc, str(a), inAgent))
			}
		}
	}
	slices.Sort(found)
	return found
}

// archiveServiceViolations is the log archive's compose contract (spec L1-M8-I12 §6.5): logstore
// runs storeImage (logstoretest.Image: one pin, B24 H4) on the internal network logstore alone,
// with exactly one disk flag (D3), the 1s flush ARCHIVER_DURABLE_WAIT rests on (D1), its volume
// as data path, its password bind as the file:// password and no -metricsAuthKey; archiver runs
// the backend's image as /archiver with that password file and user, after the store is healthy;
// backend reads with the same file and user and never waits for the store (spec L1-M9-B26 D14);
// only those three join logstore (D6). The admin delete (spec L1-M9-B28 D4): logstore carries
// -delete.enable once and -deleteAuthKey as file:// its delete-key bind's target, backend's
// LOGSTORE_DELETE_KEY_FILE is that target and its own bind's, and archiver holds no delete key.
// The query limit (D-343): logstore carries -search.maxQueryLen exactly once, equal to maxQueryLen
// (logstoretest.MaxQueryLen), so a search's selector over every container fits.
// Findings are sorted, each prefixed "<service> ".
func archiveServiceViolations(services map[string]composeService, networks map[string]composeNetwork, storeImage, maxQueryLen string) []string {
	store, okStore := services["logstore"]
	arch, okArch := services["archiver"]
	if !okStore || !okArch {
		return []string{fmt.Sprintf("logstore present %v, archiver present %v; want both", okStore, okArch)}
	}
	var found []string
	add := func(format string, args ...any) { found = append(found, fmt.Sprintf(format, args...)) }
	env := func(svc composeService, key string) string {
		if v := svc.Environment[key]; v != nil {
			return *v
		}
		return ""
	}
	secretTarget := func(svc composeService, name string) string {
		for _, v := range svc.Volumes {
			if v.Type == "bind" && strings.HasSuffix(normPath(v.Source), "/secrets/"+name) {
				return v.Target
			}
		}
		return ""
	}
	passwordTarget := func(svc composeService) string { return secretTarget(svc, "logstore_password") }
	flag := func(name string) []string {
		var values []string
		for _, a := range store.Command {
			if v, ok := strings.CutPrefix(a, name); ok {
				values = append(values, v)
			}
		}
		return values
	}

	if store.Image != storeImage {
		add("logstore image %q, want logstoretest.Image %q (one pin, B24 H4)", store.Image, storeImage)
	}
	if nets := slices.Sorted(maps.Keys(store.Networks)); !slices.Equal(nets, []string{"logstore"}) {
		add("logstore joins networks %q, want exactly [logstore] (D6)", nets)
	}
	if !networks["logstore"].Internal {
		add("logstore network is not internal: true (D6)")
	}
	for _, name := range slices.Sorted(maps.Keys(services)) {
		if _, joins := services[name].Networks["logstore"]; joins != (name == "logstore" || name == "archiver" || name == "backend") {
			add("%s joins the logstore network: %v; only logstore, archiver and backend do (D6; L1-M9-B26)", name, joins)
		}
	}
	if n := len(flag("-retention.maxDiskSpaceUsageBytes=")) + len(flag("-retention.maxDiskUsagePercent=")); n != 1 {
		add("logstore command carries %d disk flags; want exactly one (D3)", n)
	}
	if !slices.Contains(store.Command, "-inmemoryDataFlushInterval=1s") {
		add("logstore command lacks -inmemoryDataFlushInterval=1s, which ARCHIVER_DURABLE_WAIT's 8s rests on (D1)")
	}
	if l := flag("-search.maxQueryLen="); maxQueryLen == "" || !slices.Equal(l, []string{maxQueryLen}) {
		add("logstore -search.maxQueryLen %q, want exactly logstoretest.MaxQueryLen %q: a search names every container it reads (D-343)", l, maxQueryLen)
	}
	data := ""
	for _, v := range store.Volumes {
		if v.Type == "volume" && v.Source == "logstore-data" {
			data = v.Target
		}
	}
	if p := flag("-storageDataPath="); data == "" || !slices.Equal(p, []string{data}) {
		add("logstore -storageDataPath %q is not the target %q of its logstore-data volume", p, data)
	}
	target := passwordTarget(store)
	if p := flag("-httpAuth.password="); target == "" || !slices.Equal(p, []string{"file://" + target}) {
		add("logstore -httpAuth.password %q is not file:// its password bind's target %q (D4)", p, target)
	}
	if len(flag("-metricsAuthKey")) != 0 {
		add("logstore sets -metricsAuthKey; archiver reads /metrics with Basic Auth (B25 F9)")
	}
	if n := len(flag("-delete.enable")); n != 1 || !slices.Contains(store.Command, "-delete.enable") {
		add("logstore carries %d -delete.enable flags; want exactly one, bare (spec L1-M9-B28 D4)", n)
	}
	keyTarget := secretTarget(store, "logstore_delete_key")
	if k := flag("-deleteAuthKey="); keyTarget == "" || !slices.Equal(k, []string{"file://" + keyTarget}) {
		add("logstore -deleteAuthKey %q is not file:// its delete-key bind's target %q (spec L1-M9-B28 D4)", k, keyTarget)
	}
	if b, f := services["backend"], env(services["backend"], "LOGSTORE_DELETE_KEY_FILE"); keyTarget == "" || f != keyTarget || f != secretTarget(b, "logstore_delete_key") {
		add("backend LOGSTORE_DELETE_KEY_FILE %q, want the store's delete-key path %q, the target of its own delete-key bind %q (spec L1-M9-B28 D4)",
			f, keyTarget, secretTarget(b, "logstore_delete_key"))
	}
	if _, set := arch.Environment["LOGSTORE_DELETE_KEY_FILE"]; set || secretTarget(arch, "logstore_delete_key") != "" {
		add("archiver holds the delete key (LOGSTORE_DELETE_KEY_FILE set %v, bind %q); only logstore and backend do (spec L1-M9-B28 D4)",
			set, secretTarget(arch, "logstore_delete_key"))
	}
	if backend := services["backend"].Image; arch.Image == "" || arch.Image != backend {
		add("archiver image %q, want the backend's %q (D11)", arch.Image, backend)
	}
	if !slices.Equal(arch.Entrypoint, []string{"/archiver"}) {
		add("archiver entrypoint %q, want [/archiver] (D11)", arch.Entrypoint)
	}
	for _, name := range []string{"archiver", "backend"} { // the store's two clients
		svc := services[name]
		if f := env(svc, "LOGSTORE_PASSWORD_FILE"); target == "" || f != target || f != passwordTarget(svc) {
			add("%s LOGSTORE_PASSWORD_FILE %q, want the store's file:// path %q, the target of its own password bind %q",
				name, f, target, passwordTarget(svc))
		}
		if u := flag("-httpAuth.username="); len(u) != 1 || env(svc, "LOGSTORE_USERNAME") != u[0] {
			add("%s LOGSTORE_USERNAME %q is not the store's -httpAuth.username %q (D16)", name, env(svc, "LOGSTORE_USERNAME"), u)
		}
	}
	if c := arch.DependsOn["logstore"].Condition; c != "service_healthy" {
		add("archiver depends_on.logstore.condition %q, want service_healthy", c)
	}
	if _, waits := services["backend"].DependsOn["logstore"]; waits {
		add("backend depends_on logstore; a store outage must never stop the backend (spec L1-M9-B26 D14)")
	}
	slices.Sort(found)
	return found
}

// T4a-c (spec L1-M8-I12 AC2), d (L1-M9-B26 T19), e-g (L1-M9-B28 C1) and h (D-343) are the one control for
// archiveServiceViolations: a synthetic stack passes, then each misroute is caught by findings
// naming its service. No Docker is needed.
func TestArchiveServiceViolationsFires(t *testing.T) {
	const image, queryLen = "store@sha256:pin", "131072"
	str := func(s string) *string { return &s }
	nets := func(names ...string) map[string]json.RawMessage {
		m := map[string]json.RawMessage{}
		for _, n := range names {
			m[n] = json.RawMessage("null")
		}
		return m
	}
	no := false
	password := composeVolume{Type: "bind", Source: "/state/secrets/logstore_password", Target: "/run/secrets/logstore_password",
		ReadOnly: true, Bind: &composeBind{CreateHostPath: &no}}
	deleteKey := composeVolume{Type: "bind", Source: "/state/secrets/logstore_delete_key", Target: "/run/secrets/logstore_delete_key",
		ReadOnly: true, Bind: &composeBind{CreateHostPath: &no}}
	stack := func() map[string]composeService {
		return map[string]composeService{
			"logstore": {Image: image, Networks: nets("logstore"), Command: []string{"-storageDataPath=/vlogs", "-httpAuth.username=logstore",
				"-httpAuth.password=file:///run/secrets/logstore_password", "-retention.maxDiskSpaceUsageBytes=5368709120", "-inmemoryDataFlushInterval=1s",
				"-delete.enable", "-deleteAuthKey=file:///run/secrets/logstore_delete_key", "-search.maxQueryLen=" + queryLen},
				Volumes: []composeVolume{{Type: "volume", Source: "logstore-data", Target: "/vlogs"}, password, deleteKey}},
			"archiver": {Image: "backend-image", Entrypoint: []string{"/archiver"}, Networks: nets("default", "logstore"),
				Environment: map[string]*string{"LOGSTORE_PASSWORD_FILE": str("/run/secrets/logstore_password"), "LOGSTORE_USERNAME": str("logstore")},
				Volumes:     []composeVolume{password}, DependsOn: map[string]composeDependency{"logstore": {Condition: "service_healthy"}}},
			"backend": {Image: "backend-image", Networks: nets("default", "logstore"),
				Environment: map[string]*string{"LOGSTORE_PASSWORD_FILE": str("/run/secrets/logstore_password"), "LOGSTORE_USERNAME": str("logstore"),
					"LOGSTORE_DELETE_KEY_FILE": str("/run/secrets/logstore_delete_key")},
				Volumes: []composeVolume{password, deleteKey}},
			"web": {Networks: nets("default")},
		}
	}
	networks := map[string]composeNetwork{"default": {}, "logstore": {Internal: true}}
	if found := archiveServiceViolations(stack(), networks, image, queryLen); len(found) != 0 {
		t.Fatalf("the valid synthetic stack has findings %q", found)
	}
	for _, r := range []struct {
		name   string
		want   [][2]string // each finding: its service prefix and a fragment
		mutate func(s map[string]composeService)
	}{
		{"a_networks_misrouted", [][2]string{{"logstore", "joins networks"}, {"web", "logstore network"}}, func(s map[string]composeService) {
			s["logstore"].Networks["default"] = json.RawMessage("null")
			s["web"].Networks["logstore"] = json.RawMessage("null")
		}},
		{"b_both_disk_flags_and_no_1s_flush", [][2]string{{"logstore", "2 disk flags"}, {"logstore", "inmemoryDataFlushInterval"}},
			func(s map[string]composeService) {
				ls := s["logstore"]
				ls.Command = append(slices.DeleteFunc(slices.Clone(ls.Command), func(a string) bool { return a == "-inmemoryDataFlushInterval=1s" }),
					"-retention.maxDiskUsagePercent=80")
				s["logstore"] = ls
			}},
		{"c_password_file_mismatch", [][2]string{{"archiver", "LOGSTORE_PASSWORD_FILE"}}, func(s map[string]composeService) {
			*s["archiver"].Environment["LOGSTORE_PASSWORD_FILE"] = "/run/secrets/other"
		}},
		// T19 (spec L1-M9-B26 AC8, D14): the backend waiting for the store.
		{"d_backend_waits_for_the_store", [][2]string{{"backend", "depends_on logstore"}}, func(s map[string]composeService) {
			b := s["backend"]
			b.DependsOn = map[string]composeDependency{"logstore": {Condition: "service_healthy"}}
			s["backend"] = b
		}},
		// C1 (spec L1-M9-B28 AC3, D4): the delete key unchecked by the store, reaching the archiver,
		// or read by the backend from a path that is not its bind.
		{"e_no_delete_auth_key", [][2]string{{"logstore", "-deleteAuthKey"}}, func(s map[string]composeService) {
			ls := s["logstore"]
			ls.Command = slices.DeleteFunc(slices.Clone(ls.Command), func(a string) bool { return strings.HasPrefix(a, "-deleteAuthKey=") })
			s["logstore"] = ls
		}},
		{"f_archiver_holds_the_key", [][2]string{{"archiver", "delete key"}}, func(s map[string]composeService) {
			a := s["archiver"]
			a.Environment["LOGSTORE_DELETE_KEY_FILE"] = str("/run/secrets/logstore_delete_key")
			a.Volumes = append(slices.Clone(a.Volumes), deleteKey)
			s["archiver"] = a
		}},
		{"g_backend_key_path_mismatch", [][2]string{{"backend", "LOGSTORE_DELETE_KEY_FILE"}}, func(s map[string]composeService) {
			*s["backend"].Environment["LOGSTORE_DELETE_KEY_FILE"] = "/run/secrets/other"
		}},
		// h (D-343): the store left at its 16 KiB query default, which refused a search over ~240 containers.
		{"h_store_default_query_limit", [][2]string{{"logstore", "-search.maxQueryLen"}}, func(s map[string]composeService) {
			ls := s["logstore"]
			ls.Command = slices.DeleteFunc(slices.Clone(ls.Command), func(a string) bool { return strings.HasPrefix(a, "-search.maxQueryLen=") })
			s["logstore"] = ls
		}},
	} {
		t.Run(r.name, func(t *testing.T) {
			s := stack()
			r.mutate(s)
			found := archiveServiceViolations(s, networks, image, queryLen)
			for _, w := range r.want {
				if !slices.ContainsFunc(found, func(f string) bool { return strings.HasPrefix(f, w[0]+" ") && strings.Contains(f, w[1]) }) {
					t.Errorf("findings %q lack one naming %s with %q", found, w[0], w[1])
				}
			}
			if len(found) != len(r.want) {
				t.Errorf("findings %q, want exactly %d", found, len(r.want))
			}
		})
	}
}

// metricStores are the two VictoriaMetrics tiers and their named volumes (spec L2-M1-I01 D21).
var metricStores = []struct{ name, volume string }{{"metricstore", "metricstore-data"}, {"metricstore_rollup", "metricstore-rollup-data"}}

// enterpriseFlagPrefixes are the VictoriaMetrics enterprise flags neither tier may carry (D23; 🔶8).
var enterpriseFlagPrefixes = []string{"-downsampling.", "-retentionFilter", "-license", "-eula"}

// metricstoreServiceViolations is the metrics history's compose contract (spec L2-M1-I01 §6.6; design
// §9): both tiers run storeImage (metricstoretest.Image, D-176) on the internal network metricstore
// alone (D8), with their own volume as data path, their own secret binds as the file:// password,
// delete and force-merge keys (D9), the floor as a byte count (D6), the 5s flush (D10), 16 concurrent
// searches (D11), the writer's user, query timeout and (rollup) resolution (D22), and no enterprise
// flag (D23); exactly the two tiers, metrics-writer and backend join metricstore; metrics-writer runs
// the backend's image as /metrics-writer on [default, metricstore]; every client that holds a store
// secret reads it at its own bind's target, equal to both stores'; backend never waits for a store.
// Findings are sorted, each prefixed "<service> ".
func metricstoreServiceViolations(services map[string]composeService, networks map[string]composeNetwork, storeImage string) []string {
	_, okRaw := services["metricstore"]
	_, okRoll := services["metricstore_rollup"]
	writer, okWriter := services["metrics-writer"]
	if !okRaw || !okRoll || !okWriter {
		return []string{fmt.Sprintf("metricstore present %v, metricstore_rollup present %v, metrics-writer present %v; want all three",
			okRaw, okRoll, okWriter)}
	}
	var found []string
	add := func(svc, format string, args ...any) { found = append(found, svc+" "+fmt.Sprintf(format, args...)) }
	env := func(svc composeService, key string) string {
		if v := svc.Environment[key]; v != nil {
			return *v
		}
		return ""
	}
	secretTarget := func(svc composeService, name string) string {
		for _, v := range svc.Volumes {
			if v.Type == "bind" && strings.HasSuffix(normPath(v.Source), "/secrets/"+name) {
				return v.Target
			}
		}
		return ""
	}
	flag := func(svc composeService, name string) []string {
		var values []string
		for _, a := range svc.Command {
			if v, ok := strings.CutPrefix(a, name); ok {
				values = append(values, v)
			}
		}
		return values
	}

	for _, st := range metricStores {
		name, s := st.name, services[st.name]
		if s.Image != storeImage {
			add(name, "image %q, want metricstoretest.Image %q (D-176)", s.Image, storeImage)
		}
		if nets := slices.Sorted(maps.Keys(s.Networks)); !slices.Equal(nets, []string{"metricstore"}) {
			add(name, "joins networks %q, want exactly [metricstore] (D8)", nets)
		}
		data := ""
		for _, v := range s.Volumes {
			if v.Type == "volume" && v.Source == st.volume {
				data = v.Target
			}
		}
		if p := flag(s, "-storageDataPath="); data == "" || !slices.Equal(p, []string{data}) {
			add(name, "-storageDataPath %q is not the target %q of its %s volume (D21)", p, data, st.volume)
		}
		pw, key := secretTarget(s, "metricstore_password"), secretTarget(s, "metricstore_delete_key")
		for _, f := range [][2]string{{"-httpAuth.password=", pw}, {"-deleteAuthKey=", key}, {"-forceMergeAuthKey=", key}} {
			if got := flag(s, f[0]); f[1] == "" || !slices.Equal(got, []string{"file://" + f[1]}) {
				add(name, "%s%q is not exactly one file:// of its own bind's target %q (D9)", f[0], got, f[1])
			}
		}
		switch dedup, res := flag(s, "-dedup.minScrapeInterval="), env(writer, "METRICS_ROLLUP_RESOLUTION"); {
		case len(dedup) != 1:
			add(name, "carries %d -dedup.minScrapeInterval flags, want exactly one", len(dedup))
		case name == "metricstore" && dedup[0] != "500ms":
			add(name, "-dedup.minScrapeInterval=%s, want 500ms (scope §3.1.6; X01 D5)", dedup[0])
		case name == "metricstore_rollup" && dedup[0] != res:
			add(name, "-dedup.minScrapeInterval=%s is not metrics-writer's METRICS_ROLLUP_RESOLUTION %q: one point per window", dedup[0], res)
		}
		if ret, raw := flag(s, "-retentionPeriod="), env(writer, "METRICSTORE_RAW_RETENTION"); name == "metricstore" && (len(ret) != 1 || ret[0] != raw) {
			add(name, "-retentionPeriod %q is not exactly metrics-writer's METRICSTORE_RAW_RETENTION %q (D22): the rollup's skip-ahead reads it (L2-M1-B03 D2)", ret, raw)
		}
		if f := flag(s, "-storage.minFreeDiskSpaceBytes="); len(f) != 1 || !regexp.MustCompile(`^[0-9]+$`).MatchString(f[0]) {
			add(name, "-storage.minFreeDiskSpaceBytes %q is not a byte count (D6: the store reads 1GB as 10^9)", f)
		}
		if !slices.Contains(s.Command, "-inmemoryDataFlushInterval=5s") {
			add(name, "command lacks -inmemoryDataFlushInterval=5s, which metrics-writer's 20s ack wait rests on (D10, D-214)")
		}
		if !slices.Contains(s.Command, "-search.maxConcurrentRequests=16") {
			add(name, "command lacks -search.maxConcurrentRequests=16, two clients x 8 (D11)")
		}
		for _, f := range [][2]string{{"-search.maxQueryDuration=", "METRICSTORE_QUERY_TIMEOUT"}, {"-httpAuth.username=", "METRICSTORE_USERNAME"}} {
			if got := flag(s, f[0]); len(got) != 1 || got[0] != env(writer, f[1]) {
				add(name, "%s%q is not exactly metrics-writer's %s %q (D22)", f[0], got, f[1], env(writer, f[1]))
			}
		}
		for _, a := range s.Command {
			if slices.ContainsFunc(enterpriseFlagPrefixes, func(p string) bool { return strings.HasPrefix(a, p) }) {
				add(name, "carries the enterprise flag %q; free software only (D23; 🔶8)", a)
			}
		}
	}
	if !networks["metricstore"].Internal {
		add("metricstore", "network is not internal: true (D8)")
	}
	for _, name := range slices.Sorted(maps.Keys(services)) {
		_, joins := services[name].Networks["metricstore"]
		if want := name == "metricstore" || name == "metricstore_rollup" || name == "metrics-writer" || name == "backend"; joins != want {
			add(name, "joins the metricstore network: %v; exactly metricstore, metricstore_rollup, metrics-writer and backend do (D8)", joins)
		}
	}
	if backend := services["backend"].Image; writer.Image == "" || writer.Image != backend {
		add("metrics-writer", "image %q, want the backend's %q (D1)", writer.Image, backend)
	}
	if !slices.Equal(writer.Entrypoint, []string{"/metrics-writer"}) {
		add("metrics-writer", "entrypoint %q, want [/metrics-writer] (D1)", writer.Entrypoint)
	}
	if nets := slices.Sorted(maps.Keys(writer.Networks)); !slices.Equal(nets, []string{"default", "metricstore"}) {
		add("metrics-writer", "joins networks %q, want exactly [default metricstore] (D8)", nets)
	}
	for _, name := range []string{"backend", "metrics-writer"} { // the stores' clients (D4, D9)
		svc := services[name]
		_, setPw := svc.Environment["METRICSTORE_PASSWORD_FILE"]
		_, setKey := svc.Environment["METRICSTORE_DELETE_KEY_FILE"]
		if name != "metrics-writer" && !setPw && !setKey && secretTarget(svc, "metricstore_password") == "" &&
			secretTarget(svc, "metricstore_delete_key") == "" {
			continue // backend until L2-M2-B05 (D4)
		}
		for _, c := range [][2]string{{"METRICSTORE_PASSWORD_FILE", "metricstore_password"}, {"METRICSTORE_DELETE_KEY_FILE", "metricstore_delete_key"}} {
			own, raw, roll := secretTarget(svc, c[1]), secretTarget(services["metricstore"], c[1]), secretTarget(services["metricstore_rollup"], c[1])
			if f := env(svc, c[0]); f == "" || f != own || f != raw || f != roll {
				add(name, "%s %q, want the target of its own %s bind %q and both stores' %q, %q (D9)", c[0], f, c[1], own, raw, roll)
			}
		}
	}
	for _, st := range metricStores {
		if _, waits := services["backend"].DependsOn[st.name]; waits {
			add("backend", "depends_on %s; a store outage must never stop the backend (scope §3.1.6; D4)", st.name)
		}
	}
	slices.Sort(found)
	return found
}

// T4a-f (spec L2-M1-I01 AC2) are the one control for metricstoreServiceViolations: a synthetic stack
// passes, then each misroute is caught by findings naming its service. No Docker is needed.
func TestMetricstoreServiceViolationsFires(t *testing.T) {
	const image = "metrics@sha256:pin"
	str := func(s string) *string { return &s }
	nets := func(names ...string) map[string]json.RawMessage {
		m := map[string]json.RawMessage{}
		for _, n := range names {
			m[n] = json.RawMessage("null")
		}
		return m
	}
	no := false
	password := composeVolume{Type: "bind", Source: "/state/secrets/metricstore_password", Target: "/run/secrets/metricstore_password",
		ReadOnly: true, Bind: &composeBind{CreateHostPath: &no}}
	deleteKey := composeVolume{Type: "bind", Source: "/state/secrets/metricstore_delete_key", Target: "/run/secrets/metricstore_delete_key",
		ReadOnly: true, Bind: &composeBind{CreateHostPath: &no}}
	store := func(volume, dedup, retention string) composeService {
		return composeService{Image: image, Networks: nets("metricstore"), Command: []string{"-storageDataPath=/vmdata", "-httpListenAddr=:8428",
			"-retentionPeriod=" + retention,
			"-httpAuth.username=metricstore", "-httpAuth.password=file:///run/secrets/metricstore_password",
			"-deleteAuthKey=file:///run/secrets/metricstore_delete_key", "-forceMergeAuthKey=file:///run/secrets/metricstore_delete_key", // gitleaks:allow (L2-M4-X08 D1)
			"-dedup.minScrapeInterval=" + dedup, "-storage.minFreeDiskSpaceBytes=1073741824", "-inmemoryDataFlushInterval=5s",
			"-search.maxQueryDuration=10s", "-search.maxConcurrentRequests=16"},
			Volumes: []composeVolume{{Type: "volume", Source: volume, Target: "/vmdata"}, password, deleteKey}}
	}
	stack := func() map[string]composeService {
		return map[string]composeService{
			"metricstore":        store("metricstore-data", "500ms", "30d"),
			"metricstore_rollup": store("metricstore-rollup-data", "1m", "100y"),
			"metrics-writer": {Image: "backend-image", Entrypoint: []string{"/metrics-writer"}, Networks: nets("default", "metricstore"),
				Environment: map[string]*string{"METRICSTORE_PASSWORD_FILE": str("/run/secrets/metricstore_password"),
					"METRICSTORE_DELETE_KEY_FILE": str("/run/secrets/metricstore_delete_key"), "METRICSTORE_USERNAME": str("metricstore"),
					"METRICSTORE_QUERY_TIMEOUT": str("10s"), "METRICS_ROLLUP_RESOLUTION": str("1m"), "METRICSTORE_RAW_RETENTION": str("30d")},
				Volumes: []composeVolume{password, deleteKey}},
			"backend": {Image: "backend-image", Networks: nets("default", "metricstore")},
			"web":     {Networks: nets("default")},
		}
	}
	setFlag := func(s map[string]composeService, name, prefix, value string) {
		svc := s[name]
		svc.Command = slices.Clone(svc.Command)
		for i, a := range svc.Command {
			if strings.HasPrefix(a, prefix) {
				svc.Command[i] = prefix + value
			}
		}
		s[name] = svc
	}
	networks := map[string]composeNetwork{"default": {}, "metricstore": {Internal: true}}
	if found := metricstoreServiceViolations(stack(), networks, image); len(found) != 0 {
		t.Fatalf("the valid synthetic stack has findings %q", found)
	}
	for _, r := range []struct {
		name   string
		want   [][2]string // each finding: its service prefix and a fragment
		mutate func(s map[string]composeService)
	}{
		{"a_networks_misrouted", [][2]string{{"metricstore", "networks"}, {"web", "metricstore network"}}, func(s map[string]composeService) {
			s["metricstore"].Networks["default"] = json.RawMessage("null")
			s["web"].Networks["metricstore"] = json.RawMessage("null")
		}},
		{"b_floor_unit_and_dedups", [][2]string{{"metricstore_rollup", "byte count"}, {"metricstore", "500ms"},
			{"metricstore_rollup", "METRICS_ROLLUP_RESOLUTION"}}, func(s map[string]composeService) {
			setFlag(s, "metricstore_rollup", "-storage.minFreeDiskSpaceBytes=", "1GB")
			setFlag(s, "metricstore", "-dedup.minScrapeInterval=", "1s")
			*s["metrics-writer"].Environment["METRICS_ROLLUP_RESOLUTION"] = "5m"
		}},
		{"c_writer_delete_key_path", [][2]string{{"metrics-writer", "METRICSTORE_DELETE_KEY_FILE"}}, func(s map[string]composeService) {
			*s["metrics-writer"].Environment["METRICSTORE_DELETE_KEY_FILE"] = "/run/secrets/other"
		}},
		{"d_backend_waits_for_a_store", [][2]string{{"backend", "depends_on"}}, func(s map[string]composeService) {
			b := s["backend"]
			b.DependsOn = map[string]composeDependency{"metricstore_rollup": {Condition: "service_healthy"}}
			s["backend"] = b
		}},
		{"e_enterprise_flag_and_no_5s_flush", [][2]string{{"metricstore_rollup", "enterprise"}, {"metricstore", "inmemoryDataFlushInterval"}},
			func(s map[string]composeService) {
				roll := s["metricstore_rollup"]
				roll.Command = append(slices.Clone(roll.Command), "-downsampling.period=30d:1m")
				s["metricstore_rollup"] = roll
				raw := s["metricstore"]
				raw.Command = slices.DeleteFunc(slices.Clone(raw.Command), func(a string) bool { return a == "-inmemoryDataFlushInterval=5s" })
				s["metricstore"] = raw
			}},
		{"f_unpinned_image", [][2]string{{"metricstore_rollup", "image"}}, func(s map[string]composeService) {
			roll := s["metricstore_rollup"]
			roll.Image = "victoriametrics/victoria-metrics:latest"
			s["metricstore_rollup"] = roll
		}},
	} {
		t.Run(r.name, func(t *testing.T) {
			s := stack()
			r.mutate(s)
			found := metricstoreServiceViolations(s, networks, image)
			for _, w := range r.want {
				if !slices.ContainsFunc(found, func(f string) bool { return strings.HasPrefix(f, w[0]+" ") && strings.Contains(f, w[1]) }) {
					t.Errorf("findings %q lack one naming %s with %q", found, w[0], w[1])
				}
			}
			if len(found) != len(r.want) {
				t.Errorf("findings %q, want exactly %d", found, len(r.want))
			}
		})
	}
}

// sreAgentEnv is sre-agent's closed environment (L2-M3-I02 D6): each S card that reads a new key adds it
// here and to the compose entry in the same change, and never a key with a sreAgentDeniedEnv prefix.
// OPENAI_API_KEY_FILE: the OpenAI API key, a file on the state volume (L2-M3-S03 D8).
// SRE_AGENT_CHATGPT_CREDENTIALS_FILE: the ChatGPT plan's credential file, a file on the state volume (L2-M3-S04 D8).
// SRE_AGENT_MCP_TOKEN_FILE: the sre-agent user's MCP token, a file on the state volume (L2-M3-S02 D2).
// SRE_AGENT_SHARED_SECRET_FILE: the web <-> sre-agent gRPC shared secret, a read-only bind of the
// hostctl-minted file at a fixed path (L2-M3-S08 D3).
// SRE_LLM_PROVIDER: openai_api_key | chatgpt_plan, defaulted with :- (L2-M3-S03 D9; D-237).
var sreAgentEnv = []string{"OPENAI_API_KEY", "OPENAI_API_KEY_FILE", "SRE_AGENT_CHATGPT_CREDENTIALS_FILE",
	"SRE_AGENT_MCP_TOKEN_FILE", "SRE_AGENT_SHARED_SECRET_FILE", "SRE_LLM_PROVIDER"}

// sreAgentSecretTarget is where compose binds the gRPC shared secret into sre-agent (L2-M3-S08 D3).
const sreAgentSecretTarget = "/run/secrets/sre_agent_shared_secret" //nolint:gosec // G101: a path, not a credential

// sreAgentDeniedEnv are the prefixes sre-agent may never carry: NATS (invariants 2, 6), Docker (1) and
// LangSmith/LangChain, whose tracing would reach a declined hosted service (🔶9; D7).
var sreAgentDeniedEnv = []string{"NATS_", "DOCKER_", "LANGSMITH_", "LANGCHAIN_"}

// sreAgentServiceViolations is sre-agent's compose contract (spec L2-M3-I02 §6.7.3; design §9): only under
// the sre profile, a closed environment with no NATS, Docker or LangSmith key, no .creds mount, only the
// default network (D-193), its own writable state volume that no other service mounts (invariant 14), a
// read-only root as uid 65532 with a /tmp tmpfs, CPU and memory bounds above 0 (invariant 5), an
// exec-form healthcheck, and the MCP token, the OpenAI key and the ChatGPT credentials as files on that volume,
// never a host bind (L2-M3-S02 D2; L2-M3-S03 D8; L2-M3-S04 D8); the gRPC shared secret is the one host file,
// bound read-only as a single file at a fixed path (L2-M3-S08 D3).
// Ports, the socket and state binds are the generic checks'. Sorted, each finding prefixed "<service> ".
func sreAgentServiceViolations(services map[string]composeService) []string {
	const name, volume, target = "sre-agent", "sre-agent-state", "/var/lib/sre-agent"
	s, ok := services[name]
	if !ok {
		return []string{name + " is absent from the all-profiles render"}
	}
	var found []string
	add := func(svc, format string, args ...any) { found = append(found, svc+" "+fmt.Sprintf(format, args...)) }
	if !slices.Equal(s.Profiles, []string{"sre"}) {
		add(name, "profiles %q, want exactly [sre]: off by default (scope §3.8)", s.Profiles)
	}
	for _, key := range slices.Sorted(maps.Keys(s.Environment)) {
		switch {
		case slices.ContainsFunc(sreAgentDeniedEnv, func(p string) bool { return strings.HasPrefix(key, p) }):
			add(name, "environment key %s: denied prefix, no NATS credentials / Docker / LangSmith (invariants 1, 2, 6; 🔶9)", key)
		case !slices.Contains(sreAgentEnv, key):
			add(name, "environment key %s: outside the closed set %q (D6)", key, sreAgentEnv)
		}
	}
	isCreds := func(p string) bool {
		p = normPath(p)
		return strings.HasSuffix(p, ".creds") || slices.Contains(strings.Split(p, "/"), "creds")
	}
	var state []composeVolume
	for _, v := range s.Volumes {
		if isCreds(v.Source) || isCreds(v.Target) {
			add(name, "mounts %s at %s: NATS credentials (invariant 2)", v.Source, v.Target)
		}
		if v.Source == volume {
			state = append(state, v)
		}
	}
	if nets := slices.Sorted(maps.Keys(s.Networks)); !slices.Equal(nets, []string{"default"}) {
		add(name, "networks %q, want exactly [default], never a store network (D28; D-193)", nets)
	}
	if len(state) != 1 || state[0].Type != "volume" || state[0].Target != target || state[0].ReadOnly ||
		(state[0].Volume != nil && state[0].Volume.NoCopy) {
		add(name, "mounts %s as %+v, want exactly one writable volume at %s, never nocopy (invariant 14)", volume, state, target)
	}
	for _, other := range slices.Sorted(maps.Keys(services)) {
		if other == name {
			continue
		}
		for _, v := range services[other].Volumes {
			if v.Source == volume {
				add(other, "also mounts %s; it belongs to sre-agent alone (invariant 14)", volume)
			}
		}
	}
	if !s.ReadOnly {
		add(name, "read_only is false; the root filesystem is read-only (scope §3.1.7; D2)")
	}
	if s.User != "65532:65532" {
		add(name, "user %q, want \"65532:65532\" (non-root; D2)", s.User)
	}
	if !slices.ContainsFunc(s.Tmpfs, func(m string) bool { return m == "/tmp" || strings.HasPrefix(m, "/tmp:") }) {
		add(name, "tmpfs %q lacks /tmp, the one writable scratch path under a read-only root (D2)", s.Tmpfs)
	}
	if s.Cpus <= 0 {
		add(name, "cpus %v, want above 0 (invariant 5; D19)", s.Cpus)
	}
	if n, err := strconv.ParseInt(s.MemLimit, 10, 64); err != nil || n <= 0 {
		add(name, "mem_limit %q, want a byte count above 0 (invariant 5; D19)", s.MemLimit)
	}
	if len(s.Healthcheck.Test) == 0 || s.Healthcheck.Test[0] != "CMD" {
		add(name, "healthcheck test %q is not exec form (D27)", s.Healthcheck.Test)
	}
	for _, key := range []string{"OPENAI_API_KEY_FILE", "SRE_AGENT_CHATGPT_CREDENTIALS_FILE", "SRE_AGENT_MCP_TOKEN_FILE"} {
		if v := s.Environment[key]; v == nil || !strings.HasPrefix(*v, target+"/") {
			shown := "<absent>"
			if v != nil {
				shown = *v
			}
			add(name, "%s %q is not a file on its own volume %s (0600, written by the agent; spec L2-M3-S02 D2, L2-M3-S03 D8, L2-M3-S04 D8)",
				key, shown, target)
		}
	}
	if v := s.Environment["SRE_AGENT_SHARED_SECRET_FILE"]; v == nil || *v != sreAgentSecretTarget {
		shown := "<absent>"
		if v != nil {
			shown = *v
		}
		add(name, "SRE_AGENT_SHARED_SECRET_FILE %q, want the fixed %s (spec L2-M3-S08 D3)", shown, sreAgentSecretTarget)
	}
	var secret []composeVolume
	for _, v := range s.Volumes {
		if v.Target == sreAgentSecretTarget {
			secret = append(secret, v)
		}
	}
	if len(secret) != 1 || secret[0].Type != "bind" || !secret[0].ReadOnly ||
		!strings.HasSuffix(normPath(secret[0].Source), "/secrets/sre_agent_shared_secret") {
		add(name, "mounts %+v at %s, want exactly one read-only bind of <state>/secrets/sre_agent_shared_secret (spec L2-M3-S08 D3)",
			secret, sreAgentSecretTarget)
	}
	slices.Sort(found)
	return found
}

// T2-T6 (spec L2-M3-I02 AC2) are the one control for sreAgentServiceViolations: a synthetic stack passes,
// then each row's plant is caught as exactly its findings, each naming its service. No Docker is needed.
func TestSreAgentServiceViolationsFires(t *testing.T) {
	str := func(s string) *string { return &s }
	stateVolume := composeVolume{Type: "volume", Source: "sre-agent-state", Target: "/var/lib/sre-agent"}
	secretBind := composeVolume{Type: "bind", Source: "/state/secrets/sre_agent_shared_secret", Target: sreAgentSecretTarget,
		ReadOnly: true}
	stack := func() map[string]composeService {
		sre := composeService{Profiles: []string{"sre"}, ReadOnly: true, User: "65532:65532", Tmpfs: []string{"/tmp"},
			Cpus: 1, MemLimit: "1073741824", Volumes: []composeVolume{stateVolume, secretBind},
			Environment: map[string]*string{"OPENAI_API_KEY": str(""), "OPENAI_API_KEY_FILE": str("/var/lib/sre-agent/openai-api-key"),
				"SRE_AGENT_CHATGPT_CREDENTIALS_FILE": str("/var/lib/sre-agent/chatgpt-credentials.json"),
				"SRE_AGENT_MCP_TOKEN_FILE":           str("/var/lib/sre-agent/mcp-token"), "SRE_LLM_PROVIDER": str("openai_api_key"),
				"SRE_AGENT_SHARED_SECRET_FILE": str(sreAgentSecretTarget)},
			Networks: map[string]json.RawMessage{"default": json.RawMessage("null")}}
		sre.Healthcheck.Test = []string{"CMD", "/app/.venv/bin/sre-agent", "health"}
		return map[string]composeService{
			"sre-agent": sre,
			"web":       {Networks: map[string]json.RawMessage{"default": json.RawMessage("null")}},
			"backend":   {Networks: map[string]json.RawMessage{"default": json.RawMessage("null"), "metricstore": json.RawMessage("null")}},
		}
	}
	if found := sreAgentServiceViolations(stack()); len(found) != 0 {
		t.Fatalf("the valid synthetic stack has findings %q", found)
	}
	edit := func(s map[string]composeService, name string, f func(*composeService)) {
		svc := s[name]
		f(&svc)
		s[name] = svc
	}
	for _, r := range []struct {
		name   string
		want   [][2]string // each finding: its service prefix and a fragment
		mutate func(s map[string]composeService)
	}{
		{"a_profile_and_networks", [][2]string{{"sre-agent", "profiles"}, {"sre-agent", "networks"}}, func(s map[string]composeService) {
			edit(s, "sre-agent", func(c *composeService) {
				c.Profiles = nil
				c.Networks["metricstore"] = json.RawMessage("null")
			})
		}},
		{"b_env_and_creds", [][2]string{{"sre-agent", "NATS_URL: denied"}, {"sre-agent", "LANGSMITH_TRACING: denied"},
			{"sre-agent", "DOCKER_HOST: denied"}, {"sre-agent", "SRE_EXTRA: outside the closed set"}, {"sre-agent", "backend.creds"}},
			func(s map[string]composeService) {
				edit(s, "sre-agent", func(c *composeService) {
					for _, k := range []string{"NATS_URL", "LANGSMITH_TRACING", "DOCKER_HOST", "SRE_EXTRA"} {
						c.Environment[k] = str("x")
					}
					c.Volumes = append(slices.Clone(c.Volumes), composeVolume{Type: "bind", Source: "/state/creds/backend.creds",
						Target: "/etc/nats-creds/backend.creds", ReadOnly: true})
				})
			}},
		{"c_runtime", [][2]string{{"sre-agent", "read_only"}, {"sre-agent", "user"}, {"sre-agent", "tmpfs"}, {"sre-agent", "healthcheck"}},
			func(s map[string]composeService) {
				edit(s, "sre-agent", func(c *composeService) {
					c.ReadOnly, c.User, c.Tmpfs = false, "", nil
					c.Healthcheck.Test = []string{"CMD-SHELL", "true"}
				})
			}},
		{"d_bounds", [][2]string{{"sre-agent", "cpus"}, {"sre-agent", "mem_limit"}}, func(s map[string]composeService) {
			edit(s, "sre-agent", func(c *composeService) { c.Cpus, c.MemLimit = 0, "" }) // what the render gives for 0
		}},
		{"e_state_volume", [][2]string{{"sre-agent", "sre-agent-state"}, {"web", "also mounts sre-agent-state"}}, func(s map[string]composeService) {
			edit(s, "sre-agent", func(c *composeService) {
				ro := stateVolume
				ro.ReadOnly = true
				c.Volumes = []composeVolume{ro, secretBind}
			})
			edit(s, "web", func(c *composeService) { c.Volumes = []composeVolume{stateVolume} })
		}},
		// T25 (spec L2-M3-S02 AC8): the token file elsewhere than the agent's own volume.
		{"f_token_file", [][2]string{{"sre-agent", "SRE_AGENT_MCP_TOKEN_FILE \"/run/secrets/mcp_token\""}}, func(s map[string]composeService) {
			edit(s, "sre-agent", func(c *composeService) { c.Environment["SRE_AGENT_MCP_TOKEN_FILE"] = str("/run/secrets/mcp_token") })
		}},
		// T15 (spec L2-M3-S03 AC5): the OpenAI key file elsewhere than the agent's own volume.
		{"g_key_file", [][2]string{{"sre-agent", "OPENAI_API_KEY_FILE \"/run/secrets/openai\""}}, func(s map[string]composeService) {
			edit(s, "sre-agent", func(c *composeService) { c.Environment["OPENAI_API_KEY_FILE"] = str("/run/secrets/openai") })
		}},
		// T19 (spec L2-M3-S04 AC8): the ChatGPT credential file elsewhere than the agent's own volume.
		{"h_plan_credentials", [][2]string{{"sre-agent", "SRE_AGENT_CHATGPT_CREDENTIALS_FILE \"/run/secrets/chatgpt\""}}, func(s map[string]composeService) {
			edit(s, "sre-agent", func(c *composeService) {
				c.Environment["SRE_AGENT_CHATGPT_CREDENTIALS_FILE"] = str("/run/secrets/chatgpt")
			})
		}},
		// T20 (spec L2-M3-S08 AC6): the shared secret's key on the agent's volume, and its bind writable.
		{"i_shared_secret", [][2]string{{"sre-agent", "SRE_AGENT_SHARED_SECRET_FILE \"/var/lib/sre-agent/shared-secret\""},
			{"sre-agent", "want exactly one read-only bind"}}, func(s map[string]composeService) {
			edit(s, "sre-agent", func(c *composeService) {
				c.Environment["SRE_AGENT_SHARED_SECRET_FILE"] = str("/var/lib/sre-agent/shared-secret")
				writable := secretBind
				writable.ReadOnly = false
				c.Volumes = []composeVolume{stateVolume, writable}
			})
		}},
	} {
		t.Run(r.name, func(t *testing.T) {
			s := stack()
			r.mutate(s)
			found := sreAgentServiceViolations(s)
			for _, w := range r.want {
				if !slices.ContainsFunc(found, func(f string) bool { return strings.HasPrefix(f, w[0]+" ") && strings.Contains(f, w[1]) }) {
					t.Errorf("findings %q lack one naming %s with %q", found, w[0], w[1])
				}
			}
			if len(found) != len(r.want) {
				t.Errorf("findings %q, want exactly %d", found, len(r.want))
			}
		})
	}
}

// issuerMount is one of the issuer's seven binds (spec L2-M5-B11 §6.1): the path below the state directory, where it
// lands, and whether it is writable.
type issuerMount struct {
	rel, target string
	writable    bool
}

var issuerMounts = []issuerMount{
	{"shared", "/state/shared", true}, {"nats", "/state/nats", true}, {"registry", "/state/registry", true}, {"issuer", "/state/issuer", false},
	{"operator/agent-signer.nk", "/run/issuer/agent-signer.nk", false},
	{"secrets/issuer_shared_secret", "/run/secrets/issuer_shared_secret", false}, {"pki/ca.crt", "/etc/nats-tls/ca.crt", false},
}

// issuerFiles are the issuer's keys that name a mounted file, and issuerEnv is its closed environment.
var (
	issuerFiles = map[string]string{"NATS_TLS_CA": "/etc/nats-tls/ca.crt", //nolint:gosec // G101: paths, not credentials
		"ISSUER_OPERATOR_SIGNING_KEY_FILE": "/state/issuer/operator-signing.nk",
		"ISSUER_SYSTEM_CREDS_FILE":         "/state/issuer/system.creds", "ISSUER_AGENT_SIGNING_KEY_FILE": "/run/issuer/agent-signer.nk",
		"ISSUER_SHARED_SECRET_FILE": "/run/secrets/issuer_shared_secret", "ISSUER_STATE_DIR": "/state"}
	issuerEnv = append(slices.Sorted(maps.Keys(issuerFiles)), "COMPOSE_PROFILES", "ENROLLMENT_TOKEN_TTL", "ISSUER_HTTP_ADDR", "LOG_LEVEL", "NATS_URL")
)

// issuerServiceViolations is the issuer's compose contract (spec L2-M5-B11 §6.9; the milestone's rule: operator.nk
// and ca.key enter no container). The issuer runs the backend's image as /issuer, never pulled, as a numeric user that is
// not root, with a read-only root and CPU and memory bounds; it alone has a restart policy (D6). It joins only the
// network issuer, which is internal and which only nats, the backend and the issuer join; it publishes no port and
// nothing depends on it, nor it on anything (D14). It binds issuerMounts and nothing else, and its environment is closed.
// Its shared secret reaches the backend besides itself and nobody else. The state's reach over all services is
// stateMountViolations'. Sorted, each finding prefixed "<service> ".
func issuerServiceViolations(services map[string]composeService, networks map[string]composeNetwork) []string {
	const name, secret = "issuer", "/secrets/issuer_shared_secret"
	s, ok := services[name]
	if !ok {
		return []string{name + " is absent from the render"}
	}
	var found []string
	add := func(svc, format string, args ...any) { found = append(found, svc+" "+fmt.Sprintf(format, args...)) }
	env := func(svc composeService, key string) string {
		if v := svc.Environment[key]; v != nil {
			return *v
		}
		return ""
	}
	if backend := services["backend"].Image; s.Image == "" || s.Image != backend || s.PullPolicy != "never" {
		add(name, "image %q with pull_policy %q, want the backend's %q, never pulled", s.Image, s.PullPolicy, backend)
	}
	if !slices.Equal(s.Entrypoint, []string{"/issuer"}) || len(s.Command) != 0 {
		add(name, "entrypoint %q and command %q, want [/issuer] alone", s.Entrypoint, s.Command)
	}
	if len(s.Profiles) != 0 {
		add(name, "profiles %q, want none: it runs in every stack", s.Profiles)
	}
	if !regexp.MustCompile(`^[1-9][0-9]*:[1-9][0-9]*$`).MatchString(s.User) {
		add(name, "user %q, want ISSUER_USER's <uid>:<gid>, never root (D15)", s.User)
	}
	if !s.ReadOnly {
		add(name, "read_only is false; the root filesystem is read-only")
	}
	if s.Cpus <= 0 {
		add(name, "cpus %v, want above 0 (invariant 5)", s.Cpus)
	}
	if n, err := strconv.ParseInt(s.MemLimit, 10, 64); err != nil || n <= 0 {
		add(name, "mem_limit %q, want a byte count above 0 (invariant 5)", s.MemLimit)
	}
	if len(s.Healthcheck.Test) == 0 || s.Healthcheck.Test[0] != "CMD" {
		add(name, "healthcheck test %q is not exec form; the image has no shell", s.Healthcheck.Test)
	}
	if len(s.Ports)+len(s.Expose) != 0 {
		add(name, "publishes or exposes %d port(s), want none", len(s.Ports)+len(s.Expose))
	}
	if len(s.DependsOn) != 0 {
		add(name, "depends_on %q, want nothing (D14)", slices.Sorted(maps.Keys(s.DependsOn)))
	}
	if nets := slices.Sorted(maps.Keys(s.Networks)); !slices.Equal(nets, []string{name}) {
		add(name, "networks %q, want exactly [issuer]", nets)
	}
	if !networks[name].Internal {
		add(name, "network is not internal: true")
	}

	for _, key := range slices.Sorted(maps.Keys(s.Environment)) {
		if !slices.Contains(issuerEnv, key) {
			add(name, "environment key %s: outside the closed set %q", key, issuerEnv)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(issuerFiles)) {
		if got := env(s, key); got != issuerFiles[key] {
			add(name, "%s %q, want %s, where its bind lands", key, got, issuerFiles[key])
		}
	}
	if got := env(s, "NATS_URL"); got != "tls://nats:4222" {
		add(name, "NATS_URL %q, want exactly tls://nats:4222", got)
	}

	base := ""
	for _, v := range s.Volumes {
		if v.Target == issuerMounts[0].target {
			base = strings.TrimSuffix(normPath(v.Source), "/"+issuerMounts[0].rel)
		}
	}
	landed := map[string]int{}
	for _, v := range s.Volumes {
		src := normPath(v.Source)
		if parts := strings.Split(src, "/"); strings.HasSuffix(src, ".creds") || slices.Contains(parts, "creds") || parts[len(parts)-1] == "operator" ||
			strings.HasSuffix(src, "operator.nk") || strings.HasSuffix(src, "ca.key") {
			add(name, "mounts the secret %s at %s, which no container may hold", v.Source, v.Target)
			continue
		}
		i := slices.IndexFunc(issuerMounts, func(m issuerMount) bool {
			return v.Type == "bind" && src == base+"/"+m.rel && v.Target == m.target && v.ReadOnly != m.writable
		})
		if i < 0 {
			add(name, "mounts %s at %s, type %q, read_only %v: not one of its seven binds", v.Source, v.Target, v.Type, v.ReadOnly)
			continue
		}
		landed[issuerMounts[i].rel]++
	}
	for _, m := range issuerMounts {
		if landed[m.rel] != 1 {
			add(name, "binds <state>/%s at %s %d times as it should be, want once", m.rel, m.target, landed[m.rel])
		}
	}

	backend := services["backend"]
	if u := env(backend, "ISSUER_URL"); u != "http://issuer:8083" {
		add("backend", "ISSUER_URL %q, want http://issuer:8083", u)
	}
	for _, other := range slices.Sorted(maps.Keys(services)) {
		svc := services[other]
		_, joins := svc.Networks[name]
		if want := other == "nats" || other == "backend" || other == name; joins != want {
			add(other, "joins the issuer network: %v; exactly nats, backend and issuer do (D16)", joins)
		}
		if want := map[bool]string{true: "unless-stopped"}[other == name]; svc.Restart != want {
			add(other, "restart %q, want %q: the issuer alone has a restart policy (D6)", svc.Restart, want)
		}
		if _, waits := svc.DependsOn[name]; waits {
			add(other, "depends_on issuer; its absence must never stop another service (D14)")
		}
		target := ""
		for _, v := range svc.Volumes {
			if strings.HasSuffix(normPath(v.Source), secret) {
				target = v.Target
			}
		}
		if other != name && other != "backend" && target != "" {
			add(other, "binds the issuer's shared secret, which only the backend and the issuer hold")
		}
		if other == "backend" && (target == "" || env(svc, "ISSUER_SHARED_SECRET_FILE") != target) {
			add(other, "ISSUER_SHARED_SECRET_FILE %q is not the target %q of its own bind of the secret", env(svc, "ISSUER_SHARED_SECRET_FILE"), target)
		}
	}
	slices.Sort(found)
	return found
}

// validIssuer is the issuer as the contract wants it, over the state directory base.
func validIssuer(base string) composeService {
	no, value := false, func(v string) *string { return &v }
	s := composeService{Image: "backend-image", PullPolicy: "never", Entrypoint: []string{"/issuer"}, User: "65532:65532", ReadOnly: true,
		Restart: "unless-stopped", Cpus: 1, MemLimit: "268435456", Networks: map[string]json.RawMessage{"issuer": nil},
		Environment: map[string]*string{"NATS_URL": value("tls://nats:4222"), "COMPOSE_PROFILES": value(""), "LOG_LEVEL": value("info")}}
	s.Healthcheck.Test = []string{"CMD", "/issuer", "healthcheck"}
	for key, file := range issuerFiles {
		s.Environment[key] = value(file)
	}
	for _, m := range issuerMounts {
		s.Volumes = append(s.Volumes, composeVolume{Type: "bind", Source: base + "/" + m.rel, Target: m.target, ReadOnly: !m.writable,
			Bind: &composeBind{CreateHostPath: &no}})
	}
	return s
}

// T10 (spec L2-M5-B11 AC1, AC2) is the one control for issuerServiceViolations and for the issuer's exceptions in
// stateMountViolations: a synthetic stack passes both, then each group of plants is found as exactly its findings.
// No Docker is needed.
func TestIssuerServiceViolationsFires(t *testing.T) {
	const base = "/state-dir"
	no, value := false, func(v string) *string { return &v }
	bind := func(rel, target string) composeVolume {
		return composeVolume{Type: "bind", Source: base + "/" + rel, Target: target, ReadOnly: true, Bind: &composeBind{CreateHostPath: &no}}
	}
	nets := func(names ...string) map[string]json.RawMessage {
		m := map[string]json.RawMessage{}
		for _, n := range names {
			m[n] = nil
		}
		return m
	}
	stack := func() (map[string]composeService, map[string]composeNetwork) {
		return map[string]composeService{
			"issuer": validIssuer(base),
			"nats": {Networks: nets("default", "issuer"), Volumes: []composeVolume{bind("pki/server.crt", "/c"), bind("pki/server.key", "/k"),
				bind("nats/operator.conf", "/o")}},
			"backend": {Image: "backend-image", Networks: nets("default", "issuer"), Environment: map[string]*string{
				"ISSUER_URL": value("http://issuer:8083"), "ISSUER_SHARED_SECRET_FILE": value("/s")},
				Volumes: []composeVolume{bind("secrets/issuer_shared_secret", "/s")}},
			"web": {Networks: nets("default")},
		}, map[string]composeNetwork{"issuer": {Internal: true}}
	}
	check := func(services map[string]composeService, networks map[string]composeNetwork) []string {
		return slices.Concat(issuerServiceViolations(services, networks), stateMountViolations(services, base))
	}
	if found := check(stack()); len(found) != 0 {
		t.Fatalf("the valid synthetic stack has findings %q", found)
	}
	type services = map[string]composeService
	edit := func(s services, name string, f func(*composeService)) {
		svc := s[name]
		f(&svc)
		s[name] = svc
	}
	mount := func(c *composeService, target string) *composeVolume {
		return &c.Volumes[slices.IndexFunc(c.Volumes, func(v composeVolume) bool { return v.Target == target })]
	}
	for _, r := range []struct {
		name   string
		want   [][2]string // each finding: its service prefix and a fragment
		mutate func(s services, n map[string]composeNetwork)
	}{
		{"mounts", [][2]string{
			{"issuer", "mounts the secret /state-dir/operator at"}, {"issuer", `binds "<state>/operator" from`},
			{"issuer", "mounts the secret /state-dir/pki/ca.key at"}, {"issuer", `binds "<state>/pki/ca.key" from`},
			{"issuer", "mounts the secret /state-dir/creds/agent-host_03.creds at"}, {"issuer", `binds "<state>/creds/agent-host_03.creds" from`},
			{"issuer", "mounts /state-dir/issuer at /state/issuer"}, {"issuer", "binds <state>/issuer at /state/issuer 0 times"},
			{"issuer", "mounts <state>/issuer as"},
			{"issuer", "mounts /state-dir/shared at /state/shared"}, {"issuer", "binds <state>/shared at /state/shared 0 times"},
			{"issuer", "mounts <state>/shared as"},
			{"issuer", "mounts /state-dir/operator/agent-signer.nk at /elsewhere"}, {"issuer", "binds <state>/operator/agent-signer.nk at /run/issuer/agent-signer.nk 0 times"},
		}, func(s services, _ map[string]composeNetwork) {
			edit(s, "issuer", func(c *composeService) {
				mount(c, "/state/issuer").ReadOnly, mount(c, "/state/shared").ReadOnly = false, true
				mount(c, "/run/issuer/agent-signer.nk").Target = "/elsewhere"
				c.Volumes = append(c.Volumes, bind("operator", "/x"), bind("pki/ca.key", "/y"), bind("creds/agent-host_03.creds", "/z"))
			})
		}},
		{"exposure", [][2]string{
			{"issuer", "publishes or exposes 1 port(s)"}, {"issuer", `networks ["default" "issuer"]`}, {"issuer", "network is not internal"},
			{"web", "joins the issuer network: true"}, {"web", "binds the issuer's shared secret"}, {"web", `binds "<state>/secrets/issuer_shared_secret" from`},
		}, func(s services, n map[string]composeNetwork) {
			edit(s, "issuer", func(c *composeService) {
				c.Ports, c.Networks = []composePort{{HostIP: "127.0.0.1", Target: 8083, Published: "8083"}}, nets("default", "issuer")
			})
			edit(s, "web", func(c *composeService) {
				c.Networks, c.Volumes = nets("default", "issuer"), []composeVolume{bind("secrets/issuer_shared_secret", "/s")}
			})
			n["issuer"] = composeNetwork{}
		}},
		{"runtime", [][2]string{
			{"issuer", "read_only is false"}, {"issuer", `restart ""`}, {"issuer", "environment key NATS_CREDS_FILE: outside the closed set"},
			{"backend", `restart "always"`}, {"backend", "depends_on issuer"},
		}, func(s services, _ map[string]composeNetwork) {
			edit(s, "issuer", func(c *composeService) {
				c.ReadOnly, c.Restart, c.Environment["NATS_CREDS_FILE"] = false, "", value("/x")
			})
			edit(s, "backend", func(c *composeService) {
				c.Restart, c.DependsOn = "always", map[string]composeDependency{"issuer": {Condition: "service_healthy"}}
			})
		}},
	} {
		t.Run(r.name, func(t *testing.T) {
			s, n := stack()
			r.mutate(s, n)
			found := check(s, n)
			for _, w := range r.want {
				if !slices.ContainsFunc(found, func(f string) bool { return strings.HasPrefix(f, w[0]+" ") && strings.Contains(f, w[1]) }) {
					t.Errorf("findings %q lack one naming %s with %q", found, w[0], w[1])
				}
			}
			if len(found) != len(r.want) {
				t.Errorf("%d findings %q, want exactly %d", len(found), found, len(r.want))
			}
		})
	}
}

func TestComposeStackContract(t *testing.T) {
	services, networks := composeRender(t)

	// T1 (L1-M1-I07 AC2; invariant 1, amended): "agent" means every agent service (the name is
	// cited by docs, spec D10). Fewer than two agent services would leave the iteration vacuous.
	t.Run("docker_socket_only_in_agent", func(t *testing.T) {
		if hosts := agentHosts(services); len(hosts) < 2 {
			t.Errorf("the all-profiles model renders agent services %v; want agent and agent_02 at least", hosts)
		}
		for _, finding := range socketMountViolations(services) {
			t.Error(finding)
		}
	})

	t.Run("secrets_reach_only_their_consumer", func(t *testing.T) {
		for key, want := range secretConsumers {
			if got := secretReach(services, sentinel(key)); !slices.Equal(got, want) {
				t.Errorf("%s reaches services %q through environment or build.args, want exactly %q (spec D5)", key, got, want)
			}
		}
	})

	// T8 (MVP-M5-I04 AC1, AC4; L1-M1-I06 D11): with .env.example as written, exactly today's five
	// loopback ports, the loopback browser URL, and an origin list that still covers config.json's.
	t.Run("published_ports_follow_the_exposure_policy", func(t *testing.T) {
		for _, finding := range slices.Concat(publishedPortViolations(services, "127.0.0.1", "127.0.0.1", "8443"),
			browserAddressViolations(services, "127.0.0.1", centrifugoFileOrigins(t))) {
			t.Error(finding)
		}
	})

	// T10 (MVP-M1-A01 D14, D15), broadened by L1-M1-I07 T2 (D9, D10): loopback ports are allowed
	// elsewhere, but no agent service has one; agent_<n> shares agent's image and environment and
	// never its HOST_ID.
	t.Run("agent_publishes_no_port", func(t *testing.T) {
		if _, ok := services["agent"]; !ok {
			t.Fatal("the compose file has no agent service")
		}
		for _, finding := range agentServiceViolations(services) {
			t.Error(finding)
		}
	})

	// T7 (MVP-M1-B01 D2): compose health is the shell-less liveness exec, never readiness, which
	// would deadlock `make up --wait` before the streams are provisioned.
	t.Run("backend_service_contract", func(t *testing.T) {
		backend, ok := services["backend"]
		if !ok {
			t.Fatal("the compose file has no backend service")
		}
		if want := []string{"CMD", "/backend", "healthcheck"}; !slices.Equal(backend.Healthcheck.Test, want) {
			t.Errorf("backend healthcheck test %q, want %q", backend.Healthcheck.Test, want)
		}
		if got := backend.DependsOn["nats"].Condition; got != "service_healthy" {
			t.Errorf("backend depends_on.nats.condition %q, want service_healthy", got)
		}
		// MVP-M1-B03 D4, L1-M1-X04 D14: the backend reads hostctl's registry through a read-only
		// bind of the registry/ directory, never the committed seed.
		file, mounted := backend.Environment["BACKEND_PERSISTENCE_FILE"], false
		for _, v := range backend.Volumes {
			if v.Type == "bind" && v.ReadOnly && file != nil && *file == v.Target+"/persistence.json" &&
				strings.HasSuffix(filepath.ToSlash(v.Source), "/registry") {
				mounted = true
			}
		}
		if !mounted {
			t.Errorf("backend BACKEND_PERSISTENCE_FILE is not persistence.json in a read-only bind of <HOSTCTL_STATE_DIR>/registry; volumes %+v", backend.Volumes)
		}
		// L1-M7-B21 D12: the MCP token store sits on the backend's own writable named volume.
		for _, f := range tokenVolumeViolations(services) {
			t.Error(f)
		}
	})

	// T1 (MVP-M4-W12 D19): the generic subtests above would pass vacuously without web.
	t.Run("web_service_contract", func(t *testing.T) {
		web, ok := services["web"]
		if !ok {
			t.Fatal("the compose file has no web service")
		}
		for _, finding := range webServiceViolations(web, slices.Sorted(maps.Keys(services))) {
			t.Error(finding)
		}
	})

	// X03 T3, X04 T6 (L1-M1-X03 AC3, L1-M1-X04 AC6; invariant 2): the state directory reaches
	// each service only through the single read-only, non-creating binds stateMountViolations
	// allows. A pki/, creds/ or state-directory mount would expose ca.key or another identity's
	// .creds and still run green live, so only a render can catch it.
	t.Run("state_dir_mounts", func(t *testing.T) {
		state := t.TempDir()
		services, networks := composeRender(t, "HOSTCTL_STATE_DIR="+state, "COMPOSE_PROFILES=multihost,sre", "ISSUER_USER=1234:5678")
		for _, finding := range slices.Concat(stateMountViolations(services, state), issuerServiceViolations(services, networks)) {
			t.Error(finding)
		}
		// L2-M5-B11 D3, D15: the profiles compose runs and the user make up passes reach the issuer.
		if p := services["issuer"].Environment["COMPOSE_PROFILES"]; p == nil || *p != "multihost,sre" || services["issuer"].User != "1234:5678" {
			t.Errorf("the issuer renders COMPOSE_PROFILES %v and user %q, want the environment's multihost,sre and 1234:5678", p, services["issuer"].User)
		}
		for name, want := range map[string][]string{
			"nats":     {"nats/operator.conf", "pki/server.crt", "pki/server.key"},
			"agent":    {"creds/agent-host_01.creds", "pki/ca.crt"},
			"agent_02": {"creds/agent-host_02.creds", "pki/ca.crt"}, // L1-M1-I07 T3
			"backend": {"creds/backend.creds", "install", "pki/ca.crt", "pki/enroll.crt", "pki/enroll.key", "pki/server.crt", "registry",
				"secrets/issuer_shared_secret", "secrets/logstore_delete_key", "secrets/logstore_password",
				"secrets/metricstore_delete_key", "secrets/metricstore_password"}, // L1-M9-B26, B28; L2-M2-B05 E5; L2-M5-B11, B12
			"archiver":           {"creds/archiver.creds", "pki/ca.crt", "secrets/logstore_password"},                                                // L1-M8-I12 §6.5
			"logstore":           {"secrets/logstore_delete_key", "secrets/logstore_password"},                                                       // L1-M9-B28 D4
			"metricstore":        {"secrets/metricstore_delete_key", "secrets/metricstore_password"},                                                 // L2-M1-I01 D9
			"metricstore_rollup": {"secrets/metricstore_delete_key", "secrets/metricstore_password"},                                                 // L2-M1-I01 D9
			"metrics-writer":     {"creds/metrics-writer.creds", "pki/ca.crt", "secrets/metricstore_delete_key", "secrets/metricstore_password"},     // D9
			"web":                {"secrets/sre_agent_shared_secret"},                                                                                // L2-M3-W04 D6
			"issuer":             {"issuer", "nats", "operator/agent-signer.nk", "pki/ca.crt", "registry", "secrets/issuer_shared_secret", "shared"}, // L2-M5-B11 §6.1
		} {
			if got := stateBinds(services[name], state); !slices.Equal(got, want) {
				t.Errorf("%s binds %q from the state directory, want exactly %q", name, got, want)
			}
		}
	})

	// T3 (L1-M8-I12 AC2): the archive's services as rendered; the image and query-limit pins (D-343)
	// are read as text because internal/ cannot be imported from here.
	t.Run("archive_services", func(t *testing.T) {
		m := regexp.MustCompile(`(?m)^const Image = "([^"]+)"`).FindStringSubmatch(
			readRepoFile(t, "apps/backend/internal/logstore/logstoretest/logstoretest.go"))
		if m == nil {
			t.Fatal("logstoretest.go declares no const Image")
		}
		l := regexp.MustCompile(`(?m)^const MaxQueryLen = ([0-9]+)`).FindStringSubmatch(
			readRepoFile(t, "apps/backend/internal/logstore/logstoretest/limits.go"))
		if l == nil {
			t.Fatal("limits.go declares no const MaxQueryLen")
		}
		for _, finding := range archiveServiceViolations(services, networks, m[1], l[1]) {
			t.Error(finding)
		}
	})

	// T3 (L2-M1-I01 AC2): the metrics history's services as rendered with every profile, so the
	// profile-gated metrics-writer is checked too (D1); the pin is read as text, as above.
	t.Run("metric_stores", func(t *testing.T) {
		m := regexp.MustCompile(`(?m)^const Image = "([^"]+)"`).FindStringSubmatch(
			readRepoFile(t, "apps/backend/internal/metricstore/metricstoretest/metricstoretest.go"))
		if m == nil {
			t.Fatal("metricstoretest.go declares no const Image")
		}
		for _, finding := range metricstoreServiceViolations(services, networks, m[1]) {
			t.Error(finding)
		}
	})

	// T1 (L2-M3-I02 AC2; invariants 1, 2, 5, 6, 14): sre-agent as rendered with every profile.
	t.Run("sre_agent", func(t *testing.T) {
		for _, finding := range sreAgentServiceViolations(services) {
			t.Error(finding)
		}
	})
}

// normPath is a bind source in comparable form: slashes, and lower case on Windows.
func normPath(p string) string {
	if p = filepath.ToSlash(p); runtime.GOOS == "windows" {
		p = strings.ToLower(p)
	}
	return p
}

// stateBinds is the sorted list of svc's bind sources under base, relative to it.
func stateBinds(svc composeService, base string) []string {
	base = normPath(base)
	var rels []string
	for _, v := range svc.Volumes {
		if src := normPath(v.Source); src == base || strings.HasPrefix(src, base+"/") {
			rels = append(rels, strings.TrimPrefix(strings.TrimPrefix(src, base), "/"))
		}
	}
	slices.Sort(rels)
	return rels
}

// stateMountViolations reports every bind whose source is under base (the rendered
// HOSTCTL_STATE_DIR) and is not allowed for its service, plus each missing required bind (spec
// L1-M1-X03 T3; L1-M1-X04 §6.10, AC6). The dev PKI goes to its consumers, the include to nats,
// each .creds to its own identity's service only (the agent's is named by its HOST_ID), the
// registry/ directory to the backend, the store password to logstore, archiver (L1-M8-I12 D4) and
// backend (L1-M9-B26), and the store's delete key to logstore and backend only (L1-M9-B28 D4); the
// metric stores' password and delete key to metricstore, metricstore_rollup, metrics-writer and
// backend only, and metrics-writer.creds to metrics-writer only (L2-M1-I01 D9); the issuer's shared
// secret to backend and issuer only; the enrollment listener's certificate and key to backend only, which also
// gets the public server.crt, while server.key stays nats' alone (L2-M5-B12 §6.6), and install/ goes to backend only (L2-M5-I09 §6.7). The service issuer alone has two exceptions (L2-M5-B11 D12): shared/,
// nats/ and registry/ are its directories and writable, since it changes them, while issuer/ and its single
// files, operator/agent-signer.nk among them, stay read-only; and its NATS credential is issuer/system.creds,
// so it may bind no creds/ path. provisioner.creds, operator/, operator.nk, ca.key and every other directory
// reach none.
func stateMountViolations(services map[string]composeService, base string) []string {
	base = normPath(base)
	var found []string
	for _, name := range slices.Sorted(maps.Keys(services)) {
		svc := services[name]
		env := func(key string) string {
			if v := svc.Environment[key]; v != nil {
				return *v
			}
			return ""
		}
		_, client := svc.Environment["NATS_URL"]
		allowed := map[string]bool{
			"pki/ca.crt": client, "pki/server.crt": name == "nats" || name == "backend", "pki/server.key": name == "nats",
			"pki/enroll.crt": name == "backend", "pki/enroll.key": name == "backend", // L2-M5-B12 §6.6
			"install":            name == "backend", // L2-M5-I09 §6.7
			"nats/operator.conf": name == "nats", "creds/backend.creds": name == "backend", "registry": name == "backend",
			"creds/archiver.creds":        name == "archiver",                                            // L1-M8-I12 §6.5 (I11 H3)
			"secrets/logstore_password":   name == "logstore" || name == "archiver" || name == "backend", // D4, D5; L1-M9-B26
			"secrets/logstore_delete_key": name == "logstore" || name == "backend",                       // L1-M9-B28 D4
			"creds/metrics-writer.creds":  name == "metrics-writer",                                      // L2-M1-I01 D9 (P01 H2)
			"secrets/metricstore_password": name == "metricstore" || name == "metricstore_rollup" || name == "metrics-writer" ||
				name == "backend", // L2-M1-I01 D9
			"secrets/metricstore_delete_key": name == "metricstore" || name == "metricstore_rollup" || name == "metrics-writer" ||
				name == "backend", // L2-M1-I01 D9
			// The gRPC shared secret: its readers are named where it is minted; web's bind is L2-M3-W04's (L2-M3-S08 D3).
			"secrets/sre_agent_shared_secret": name == "sre-agent" || name == "web",
			"secrets/issuer_shared_secret":    name == "issuer" || name == "backend", // L2-M5-B11 §6.1
			"operator/agent-signer.nk":        name == "issuer", "issuer": name == "issuer",
			"shared": name == "issuer", "nats": name == "issuer",
		}
		allowed["registry"] = allowed["registry"] || name == "issuer"
		writable := map[string]bool{"shared": name == "issuer", "nats": name == "issuer", "registry": name == "issuer"}
		if host := env("HOST_ID"); host != "" {
			allowed["creds/agent-"+host+".creds"] = true
		}
		targets := map[string]string{}
		var credsTargets []string
		for _, v := range svc.Volumes {
			src := normPath(v.Source)
			if src != base && !strings.HasPrefix(src, base+"/") {
				continue
			}
			rel := strings.TrimPrefix(strings.TrimPrefix(src, base), "/")
			if !allowed[rel] {
				found = append(found, fmt.Sprintf("%s binds %q from the state directory, which only its owner may take (D-88; X04 AC6)", name, "<state>/"+rel))
				continue
			}
			if noCreate := v.Bind != nil && v.Bind.CreateHostPath != nil && !*v.Bind.CreateHostPath; v.Type != "bind" || v.ReadOnly == writable[rel] || !noCreate {
				want := "read-only"
				if writable[rel] {
					want = "writable"
				}
				found = append(found, fmt.Sprintf("%s mounts <state>/%s as type %q, read_only %v, create_host_path false %v; want a %s bind that never creates its source (X03 D10)",
					name, rel, v.Type, v.ReadOnly, noCreate, want))
			}
			targets[rel] = v.Target
			if strings.HasPrefix(rel, "creds/") {
				credsTargets = append(credsTargets, v.Target)
			}
		}
		if client && (targets["pki/ca.crt"] == "" || env("NATS_TLS_CA") != targets["pki/ca.crt"]) {
			found = append(found, fmt.Sprintf("%s has a NATS_URL, but its NATS_TLS_CA is not the target of its <state>/pki/ca.crt bind", name))
		}
		if name == "issuer" { // D12: its own system-account user, in the directory it mounts; never a creds/ file
			if file := env("ISSUER_SYSTEM_CREDS_FILE"); targets["issuer"] == "" || file != targets["issuer"]+"/system.creds" {
				found = append(found, fmt.Sprintf("issuer ISSUER_SYSTEM_CREDS_FILE %q is not system.creds in its <state>/issuer bind", file))
			}
		} else if client && (len(credsTargets) != 1 || env("NATS_CREDS_FILE") != credsTargets[0]) {
			found = append(found, fmt.Sprintf("%s has a NATS_URL and %d <state>/creds/*.creds binds; want exactly one, its own, at NATS_CREDS_FILE %q",
				name, len(credsTargets), env("NATS_CREDS_FILE")))
		}
		if name == "nats" {
			for _, rel := range []string{"pki/server.crt", "pki/server.key", "nats/operator.conf"} {
				if targets[rel] == "" {
					found = append(found, "nats lacks its <state>/"+rel+" bind")
				}
			}
		}
		if file := env("BACKEND_PERSISTENCE_FILE"); file != "" && (targets["registry"] == "" || file != targets["registry"]+"/persistence.json") {
			found = append(found, fmt.Sprintf("%s BACKEND_PERSISTENCE_FILE %q is not persistence.json in its <state>/registry bind", name, file))
		}
	}
	return found
}

// TestStateMountViolationsFires is the one control for the allow-list X04 builds (spec
// L1-M1-X04 T7, AC6): on a synthetic stack that passes, each misroute yields a finding naming
// the service and the bind. No Docker is needed.
func TestStateMountViolationsFires(t *testing.T) {
	const base = "/state"
	bind := func(rel, target string) composeVolume {
		no := false
		return composeVolume{Type: "bind", Source: base + "/" + rel, Target: target, ReadOnly: true, Bind: &composeBind{CreateHostPath: &no}}
	}
	env := func(kv ...string) map[string]*string {
		m := map[string]*string{}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = &kv[i+1]
		}
		return m
	}
	stack := func() map[string]composeService {
		return map[string]composeService{
			"nats": {Volumes: []composeVolume{bind("pki/server.crt", "/c"), bind("pki/server.key", "/k"), bind("nats/operator.conf", "/o")}},
			"agent": {Environment: env("HOST_ID", "host_01", "NATS_URL", "tls://nats:4222", "NATS_TLS_CA", "/ca", "NATS_CREDS_FILE", "/a.creds"),
				Volumes: []composeVolume{bind("pki/ca.crt", "/ca"), bind("creds/agent-host_01.creds", "/a.creds")}},
			"backend": {Environment: env("NATS_URL", "tls://nats:4222", "NATS_TLS_CA", "/ca", "NATS_CREDS_FILE", "/b.creds",
				"BACKEND_PERSISTENCE_FILE", "/r/persistence.json"),
				Volumes: []composeVolume{bind("pki/ca.crt", "/ca"), bind("creds/backend.creds", "/b.creds"), bind("registry", "/r")}},
			"issuer": validIssuer(base),
		}
	}
	if found := stateMountViolations(stack(), base); len(found) != 0 {
		t.Fatalf("the valid synthetic stack has findings %q", found)
	}
	for _, r := range []struct {
		name, service, bind string
		mutate              func(s map[string]composeService)
	}{
		{"agent_binds_backend_creds", "agent", "<state>/creds/backend.creds", func(s map[string]composeService) {
			a := s["agent"]
			a.Volumes = append(a.Volumes, bind("creds/backend.creds", "/x"))
			s["agent"] = a
		}},
		{"backend_binds_the_creds_directory", "backend", "<state>/creds", func(s map[string]composeService) {
			b := s["backend"]
			b.Volumes = append(b.Volumes, bind("creds", "/all"))
			s["backend"] = b
		}},
		{"client_without_creds", "agent", "<state>/creds/", func(s map[string]composeService) {
			a := s["agent"]
			a.Volumes = a.Volumes[:1]
			s["agent"] = a
		}},
		{"creds_of_another_host", "agent", "<state>/creds/agent-host_02.creds", func(s map[string]composeService) {
			a := s["agent"]
			a.Volumes[1] = bind("creds/agent-host_02.creds", "/a.creds")
			s["agent"] = a
		}},
		{"agent_binds_the_install_files", "agent", "<state>/install", func(s map[string]composeService) {
			a := s["agent"]
			a.Volumes = append(a.Volumes, bind("install", "/x"))
			s["agent"] = a
		}},
		{"agent_binds_the_enrollment_key", "agent", "<state>/pki/enroll.key", func(s map[string]composeService) {
			a := s["agent"]
			a.Volumes = append(a.Volumes, bind("pki/enroll.key", "/x"))
			s["agent"] = a
		}},
		{"backend_binds_the_nats_server_key", "backend", "<state>/pki/server.key", func(s map[string]composeService) {
			b := s["backend"]
			b.Volumes = append(b.Volumes, bind("pki/server.key", "/x"))
			s["backend"] = b
		}},
		{"provisioner_creds_mounted", "backend", "<state>/creds/provisioner.creds", func(s map[string]composeService) {
			b := s["backend"]
			b.Volumes = append(b.Volumes, bind("creds/provisioner.creds", "/p.creds"))
			s["backend"] = b
		}},
	} {
		s := stack()
		r.mutate(s)
		found := stateMountViolations(s, base)
		if !slices.ContainsFunc(found, func(f string) bool { return strings.HasPrefix(f, r.service+" ") && strings.Contains(f, r.bind) }) {
			t.Errorf("%s: findings %q, want one naming %s and %s", r.name, found, r.service, r.bind)
		}
	}
}

// tokenVolumeViolations checks the MCP token store's mount (spec L1-M7-B21 D11, D12): the
// backend's BACKEND_MCP_TOKEN_FILE is an absolute container path, its directory is the target of
// exactly one backend mount, that mount is a named volume, writable and never nocopy (so a new
// volume takes the image directory's nonroot owner), and no other service mounts that volume.
// stateMountViolations skips sources outside the state directory, so nothing else catches a bind
// or a tmpfs here.
func tokenVolumeViolations(services map[string]composeService) []string {
	backend := services["backend"]
	file := backend.Environment["BACKEND_MCP_TOKEN_FILE"]
	switch {
	case file == nil || *file == "":
		return []string{"backend BACKEND_MCP_TOKEN_FILE is unset"}
	case !path.IsAbs(*file):
		return []string{fmt.Sprintf("backend BACKEND_MCP_TOKEN_FILE %q is not an absolute path", *file)}
	}
	dir := path.Dir(*file)
	var mounts []composeVolume
	for _, v := range backend.Volumes {
		if path.Clean(v.Target) == dir {
			mounts = append(mounts, v)
		}
	}
	if len(mounts) != 1 {
		return []string{fmt.Sprintf("backend has %d mounts at %s, the BACKEND_MCP_TOKEN_FILE directory; want exactly one", len(mounts), dir)}
	}
	m := mounts[0]
	var found []string
	if m.Type != "volume" || m.Source == "" {
		found = append(found, fmt.Sprintf("backend mounts %s as type %q, source %q; want a named volume (D11)", dir, m.Type, m.Source))
	}
	if m.ReadOnly {
		found = append(found, fmt.Sprintf("backend mounts %s read_only; the token store writes it", dir))
	}
	if m.Volume != nil && m.Volume.NoCopy {
		found = append(found, fmt.Sprintf("backend mounts %s with volume.nocopy, so a new volume would not take the image directory's owner (D11)", dir))
	}
	if m.Source != "" {
		for _, name := range slices.Sorted(maps.Keys(services)) {
			for _, v := range services[name].Volumes {
				if name != "backend" && v.Source == m.Source {
					found = append(found, fmt.Sprintf("%s also mounts the MCP token volume %q, the backend's alone", name, m.Source))
				}
			}
		}
	}
	return found
}

// T11 (spec L1-M7-B21 AC6, D12) is the one control for tokenVolumeViolations: on a synthetic stack
// that passes, each violation yields a finding naming its rule. No Docker is needed.
func TestTokenVolumeViolations(t *testing.T) {
	stack := func() map[string]composeService {
		file := "/var/lib/backend/mcp-tokens/mcp-tokens.json"
		return map[string]composeService{
			"backend": {Environment: map[string]*string{"BACKEND_MCP_TOKEN_FILE": &file}, Volumes: []composeVolume{
				{Type: "volume", Source: "mcp-tokens", Target: "/var/lib/backend/mcp-tokens"},
				{Type: "bind", Source: "/state/registry", Target: "/etc/backend/registry", ReadOnly: true},
			}},
			"web": {Volumes: []composeVolume{{Type: "tmpfs", Target: "/tmp"}}},
		}
	}
	if found := tokenVolumeViolations(stack()); len(found) != 0 {
		t.Fatalf("the valid synthetic stack has findings %q", found)
	}
	backend := func(s map[string]composeService, edit func(b *composeService)) {
		b := s["backend"]
		edit(&b)
		s["backend"] = b
	}
	for _, r := range []struct {
		name, rule string
		mutate     func(s map[string]composeService)
	}{
		{"env_unset", "is unset", func(s map[string]composeService) {
			backend(s, func(b *composeService) { b.Environment = nil })
		}},
		{"relative_path", "not an absolute path", func(s map[string]composeService) {
			rel := "mcp-tokens/mcp-tokens.json"
			backend(s, func(b *composeService) { b.Environment = map[string]*string{"BACKEND_MCP_TOKEN_FILE": &rel} })
		}},
		{"a_bind", "want a named volume", func(s map[string]composeService) {
			backend(s, func(b *composeService) { b.Volumes[0].Type, b.Volumes[0].Source = "bind", "/state/mcp-tokens" })
		}},
		{"read_only", "read_only", func(s map[string]composeService) {
			backend(s, func(b *composeService) { b.Volumes[0].ReadOnly = true })
		}},
		{"nocopy", "volume.nocopy", func(s map[string]composeService) {
			backend(s, func(b *composeService) { b.Volumes[0].Volume = &composeVolumeOpts{NoCopy: true} })
		}},
		{"target_not_the_directory", "has 0 mounts", func(s map[string]composeService) {
			backend(s, func(b *composeService) { b.Volumes[0].Target = "/var/lib/backend" })
		}},
		{"two_mounts_at_the_directory", "has 2 mounts", func(s map[string]composeService) {
			backend(s, func(b *composeService) {
				b.Volumes = append(b.Volumes, composeVolume{Type: "tmpfs", Target: "/var/lib/backend/mcp-tokens/"})
			})
		}},
		{"web_mounts_the_volume", "web also mounts", func(s map[string]composeService) {
			w := s["web"]
			w.Volumes = append(w.Volumes, composeVolume{Type: "volume", Source: "mcp-tokens", Target: "/x"})
			s["web"] = w
		}},
	} {
		s := stack()
		r.mutate(s)
		if found := tokenVolumeViolations(s); !slices.ContainsFunc(found, func(f string) bool { return strings.Contains(f, r.rule) }) {
			t.Errorf("%s: findings %q, want one naming %q", r.name, found, r.rule)
		}
	}
}

// T4-T5 (L1-M1-I07 AC2, AC5): the default selection runs one agent, multihost adds agent_02 as
// host_02. A dropped profiles: key would put two agents in every default stack.
func TestComposeProfilesSelectAgents(t *testing.T) {
	for _, tc := range []struct {
		name, profiles string
		want           map[string]string
	}{
		{"default", "", map[string]string{"agent": "host_01"}},
		{"multihost", "multihost", map[string]string{"agent": "host_01", "agent_02": "host_02"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			services := composeModel(t, "COMPOSE_PROFILES="+tc.profiles)
			if got := agentHosts(services); !maps.Equal(got, tc.want) {
				t.Errorf("COMPOSE_PROFILES=%q renders agent services (service: HOST_ID) %v, want %v", tc.profiles, got, tc.want)
			}
			if a2, ok := services["agent_02"]; ok && !slices.Equal(a2.Profiles, []string{"multihost"}) {
				t.Errorf("agent_02 profiles %q, want [multihost]", a2.Profiles)
			}
		})
	}
}

// T7 (L2-M3-I02 AC1 leg 1, AC2): the default selection has no sre-agent, and sre adds exactly sre-agent to
// it. Relational, so a later default service does not churn it; a dropped profiles: key fails it.
func TestComposeSreProfileAddsOnlySreAgent(t *testing.T) {
	def := composeModel(t, "COMPOSE_PROFILES=")
	if _, ok := def["sre-agent"]; ok {
		t.Error("the default selection renders sre-agent; it runs only under the sre profile")
	}
	sre := composeModel(t, "COMPOSE_PROFILES=sre")
	want := append(slices.Collect(maps.Keys(def)), "sre-agent")
	slices.Sort(want)
	if got := slices.Sorted(maps.Keys(sre)); !slices.Equal(got, want) {
		t.Errorf("COMPOSE_PROFILES=sre renders %q, want the default %q plus sre-agent", got, slices.Sorted(maps.Keys(def)))
	}
	if got := sre["sre-agent"].Profiles; !slices.Equal(got, []string{"sre"}) {
		t.Errorf("sre-agent profiles %q, want [sre]", got)
	}
}

// T6-T10 (L1-M1-I07 AC2) are the one control for the two guards I07 builds: a synthetic stack
// passes both, then each plausible edit is caught as exactly one finding naming its service.
func TestAgentServiceGuardsFire(t *testing.T) {
	socket := composeVolume{Type: "bind", Source: "/var/run/docker.sock", Target: "/var/run/docker.sock"}
	agentService := func(host string) composeService {
		env := map[string]*string{}
		for k, v := range map[string]string{"HOST_ID": host, "NATS_URL": "tls://nats:4222", "NATS_TLS_CA": "/ca",
			"NATS_CREDS_FILE": "/agent-" + host + ".creds", "LOG_LEVEL": "info"} {
			env[k] = &v
		}
		return composeService{Image: "docker-observability-agent", Environment: env, Volumes: []composeVolume{socket}}
	}
	stack := func() map[string]composeService {
		agent, agent02 := agentService("host_01"), agentService("host_02")
		agent.Build.Context = "/repo"
		agent02.PullPolicy = "never"
		return map[string]composeService{"agent": agent, "agent_02": agent02, "backend": {}}
	}
	guards := func(s map[string]composeService) []string {
		return slices.Concat(socketMountViolations(s), agentServiceViolations(s))
	}
	if found := guards(stack()); len(found) != 0 {
		t.Fatalf("the valid synthetic stack has findings %q", found)
	}
	for _, r := range []struct {
		name, service string
		mutate        func(s map[string]composeService)
	}{
		{"backend_mounts_the_socket", "backend", func(s map[string]composeService) {
			s["backend"] = composeService{Volumes: []composeVolume{socket}}
		}},
		{"non_agent_name_mounts_the_socket", "agent-debug", func(s map[string]composeService) {
			s["agent-debug"] = composeService{Volumes: []composeVolume{socket}} // the pattern is exact, not a prefix
		}},
		{"duplicate_host_id", "agent_02", func(s map[string]composeService) {
			*s["agent_02"].Environment["HOST_ID"] = "host_01"
		}},
		{"agent_02_builds_its_own_image", "agent_02", func(s map[string]composeService) {
			a := s["agent_02"]
			a.Build.Context = "/repo"
			s["agent_02"] = a
		}},
		{"agent_02_env_drifts", "agent_02", func(s map[string]composeService) {
			*s["agent_02"].Environment["NATS_URL"] = "tls://elsewhere:4222"
		}},
	} {
		t.Run(r.name, func(t *testing.T) {
			s := stack()
			r.mutate(s)
			if found := guards(s); len(found) != 1 || !strings.HasPrefix(found[0], r.service+" ") {
				t.Errorf("findings %q, want exactly one naming %s", found, r.service)
			}
		})
	}
}

// T9 (MVP-M5-I04 AC1, AC2, AC4; L1-M1-I06 AC3): one key is enough. Only PUBLISH_ADDR changes; web
// and centrifugo move to it with both browser-facing addresses, while nats and both ports of
// the backend hold loopback. 192.0.2.10 is TEST-NET-1: `config` renders it without binding it.
func TestComposeStackPublishAddrMovesOnlyBrowserFacingPorts(t *testing.T) {
	services := composeModel(t, "PUBLISH_ADDR="+testNetAddr)
	web, ok := services["web"]
	if !ok {
		t.Fatal("the compose file has no web service")
	}
	for _, finding := range slices.Concat(publishedPortViolations(services, testNetAddr, "127.0.0.1", "8443"),
		browserAddressViolations(services, testNetAddr, centrifugoFileOrigins(t)),
		webServiceViolations(web, slices.Sorted(maps.Keys(services)))) {
		t.Error(finding)
	}
}

// T11 (L1-M1-I06 AC1, AC3; L2-M5-B12 T11): NATS_PUBLISH_ADDR moves nats and the enrollment listener alone, and
// unset or empty keeps both on loopback; 198.51.100.10 is TEST-NET-2, distinct from testNetAddr so crossed
// keys fail (D12). The backend is told the very address and port that are published: a difference would make
// the page show an address that does not answer.
func TestComposeStackNATSPublishAddr(t *testing.T) {
	for _, tc := range []struct{ name, addr, port, wantAddr, wantPort string }{
		{"set_moves_nats_and_the_enrollment_port", testNetNATSAddr, "9443", testNetNATSAddr, "9443"},
		{"empty_is_loopback", "", "", "127.0.0.1", "8443"}, // a missing `:-` renders host_ip "": every interface
	} {
		t.Run(tc.name, func(t *testing.T) {
			services := composeModel(t, "NATS_PUBLISH_ADDR="+tc.addr, "ENROLLMENT_PUBLISH_PORT="+tc.port)
			for _, finding := range slices.Concat(publishedPortViolations(services, "127.0.0.1", tc.wantAddr, tc.wantPort),
				browserAddressViolations(services, "127.0.0.1", centrifugoFileOrigins(t))) {
				t.Error(finding)
			}
			for key, want := range map[string]string{"NATS_PUBLISH_ADDR": tc.wantAddr, "ENROLLMENT_PUBLISH_PORT": tc.wantPort, "ENROLLMENT_ADDR": ":8443"} {
				if got := services["backend"].Environment[key]; got == nil || *got != want {
					t.Errorf("the backend's %s differs from the published entry's %s", key, want)
				}
			}
		})
	}
}

// testNetAddr stands in for a tailnet IP; RFC 5737 reserves it, so no real host owns it.
// testNetNATSAddr is the NATS_PUBLISH_ADDR stand-in, from another RFC 5737 block.
const (
	testNetAddr     = "192.0.2.10"
	testNetNATSAddr = "198.51.100.10"
)

// validStack is a synthetic stack that satisfies the exposure policy and the web contract with
// web and centrifugo on publishAddr and nats on natsAddr (spec MVP-M5-I04 D15; L1-M1-I06 §6.4).
// Every call returns fresh maps and slices.
func validStack(publishAddr, natsAddr string) map[string]composeService {
	str := func(s string) *string { return &s }
	port := func(hostIP string, target int) []composePort {
		return []composePort{{HostIP: hostIP, Target: target, Published: strconv.Itoa(target)}}
	}
	var web, centrifugo, nats, backend composeService
	web.Build.Args = map[string]*string{"NEXT_PUBLIC_ROADMAP_UI": str("off"), "WEB_VERSION": str("dev")}
	web.Environment = map[string]*string{
		"BACKEND_ORIGIN":               str("http://backend:8080"),
		"CENTRIFUGO_BROWSER_URL":       str("ws://" + publishAddr + ":8000/connection/websocket"),
		"BROWSER_LOG_BUFFER_MAX":       str("50000"),
		"SRE_AGENT_ADDR":               str(""),
		"SRE_AGENT_SHARED_SECRET_FILE": str(sreAgentSecretTarget),
	}
	no := false
	web.Volumes = []composeVolume{{Type: "bind", Source: "/state/secrets/sre_agent_shared_secret", Target: sreAgentSecretTarget,
		ReadOnly: true, Bind: &composeBind{CreateHostPath: &no}}}
	web.Ports = port(publishAddr, 3000)
	web.Healthcheck.Test = []string{"CMD", "/nodejs/bin/node", "-e", "probe"}
	web.DependsOn = map[string]composeDependency{"backend": {Condition: "service_healthy"}}
	centrifugo.Ports = port(publishAddr, 8000)
	nats.Ports = port(natsAddr, 4222)
	backend.Ports = append(port("127.0.0.1", 8080), port(natsAddr, 8443)...)
	return map[string]composeService{"web": web, "centrifugo": centrifugo, "nats": nats, "backend": backend, "agent": {}}
}

// T1-T6 (MVP-M5-I04 AC1, AC2; L1-M1-I06 AC3): the exposure policy with both keys off loopback on
// distinct addresses, then one row per plausible-looking edit, each producing exactly one finding.
func TestPublishedPortViolations(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   string // "" = no finding; otherwise the single finding names it
		mutate func(stack map[string]composeService)
	}{
		{name: "browser_facing_ports_on_one_non_loopback_addr_pass", mutate: func(map[string]composeService) {}},
		{name: "nats_following_publish_addr_is_a_finding", want: "nats", mutate: func(stack map[string]composeService) {
			stack["nats"].Ports[0].HostIP = testNetAddr // nats follows NATS_PUBLISH_ADDR only (L1_SCOPE §3.1.1, 🔶3)
		}},
		{name: "backend_following_publish_addr_is_a_finding", want: "backend", mutate: func(stack map[string]composeService) {
			stack["backend"].Ports[0].HostIP = testNetAddr
		}},
		{name: "enrollment_port_following_publish_addr", want: "backend", mutate: func(stack map[string]composeService) {
			stack["backend"].Ports[1].HostIP = testNetAddr
		}},
		{name: "api_port_on_the_nats_address", want: "backend", mutate: func(stack map[string]composeService) {
			stack["backend"].Ports[0].HostIP = testNetNATSAddr // remote hosts need the listener, never the API
		}},
		{name: "centrifugo_split_from_web_is_a_finding", want: "centrifugo", mutate: func(stack map[string]composeService) {
			stack["centrifugo"].Ports[0].HostIP = "127.0.0.1"
		}},
		{name: "web_on_every_interface_is_a_finding", want: "web", mutate: func(stack map[string]composeService) {
			stack["web"].Ports[0].HostIP = "" // the "3000:3000" slip
		}},
		{name: "nats_monitoring_port_is_a_finding", want: "8222", mutate: func(stack map[string]composeService) {
			nats := stack["nats"]
			nats.Ports = append(nats.Ports, composePort{HostIP: testNetNATSAddr, Target: 8222, Published: "8222"})
			stack["nats"] = nats
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := validStack(testNetAddr, testNetNATSAddr)
			tc.mutate(stack)
			got := publishedPortViolations(stack, testNetAddr, testNetNATSAddr, "8443")
			if tc.want == "" && len(got) != 0 {
				t.Errorf("the policy shape has findings %q", got)
			}
			if tc.want != "" && (len(got) != 1 || !strings.Contains(got[0], tc.want)) {
				t.Errorf("findings %q, want exactly one naming %s", got, tc.want)
			}
		})
	}
}

// T2-T6 (MVP-M4-W12 AC2) plus T7a-T7b (MVP-M5-I04 AC3): one row per plausible-looking edit that must
// still be caught, each tripping exactly one rule; the first row proves no rule fires on a correct service.
func TestWebServiceViolations(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   string // "" = no finding; otherwise the single finding names it
		mutate func(web *composeService)
	}{
		{name: "the_contract_shape_passes", mutate: func(*composeService) {}},
		{name: "an_extra_environment_key_is_a_finding", want: "SESSION_SIGNING_KEY", mutate: func(web *composeService) {
			web.Environment["SESSION_SIGNING_KEY"] = web.Environment["BROWSER_LOG_BUFFER_MAX"]
		}},
		{name: "backend_origin_on_loopback_is_a_finding", want: "BACKEND_ORIGIN", mutate: func(web *composeService) {
			v := "http://127.0.0.1:8080" // the .env.example value: inside the container that is web itself
			web.Environment["BACKEND_ORIGIN"] = &v
		}},
		{name: "in_network_browser_url_is_a_finding", want: "CENTRIFUGO_BROWSER_URL", mutate: func(web *composeService) {
			v := "ws://centrifugo:8000/connection/websocket"
			web.Environment["CENTRIFUGO_BROWSER_URL"] = &v
		}},
		{name: "roadmap_on_by_default_is_a_finding", want: "NEXT_PUBLIC_ROADMAP_UI", mutate: func(web *composeService) {
			v := "on"
			web.Build.Args["NEXT_PUBLIC_ROADMAP_UI"] = &v
		}},
		{name: "wss_browser_url_on_a_dns_name_passes", mutate: func(web *composeService) {
			v := "wss://obs.example.ts.net/connection/websocket" // behind a proxy on 443: no port 8000 to name (🔶8)
			web.Environment["CENTRIFUGO_BROWSER_URL"] = &v
		}},
		{name: "non_websocket_scheme_is_a_finding", want: "CENTRIFUGO_BROWSER_URL", mutate: func(web *composeService) {
			v := "https://" + testNetAddr + ":8000/connection/websocket"
			web.Environment["CENTRIFUGO_BROWSER_URL"] = &v
		}},
		// T14, T15 (L2-M3-W04 AC6): the SRE routes stay off by default, and the secret is web's only mount.
		{name: "sre_agent_addr_on_by_default_is_a_finding", want: "SRE_AGENT_ADDR", mutate: func(web *composeService) {
			v := "sre-agent:50051"
			web.Environment["SRE_AGENT_ADDR"] = &v
		}},
		{name: "a_second_web_volume_is_a_finding", want: "volume", mutate: func(web *composeService) {
			web.Volumes = append(web.Volumes, composeVolume{Type: "bind", Source: "/var/run/docker.sock", Target: "/var/run/docker.sock"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := validStack(testNetAddr, testNetNATSAddr)
			web := stack["web"]
			tc.mutate(&web)
			got := webServiceViolations(web, slices.Sorted(maps.Keys(stack)))
			if tc.want == "" && len(got) != 0 {
				t.Errorf("a valid web service has findings %q", got)
			}
			if tc.want != "" && (len(got) != 1 || !strings.Contains(got[0], tc.want)) {
				t.Errorf("findings %q, want exactly one naming %s", got, tc.want)
			}
		})
	}
}

// T7 (MVP-M4-W12 D18): a credential passed as a build argument is baked into an image layer.
func TestSecretReachScansBuildArgs(t *testing.T) {
	leaked := sentinel("SESSION_SIGNING_KEY")
	var web composeService
	web.Build.Args = map[string]*string{"X": &leaked}
	services := map[string]composeService{"web": web, "backend": {}}
	if got := secretReach(services, leaked); !slices.Equal(got, []string{"web"}) {
		t.Errorf("secretReach = %q, want [web]: the build.args scan is missing", got)
	}
}

// covers reports whether a NATS grant matches every subject that subject (itself possibly
// a wildcard) can match: `>` takes one or more tokens, `*` one token that is not `>`.
func covers(grant, subject string) bool {
	g, s := strings.Split(grant, "."), strings.Split(subject, ".")
	for i, tok := range g {
		if tok == ">" {
			return i == len(g)-1 && len(s) > i
		}
		if i >= len(s) || (tok == "*" && s[i] == ">") || (tok != "*" && tok != s[i]) {
			return false
		}
	}
	return len(g) == len(s)
}

func permitted(grants []string, subject string) bool {
	for _, g := range grants {
		if covers(g, subject) {
			return true
		}
	}
	return false
}

// TestNATSAllowListsHonourSubjectContract is the permissions.json <-> constructor role matrix
// (spec I02 D13, P04 H1; L1-M1-P02 §6.6, D7): the agent template rendered as agent-host_01 and
// agent-host_02, plus every plain user, checked for what each identity needs and must not do.
// The agent-grants-host-scoped gate owns the upper bound (host scope, no broad plain-user grant).
func TestNATSAllowListsHonourSubjectContract(t *testing.T) {
	const h1, h2 = "host_01", "host_02"
	cid := strings.Repeat("0123456789abcdef", 4)
	must := func(s string, err error) string {
		t.Helper()
		if err != nil {
			t.Fatalf("building a subject: %v", err)
		}
		return s
	}
	rpcs := func(host string) []string {
		var out []string
		for _, build := range []func(string) (string, error){
			subjects.AgentRPCHostInfo, subjects.AgentRPCContainersList, subjects.AgentRPCContainerGet,
			subjects.AgentRPCLogsStart, subjects.AgentRPCLogsRenew, subjects.AgentRPCLogsStop,
			subjects.AgentRPCStatsStart, subjects.AgentRPCStatsRenew, subjects.AgentRPCStatsStop,
			subjects.AgentRPCLogsTail, subjects.AgentRPCStatsWindow,
		} {
			out = append(out, must(build(host)))
		}
		return out
	}
	telemetry := func(host string) []string {
		return []string{
			must(subjects.TelemetryLogs(host, cid)), must(subjects.TelemetryStats(host, cid)),
			must(subjects.TelemetryEvents(host)), must(subjects.TelemetryStreamStatus(host, cid)),
			must(subjects.AgentHeartbeat(host)),
		}
	}
	// archive is an agent's two archive publishes (L1-M8-I11 D10): its batches and its own state key's direct get.
	archive := func(host string) []string {
		return []string{must(subjects.ArchiveLogs(host, cid)), must(subjects.ArchiveStateDirectGet(host))}
	}
	// The bucket-wide direct get (the backend's read, spec D3) and the bucket's stream info (what js.KeyValue sends).
	const stateGetAll, stateInfo = "$JS.API.DIRECT.GET.KV_OBS_ARCHIVE_STATE", "$JS.API.STREAM.INFO.KV_OBS_ARCHIVE_STATE"
	expect := func(t *testing.T, list string, grants, allow, deny []string) {
		t.Helper()
		for _, s := range allow {
			if !permitted(grants, s) {
				t.Errorf("%s does not permit %q; grants %q", list, s, grants)
			}
		}
		for _, s := range deny {
			if permitted(grants, s) {
				t.Errorf("%s permits %q, which it must deny; grants %q", list, s, grants)
			}
		}
	}
	file, err := natsgrants.Load(filepath.Join(repoRoot(t), natsgrants.Path))
	if err != nil {
		t.Fatal(err)
	}
	users := map[string]natsgrants.Grants{}
	for _, h := range []string{h1, h2} {
		if users["agent-"+h], err = file.RenderAgent(h); err != nil {
			t.Fatal(err)
		}
	}
	maps.Copy(users, file.Users)
	backend, provisioner := users["backend"], users["provisioner"]
	var committedAdmin, streamDestroy []string
	for _, def := range streamDefinitions(t) {
		for _, op := range []string{"INFO", "CREATE", "UPDATE"} {
			committedAdmin = append(committedAdmin, "$JS.API.STREAM."+op+"."+def.Name)
		}
		streamDestroy = append(streamDestroy, "$JS.API.STREAM.DELETE."+def.Name, "$JS.API.STREAM.PURGE."+def.Name,
			"$JS.API.STREAM.MSG.DELETE."+def.Name)
	}
	jetStream := []string{
		"$JS.API.INFO", "$JS.API.STREAM.INFO.OBS_LOGS", "$JS.API.STREAM.INFO.OBS_EVENTS",
		"$JS.API.STREAM.INFO.OBS_ARCHIVE", // the admin Archive status card's fill (L1-M9-W21 D3)
		"$JS.API.STREAM.INFO.OBS_METRICS", // the admin Metrics status card's fill (L2-M2-B05 D13, E5)
		"$JS.API.CONSUMER.CREATE.OBS_LOGS.backend-realtime-logs",
		"$JS.API.CONSUMER.DURABLE.CREATE.OBS_LOGS.backend-realtime-logs",
		"$JS.API.CONSUMER.INFO.OBS_LOGS.backend-realtime-logs",
		"$JS.API.CONSUMER.MSG.NEXT.OBS_LOGS.backend-realtime-logs",
		"$JS.ACK.OBS_LOGS.backend-realtime-logs.1.1.1.1.0",
		"$JS.API.CONSUMER.CREATE.OBS_EVENTS.backend-realtime-events",
		"$JS.API.CONSUMER.DURABLE.CREATE.OBS_EVENTS.backend-realtime-events",
		"$JS.API.CONSUMER.INFO.OBS_EVENTS.backend-realtime-events",
		"$JS.API.CONSUMER.MSG.NEXT.OBS_EVENTS.backend-realtime-events",
		"$JS.ACK.OBS_EVENTS.backend-realtime-events.1.1.1.1.0",
		stateGetAll,
		subjects.MetricsStateDirectGetAll, // the metrics state read (L2-M1-P01 D9)
	}

	// Built here, not inside the subtests, so a constructor failure fails this test's goroutine.
	rpc1, rpc2, tel1 := rpcs(h1), rpcs(h2), telemetry(h1)
	heartbeat1, heartbeat2 := must(subjects.AgentHeartbeat(h1)), must(subjects.AgentHeartbeat(h2))
	stats1 := must(subjects.TelemetryStats(h1, cid))
	// A reply lands at <prefix>.<nuid>.<token>; another host's must stay out of an agent's grant (invariant 7).
	inbox1, inbox2 := must(subjects.InboxPrefix(h1))+".x", must(subjects.InboxPrefix(h2))+".x"
	arch1, arch2 := archive(h1), archive(h2)
	state1, state2 := must(subjects.ArchiveStateSubject(h1)), must(subjects.ArchiveStateSubject(h2))
	// The durable metrics (L2-M1-P01 D8, D11): an agent's one publish, and the metrics-writer's state keys.
	mstats1, mstats2 := must(subjects.MetricsStats(h1)), must(subjects.MetricsStats(h2))
	mstate1, mstate2 := must(subjects.MetricsStateSubject(h1)), must(subjects.MetricsStateSubject(h2))
	const mstateInfo = "$JS.API.STREAM.INFO.KV_OBS_METRICS_STATE"

	for _, own := range []string{h1, h2} {
		other, agent := map[string]string{h1: h2, h2: h1}[own], users["agent-"+own]
		rpcOwn, rpcOther, telOwn, telOther := rpcs(own), rpcs(other), telemetry(own), telemetry(other)
		events, heartbeat := must(subjects.TelemetryEvents(own)), must(subjects.AgentHeartbeat(own))
		inboxOwn, inboxOther := must(subjects.InboxPrefix(own))+".x", must(subjects.InboxPrefix(other))+".x"
		stateOwn := must(subjects.ArchiveStateSubject(own))
		metricsOwn, metricsOther := must(subjects.MetricsStats(own)), must(subjects.MetricsStats(other))

		t.Run("agent-"+own+"_publishes_only_its_own_telemetry", func(t *testing.T) {
			expect(t, "agent-"+own+" publish", agent.Publish, slices.Concat(telOwn, archive(own), []string{metricsOwn}),
				slices.Concat(telOther, archive(other), rpcOwn, []string{events + ".x", "$JS.API.INFO", stateGetAll, stateInfo, stateOwn,
					metricsOther, metricsOwn + ".x", must(subjects.MetricsStateSubject(own)), subjects.MetricsStateDirectGetAll, mstateInfo}))
		})

		t.Run("agent-"+own+"_subscribes_only_its_own_rpc_and_inbox", func(t *testing.T) {
			expect(t, "agent-"+own+" subscribe", agent.Subscribe, slices.Concat(rpcOwn, []string{inboxOwn}),
				slices.Concat(rpcOther, []string{heartbeat, subjects.TelemetryLogsAll, "_INBOX.x", "_INBOX_backend.x", inboxOther}))
		})
	}

	t.Run("backend_requests_but_never_impersonates", func(t *testing.T) {
		expect(t, "backend publish", backend.Publish, slices.Concat(rpc1, rpc2, jetStream),
			slices.Concat(tel1, arch1, arch2, []string{"$JS.API.CONSUMER.CREATE.OBS_LOGS.other", state1, state2,
				"$JS.API.CONSUMER.CREATE.OBS_ARCHIVE.log-archiver", mstats1, mstate1,
				"$JS.API.CONSUMER.CREATE.OBS_METRICS.metrics-writer"}))
		expect(t, "backend subscribe", backend.Subscribe,
			[]string{subjects.TelemetryStatsAll, stats1, "_INBOX_backend.x", heartbeat1, heartbeat2, subjects.AgentHeartbeatAll},
			[]string{subjects.TelemetryLogsAll, subjects.TelemetryEventsAll, subjects.TelemetryStreamStatusAll,
				inbox1, inbox2})
	})

	t.Run("provisioner_administers_only_the_committed_streams", func(t *testing.T) {
		expect(t, "provisioner publish", provisioner.Publish, committedAdmin, slices.Concat(streamDestroy, tel1, rpc1, arch1, []string{state1, stateGetAll,
			"$JS.API.STREAM.CREATE.OTHER", "$JS.API.INFO", "$JS.API.STREAM.NAMES",
			"$JS.API.CONSUMER.CREATE.OBS_LOGS.backend-realtime-logs",
		}))
		for _, g := range provisioner.Publish {
			if !slices.Contains(committedAdmin, g) {
				t.Errorf("provisioner publish grants %q beyond INFO/CREATE/UPDATE on the committed streams (spec I03 D5)", g)
			}
		}
		expect(t, "provisioner subscribe", provisioner.Subscribe, []string{"_INBOX_provisioner.x"},
			slices.Concat(rpc1, []string{"_INBOX.x", "_INBOX_backend.x", subjects.TelemetryLogsAll, subjects.TelemetryStatsAll}))
	})

	// T10 (L1-M8-I11 D9, invariant 7 amended): the archiver's closed list is derived from the stream,
	// the durable and the constructors, not copied from the file.
	t.Run("archiver_binds_only_log_archiver_and_writes_state", func(t *testing.T) {
		archiver, ok := users["archiver"]
		if !ok {
			t.Fatal("permissions.json has no users.archiver")
		}
		const stream, durable = "OBS_ARCHIVE", "log-archiver"
		exact := []string{"$JS.API.INFO", "$JS.API.STREAM.INFO." + stream, stateGetAll} // L1-M8-B25 D4: the bucket-wide read
		for _, op := range []string{"CREATE", "DURABLE.CREATE", "INFO", "MSG.NEXT"} {
			exact = append(exact, "$JS.API.CONSUMER."+op+"."+stream+"."+durable)
		}
		ack := "$JS.ACK." + stream + "." + durable + ".>"
		others := slices.Concat(rpc1, rpc2, tel1, telemetry(h2), arch1, arch2, jetStream, committedAdmin, streamDestroy,
			[]string{stateInfo, inbox1, "$JS.API.CONSUMER.CREATE." + stream + ".other", "$KV.OTHER_BUCKET." + h1})
		for _, g := range archiver.Publish {
			stateOnly := (covers(g, state1) || covers(g, state2)) && !slices.ContainsFunc(others, func(s string) bool { return covers(g, s) })
			if !slices.Contains(exact, g) && g != ack && !stateOnly {
				t.Errorf("archiver publish grant %q is none of: account info, %s stream info, the bucket-wide state read, a six-token form of %s.%s, its ack, or a state-key write",
					g, stream, stream, durable)
			}
		}
		expect(t, "archiver publish", archiver.Publish,
			slices.Concat(exact, []string{"$JS.ACK." + stream + "." + durable + ".1.1.1.1.0", state1, state2}),
			slices.Concat(arch1, arch2, tel1, rpc1, streamDestroy, []string{
				"$JS.API.CONSUMER.CREATE." + stream + ".other", "$JS.API.CONSUMER.DURABLE.CREATE." + stream + ".other",
				"$JS.API.CONSUMER.CREATE.OBS_LOGS.backend-realtime-logs", "$JS.API.CONSUMER.MSG.NEXT.OBS_LOGS.backend-realtime-logs",
				"$JS.API.STREAM.CREATE." + stream, "$JS.API.STREAM.UPDATE." + stream, "$JS.API.STREAM.CREATE.KV_OBS_ARCHIVE_STATE",
				stateInfo, stateGetAll + ".$KV.OBS_ARCHIVE_STATE.x",
			}))
		if want := []string{"_INBOX_archiver.>"}; !slices.Equal(archiver.Subscribe, want) {
			t.Errorf("archiver subscribe %q, want exactly %q", archiver.Subscribe, want)
		}
	})

	// T7 (L2-M1-P01 D8, invariant 7): the metrics-writer's closed list, derived like the archiver's:
	// its durable's six-token forms, its ack, the bucket-wide read and state-key writes, nothing else.
	t.Run("metrics_writer_binds_only_its_durable_and_the_bucket", func(t *testing.T) {
		writer, ok := users["metrics-writer"]
		if !ok {
			t.Fatal("permissions.json has no users.metrics-writer")
		}
		const stream, durable = "OBS_METRICS", "metrics-writer"
		exact := []string{subjects.MetricsStateDirectGetAll}
		for _, op := range []string{"CREATE", "DURABLE.CREATE", "INFO", "MSG.NEXT"} {
			exact = append(exact, "$JS.API.CONSUMER."+op+"."+stream+"."+durable)
		}
		ack := "$JS.ACK." + stream + "." + durable + ".>"
		others := slices.Concat(rpc1, rpc2, tel1, telemetry(h2), arch1, arch2, jetStream, committedAdmin, streamDestroy,
			[]string{mstats1, mstats2, state1, state2, stateInfo, mstateInfo, inbox1, "$JS.API.INFO", "$JS.API.STREAM.INFO." + stream,
				"$JS.API.CONSUMER.CREATE." + stream + ".other", "$KV.OTHER_BUCKET." + h1})
		for _, g := range writer.Publish {
			stateOnly := (covers(g, mstate1) || covers(g, mstate2)) && !slices.ContainsFunc(others, func(s string) bool { return covers(g, s) })
			if !slices.Contains(exact, g) && g != ack && !stateOnly {
				t.Errorf("metrics-writer publish grant %q is none of: the bucket-wide state read, a six-token form of %s.%s, its ack, or a state-key write",
					g, stream, durable)
			}
		}
		expect(t, "metrics-writer publish", writer.Publish,
			slices.Concat(exact, []string{"$JS.ACK." + stream + "." + durable + ".1.1.1.1.0", mstate1, mstate2}),
			slices.Concat(arch1, tel1, rpc1, streamDestroy, []string{mstats1, mstats2, state1, stateGetAll, stateInfo, mstateInfo,
				"$JS.API.INFO", "$JS.API.STREAM.INFO." + stream, "$JS.API.STREAM.CREATE." + stream,
				"$JS.API.CONSUMER.CREATE." + stream + ".other", "$JS.API.CONSUMER.DURABLE.CREATE." + stream + ".other",
				"$JS.API.CONSUMER.CREATE." + stream + "." + durable + "." + mstats1, // a filtered create (spec F2)
				"$JS.API.CONSUMER.CREATE.OBS_ARCHIVE.log-archiver", "$JS.API.CONSUMER.MSG.NEXT.OBS_LOGS.backend-realtime-logs",
				subjects.MetricsStateDirectGetAll + "." + mstate1,
			}))
		if want := []string{"_INBOX_metrics-writer.>"}; !slices.Equal(writer.Subscribe, want) {
			t.Errorf("metrics-writer subscribe %q, want exactly %q", writer.Subscribe, want)
		}
	})

	t.Run("no_identity_holds_a_broad_grant", func(t *testing.T) {
		universal := []string{
			"_INBOX.x", "$JS.API.STREAM.DELETE.OBS_LOGS", "$JS.API.STREAM.PURGE.OBS_LOGS", "$JS.API.STREAM.CREATE.OTHER",
			"$JS.API.CONSUMER.DELETE.OBS_LOGS.backend-realtime-logs", "$SYS.REQ.SERVER.PING",
			"obs" + ".unregistered.x", "unrelated",
		}
		streamAdmin := []string{"$JS.API.STREAM.CREATE.OBS_LOGS", "$JS.API.STREAM.UPDATE.OBS_EVENTS"}
		for _, name := range slices.Sorted(maps.Keys(users)) {
			deny := universal
			if name != "provisioner" {
				deny = slices.Concat(universal, streamAdmin) // stream admin belongs to the provisioner alone (arch §17 #7, §18)
			}
			expect(t, name+" publish", users[name].Publish, nil, deny)
			expect(t, name+" subscribe", users[name].Subscribe, nil, deny)
		}
	})
}

// TestCentrifugoHistoryWindowMatchesEnvContract fails when config.json's recovery window
// drifts from CENTRIFUGO_HISTORY_WINDOW, which Centrifugo cannot read itself (spec D16).
func TestCentrifugoHistoryWindowMatchesEnvContract(t *testing.T) {
	m := regexp.MustCompile(`(?m)^CENTRIFUGO_HISTORY_WINDOW=([^\n]*)`).FindStringSubmatch(readRepoFile(t, ".env.example"))
	if m == nil {
		t.Fatal(".env.example documents no CENTRIFUGO_HISTORY_WINDOW= line")
	}
	value, _, _ := strings.Cut(m[1], " #")
	window, err := time.ParseDuration(strings.TrimSpace(value))
	if err != nil {
		t.Fatalf("CENTRIFUGO_HISTORY_WINDOW=%q: %v", value, err)
	}

	var cfg struct {
		Channel struct {
			Namespaces []struct {
				Name        string `json:"name"`
				HistorySize int    `json:"history_size"`
				HistoryTTL  string `json:"history_ttl"`
			} `json:"namespaces"`
		} `json:"channel"`
	}
	if err := json.Unmarshal([]byte(readRepoFile(t, "deploy/centrifugo/config.json")), &cfg); err != nil {
		t.Fatalf("decoding deploy/centrifugo/config.json: %v", err)
	}
	for _, name := range []string{"logs", "events"} {
		found := false
		for _, ns := range cfg.Channel.Namespaces {
			if ns.Name != name {
				continue
			}
			found = true
			ttl, err := time.ParseDuration(ns.HistoryTTL)
			if ns.HistorySize <= 0 || err != nil || ttl != window {
				t.Errorf("namespace %q: history_size %d, history_ttl %q; want size > 0 and ttl %v "+
					"(CENTRIFUGO_HISTORY_WINDOW)", name, ns.HistorySize, ns.HistoryTTL, window)
			}
		}
		if !found {
			t.Errorf("deploy/centrifugo/config.json has no %q namespace", name)
		}
	}
}

// TestComposeConfigGateFires is the one negative control for compose-config (spec D7): a
// required key missing from the gate's env file must fail `make gates`, so a recipe
// neutered with `|| true` or a secret given a `:-default` is caught. The absent success line
// proves the aggregate stopped there (MVP-M1-X03 D7). Keyed on SESSION_SIGNING_KEY since
// L1-M1-X04 removed the NATS passwords (spec L1-M1-X04 D15).
func TestComposeConfigGateFires(t *testing.T) {
	const key = "SESSION_SIGNING_KEY"
	requireTool(t, "make")
	requireTool(t, "docker")
	var kept []string
	for _, line := range strings.Split(readRepoFile(t, ".env.example"), "\n") {
		if !strings.HasPrefix(line, key+"=") {
			kept = append(kept, line)
		}
	}
	fixture := filepath.Join(t.TempDir(), "env.missing-session-signing-key")
	if err := os.WriteFile(fixture, []byte(strings.Join(kept, "\n")), 0o600); err != nil {
		t.Fatalf("writing the env fixture: %v", err)
	}

	out, code := runCmd(t, repoRoot(t), []string{"GOPROXY=off", key + "="}, "make", "gates",
		"STACK_GATE_ENV_FILE="+filepath.ToSlash(fixture), "BUF_BREAKING_REF=")
	if code == 0 {
		t.Errorf("`make gates` with %s missing exited 0, want non-zero\n%s", key, out)
	}
	if !strings.Contains(out, key) {
		t.Errorf("the compose-config failure does not name %s\n%s", key, out)
	}
	if strings.Contains(out, "make gates: all standing gates passed") {
		t.Errorf("`make gates` printed its success line past the failed compose-config step\n%s", out)
	}
}
