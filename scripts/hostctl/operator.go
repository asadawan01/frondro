package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/natsgrants"
)

const (
	operatorName     = "docker-observability"
	operatorSeedFile = "operator.nk"
	operatorJWTFile  = "operator.jwt"
	sysSeedFile      = "sys.nk"
	sysJWTFile       = "sys.jwt"
	appSeedFile      = "app.nk"
	appJWTFile       = "app.jwt"
	signerSeedFile   = "agent-signer.nk"
	agentNamePrefix  = "agent-"
	hostTagPrefix    = "host:"
)

// operatorFiles are operator/'s seven files in write order: seeds, then JWTs (§6.6 init step 6).
var operatorFiles = []string{operatorSeedFile, sysSeedFile, appSeedFile, signerSeedFile, operatorJWTFile, sysJWTFile, appJWTFile}

// appLimits is APP's JetStream budget (spec L1-M2-I08 §6.3, D3): disk = the streams' max_bytes
// total + jsHeadroom; memory, streams and consumers unlimited.
func appLimits(total int64) jwt.JetStreamLimits {
	return jwt.JetStreamLimits{DiskStorage: total + jsHeadroom, MemoryStorage: -1, Streams: -1, Consumer: -1}
}

// operatorState is operator/ loaded and verified, or freshly created in memory (§6.8).
type operatorState struct {
	opKP, sysKP, appKP, signerKP     nkeys.KeyPair
	opPub, sysPub, appPub, signerPub string
	opJWT, sysJWT, appJWT            string
	app                              *jwt.AccountClaims // decoded app.jwt
}

// refuseOperator is the one message for a partial, foreign or inconsistent operator state: it is
// never repaired by replacing a key (D7).
func refuseOperator(dir, file, reason string) error {
	return fmt.Errorf("operator state %s/%s: %s; hostctl never replaces an existing operator: remove %s and %s to start over (every credential is then re-issued)",
		operatorDirName, file, reason, dir, filepath.Join(filepath.Dir(dir), credsDirName))
}

// readStateFile reads path when it exists; a non-regular entry is never followed (I04 D8).
func readStateFile(path, rel string) ([]byte, bool, error) {
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, false, nil
	case err != nil:
		return nil, false, fmt.Errorf("inspecting %s: %w", rel, err)
	case !info.Mode().IsRegular():
		return nil, false, fmt.Errorf("%s is not a regular file; hostctl neither follows nor replaces it", rel)
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: hostctl's own state file, Lstat-checked regular
	if err != nil {
		return nil, false, fmt.Errorf("reading %s: %w", rel, err)
	}
	return data, true, nil
}

// loadOperatorState reads and verifies operator/: present is false when none of its files exist.
// Seeds must match their JWT subjects, the operator's system account must be SYS, and SYS and APP
// must be issued by the operator (§6.6 init step 2).
func loadOperatorState(dir string) (st *operatorState, present bool, err error) {
	files := map[string][]byte{}
	var missing []string
	for _, name := range operatorFiles {
		data, ok, err := readStateFile(filepath.Join(dir, name), operatorDirName+"/"+name)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			missing = append(missing, name)
			continue
		}
		files[name] = data
	}
	switch len(missing) {
	case len(operatorFiles):
		return nil, false, nil
	case 0:
	default:
		return nil, false, refuseOperator(dir, missing[0], "missing while other operator files exist")
	}

	st = &operatorState{}
	for _, s := range []struct {
		name  string
		kp    *nkeys.KeyPair
		pub   *string
		valid func(string) bool
	}{
		{operatorSeedFile, &st.opKP, &st.opPub, nkeys.IsValidPublicOperatorKey},
		{sysSeedFile, &st.sysKP, &st.sysPub, nkeys.IsValidPublicAccountKey},
		{appSeedFile, &st.appKP, &st.appPub, nkeys.IsValidPublicAccountKey},
		{signerSeedFile, &st.signerKP, &st.signerPub, nkeys.IsValidPublicAccountKey},
	} {
		kp, err := nkeys.FromSeed(bytes.TrimSpace(files[s.name])) // the error never carries seed bytes
		if err != nil {
			return nil, true, refuseOperator(dir, s.name, "not an nkey seed")
		}
		pub, err := kp.PublicKey()
		if err != nil || !s.valid(pub) {
			return nil, true, refuseOperator(dir, s.name, "the wrong kind of nkey seed")
		}
		*s.kp, *s.pub = kp, pub
	}
	st.opJWT = string(bytes.TrimSpace(files[operatorJWTFile]))
	st.sysJWT = string(bytes.TrimSpace(files[sysJWTFile]))
	st.appJWT = string(bytes.TrimSpace(files[appJWTFile]))

	op, err := jwt.DecodeOperatorClaims(st.opJWT)
	switch {
	case err != nil:
		return nil, true, refuseOperator(dir, operatorJWTFile, "not a valid operator JWT")
	case op.Subject != st.opPub || op.Issuer != st.opPub:
		return nil, true, refuseOperator(dir, operatorJWTFile, "not the self-signed JWT of "+operatorSeedFile)
	case op.SystemAccount != st.sysPub:
		return nil, true, refuseOperator(dir, operatorJWTFile, "its system account is not "+sysSeedFile+"'s account")
	}
	for _, a := range []struct{ file, token, pub, seed string }{
		{sysJWTFile, st.sysJWT, st.sysPub, sysSeedFile},
		{appJWTFile, st.appJWT, st.appPub, appSeedFile},
	} {
		c, err := jwt.DecodeAccountClaims(a.token)
		switch {
		case err != nil:
			return nil, true, refuseOperator(dir, a.file, "not a valid account JWT")
		case c.Subject != a.pub:
			return nil, true, refuseOperator(dir, a.file, "its subject does not match "+a.seed)
		case c.Issuer != st.opPub:
			return nil, true, refuseOperator(dir, a.file, "not issued by "+operatorSeedFile)
		}
		if a.file == appJWTFile {
			st.app = c
		}
	}
	return st, true, nil
}

// newOperatorState creates every key and claim of a fresh operator in memory (§6.3), APP holding
// limits; nothing is written here.
func newOperatorState(f natsgrants.File, limits jwt.JetStreamLimits) (*operatorState, error) {
	st := &operatorState{}
	for _, k := range []struct {
		name   string
		create func() (nkeys.KeyPair, error)
		kp     *nkeys.KeyPair
		pub    *string
	}{
		{"operator", nkeys.CreateOperator, &st.opKP, &st.opPub},
		{"SYS", nkeys.CreateAccount, &st.sysKP, &st.sysPub},
		{"APP", nkeys.CreateAccount, &st.appKP, &st.appPub},
		{"agent signing", nkeys.CreateAccount, &st.signerKP, &st.signerPub},
	} {
		kp, err := k.create()
		if err != nil {
			return nil, fmt.Errorf("creating the %s key: %w", k.name, err)
		}
		pub, err := kp.PublicKey()
		if err != nil {
			return nil, fmt.Errorf("the %s public key: %w", k.name, err)
		}
		*k.kp, *k.pub = kp, pub
	}
	var err error
	op := jwt.NewOperatorClaims(st.opPub)
	op.Name = operatorName
	op.SystemAccount = st.sysPub
	if st.opJWT, err = op.Encode(st.opKP); err != nil {
		return nil, fmt.Errorf("encoding the operator: %w", err)
	}
	sys := jwt.NewAccountClaims(st.sysPub)
	sys.Name = "SYS"
	if st.sysJWT, err = sys.Encode(st.opKP); err != nil {
		return nil, fmt.Errorf("encoding SYS: %w", err)
	}
	app := jwt.NewAccountClaims(st.appPub)
	app.Name = "APP"
	applyDesiredApp(app, agentScope(f, st.signerPub), limits)
	if st.appJWT, err = app.Encode(st.opKP); err != nil {
		return nil, fmt.Errorf("encoding APP: %w", err)
	}
	if st.app, err = jwt.DecodeAccountClaims(st.appJWT); err != nil {
		return nil, fmt.Errorf("decoding the new APP: %w", err)
	}
	return st, nil
}

// writeOperatorState writes a fresh operator/: seeds first, then the JWTs (§6.6 init step 6).
func writeOperatorState(dir string, st *operatorState) error {
	seeds := map[string]nkeys.KeyPair{operatorSeedFile: st.opKP, sysSeedFile: st.sysKP, appSeedFile: st.appKP, signerSeedFile: st.signerKP}
	tokens := map[string]string{operatorJWTFile: st.opJWT, sysJWTFile: st.sysJWT, appJWTFile: st.appJWT}
	for _, name := range operatorFiles {
		var data []byte
		if kp, ok := seeds[name]; ok {
			seed, err := kp.Seed()
			if err != nil {
				return fmt.Errorf("the seed of %s/%s: %w", operatorDirName, name, err)
			}
			data = append(seed, '\n')
		} else {
			data = []byte(tokens[name] + "\n")
		}
		if err := writeAtomic(dir, name, data, secretMode); err != nil {
			return err
		}
	}
	return nil
}

// agentScope is the agent scoped signing key: role agent and permissions.json's agent_template
// verbatim, HostTag still in every grant (invariants 4 and 7; P02 H1).
func agentScope(f natsgrants.File, signerPub string) *jwt.UserScope {
	s := jwt.NewUserScope()
	s.Key = signerPub
	s.Role = agentRole
	s.Template.Pub.Allow = jwt.StringList(slices.Clone(f.AgentTemplate.Publish))
	s.Template.Sub.Allow = jwt.StringList(slices.Clone(f.AgentTemplate.Subscribe))
	s.Template.Resp = responsePermission(f.AgentTemplate.Responses)
	return s
}

func responsePermission(r *natsgrants.Responses) *jwt.ResponsePermission {
	if r == nil {
		return nil
	}
	return &jwt.ResponsePermission{MaxMsgs: r.Max, Expires: r.TTL}
}

// applyDesiredApp sets the two fields init owns on APP: the agent scope and the JetStream limits.
func applyDesiredApp(c *jwt.AccountClaims, scope *jwt.UserScope, limits jwt.JetStreamLimits) {
	if c.SigningKeys == nil {
		c.SigningKeys = jwt.SigningKeys{}
	}
	c.SigningKeys.AddScopedSigner(scope)
	c.Limits.JetStreamLimits = limits
}

// appDrift lists why the stored APP differs from the desired one, in §6.3's order. The scope is
// compared as JSON, never as JWT bytes: iat and jti change on every encode (D7).
func appDrift(app *jwt.AccountClaims, want *jwt.UserScope, limits jwt.JetStreamLimits) []string {
	var reasons []string
	if !scopeEqual(app, want) {
		reasons = append(reasons, "agent scope changed")
	}
	if app.Limits.JetStreamLimits != limits {
		reasons = append(reasons, "limits changed")
	}
	return reasons
}

func scopeEqual(app *jwt.AccountClaims, want *jwt.UserScope) bool {
	s, ok := app.SigningKeys.GetScope(want.Key)
	have, isUser := s.(*jwt.UserScope)
	if !ok || !isUser {
		return false
	}
	a, errA := json.Marshal(have)
	b, errB := json.Marshal(want)
	return errA == nil && errB == nil && bytes.Equal(a, b)
}

// reencodeAPP re-signs APP from its stored claims with mutate applied, keeping every other field
// (revocations included) and an iat strictly newer than the stored one (D-81). It refuses a stored
// iat more than 1 s in the future rather than write an APP the resolver would ignore (R8). I09
// reuses it for revocations (H4).
func reencodeAPP(st *operatorState, mutate func(*jwt.AccountClaims)) (string, error) {
	c, err := jwt.DecodeAccountClaims(st.appJWT)
	if err != nil {
		return "", fmt.Errorf("decoding %s/%s: %w", operatorDirName, appJWTFile, err)
	}
	stored := c.IssuedAt
	if stored > time.Now().Unix()+1 {
		return "", fmt.Errorf("%s/%s issued in the future (%s); refusing to write an older APP the resolver would ignore: check the clock",
			operatorDirName, appJWTFile, time.Unix(stored, 0).UTC().Format(time.RFC3339))
	}
	mutate(c)
	for time.Now().Unix() <= stored { // jwt stamps iat from time.Now in whole seconds (§7 F2, G1)
		time.Sleep(50 * time.Millisecond)
	}
	token, err := c.Encode(st.opKP)
	if err != nil {
		return "", fmt.Errorf("encoding APP: %w", err)
	}
	if st.app, err = jwt.DecodeAccountClaims(token); err != nil {
		return "", fmt.Errorf("decoding the re-encoded APP: %w", err)
	}
	st.appJWT = token
	return token, nil
}

// mintUser mints a plain user of APP holding g and returns its .creds bytes (§6.3).
func mintUser(appKP nkeys.KeyPair, name string, g natsgrants.Grants) ([]byte, error) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		return nil, fmt.Errorf("creating the key of %s: %w", name, err)
	}
	return encodeUser(appKP, kp, name, g)
}

// encodeUser issues name's JWT for userKP, signed by the APP key itself (no IssuerAccount).
func encodeUser(appKP, userKP nkeys.KeyPair, name string, g natsgrants.Grants) ([]byte, error) {
	pub, err := userKP.PublicKey()
	if err != nil {
		return nil, fmt.Errorf("the public key of %s: %w", name, err)
	}
	uc := jwt.NewUserClaims(pub)
	uc.Name = name
	uc.Pub.Allow = jwt.StringList(slices.Clone(g.Publish))
	uc.Sub.Allow = jwt.StringList(slices.Clone(g.Subscribe))
	uc.Resp = responsePermission(g.Responses)
	token, err := uc.Encode(appKP)
	if err != nil {
		return nil, fmt.Errorf("encoding %s: %w", name, err)
	}
	return formatCreds(token, userKP, name)
}

// mintAgent mints agent-<hostID>: tag host:<hostID>, issued by the agent scoped signing key on
// behalf of APP, and scoped, so the server expands the key's template for its tag (§6.3).
func mintAgent(st *operatorState, hostID string) ([]byte, error) {
	name := agentNamePrefix + hostID
	kp, err := nkeys.CreateUser()
	if err != nil {
		return nil, fmt.Errorf("creating the key of %s: %w", name, err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return nil, fmt.Errorf("the public key of %s: %w", name, err)
	}
	uc := jwt.NewUserClaims(pub)
	uc.Name = name
	uc.IssuerAccount = st.appPub
	uc.Tags.Add(hostTagPrefix + hostID)
	uc.SetScoped(true) // last: it zeroes permissions and limits, which a scoped user must not carry (§7 F4, G2)
	token, err := uc.Encode(st.signerKP)
	if err != nil {
		return nil, fmt.Errorf("encoding %s: %w", name, err)
	}
	return formatCreds(token, kp, name)
}

func formatCreds(token string, kp nkeys.KeyPair, name string) ([]byte, error) {
	seed, err := kp.Seed()
	if err != nil {
		return nil, fmt.Errorf("the seed of %s: %w", name, err)
	}
	data, err := jwt.FormatUserConfig(token, seed)
	if err != nil {
		return nil, fmt.Errorf("formatting the .creds of %s: %w", name, err)
	}
	return data, nil
}

// readCreds parses a .creds file back and checks that its seed matches its JWT's subject. No error
// quotes the file's bytes.
func readCreds(data []byte) (*jwt.UserClaims, nkeys.KeyPair, error) {
	token, err := jwt.ParseDecoratedJWT(data)
	if err != nil {
		return nil, nil, errors.New("not a .creds file")
	}
	uc, err := jwt.DecodeUserClaims(token)
	if err != nil {
		return nil, nil, errors.New("its JWT is not a valid user JWT")
	}
	kp, err := jwt.ParseDecoratedUserNKey(data)
	if err != nil {
		return nil, nil, errors.New("it holds no user seed")
	}
	if pub, err := kp.PublicKey(); err != nil || pub != uc.Subject {
		return nil, nil, errors.New("its seed does not match its JWT")
	}
	return uc, kp, nil
}

// verifyUserCreds accepts a plain user's .creds only when the APP key itself issued it.
func verifyUserCreds(data []byte, appPub string) (*jwt.UserClaims, nkeys.KeyPair, error) {
	uc, kp, err := readCreds(data)
	if err != nil {
		return nil, nil, err
	}
	if uc.Issuer != appPub || uc.IssuerAccount != "" {
		return nil, nil, errors.New("not issued by this operator's APP account key")
	}
	return uc, kp, nil
}

// verifyAgentCreds accepts agent-<hostID>'s .creds only when the agent signing key issued it on
// behalf of APP with exactly the tag host:<hostID> (§6.6 add step 4), and returns its claims.
func verifyAgentCreds(data []byte, st *operatorState, hostID string) (*jwt.UserClaims, error) {
	uc, _, err := readCreds(data)
	if err != nil {
		return nil, err
	}
	if err := verifyAgentClaims(uc, st, hostID); err != nil {
		return nil, err
	}
	return uc, nil
}

// verifyAgentClaims is verifyAgentCreds' issuer and tag rule, shared with the rotation record
// (spec L1-M3-I09 §6.3 T), which holds a JWT and no seed.
func verifyAgentClaims(uc *jwt.UserClaims, st *operatorState, hostID string) error {
	switch {
	case uc.Issuer != st.signerPub || uc.IssuerAccount != st.appPub:
		return errors.New("not issued by this operator's agent signing key for APP")
	case !slices.Equal([]string(uc.Tags), []string{hostTagPrefix + hostID}):
		return fmt.Errorf("its tags are not exactly %s%s", hostTagPrefix, hostID)
	}
	return nil
}

// refuseCreds is the message for an existing .creds that does not verify: a credential is never
// silently replaced (D5).
func refuseCreds(path, rel string, err error) error {
	return fmt.Errorf("%s: %w; hostctl never replaces a credential: remove %s to have it issued again", rel, err, path)
}

// userDrift reports whether a plain user's grants differ from the file's; lists compare in order.
func userDrift(uc *jwt.UserClaims, g natsgrants.Grants) bool {
	want := responsePermission(g.Responses)
	respEqual := (uc.Resp == nil) == (want == nil) && (want == nil || *uc.Resp == *want)
	return !slices.Equal([]string(uc.Pub.Allow), g.Publish) || !slices.Equal([]string(uc.Sub.Allow), g.Subscribe) ||
		len(uc.Pub.Deny)+len(uc.Sub.Deny) > 0 || !respEqual
}

// renderInclude is nats/operator.conf (§6.4): a pure function of the state, SYS before APP, no
// timestamp, so an unchanged state renders identical bytes.
func renderInclude(st *operatorState) []byte {
	var b strings.Builder
	b.WriteString("# Rendered by `hostctl init` (L1-M1-I05) from HOSTCTL_STATE_DIR/operator; included by\n" +
		"# deploy/nats/nats-server.conf from L1-M1-X04. Never edit: re-run `hostctl init`.\n")
	fmt.Fprintf(&b, "operator: %q\nsystem_account: %q\n", st.opJWT, st.sysPub)
	fmt.Fprintf(&b, "resolver {\n  type: full\n  dir: %q\n  allow_delete: false\n  interval: \"2m\"\n  timeout: \"1.9s\"\n}\n", resolverDir)
	fmt.Fprintf(&b, "resolver_preload {\n  %s: %q\n  %s: %q\n}\n", st.sysPub, st.sysJWT, st.appPub, st.appJWT)
	return []byte(b.String())
}

// chmodIfExists re-asserts mode on path when it exists (D-88: modes are re-asserted every run).
func chmodIfExists(path string, mode fs.FileMode) error {
	if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err := os.Chmod(path, mode); err != nil {
		return fmt.Errorf("setting the mode of %s: %w", path, err)
	}
	return nil
}
