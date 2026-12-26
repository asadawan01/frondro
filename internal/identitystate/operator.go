package identitystate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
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
	hostTagPrefix    = "host:"
	agentRole        = "agent"
	resolverDir      = "/data/jwt"
)

// operatorFiles are operator/'s six files in write order: seeds, then JWTs. app.jwt follows them, in
// shared/ (§6.1).
var operatorFiles = []string{operatorSeedFile, sysSeedFile, appSeedFile, signerSeedFile, operatorJWTFile, sysJWTFile}

// OperatorFiles returns the names of operator/'s files.
func OperatorFiles() []string { return slices.Clone(operatorFiles) }

// Public is the part of the state that holds no key: the three JWTs, and the state-relative file app.jwt
// was read from ("" means AppRel).
type Public struct {
	OperatorJWT, SystemJWT, AppJWT string
	AppFile                        string
}

// Keys are the signing keys a side holds; any of them may be nil (D10). hostctl has the first four and the
// issuer the last two: OperatorSigner is the operator signing key, which signs account JWTs in operator.nk's
// place (spec L2-M5-B11 D7). A function that needs an absent key returns an error that names it.
type Keys struct {
	Operator, System, App, AgentSigner, OperatorSigner nkeys.KeyPair
}

// ErrSigningKeyNotListed is why the issuer cannot sign an account JWT that the server would accept.
var ErrSigningKeyNotListed = errors.New("the operator JWT in " + IncludeRel + " does not list the key of " + SigningKeyRel +
	": run make up, which makes the server trust it")

// Operator is the verified operator state, or a freshly created one in memory. Its keys never leave the
// package.
type Operator struct {
	opKP, sysKP, appKP, signerKP     nkeys.KeyPair // nil when this side does not hold it
	opSignerKP                       nkeys.KeyPair // the operator signing key: the issuer's side only
	opPub, sysPub, appPub, signerPub string
	opJWT, sysJWT, appJWT            string
	op                               *jwt.OperatorClaims // decoded operator.jwt
	app                              *jwt.AccountClaims  // decoded app.jwt
	appFile                          string              // where appJWT was read from, for messages
}

// AppFile is the state-relative file app.jwt was read from: AppRel, or its older place.
func (o *Operator) AppFile() string { return o.appFile }

// AppPublicKey is the public key of the account APP.
func (o *Operator) AppPublicKey() string { return o.appPub }

// Wipe overwrites every key o holds. o can still verify after it, and can sign nothing.
func (o *Operator) Wipe() {
	for _, kp := range []*nkeys.KeyPair{&o.opKP, &o.sysKP, &o.appKP, &o.signerKP, &o.opSignerKP} {
		if *kp != nil {
			(*kp).Wipe()
			*kp = nil
		}
	}
}

// appSigner is the key that signs APP: operator.nk where it is held, otherwise the operator signing key, and
// that one only while operator.jwt lists it, because the server takes no JWT from any other.
func (o *Operator) appSigner() (nkeys.KeyPair, error) {
	if o.opKP != nil || o.opSignerKP == nil {
		return o.opKP, needKey(o.opKP, operatorSeedFile, "signing the account APP")
	}
	pub, err := o.opSignerKP.PublicKey()
	if err != nil {
		return nil, fmt.Errorf("the public key of %s: %w", SigningKeyRel, err)
	}
	if !slices.Contains(o.op.SigningKeys, pub) {
		return nil, ErrSigningKeyNotListed
	}
	return o.opSignerKP, nil
}

// needKey is the error for a key this side does not hold; it names the file, never a byte of it.
func needKey(kp nkeys.KeyPair, file, action string) error {
	if kp != nil {
		return nil
	}
	return fmt.Errorf("%s needs %s/%s, which this side does not hold", action, OperatorDir, file)
}

// stateError is why a set of JWTs and keys is not one operator's state.
type stateError struct{ rel, reason string }

func (e *stateError) Error() string { return "operator state " + e.rel + ": " + e.reason }

// refuseOperator is the one message for a partial, foreign or inconsistent operator state: it is never
// repaired by replacing a key.
func refuseOperator(state string, err error) error {
	var bad *stateError
	if !errors.As(err, &bad) {
		return err
	}
	return fmt.Errorf("%w; hostctl never replaces an existing operator: restore the file from a backup of the state directory, or, "+
		"only if there is none, remove %s, %s and %s to start over (every credential is then re-issued)",
		err, filepath.Join(state, OperatorDir), filepath.Join(state, SharedDir), filepath.Join(state, CredsDir))
}

// Load reads and verifies the state with all four seeds, as hostctl does, in either layout: present is
// false when none of its seven files exist. It changes nothing and needs no lock, but only what is read
// under the lock may decide a change.
func Load(state string) (o *Operator, present bool, err error) {
	if err := checkRecordCopies(state); err != nil {
		return nil, false, err
	}
	files := map[string][]byte{}
	var missing []string
	for _, name := range operatorFiles {
		rel := OperatorDir + "/" + name
		content, ok, err := ReadFile(Path(state, rel), rel)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			missing = append(missing, rel)
			continue
		}
		files[name] = content
	}
	app, appFile, ok, err := readMoved(state, AppRel, oldAppRel)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		missing = append(missing, AppRel)
	}
	switch len(missing) {
	case len(operatorFiles) + 1:
		return nil, false, nil
	case 0:
	default:
		return nil, false, refuseOperator(state, &stateError{missing[0], "missing while other operator files exist"})
	}

	var k Keys
	for _, s := range []struct {
		name string
		kp   *nkeys.KeyPair
	}{{operatorSeedFile, &k.Operator}, {sysSeedFile, &k.System}, {appSeedFile, &k.App}, {signerSeedFile, &k.AgentSigner}} {
		kp, err := nkeys.FromSeed(bytes.TrimSpace(files[s.name])) // the error never carries seed bytes
		if err != nil {
			return nil, true, refuseOperator(state, &stateError{OperatorDir + "/" + s.name, "not an nkey seed"})
		}
		*s.kp = kp
	}
	o, err = Assemble(Public{
		OperatorJWT: string(bytes.TrimSpace(files[operatorJWTFile])),
		SystemJWT:   string(bytes.TrimSpace(files[sysJWTFile])),
		AppJWT:      string(bytes.TrimSpace(app)),
		AppFile:     appFile,
	}, k)
	if err != nil {
		return nil, true, refuseOperator(state, err)
	}
	return o, true, nil
}

// Assemble verifies that p is one operator's state, from public data alone, and that each key it is given
// is the one p names: the operator's JWT is self-signed, its system account is SYS, operator.nk's key
// issued SYS, and that key or a signing key that the operator's JWT lists issued APP: the server's own
// rule (spec L2-M5-I08 D13).
func Assemble(p Public, k Keys) (*Operator, error) {
	o := &Operator{opKP: k.Operator, sysKP: k.System, appKP: k.App, signerKP: k.AgentSigner, opSignerKP: k.OperatorSigner,
		opJWT: p.OperatorJWT, sysJWT: p.SystemJWT, appJWT: p.AppJWT, appFile: p.AppFile}
	if o.appFile == "" {
		o.appFile = AppRel
	}
	bad := func(file, reason string) (*Operator, error) {
		return nil, &stateError{OperatorDir + "/" + file, reason}
	}
	held := map[string]string{} // seed file -> the public key of the key given
	for _, s := range []struct {
		name  string
		kp    nkeys.KeyPair
		valid func(string) bool
	}{
		{operatorSeedFile, k.Operator, nkeys.IsValidPublicOperatorKey},
		{sysSeedFile, k.System, nkeys.IsValidPublicAccountKey},
		{appSeedFile, k.App, nkeys.IsValidPublicAccountKey},
		{signerSeedFile, k.AgentSigner, nkeys.IsValidPublicAccountKey},
	} {
		if s.kp == nil {
			continue
		}
		pub, err := s.kp.PublicKey()
		if err != nil || !s.valid(pub) {
			return bad(s.name, "the wrong kind of nkey seed")
		}
		held[s.name] = pub
	}
	if k.OperatorSigner != nil {
		if pub, err := k.OperatorSigner.PublicKey(); err != nil || !nkeys.IsValidPublicOperatorKey(pub) {
			return nil, &stateError{SigningKeyRel, "the wrong kind of nkey seed"}
		}
	}
	matches := func(seedFile, pub string) bool { return held[seedFile] == "" || held[seedFile] == pub }

	op, err := jwt.DecodeOperatorClaims(o.opJWT)
	switch {
	case err != nil:
		return bad(operatorJWTFile, "not a valid operator JWT")
	case op.Issuer != op.Subject || !matches(operatorSeedFile, op.Subject):
		return bad(operatorJWTFile, "not the self-signed JWT of "+operatorSeedFile)
	case !matches(sysSeedFile, op.SystemAccount):
		return bad(operatorJWTFile, "its system account is not "+sysSeedFile+"'s account")
	}
	o.opPub, o.sysPub = op.Subject, op.SystemAccount
	sys, err := jwt.DecodeAccountClaims(o.sysJWT)
	switch {
	case err != nil:
		return bad(sysJWTFile, "not a valid account JWT")
	case sys.Subject != o.sysPub:
		return bad(sysJWTFile, "its subject does not match "+sysSeedFile)
	case sys.Issuer != o.opPub:
		return bad(sysJWTFile, "not issued by "+operatorSeedFile)
	}
	app, err := jwt.DecodeAccountClaims(o.appJWT)
	switch {
	case err != nil:
		return nil, &stateError{o.appFile, "not a valid account JWT"}
	case !matches(appSeedFile, app.Subject):
		return nil, &stateError{o.appFile, "its subject does not match " + appSeedFile}
	case !op.DidSign(app):
		return nil, &stateError{o.appFile, "not issued by " + operatorSeedFile + " or by a signing key that " + operatorJWTFile + " lists"}
	}
	o.op, o.app, o.appPub = op, app, app.Subject
	if o.signerPub = held[signerSeedFile]; o.signerPub == "" {
		o.signerPub = agentSignerOf(app)
	}
	return o, nil
}

// agentSignerOf is APP's one signing key with the agent role, or "" when there is not exactly one.
func agentSignerOf(app *jwt.AccountClaims) string {
	found := ""
	for pub, scope := range app.SigningKeys {
		if !isAgentScope(scope) {
			continue
		}
		if found != "" {
			return ""
		}
		found = pub
	}
	return found
}

func isAgentScope(s jwt.Scope) bool {
	us, ok := s.(*jwt.UserScope)
	return ok && us.Role == agentRole
}

// HasAgentScope says whether APP lets the agent signing key mint agents.
func (o *Operator) HasAgentScope() bool {
	s, ok := o.app.SigningKeys.GetScope(o.signerPub)
	return ok && isAgentScope(s)
}

// NewOperator creates every key and claim of a fresh operator in memory, APP holding limits; nothing is
// written here.
func NewOperator(f natsgrants.File, limits jwt.JetStreamLimits) (*Operator, error) {
	st := &Operator{appFile: AppRel}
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
	st.op = op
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

// WriteOperator writes a fresh operator: the seeds, then the JWTs, app.jwt last.
func (s *Session) WriteOperator(o *Operator) error {
	seeds := map[string]nkeys.KeyPair{operatorSeedFile: o.opKP, sysSeedFile: o.sysKP, appSeedFile: o.appKP, signerSeedFile: o.signerKP}
	tokens := map[string]string{operatorJWTFile: o.opJWT, sysJWTFile: o.sysJWT}
	for _, name := range operatorFiles {
		rel := OperatorDir + "/" + name
		content := []byte(tokens[name] + "\n")
		if kp, isSeed := seeds[name]; isSeed {
			if err := needKey(kp, name, "writing a new operator"); err != nil {
				return err
			}
			seed, err := kp.Seed()
			if err != nil {
				return fmt.Errorf("the seed of %s: %w", rel, err)
			}
			content = append(seed, '\n')
		}
		if err := s.Write(rel, content, SecretMode); err != nil {
			return err
		}
	}
	return s.WriteApp(o)
}

// WriteApp writes app.jwt alone. SaveApp also keeps the include in step with it.
func (s *Session) WriteApp(o *Operator) error {
	if err := notMoved(o); err != nil {
		return err
	}
	return s.Write(AppRel, []byte(o.appJWT+"\n"), SecretMode)
}

// notMoved stops a write that would leave two app.jwt: o was loaded before FinishMove.
func notMoved(o *Operator) error {
	if o.appFile != AppRel {
		return fmt.Errorf("%s has not moved to %s yet", o.appFile, AppRel)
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

// ConvergeApp re-signs APP in memory when its agent scope or its JetStream limits differ from the desired
// ones, and returns why it did. Nothing is written here.
func (o *Operator) ConvergeApp(f natsgrants.File, limits jwt.JetStreamLimits) (reasons []string, err error) {
	scope := agentScope(f, o.signerPub)
	if reasons = appDrift(o.app, scope, limits); len(reasons) == 0 {
		return nil, nil
	}
	return reasons, o.reencodeApp(func(c *jwt.AccountClaims) { applyDesiredApp(c, scope, limits) })
}

// reencodeApp re-signs APP from its stored claims with mutate applied, keeping every other field
// (revocations included) and an iat strictly newer than the stored one (D-81). It refuses a stored
// iat more than 1 s in the future rather than write an APP the resolver would ignore.
func (o *Operator) reencodeApp(mutate func(*jwt.AccountClaims)) error {
	signer, err := o.appSigner()
	if err != nil {
		return err
	}
	c, err := jwt.DecodeAccountClaims(o.appJWT)
	if err != nil {
		return fmt.Errorf("decoding %s: %w", o.appFile, err)
	}
	stored := c.IssuedAt
	if stored > time.Now().Unix()+1 {
		return fmt.Errorf("%s issued in the future (%s); refusing to write an older APP the resolver would ignore: check the clock",
			o.appFile, time.Unix(stored, 0).UTC().Format(time.RFC3339))
	}
	mutate(c)
	for time.Now().Unix() <= stored { // jwt stamps iat from time.Now in whole seconds (§7 F2, G1)
		time.Sleep(50 * time.Millisecond)
	}
	token, err := c.Encode(signer)
	if err != nil {
		return fmt.Errorf("encoding APP: %w", err)
	}
	if c, err = jwt.DecodeAccountClaims(token); err != nil {
		return fmt.Errorf("decoding the re-encoded APP: %w", err)
	}
	o.app, o.appJWT = c, token
	return nil
}

// userIssuer is an account whose own key issues plain users: APP, or SYS for the issuer's one user.
type userIssuer struct {
	kp                  nkeys.KeyPair // nil when this side does not hold it
	pub, seedFile, name string
}

func (o *Operator) appIssuer() userIssuer {
	return userIssuer{o.appKP, o.appPub, appSeedFile, "APP account"}
}

func (o *Operator) sysIssuer() userIssuer {
	return userIssuer{o.sysKP, o.sysPub, sysSeedFile, "system account"}
}

// mintUser mints a plain user of the account by, holding g, and returns its .creds bytes (§6.3).
func mintUser(by userIssuer, name string, g natsgrants.Grants) ([]byte, error) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		return nil, fmt.Errorf("creating the key of %s: %w", name, err)
	}
	return encodeUser(by, kp, name, g)
}

// encodeUser issues name's JWT for userKP, signed by the account's key itself (no IssuerAccount).
func encodeUser(by userIssuer, userKP nkeys.KeyPair, name string, g natsgrants.Grants) ([]byte, error) {
	if err := needKey(by.kp, by.seedFile, "minting "+name); err != nil {
		return nil, err
	}
	pub, err := userKP.PublicKey()
	if err != nil {
		return nil, fmt.Errorf("the public key of %s: %w", name, err)
	}
	uc := jwt.NewUserClaims(pub)
	uc.Name = name
	uc.Pub.Allow = jwt.StringList(slices.Clone(g.Publish))
	uc.Sub.Allow = jwt.StringList(slices.Clone(g.Subscribe))
	uc.Resp = responsePermission(g.Responses)
	token, err := uc.Encode(by.kp)
	if err != nil {
		return nil, fmt.Errorf("encoding %s: %w", name, err)
	}
	return formatCreds(token, userKP, name)
}

// UserPlan is one permissions.json user's outcome: created, kept or updated; Creds is nil when kept.
type UserPlan struct {
	Name, Verb string
	Creds      []byte
}

// PlanUsers verifies every existing plain-user .creds against APP and plans each user: created when
// absent, updated (same key) when its grants drifted from the file, otherwise kept. It writes nothing.
func (o *Operator) PlanUsers(state string, f natsgrants.File) ([]UserPlan, error) {
	var plans []UserPlan
	for _, name := range f.UserNames() {
		p, err := planUser(state, CredsDir+"/"+name+credsExt, o.appIssuer(), name, f.Users[name])
		if err != nil {
			return nil, err
		}
		plans = append(plans, p)
	}
	return plans, nil
}

// planUser is the plan for one plain user of the account by, whose .creds is rel.
func planUser(state, rel string, by userIssuer, name string, g natsgrants.Grants) (UserPlan, error) {
	p := UserPlan{Name: name, Verb: "kept"}
	file, exists, err := ReadFile(Path(state, rel), rel)
	if err != nil {
		return p, err
	}
	if !exists {
		p.Verb = "created"
		p.Creds, err = mintUser(by, name, g)
		return p, err
	}
	uc, kp, err := verifyUserCreds(file, by)
	if err != nil {
		return p, refuseCreds(Path(state, rel), rel, err)
	}
	if userDrift(uc, g) {
		p.Verb = "updated"
		p.Creds, err = encodeUser(by, kp, name, g)
	}
	return p, err
}

// MintAgent mints agent-<hostID> with a fresh key and returns its .creds bytes.
func (o *Operator) MintAgent(hostID string) ([]byte, error) {
	name := AgentPrefix + hostID
	kp, err := nkeys.CreateUser()
	if err != nil {
		return nil, fmt.Errorf("creating the key of %s: %w", name, err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return nil, fmt.Errorf("the public key of %s: %w", name, err)
	}
	token, err := o.MintAgentToken(hostID, pub)
	if err != nil {
		return nil, err
	}
	return formatCreds(token, kp, name)
}

// MintAgentToken issues agent-<hostID>'s user JWT for the public user key userPub, whose private half may
// be held elsewhere (D27): tag host:<hostID>, issued by the agent scoped signing key on behalf of APP,
// and scoped, so the server expands the key's template for its tag.
func (o *Operator) MintAgentToken(hostID, userPub string) (string, error) {
	name := AgentPrefix + hostID
	if err := natsgrants.ValidateHost(hostID); err != nil {
		return "", err
	}
	if !nkeys.IsValidPublicUserKey(userPub) {
		return "", fmt.Errorf("minting %s: not a public user key", name) // never quoted: it could be a seed
	}
	if err := needKey(o.signerKP, signerSeedFile, "minting "+name); err != nil {
		return "", err
	}
	uc := jwt.NewUserClaims(userPub)
	uc.Name = name
	uc.IssuerAccount = o.appPub
	uc.Tags.Add(hostTagPrefix + hostID)
	uc.SetScoped(true) // last: it zeroes permissions and limits, which a scoped user must not carry
	token, err := uc.Encode(o.signerKP)
	if err != nil {
		return "", fmt.Errorf("encoding %s: %w", name, err)
	}
	return token, nil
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

// verifyUserCreds accepts a plain user's .creds only when the account's key itself issued it.
func verifyUserCreds(data []byte, by userIssuer) (*jwt.UserClaims, nkeys.KeyPair, error) {
	uc, kp, err := readCreds(data)
	if err != nil {
		return nil, nil, err
	}
	if uc.Issuer != by.pub || uc.IssuerAccount != "" {
		return nil, nil, fmt.Errorf("not issued by this operator's %s key", by.name)
	}
	return uc, kp, nil
}

// verifyAgentCreds accepts agent-<hostID>'s .creds only when the agent signing key issued it on
// behalf of APP with exactly the tag host:<hostID> (§6.6 add step 4), and returns its claims.
func verifyAgentCreds(data []byte, o *Operator, hostID string) (*jwt.UserClaims, error) {
	uc, _, err := readCreds(data)
	if err != nil {
		return nil, err
	}
	if err := verifyAgentClaims(uc, o, hostID); err != nil {
		return nil, err
	}
	return uc, nil
}

// verifyAgentClaims is verifyAgentCreds' issuer and tag rule, shared with the rotation and public
// records, which hold a JWT and no seed.
func verifyAgentClaims(uc *jwt.UserClaims, o *Operator, hostID string) error {
	switch {
	case o.signerPub == "" || uc.Issuer != o.signerPub || uc.IssuerAccount != o.appPub:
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

// userDrift reports whether a plain user's grants differ from the wanted ones, or it expires, which no
// plain user does; lists compare in order.
func userDrift(uc *jwt.UserClaims, g natsgrants.Grants) bool {
	want := responsePermission(g.Responses)
	respEqual := (uc.Resp == nil) == (want == nil) && (want == nil || *uc.Resp == *want)
	return !slices.Equal([]string(uc.Pub.Allow), g.Publish) || !slices.Equal([]string(uc.Sub.Allow), g.Subscribe) ||
		len(uc.Pub.Deny)+len(uc.Sub.Deny) > 0 || !respEqual || uc.Expires != 0
}

// renderInclude is nats/operator.conf (§6.4): a pure function of the state, SYS before APP, no
// timestamp, so an unchanged state renders identical bytes. Its comment keeps naming operator/: one
// changed byte would make the next make up recreate every service (D22).
func (o *Operator) renderInclude() []byte {
	var b strings.Builder
	b.WriteString("# Rendered by `hostctl init` (L1-M1-I05) from HOSTCTL_STATE_DIR/operator; included by\n" +
		"# deploy/nats/nats-server.conf from L1-M1-X04. Never edit: re-run `hostctl init`.\n")
	fmt.Fprintf(&b, "operator: %q\nsystem_account: %q\n", o.opJWT, o.sysPub)
	fmt.Fprintf(&b, "resolver {\n  type: full\n  dir: %q\n  allow_delete: false\n  interval: \"2m\"\n  timeout: \"1.9s\"\n}\n", resolverDir)
	fmt.Fprintf(&b, "resolver_preload {\n  %s: %q\n  %s: %q\n}\n", o.sysPub, o.sysJWT, o.appPub, o.appJWT)
	return []byte(b.String())
}
