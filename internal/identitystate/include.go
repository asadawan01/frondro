package identitystate

import (
	"bytes"
	"errors"
	"fmt"
	"regexp"

	"github.com/nats-io/nkeys"
)

// The issuer's side (spec L2-M5-B11 §6.4). It holds no operator/ directory, so the operator's and SYS's JWTs
// come from the server include, which hostctl renders and the server itself trusts.

// ErrState says that the state on disk cannot be used. Nothing was changed.
var ErrState = errors.New("the identity state cannot be used")

func badState(err error) error { return fmt.Errorf("%w: %w", ErrState, err) }

// includeValues finds the values in the include. It does not judge the rest of the text: rendering does.
var includeValues = regexp.MustCompile(`(?s)\noperator: "([\w.-]+)"\nsystem_account: "(\w+)"\n.*\nresolver_preload \{\n  (\w+): "([\w.-]+)"\n  (\w+): "([\w.-]+)"\n\}\n$`)

// ParseInclude reads the three JWTs back from the server include. It accepts only the exact bytes that
// renderInclude writes for them, so it needs no parser of the server's configuration language.
func ParseInclude(data []byte) (Public, error) {
	m := includeValues.FindSubmatch(data)
	if m == nil {
		return Public{}, badInclude("not what hostctl init writes")
	}
	o := Operator{opJWT: string(m[1]), sysPub: string(m[2]), sysJWT: string(m[4]), appPub: string(m[5]), appJWT: string(m[6])}
	if string(m[3]) != o.sysPub || !bytes.Equal(o.renderInclude(), data) {
		return Public{}, badInclude("not what hostctl init writes")
	}
	return Public{OperatorJWT: o.opJWT, SystemJWT: o.sysJWT, AppJWT: o.appJWT, AppFile: IncludeRel}, nil
}

func badInclude(reason string) error {
	return badState(fmt.Errorf("%s: %s; run make up, which writes it again", IncludeRel, reason))
}

// IssuerFiles are the absolute paths of the two seeds the issuer signs with. An empty one is not read: the
// caller then holds no such key, and what needs it says so.
type IssuerFiles struct{ OperatorSigner, AgentSigner string }

// LoadIssuer verifies the state from what the issuer mounts: the include, shared/app.jwt and the seeds that
// f names. APP is never taken from the include, which may be one step behind, and a missing app.jwt is never
// made again from it: that could forget a revocation. An operator signing key that the operator's JWT does
// not list lets the state load; every signature then fails with ErrSigningKeyNotListed.
func LoadIssuer(state string, f IssuerFiles) (*Operator, error) {
	include, ok, err := ReadFile(Path(state, IncludeRel), IncludeRel)
	switch {
	case err != nil:
		return nil, badState(err)
	case !ok:
		return nil, badInclude("missing")
	}
	p, err := ParseInclude(include)
	if err != nil {
		return nil, err
	}
	included := p.AppJWT
	app, ok, err := ReadFile(Path(state, AppRel), AppRel)
	switch {
	case err != nil:
		return nil, badState(err)
	case !ok:
		return nil, badState(errors.New(AppRel + " is missing: run make up: it moves the account JWT back after hostctl rollback"))
	}
	p.AppJWT, p.AppFile = string(bytes.TrimSpace(app)), AppRel

	var k Keys
	usable := false
	defer func() {
		if !usable {
			(&Operator{signerKP: k.AgentSigner, opSignerKP: k.OperatorSigner}).Wipe()
		}
	}()
	for _, s := range []struct {
		path, rel string
		kp        *nkeys.KeyPair
	}{{f.OperatorSigner, SigningKeyRel, &k.OperatorSigner}, {f.AgentSigner, OperatorDir + "/" + signerSeedFile, &k.AgentSigner}} {
		if s.path == "" {
			continue
		}
		if *s.kp, err = readSeed(s.path, s.rel); err != nil {
			return nil, badState(err)
		}
	}
	o, err := Assemble(p, k)
	if err != nil {
		return nil, badState(err)
	}
	asIncluded := *o // the keys that the include names must be those of the JWTs it holds
	asIncluded.appJWT = included
	if !bytes.Equal(asIncluded.renderInclude(), include) {
		return nil, badInclude("its account keys are not those of its JWTs")
	}
	usable = true
	return o, nil
}

// readSeed reads one nkey seed. No error quotes a byte of it.
func readSeed(path, rel string) (nkeys.KeyPair, error) {
	file, ok, err := ReadFile(path, rel)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%s is missing: run make up", rel)
	}
	defer clear(file)
	kp, err := nkeys.FromSeed(bytes.TrimSpace(file))
	if err != nil {
		return nil, fmt.Errorf("%s: not an nkey seed", rel)
	}
	return kp, nil
}
