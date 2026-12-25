package identitystate

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/natsgrants"
)

// What hostctl init makes for the issuer service (spec L2-M5-I08 §6.1): the operator signing key, which can
// sign account JWTs and can be withdrawn without replacing the operator, and a user of the system account.
// issuer/ never holds operator.nk, so it can be mounted.
const (
	IssuerDir      = "issuer"
	SigningKeyRel  = IssuerDir + "/operator-signing.nk"
	SystemCredsRel = IssuerDir + "/system.creds"
)

// The issuer's system-account user. Its two subjects are the server's own account API, so they live here
// beside its grants, as the pusher's do, and never in packages/subjects or permissions.json (D6).
const (
	sysAccountInfo = "$SYS.REQ.ACCOUNT.%s.INFO"
	issuerUser     = "issuer"
	issuerInbox    = "_INBOX_issuer.>" // its own prefix: _INBOX.> would show it the replies to the pusher (D11)
)

// IssuerPlan is what init must write for the issuer. It holds seeds and prints none.
type IssuerPlan struct {
	KeyVerb         string   // "created" or "kept"
	OperatorReasons []string // why operator.jwt changes; empty: kept
	AppReasons      []string // why APP was re-signed here; empty: not
	User            UserPlan // Name "issuer"

	seed []byte // the signing key's file when new
}

// PlanIssuer makes o trust exactly the operator signing key on disk, or a new one when there is none, and
// plans the issuer's system user. It changes o in memory only. fresh says that no operator existed: what is
// in issuer/ then belongs to none, and is made new without being read (D18).
func (o *Operator) PlanIssuer(state string, fresh bool) (*IssuerPlan, error) {
	p := &IssuerPlan{}
	pub := ""
	if !fresh {
		var err error
		if pub, err = readSigningKey(state); err != nil {
			return nil, err
		}
	}
	p.KeyVerb = "kept"
	if pub == "" {
		kp, err := nkeys.CreateOperator()
		if err != nil {
			return nil, fmt.Errorf("creating the operator signing key: %w", err)
		}
		if pub, err = kp.PublicKey(); err != nil {
			return nil, fmt.Errorf("the operator signing public key: %w", err)
		}
		seed, err := kp.Seed()
		if err != nil {
			return nil, fmt.Errorf("the seed of %s: %w", SigningKeyRel, err)
		}
		p.KeyVerb, p.seed = "created", append(slices.Clone(seed), '\n')
	}
	if want := (jwt.StringList{pub}); !slices.Equal(o.op.SigningKeys, want) {
		reason := "signing key added"
		if len(o.op.SigningKeys) > 0 {
			reason = "signing key replaced"
		}
		if err := o.trustSigningKeys(want); err != nil {
			return nil, err
		}
		p.OperatorReasons = []string{reason}
		if !o.op.DidSign(o.app) { // the key that signed it was just withdrawn
			if err := o.reencodeApp(func(*jwt.AccountClaims) {}); err != nil {
				return nil, err
			}
			p.AppReasons = []string{"its signing key is no longer trusted"}
		}
	}

	by := o.sysIssuer()
	if fresh {
		p.User = UserPlan{Name: issuerUser, Verb: "created"}
		var err error
		p.User.Creds, err = mintUser(by, issuerUser, o.issuerGrants())
		return p, err
	}
	var err error
	p.User, err = planUser(state, SystemCredsRel, by, issuerUser, o.issuerGrants())
	return p, err
}

// issuerGrants are the system user's only permissions: push an account JWT, and read APP's claims back.
func (o *Operator) issuerGrants() natsgrants.Grants {
	return natsgrants.Grants{Publish: []string{sysClaimsUpdate, fmt.Sprintf(sysAccountInfo, o.appPub)}, Subscribe: []string{issuerInbox}}
}

// readSigningKey is the public key of the operator signing key on disk, "" when there is none. A file that
// holds something else is refused, never replaced.
func readSigningKey(state string) (pub string, err error) {
	file, ok, err := ReadFile(Path(state, SigningKeyRel), SigningKeyRel)
	if err != nil || !ok {
		return "", err
	}
	kp, err := nkeys.FromSeed(bytes.TrimSpace(file)) // accepts every key type
	if err == nil {
		pub, err = kp.PublicKey()
	}
	if err != nil || !nkeys.IsValidPublicOperatorKey(pub) { // the cause is not quoted: it is about a seed
		return "", errors.New(SigningKeyRel + ": not an operator nkey seed; hostctl never replaces a key: " +
			"delete the file to have a new one made (the old key is then no longer trusted)")
	}
	return pub, nil
}

// trustSigningKeys re-encodes operator.jwt with keys as its whole signing_keys list, self-signed as before.
func (o *Operator) trustSigningKeys(keys jwt.StringList) error {
	if err := needKey(o.opKP, operatorSeedFile, "signing "+operatorJWTFile); err != nil {
		return err
	}
	c, err := jwt.DecodeOperatorClaims(o.opJWT)
	if err != nil {
		return fmt.Errorf("decoding %s/%s: %w", OperatorDir, operatorJWTFile, err)
	}
	c.SigningKeys = keys
	token, err := c.Encode(o.opKP)
	if err != nil {
		return fmt.Errorf("encoding the operator: %w", err)
	}
	if c, err = jwt.DecodeOperatorClaims(token); err != nil {
		return fmt.Errorf("decoding the re-encoded operator: %w", err)
	}
	o.op, o.opJWT = c, token
	return nil
}

// WriteSigningKey writes the operator signing key's seed when it is new, before any file that names it.
func (s *Session) WriteSigningKey(p *IssuerPlan) error {
	if p.seed == nil {
		return nil
	}
	return s.Write(SigningKeyRel, p.seed, SecretMode)
}

// WriteOperatorJWT writes operator.jwt alone. When app.jwt changes too, app.jwt goes first: the other order
// could leave an APP whose signer is no longer listed, which Load refuses (D19).
func (s *Session) WriteOperatorJWT(o *Operator) error {
	return s.Write(OperatorDir+"/"+operatorJWTFile, []byte(o.opJWT+"\n"), SecretMode)
}

// WriteSystemUser writes the issuer's system.creds when it is new or changed.
func (s *Session) WriteSystemUser(p *IssuerPlan) error {
	if p.User.Creds == nil {
		return nil
	}
	return s.Write(SystemCredsRel, p.User.Creds, SecretMode)
}
