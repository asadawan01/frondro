package main

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"time"

	"github.com/nats-io/jwt/v2"
)

// rotatingDirName holds one record per pending rotation: the previous identity's user JWT, never
// its seed (spec L1-M3-I09 D2, §6.2).
const rotatingDirName = "rotating"

// hostIdentity is one verified agent identity of a host: its .creds or its rotation record.
type hostIdentity struct {
	pub    string
	iat    int64
	claims *jwt.UserClaims
	token  string // the user JWT
	rel    string // the state-relative file it was read from
}

func newHostIdentity(uc *jwt.UserClaims, token, rel string) *hostIdentity {
	return &hostIdentity{pub: uc.Subject, iat: uc.IssuedAt, claims: uc, token: token, rel: rel}
}

func credsRel(hostID string) string { return credsDirName + "/" + agentNamePrefix + hostID + ".creds" }

func rotationRel(hostID string) string {
	return operatorDirName + "/" + rotatingDirName + "/" + agentNamePrefix + hostID + ".jwt"
}

func statePath(state, rel string) string { return filepath.Join(state, filepath.FromSlash(rel)) }

// loadHostIdentity reads creds/agent-<hostID>.creds (I): absent is (nil, nil); one that does not
// verify is refused, never replaced.
func loadHostIdentity(state string, st *operatorState, hostID string) (*hostIdentity, error) {
	rel := credsRel(hostID)
	data, ok, err := readStateFile(statePath(state, rel), rel)
	if err != nil || !ok {
		return nil, err
	}
	uc, err := verifyAgentCreds(data, st, hostID)
	if err != nil {
		return nil, refuseCreds(statePath(state, rel), rel, err)
	}
	token, err := jwt.ParseDecoratedJWT(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", rel, err)
	}
	return newHostIdentity(uc, token, rel), nil
}

// loadRotation reads operator/rotating/agent-<hostID>.jwt (T): absent is (nil, nil); otherwise it
// must be a user JWT the agent signing key issued for APP with exactly the tag host:<hostID>.
func loadRotation(state string, st *operatorState, hostID string) (*hostIdentity, error) {
	rel := rotationRel(hostID)
	data, ok, err := readStateFile(statePath(state, rel), rel)
	if err != nil || !ok {
		return nil, err
	}
	token := string(bytes.TrimSpace(data))
	uc, err := jwt.DecodeUserClaims(token)
	if err != nil {
		return nil, fmt.Errorf("%s: not a valid user JWT", rel)
	}
	if err := verifyAgentClaims(uc, st, hostID); err != nil {
		return nil, fmt.Errorf("%s: %w", rel, err)
	}
	return newHostIdentity(uc, token, rel), nil
}

// revokeIdentities revokes, by user public key at max(now, iat) and never jwt.All, every identity
// APP does not revoke yet, deduplicated by key, in one re-encode of APP (D16). It returns those it
// revoked; the stored claims must then revoke every one, or it fails.
func revokeIdentities(st *operatorState, ids ...*hostIdentity) ([]*hostIdentity, error) {
	seen := map[string]bool{}
	var todo []*hostIdentity
	for _, id := range ids {
		if id == nil || seen[id.pub] {
			continue
		}
		seen[id.pub] = true
		if !st.app.IsClaimRevoked(id.claims) {
			todo = append(todo, id)
		}
	}
	if len(todo) == 0 {
		return nil, nil
	}
	_, err := reencodeAPP(st, func(c *jwt.AccountClaims) {
		t := time.Now().Unix()
		for _, id := range todo {
			c.RevokeAt(id.pub, time.Unix(max(t, id.iat), 0))
		}
	})
	if err != nil {
		return nil, err
	}
	for _, id := range todo {
		if !st.app.IsClaimRevoked(id.claims) {
			return nil, fmt.Errorf("the re-encoded APP does not revoke identity %s", id.pub)
		}
	}
	return todo, nil
}

// persistAPP writes operator/app.jwt and then re-renders nats/operator.conf from the same state,
// each only when its bytes change, so the next `make up` finds nothing to recreate (D7). It
// reports whether the include was written.
func persistAPP(state string, st *operatorState) (includeWritten bool, err error) {
	opDir, natsDir := filepath.Join(state, operatorDirName), filepath.Join(state, natsDirName)
	for _, dir := range []string{opDir, natsDir} {
		if err := ensureDir(dir); err != nil {
			return false, err
		}
	}
	for _, f := range []struct {
		dir, name string
		data      []byte
		mode      fs.FileMode
		written   *bool
	}{
		{opDir, appJWTFile, []byte(st.appJWT + "\n"), secretMode, nil},
		{natsDir, includeName, renderInclude(st), publicMode, &includeWritten},
	} {
		rel := filepath.Base(f.dir) + "/" + f.name
		old, _, err := readStateFile(filepath.Join(f.dir, f.name), rel)
		if err != nil {
			return false, err
		}
		if !bytes.Equal(old, f.data) {
			if err := writeAtomic(f.dir, f.name, f.data, f.mode); err != nil {
				return false, err
			}
			if f.written != nil {
				*f.written = true
			}
		}
		if err := chmodIfExists(filepath.Join(f.dir, f.name), f.mode); err != nil {
			return false, err
		}
	}
	return includeWritten, nil
}

// readRegistryFile reads registry/persistence.json, which remove, rotate and check never seed.
func readRegistryFile(state string) (registryDoc, error) {
	rel := registryDirName + "/" + registryName
	data, ok, err := readStateFile(statePath(state, rel), rel)
	switch {
	case err != nil:
		return registryDoc{}, err
	case !ok:
		return registryDoc{}, fmt.Errorf("no registry %s: run hostctl add first", rel)
	}
	doc, err := parseRegistry(data)
	if err != nil {
		return registryDoc{}, fmt.Errorf("registry %s: %w", rel, err)
	}
	return doc, nil
}

// audit writes the D17 stdout lines `hostctl <sub>: …` as each change lands, so a failure part
// way still shows what landed before it. The first write error is kept for the exit code.
type audit struct {
	w   io.Writer
	sub string
	err error
}

func (a *audit) line(format string, args ...any) {
	if a.err == nil {
		_, a.err = fmt.Fprintf(a.w, "hostctl "+a.sub+": "+format+"\n", args...)
	}
}

func (a *audit) failed() error {
	if a.err != nil {
		return fmt.Errorf("writing to stdout: %w", a.err)
	}
	return nil
}
