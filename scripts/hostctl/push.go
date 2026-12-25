package main

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"

	"github.com/asadawan01/frondro/internal/identitystate"
)

const natsClientPort = "4222"

// resolvePushTarget applies spec L1-M3-I09 D8: -server defaults to tls://<NATS_PUBLISH_ADDR or
// 127.0.0.1>:4222, the address `make up` provisions through, and must be tls://host:port with no userinfo
// or path (invariant 10); -tls-ca defaults to <state>/pki/ca.crt. Every error is invalid local input
// (exit 2).
func resolvePushTarget(env lookupEnv, state, serverFlag, caFlag string) (identitystate.PushTarget, error) {
	if serverFlag == "" {
		addr, err := parseNATSPublishAddr(env(natsPublishAddrEnv))
		if err != nil {
			return identitystate.PushTarget{}, err
		}
		serverFlag = "tls://" + net.JoinHostPort(addr.String(), natsClientPort)
	}
	if caFlag == "" {
		caFlag = filepath.Join(state, pkiDirName, caCertFile)
	}
	t, err := identitystate.NewPushTarget(serverFlag, caFlag)
	switch {
	case errors.Is(err, identitystate.ErrNotURL):
		return t, fmt.Errorf("-server: %w", err)
	case err != nil:
		return t, fmt.Errorf("-server %w", err)
	}
	return t, nil
}
