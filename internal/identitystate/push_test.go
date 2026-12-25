package identitystate

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// TestPusher (T8): the pusher is a SYS-issued user with exactly the update subject and its inbox,
// expiring within 2 min; only data.code 200 for APP is a successful push (AC5; D9, D10).
func TestPusher(t *testing.T) {
	sysKP, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	sysPub, _ := sysKP.PublicKey()
	token, seed, err := mintPusher(sysKP)
	if err != nil {
		t.Fatal(err)
	}
	uc, err := jwt.DecodeUserClaims(token)
	if err != nil {
		t.Fatal(err)
	}
	kp, err := nkeys.FromSeed(seed)
	if err != nil {
		t.Fatalf("the pusher seed is unusable: %v", err)
	}
	if pub, _ := kp.PublicKey(); pub != uc.Subject {
		t.Error("the pusher seed does not match its JWT")
	}
	ttl := time.Until(time.Unix(uc.Expires, 0))
	if uc.Issuer != sysPub || uc.IssuerAccount != "" || !slices.Equal(uc.Pub.Allow, jwt.StringList{"$SYS.REQ.CLAIMS.UPDATE"}) ||
		!slices.Equal(uc.Sub.Allow, jwt.StringList{"_INBOX.>"}) || len(uc.Pub.Deny)+len(uc.Sub.Deny) > 0 || ttl <= 0 || ttl > 2*time.Minute {
		t.Errorf("pusher issuer %s issuer_account %q pub %v sub %v ttl %v; want SYS, none, exactly the update subject and _INBOX.>, 0 < ttl <= 2m",
			uc.Issuer, uc.IssuerAccount, uc.Pub, uc.Sub, ttl)
	}

	const app = "AAPP"
	for _, row := range []struct {
		reply, inErr string
	}{
		{`{"server":{},"data":{"account":"AAPP","code":200,"message":"jwt updated"}}`, ""},
		{`{"error":{"account":"AAPP","code":500,"description":"jwt validation failed - bad"}}`, "jwt validation failed - bad"},
		{`{}`, "no data"},
		{`{"data":{"account":"AOTHER","code":200}}`, "want code 200 for APP"},
		{`not json`, "not JSON"},
	} {
		err := parsePushReply([]byte(row.reply), app)
		if (row.inErr == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), row.inErr)) {
			t.Errorf("parsePushReply(%s): %v; want error containing %q", row.reply, err, row.inErr)
		}
	}
}
