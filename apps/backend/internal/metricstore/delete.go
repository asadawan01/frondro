package metricstore

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"time"
)

const (
	deletePath = "/api/v1/admin/tsdb/delete_series"
	mergePath  = "/internal/force_merge"
)

// deleter sends the key alone, in a POST form body: never in a URL, which the store logs, and with
// no Basic Auth, which the key-protected paths skip (D4; R5; F4). It takes no read slot.
type deleter struct {
	core
	key string
}

// NewDeleter checks cfg and reads keyFile once: a regular file holding 1-1024 bytes after trailing
// whitespace is trimmed. Anything else is ErrInvalidConfig naming METRICSTORE_DELETE_KEY_FILE. The
// key is never logged or put in an error; no password is read or sent.
func NewDeleter(cfg Config, keyFile string) (Deleter, error) {
	d := &deleter{}
	if err := d.init(cfg, false); err != nil {
		return nil, err
	}
	key, err := readSecret(keyFile, EnvDeleteKeyFile)
	if err != nil {
		return nil, err
	}
	d.key = key
	return d, nil
}

// Delete removes every series of scope on tier. The store's delete is synchronous and idempotent: a
// repeat answers 204 (F2). Space is freed only by a merge (ForceMerge).
func (d *deleter) Delete(ctx context.Context, tier Tier, scope Scope) error {
	if err := tier.Validate(); err != nil {
		return err
	}
	sel, err := selector(scope)
	if err != nil {
		return err
	}
	form := url.Values{"match[]": {sel}, "authKey": {d.key}}
	return d.post(ctx, "delete", tier, deletePath, form)
}

// ForceMerge starts a merge of month's partition (UTC) on tier; it returns at once while the store
// merges in the background. The store accepts any prefix, so the month is validated here (F5).
func (d *deleter) ForceMerge(ctx context.Context, tier Tier, month time.Time) error {
	if err := tier.Validate(); err != nil {
		return err
	}
	prefix, err := PartitionPrefix(month)
	if err != nil {
		return err
	}
	form := url.Values{"partition_prefix": {prefix}, "authKey": {d.key}}
	return d.post(ctx, "merge", tier, mergePath, form)
}

func (d *deleter) post(ctx context.Context, op string, tier Tier, path string, form url.Values) error {
	r := request{op: op, tier: tier, method: http.MethodPost, path: path, contentType: formContentType, body: []byte(form.Encode())}
	return d.send(ctx, r, func(io.Reader) error { return nil })
}

// PartitionPrefix is month's force-merge partition, YYYY_MM in UTC, for a year from 1970 to 9999
// (D11).
func PartitionPrefix(month time.Time) (string, error) {
	m := month.UTC()
	if m.Year() < 1970 || m.Year() > 9999 {
		return "", invalid("month must be in a year from 1970 to 9999")
	}
	return m.Format("2006_01"), nil
}
