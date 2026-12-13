package logstore

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/asadawan01/frondro/packages/subjects"
)

// The store's delete task API (spec L1-M9-B28 D12; §7 F1–F10). Backend only: the archiver never
// builds a Deleter and holds no key (D4, D5).
const (
	deleteRunPath      = "/delete/run_task"
	deleteTasksPath    = "/delete/active_tasks"
	maxDeleteTasksBody = 1 << 20 // an active-task list at or past this is refused, never truncated
	formContentType    = "application/x-www-form-urlencoded"
)

// Deleter starts and reads the store's delete tasks. It holds no state and no lock, and takes no
// read slot (D14).
type Deleter interface {
	// Delete starts a task that deletes every row of scope's stream with _time at or before the
	// store's clock when the task starts. It returns once the store has queued the task.
	Delete(ctx context.Context, scope Scope) error
	// Deleting reports whether a task naming scope's stream is queued or running.
	Deleting(ctx context.Context, scope Scope) (bool, error)
}

type deleter struct {
	c       *client
	key     string
	timeout time.Duration
}

// NewDeleter builds the client over newClient(cfg) and reads keyFile once: a regular file holding
// 1-1024 bytes after trailing whitespace is trimmed (the store's rule). Anything else is
// ErrInvalidConfig naming LOGSTORE_DELETE_KEY_FILE. The key is never logged or put in an error.
func NewDeleter(cfg Config, keyFile string) (Deleter, error) {
	c, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	key, err := readSecret(keyFile, EnvDeleteKeyFile)
	if err != nil {
		return nil, err
	}
	return &deleter{c: c, key: key, timeout: cfg.QueryTimeout}, nil
}

// Delete posts run_task with authKey and the stream filter in a form body, never the URL: the
// store logs a URL-query authKey verbatim and masks a form one (§7 F9). The filter is stream-only,
// so the store drops whole blocks (F10). A 2xx without a task id is ErrUnavailable.
func (d *deleter) Delete(ctx context.Context, scope Scope) error {
	if err := checkScope(scope); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	form := url.Values{"authKey": {d.key}, "filter": {scopeExpr(scope)}}.Encode()
	body, err := d.call(ctx, "delete", deleteRunPath, form, errBodyCap)
	if err != nil {
		return err
	}
	var reply struct {
		TaskID string `json:"task_id"`
	}
	if json.Unmarshal(body, &reply) != nil || reply.TaskID == "" {
		return fmt.Errorf("%w: delete: a reply without a task id", ErrUnavailable)
	}
	return nil
}

// Deleting posts active_tasks and reports whether some listed task's filter names both scope's
// host_id and container_id as quoted literals: tolerant of the store's rendering (§7 F6), and the
// closing quote keeps host_01 apart from host_010.
func (d *deleter) Deleting(ctx context.Context, scope Scope) (bool, error) {
	if err := checkScope(scope); err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	body, err := d.call(ctx, "delete status", deleteTasksPath, url.Values{"authKey": {d.key}}.Encode(), maxDeleteTasksBody)
	if err != nil {
		return false, err
	}
	var tasks []struct {
		Filter string `json:"filter"`
	}
	if json.Unmarshal(body, &tasks) != nil {
		return false, fmt.Errorf("%w: delete status: a malformed task list", ErrUnavailable)
	}
	host, container := "host_id="+lit(scope.HostID), "container_id="+lit(scope.ContainerID)
	for _, t := range tasks {
		if strings.Contains(t.Filter, host) && strings.Contains(t.Filter, container) {
			return true, nil
		}
	}
	return false, nil
}

// call posts one form and reads a 2xx reply up to limit; a reply that reaches limit is refused,
// never truncated (fail closed). post's status map applies, and no reply text reaches an error.
func (d *deleter) call(ctx context.Context, op, path, form string, limit int64) ([]byte, error) {
	resp, err := d.c.post(ctx, op, path, formContentType, []byte(form))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	switch {
	case err != nil && ctx.Err() != nil:
		return nil, fmt.Errorf("logstore: %s: %w", op, ctx.Err())
	case err != nil:
		return nil, fmt.Errorf("%w: %s: reading the reply: %v", ErrUnavailable, op, err)
	case int64(len(body)) >= limit:
		return nil, fmt.Errorf("%w: %s: the reply reaches %d bytes", ErrUnavailable, op, limit)
	}
	return body, nil
}

// checkScope validates the one stream a delete names before any request (invariant 4): an empty
// or malformed scope never reaches the store.
func checkScope(s Scope) error {
	switch {
	case subjects.ValidateHostID(s.HostID) != nil:
		return invalid("host_id")
	case !isFullContainerID(s.ContainerID):
		return invalid("container_id is not 64 lowercase hex")
	}
	return nil
}
