package main

import "github.com/asadawan01/frondro/apps/backend/internal/admission"

// The stream and durable, granted literally in deploy/nats/permissions.json users.metrics-writer,
// so they are constants in the durable's own package (P01 H3; as archive/names.go's are).
const (
	StreamMetrics  = "OBS_METRICS"
	ConsumerWriter = "metrics-writer"
)

// The writer's reasons of metrics_writer_batches_rejected_total, beside admission's
// invalid_subject and host_mismatch (spec §6.4). Each is terminal: redelivery cannot fix it.
const (
	ReasonUndecodable    admission.Reason = "undecodable"
	ReasonMalformedBatch admission.Reason = "malformed_batch"
	ReasonHostLimit      admission.Reason = "host_limit"
	ReasonStoreRefused   admission.Reason = "store_refused"
)

// The reasons of metrics_writer_samples_dropped_total, metrics_writer_store_errors_total and
// metrics_writer_rollup_errors_total (L2-M1-B03 D21: unavailable, auth, busy, timeout, refused,
// restarted).
const (
	dropInvalid = "invalid"
	dropTooOld  = "too_old"
	dropTooNew  = "too_new"

	errUnavailable = "unavailable"
	errAuth        = "auth"
	errRestarted   = "restarted"
	errState       = "state"
	errBusy        = "busy"
	errTimeout     = "timeout"
	errRefused     = "refused"
)

// The reasons of metrics_writer_cleanup_deleted_total (spec L2-M1-B04 D25); its errors use the
// error reasons above, without restarted.
const (
	reasonRetention = "retention"
	reasonBudget    = "budget"
)
