package metrics

// The L1_SCOPE.md §3.7 metric names: the MVP's nine, plus three, plus the archive's seven (🔶22;
// spec L1-M8-A07 §6.2). This is the only place they are
// written; later tasks increment the handles on Agent and Backend rather than register new names.
// Label sets follow the scope annotations, in their order.
const (
	ActiveDockerLogStreams             = "active_docker_log_streams"
	ActiveStreamLeases                 = "active_stream_leases"
	LogEntriesDroppedTotal             = "log_entries_dropped_total"
	QueueOverflowTotal                 = "queue_overflow_total"
	JetStreamPublishErrorsTotal        = "jetstream_publish_errors_total"
	JetStreamConsumerPending           = "jetstream_consumer_pending"
	JetStreamConsumerRedeliveriesTotal = "jetstream_consumer_redeliveries_total"
	NATSNoResponderTotal               = "nats_no_responder_total"
	CentrifugoPublishErrorsTotal       = "centrifugo_publish_errors_total"
	ActiveAgentHeartbeats              = "active_agent_heartbeats"
	TelemetryRejectedTotal             = "telemetry_rejected_total"
	HostStatus                         = "host_status"

	// The archive collector's (L1_SCOPE.md §3.3.6, §3.7; L1 🔶22). They leave the agent only in
	// the collector's once-a-minute counters line: the agent opens no listener (spec D3).
	ArchiveContainers                  = "archive_containers"
	ArchiveLinesPublishedTotal         = "archive_lines_published_total"
	ArchiveBytesPublishedTotal         = "archive_bytes_published_total"
	ArchivePublishRetriesTotal         = "archive_publish_retries_total"
	ArchiveBackpressureSecondsTotal    = "archive_backpressure_seconds_total"
	ArchiveOutOfOrderTotal             = "archive_out_of_order_total"
	ArchiveContainerRemovedBehindTotal = "archive_container_removed_behind_total"
)

// Agent holds the metrics the agent process owns, each registered at zero. ArchiveContainers
// registers with no series; the collector sets its four once it starts (spec L1-M8-A07 §6.2).
type Agent struct {
	Registry                                                                *Registry
	ActiveDockerLogStreams, ActiveStreamLeases                              *Gauge
	LogEntriesDroppedTotal, QueueOverflowTotal, JetStreamPublishErrorsTotal *Counter

	ArchiveContainers *GaugeVec // {state}: following, backfilling, drained, over_cap
	ArchiveLinesPublishedTotal, ArchiveBytesPublishedTotal, ArchivePublishRetriesTotal,
	ArchiveBackpressureSecondsTotal, ArchiveOutOfOrderTotal, ArchiveContainerRemovedBehindTotal *Counter
}

// NewAgent returns a fresh registry holding the agent's twelve metrics.
func NewAgent() *Agent {
	r := NewRegistry()
	return &Agent{
		Registry:                    r,
		ActiveDockerLogStreams:      r.Gauge(ActiveDockerLogStreams, "Docker log streams the agent currently has open."),
		ActiveStreamLeases:          r.Gauge(ActiveStreamLeases, "Stream leases the agent currently holds for requesters."),
		LogEntriesDroppedTotal:      r.Counter(LogEntriesDroppedTotal, "Log entries the agent dropped under backpressure."),
		QueueOverflowTotal:          r.Counter(QueueOverflowTotal, "Times a bounded agent queue overflowed and applied its drop policy."),
		JetStreamPublishErrorsTotal: r.Counter(JetStreamPublishErrorsTotal, "JetStream publishes by the agent that failed."),

		ArchiveContainers: r.GaugeVec(ArchiveContainers,
			"Containers the archive collector tracks, by state: following, backfilling, drained, over_cap.", LabelState),
		ArchiveLinesPublishedTotal: r.Counter(ArchiveLinesPublishedTotal,
			"Archive entries, lines or line pieces, that JetStream acknowledged."),
		ArchiveBytesPublishedTotal: r.Counter(ArchiveBytesPublishedTotal,
			"Log bytes (entry data) in archive batches JetStream acknowledged."),
		ArchivePublishRetriesTotal: r.Counter(ArchivePublishRetriesTotal,
			"Archive batch publishes retried after a refusal or a transport failure."),
		ArchiveBackpressureSecondsTotal: r.Counter(ArchiveBackpressureSecondsTotal,
			"Container-seconds the archive collector held a batch it could not publish, not reading Docker."),
		ArchiveOutOfOrderTotal: r.Counter(ArchiveOutOfOrderTotal,
			"Archive lines dropped because their timestamp stepped back below an earlier line of the same stream in one read."),
		ArchiveContainerRemovedBehindTotal: r.Counter(ArchiveContainerRemovedBehindTotal,
			"Containers destroyed before the archive read their whole log; their unread lines are lost."),
	}
}

// Backend holds the metrics the backend process owns. Unlabelled ones register at 0; labelled
// ones register with no series, which the backend creates once its host registry has loaded
// (spec L1-M2-X06 D4).
type Backend struct {
	Registry                                                         *Registry
	JetStreamConsumerPending, ActiveAgentHeartbeats                  *Gauge
	JetStreamConsumerRedeliveriesTotal, CentrifugoPublishErrorsTotal *Counter
	NATSNoResponderTotal                                             *CounterVec // {host_id}
	TelemetryRejectedTotal                                           *CounterVec // {host_id, reason}
	HostStatus                                                       *GaugeVec   // {host_id, status}; L1-M2-B05 sets it
}

// NewBackend returns a fresh registry holding the backend's seven metrics.
func NewBackend() *Backend {
	r := NewRegistry()
	return &Backend{
		Registry:                           r,
		JetStreamConsumerPending:           r.Gauge(JetStreamConsumerPending, "Messages pending on the backend's JetStream consumers."),
		ActiveAgentHeartbeats:              r.Gauge(ActiveAgentHeartbeats, "Registered hosts whose agent heartbeat is fresh."),
		JetStreamConsumerRedeliveriesTotal: r.Counter(JetStreamConsumerRedeliveriesTotal, "JetStream messages redelivered to the backend's consumers."),
		CentrifugoPublishErrorsTotal:       r.Counter(CentrifugoPublishErrorsTotal, "Centrifugo publishes by the backend that failed."),
		NATSNoResponderTotal: r.CounterVec(NATSNoResponderTotal,
			"Core NATS requests from the backend that found no responder, by host.", LabelHostID),
		TelemetryRejectedTotal: r.CounterVec(TelemetryRejectedTotal,
			"Telemetry messages the backend rejected, by the subject's host and reason.", LabelHostID, LabelReason),
		HostStatus: r.GaugeVec(HostStatus,
			"1 for each host's current status, 0 for its other statuses.", LabelHostID, LabelStatus),
	}
}

// The archiver's (L1_SCOPE.md §3.4.18, §3.7; L1 🔶22; spec L1-M8-B25 §6.10, D7). The archiver
// is its own process and serves only these: it never re-serves a backend name.
const (
	ArchiveLinesWrittenTotal       = "archive_lines_written_total"
	ArchiveBytesWrittenTotal       = "archive_bytes_written_total"
	ArchiveDuplicatesDroppedTotal  = "archive_duplicates_dropped_total"
	ArchiveRejectedTotal           = "archive_rejected_total"
	ArchiveStoreErrorsTotal        = "archive_store_errors_total"
	ArchiveExpiredUnarchivedTotal  = "archive_expired_unarchived_total"
	ArchiveConsumerPending         = "archive_consumer_pending"
	ArchiveHorizonTimestampSeconds = "archive_horizon_timestamp_seconds"
)

// Archiver holds the metrics the archiver process owns. Its host_id values are verified subject
// hosts, at most 1024 (admission.Rejections' bound): the archiver holds no host registry (D7).
type Archiver struct {
	Registry                                                     *Registry
	LinesWrittenTotal, BytesWrittenTotal, DuplicatesDroppedTotal *CounterVec // {host_id}
	RejectedTotal                                                *CounterVec // {host_id, reason}
	StoreErrorsTotal                                             *CounterVec // {reason}: unavailable, auth, dropped, restarted, state
	ExpiredUnarchivedTotal                                       *Counter
	ConsumerPending                                              *Gauge
	HorizonTimestampSeconds                                      *GaugeVec // {host_id}
}

// NewArchiver returns a fresh registry holding the archiver's eight metrics.
func NewArchiver() *Archiver {
	r := NewRegistry()
	return &Archiver{
		Registry: r,
		LinesWrittenTotal: r.CounterVec(ArchiveLinesWrittenTotal,
			"Archive entries the store holds durably, acked, by host.", LabelHostID),
		BytesWrittenTotal: r.CounterVec(ArchiveBytesWrittenTotal,
			"Log bytes (entry data) of the archive entries the store holds durably, by host.", LabelHostID),
		DuplicatesDroppedTotal: r.CounterVec(ArchiveDuplicatesDroppedTotal,
			"Archive entries at or below their stream's high-water mark, dropped as already stored, by host.", LabelHostID),
		RejectedTotal: r.CounterVec(ArchiveRejectedTotal,
			"Archive batches the archiver terminated or ignored, by the subject's host and reason.", LabelHostID, LabelReason),
		StoreErrorsTotal: r.CounterVec(ArchiveStoreErrorsTotal,
			"Log store and state document failures: unavailable, auth, dropped, restarted, state.", LabelReason),
		ExpiredUnarchivedTotal: r.Counter(ArchiveExpiredUnarchivedTotal,
			"Archive batches that expired from OBS_ARCHIVE before the archiver stored them."),
		ConsumerPending: r.Gauge(ArchiveConsumerPending, "Messages pending on the log-archiver durable."),
		HorizonTimestampSeconds: r.GaugeVec(ArchiveHorizonTimestampSeconds,
			"Source time, in Unix seconds, of the newest archive line the store holds durably, by host.", LabelHostID),
	}
}

// The metrics-writer's ingest, rollup and cleanup names (L2_SCOPE.md §3.7, the fenced block after
// the writer paragraph; spec L2-M1-B02 §6.10, D5, D7; spec L2-M1-B03 §6.9, D21; spec L2-M1-B04 §6.9,
// D25). The writer is its own process and serves only these.
const (
	MetricsWriterBatchesWrittenTotal      = "metrics_writer_batches_written_total"
	MetricsWriterSamplesWrittenTotal      = "metrics_writer_samples_written_total"
	MetricsWriterBatchesRejectedTotal     = "metrics_writer_batches_rejected_total"
	MetricsWriterBatchesDroppedTotal      = "metrics_writer_batches_dropped_total"
	MetricsWriterSamplesDroppedTotal      = "metrics_writer_samples_dropped_total"
	MetricsWriterIngestLagSeconds         = "metrics_writer_ingest_lag_seconds"
	MetricsWriterConsumerPending          = "metrics_writer_consumer_pending"
	MetricsWriterStoreErrorsTotal         = "metrics_writer_store_errors_total"
	MetricsWriterStoreAuthRetriesTotal    = "metrics_writer_store_auth_retries_total"
	MetricsWriterStateRecordsEvictedTotal = "metrics_writer_state_records_evicted_total"

	MetricsWriterRollupWatermarkLagSeconds = "metrics_writer_rollup_watermark_lag_seconds" //nolint:gosec // G101: a metric name ("pW"), not a credential
	MetricsWriterRollupGapWindowsTotal     = "metrics_writer_rollup_gap_windows_total"     //nolint:gosec // G101: a metric name ("pW"), not a credential
	MetricsWriterRollupLateSamplesTotal    = "metrics_writer_rollup_late_samples_total"
	MetricsWriterRollupErrorsTotal         = "metrics_writer_rollup_errors_total"

	MetricsWriterCleanupDeletedTotal   = "metrics_writer_cleanup_deleted_total"
	MetricsWriterCleanupErrorsTotal    = "metrics_writer_cleanup_errors_total"
	MetricsWriterCleanupUntrackedTotal = "metrics_writer_cleanup_untracked_total"
	MetricsWriterRollupBudgetExceeded  = "metrics_writer_rollup_budget_exceeded"
)

// MetricsWriter holds the metrics the metrics-writer process owns (L2_SCOPE.md §3.7; spec
// L2-M1-B02 D7). host_id values are verified subject hosts, at most 1024 (the lane bound).
type MetricsWriter struct {
	Registry                                 *Registry
	BatchesWrittenTotal, SamplesWrittenTotal *CounterVec // {host_id}
	BatchesRejectedTotal                     *CounterVec // {host_id, reason}
	BatchesDroppedTotal                      *Counter
	SamplesDroppedTotal                      *CounterVec // {reason}: invalid, too_old, too_new
	IngestLagSeconds                         *GaugeVec   // {host_id}
	ConsumerPending                          *Gauge
	StoreErrorsTotal                         *CounterVec // {reason}: unavailable, auth, restarted, state
	StoreAuthRetriesTotal                    *Counter
	StateRecordsEvictedTotal                 *CounterVec // {host_id}

	RollupWatermarkLagSeconds *GaugeVec   // {host_id}
	RollupGapWindowsTotal     *CounterVec // {host_id}
	RollupLateSamplesTotal    *CounterVec // {host_id}
	RollupErrorsTotal         *CounterVec // {reason}: unavailable, auth, busy, timeout, refused, restarted

	CleanupDeletedTotal   *CounterVec // {host_id, reason}: retention, budget
	CleanupErrorsTotal    *CounterVec // {reason}: unavailable, auth, busy, timeout, refused
	CleanupUntrackedTotal *CounterVec // {host_id}
	RollupBudgetExceeded  *Gauge
}

// NewMetricsWriter returns a fresh registry holding the writer's eighteen metrics, ten of ingest,
// four of the rollup and four of cleanup; the vectors register no series until used.
func NewMetricsWriter() *MetricsWriter {
	r := NewRegistry()
	return &MetricsWriter{
		Registry: r,
		BatchesWrittenTotal: r.CounterVec(MetricsWriterBatchesWrittenTotal,
			"Metrics batches the raw tier holds durably and the state document records, acked, by host.", LabelHostID),
		SamplesWrittenTotal: r.CounterVec(MetricsWriterSamplesWrittenTotal,
			"Samples (one value of one series at one time) in those batches, by host.", LabelHostID),
		BatchesRejectedTotal: r.CounterVec(MetricsWriterBatchesRejectedTotal,
			"Metrics batches the writer terminated, by the subject's host and reason.", LabelHostID, LabelReason),
		BatchesDroppedTotal: r.Counter(MetricsWriterBatchesDroppedTotal,
			"Metrics batches OBS_METRICS discarded before the writer stored them."),
		SamplesDroppedTotal: r.CounterVec(MetricsWriterSamplesDroppedTotal,
			"Samples of admitted batches the raw tier does not hold: invalid, too_old, too_new.", LabelReason),
		IngestLagSeconds: r.GaugeVec(MetricsWriterIngestLagSeconds,
			"Seconds from the newest durably stored sample to now, by host.", LabelHostID),
		ConsumerPending: r.Gauge(MetricsWriterConsumerPending, "Messages on the metrics-writer durable not yet delivered."),
		StoreErrorsTotal: r.CounterVec(MetricsWriterStoreErrorsTotal,
			"Raw tier and state document failures: unavailable, auth, restarted, state.", LabelReason),
		StoreAuthRetriesTotal: r.Counter(MetricsWriterStoreAuthRetriesTotal,
			"401s the metric-store client retried once (L2-M1-B01 D2)."),
		StateRecordsEvictedTotal: r.CounterVec(MetricsWriterStateRecordsEvictedTotal,
			"Container records dropped from a host's state document at its 4096-record bound.", LabelHostID),

		RollupWatermarkLagSeconds: r.GaugeVec(MetricsWriterRollupWatermarkLagSeconds,
			"Seconds from the host's rollup watermark (the end of the newest final rollup window) to now, once it is set, by host.", LabelHostID),
		RollupGapWindowsTotal: r.CounterVec(MetricsWriterRollupGapWindowsTotal,
			"Rollup windows skipped because the host was further behind than the raw tier's retention, by host.", LabelHostID),
		RollupLateSamplesTotal: r.CounterVec(MetricsWriterRollupLateSamplesTotal,
			"Raw samples stored after their window was rolled up; they never reach the rollup tier, by host.", LabelHostID),
		RollupErrorsTotal: r.CounterVec(MetricsWriterRollupErrorsTotal,
			"Rollup steps that failed or were refused: unavailable, auth, busy, timeout, refused, restarted.", LabelReason),

		CleanupDeletedTotal: r.CounterVec(MetricsWriterCleanupDeletedTotal,
			"Removed containers whose series cleanup deleted from both metric tiers, by host and reason: retention, budget.", LabelHostID, LabelReason),
		CleanupErrorsTotal: r.CounterVec(MetricsWriterCleanupErrorsTotal,
			"Cleanup store calls that failed or were refused: unavailable, auth, busy, timeout, refused.", LabelReason),
		CleanupUntrackedTotal: r.CounterVec(MetricsWriterCleanupUntrackedTotal,
			"Removed containers with stored series evicted from a host's state document at its 4096-record bound; cleanup can no longer delete them.", LabelHostID),
		RollupBudgetExceeded: r.Gauge(MetricsWriterRollupBudgetExceeded,
			"1 while the rollup tier is over METRICS_ROLLUP_MAX_DISK and no removed container the writer tracks is left to delete, else 0."),
	}
}
