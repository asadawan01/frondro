### 3.7 Observability (the §31 catalogue)

The L1 set plus the §31 metrics not yet emitted:
- `active_browser_connections`, `active_log_subscriptions`, `active_stats_subscriptions`, `active_docker_stats_streams`;
- `log_entries_read_total`, `log_entries_jetstream_published_total`, `log_entries_centrifugo_published_total`, `log_bytes_read_total`, `log_bytes_jetstream_published_total`;
- `nats_request_errors_total`, `nats_reconnects_total`, `nats_stats_messages_received_total`;
- `jetstream_publish_ack_total`, `jetstream_consumer_ack_pending`, `jetstream_stream_bytes`;
- `agent_queue_depth`, `backend_queue_depth`;
- the four latency histograms;
- `log_entries_dropped_after_consumption_total` (the third distinction).

Agent-side values ride the heartbeat as additive fields where the backend cannot observe them. Labels stay bounded to `host_id`, `reason`, `status` and a closed `role` set.

(L1 🔶23) The `metrics-writer`'s own counters and gauges (batches and samples written, rejected and dropped; ingest lag; the rollup watermark's lag and gaps; cleanup deletions) are named by the M1 task that builds it, which adds them to this list and to `packages/metrics` in one change (§9 item 8). They use the same bounded labels. The series in the metric stores (§3.4.8) are a separate data plane, labelled per container; they are not app metrics.

The writer's names (`L2-M1-B02`; `L2-M1-B03` and `L2-M1-B04` add the rollup's and cleanup's here):

```text
metrics_writer_batches_written_total       {host_id}           (L1 🔶23: batches the raw tier holds durably, acked)
metrics_writer_samples_written_total       {host_id}           (L1 🔶23: their samples, one value of one series at one time)
metrics_writer_batches_rejected_total      {host_id, reason}   (L1 🔶23: terminated: invalid_subject, host_mismatch, undecodable, malformed_batch, host_limit, store_refused)
metrics_writer_batches_dropped_total                           (L1 🔶23: discarded by OBS_METRICS before they were stored)
metrics_writer_samples_dropped_total       {reason}            (L1 🔶23: invalid, too_old, too_new)
metrics_writer_ingest_lag_seconds          {host_id}           (L1 🔶23: now minus the newest durably stored sample)
metrics_writer_consumer_pending                                (L1 🔶23: messages not yet delivered to the durable)
metrics_writer_store_errors_total          {reason}            (L1 🔶23: unavailable, auth, restarted, state)
metrics_writer_store_auth_retries_total                        (L1 🔶23: 401s retried once, L2-M1-B01 D2)
metrics_writer_state_records_evicted_total {host_id}           (L1 🔶23: records dropped at the 4096 bound)
metrics_writer_rollup_watermark_lag_seconds {host_id}          (L1 🔶23: now minus the end of the host's newest final rollup window, L2-M1-B03)
metrics_writer_rollup_gap_windows_total    {host_id}           (L1 🔶23: windows skipped past the raw retention, counted)
metrics_writer_rollup_late_samples_total   {host_id}           (L1 🔶23: raw samples stored after their window was rolled; never in the rollup tier)
metrics_writer_rollup_errors_total         {reason}            (L1 🔶23: unavailable, auth, busy, timeout, refused, restarted)
metrics_writer_cleanup_deleted_total       {host_id, reason}   (L1 🔶23: removed containers deleted from both tiers: retention, budget, L2-M1-B04)
metrics_writer_cleanup_errors_total        {reason}            (L1 🔶23: cleanup store calls failed or refused: unavailable, auth, busy, timeout, refused)
metrics_writer_cleanup_untracked_total     {host_id}           (L1 🔶23: removed containers with series evicted at the 4096 bound; cleanup can no longer reach them)
metrics_writer_rollup_budget_exceeded                          (L1 🔶23: 1 while the rollup tier is over its budget and no tracked removed container is left, L2-M1-B04)
```
