### 3.7 Observability (per-host minimum)

The metric set is the MVP's nine plus three, and (L1 🔶22) the archive's fifteen: the collector's seven, which the agent has no `/metrics` to serve and reports in its `archive collector` log line, with `archive_containers` also on the heartbeat (§3.3.6, `L1-M9-W21`), and the archiver's eight, on its own `/metrics`:

```text
active_docker_log_streams
active_stream_leases
log_entries_dropped_total
queue_overflow_total
jetstream_publish_errors_total
jetstream_consumer_pending
jetstream_consumer_redeliveries_total
nats_no_responder_total            {host_id}   (L1: label added)
centrifugo_publish_errors_total
active_agent_heartbeats                        (L1: hosts with a fresh heartbeat, arch §31)
telemetry_rejected_total           {host_id, reason}   (L1: §3.4.5, §3.4.6)
host_status                        {host_id, status}   (L1: 1 for the current status, else 0)
archive_containers                 {state}     (L1 🔶22: following, backfilling, drained, over_cap)
archive_lines_published_total                  (L1 🔶22, §3.3.6)
archive_bytes_published_total
archive_publish_retries_total
archive_backpressure_seconds_total
archive_out_of_order_total
archive_container_removed_behind_total
archive_lines_written_total        {host_id}   (L1 🔶22: archiver, entries the store holds durably)
archive_bytes_written_total        {host_id}   (L1 🔶22: archiver)
archive_duplicates_dropped_total   {host_id}   (L1 🔶22: archiver, entries at or below the mark)
archive_rejected_total             {host_id, reason}   (L1 🔶22: archiver, §3.4.18 admission)
archive_store_errors_total         {reason}    (L1 🔶22: archiver; unavailable, auth, dropped, restarted, state)
archive_expired_unarchived_total               (L1 🔶22: archiver, batches)
archive_consumer_pending                       (L1 🔶22: archiver)
archive_horizon_timestamp_seconds  {host_id}   (L1 🔶22: archiver, newest acked source time)
```
