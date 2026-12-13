// The suite's legs: MVP-M3-X05's drills (spec_MVP-M3-X05.md §6.6), MVP-M3-X06's legs 8-12, and
// MVP-M5-X08's legs 13-15 plus its deltas to 1, 2b, 9 and 12 (spec_MVP-M5-X08.md §6.3). Each leg
// states its bound BEFORE it injects, names the path it observes, and returns a D15 record —
// PASS, FAIL, or INCONCLUSIVE when the injection cannot be shown to have happened — plus the
// X08 `timing` headline (HEADLINES below).
//
// A FAIL is a finding: recorded and raised in review, never tuned away (X05 D16). Nothing here
// edits the system under test.
import { compose, docker, log, nowMs, redact, r2, median, scrapeMetrics, sleep, RssSampler, subjectSuffix,
  channelHistory, centrifugoApiKey, centrifugoInfo, composePs, onCleanup, envFileValue, networksOf, networkConnect,
  networkDisconnect, BACKEND_ORIGIN, HOST_ID } from './rig.mjs';

// ---------- shared observation helpers ----------
const CLOSE_MSG = 'stream closed after idle grace'; // leases.go:141 — the exact close instant
const RPC_HANDLED_MSG = 'rpc handled'; //              natsclient/streamcontrol.go:161
const STOP_SUFFIX = 'logs.stop'; //                    the suffix D12 matches instead of the subject
const WARNING_DELIVERED_MSG = 'stream warning delivered'; // the agent's own record that a StreamWarning landed
const QUEUE_OVERFLOW_MSG = 'publish queue overflowed'; //    invariant 5, live: the bound and the eviction
// publishers.go:189 — the OTHER drop path, and the one a NATS outage actually takes. It counts
// entries and touches neither queue_overflow_total nor a StreamWarning (publishers.go:182-188,
// citing spec MVP-M3-A11 D7). Telling the two apart is the whole reason drill 2 has two legs.
const PUBLISH_FAILED_MSG = 'log batch publish failed';
// channel.go:35 — the Centrifugo namespace, built by concatenation. A channel is not a subject.
const LOGS_NAMESPACE = 'logs';

/** parseLine decodes one agent JSON log line, or null if it is not one. */
function parseLine(text) {
  try {
    const o = JSON.parse(text.trim());
    return typeof o === 'object' && o !== null ? o : null;
  } catch {
    return null;
  }
}

/** closeLineFor finds the one `stream closed after idle grace` line for a container after `fromMs`. */
async function waitForClose(ctx, containerId, fromMs, timeoutMs) {
  return ctx.agentTail.waitFor((text) => {
    const o = parseLine(text);
    return o?.msg === CLOSE_MSG && o.container_id === containerId;
  }, { fromMs, timeoutMs: timeoutMs * ctx.TIMEOUT_SCALE });
}

/**
 * stopRpcLines counts `rpc handled` lines in a window whose subject attribute ends `rpc.logs.stop`.
 * The full subject is never written here: D12 matches the suffix, which is all the claim needs.
 */
function stopRpcLines(ctx, fromMs, toMs) {
  return ctx.agentTail.lines
    .filter((l) => l.atMs >= fromMs && l.atMs <= toMs)
    .map((l) => parseLine(l.text))
    .filter((o) => o?.msg === RPC_HANDLED_MSG && typeof o.subject === 'string' && subjectSuffix(o.subject) === STOP_SUFFIX);
}

async function backendReady(timeoutMs = 120_000) {
  const deadline = nowMs() + timeoutMs;
  for (;;) {
    try {
      const res = await fetch(`${BACKEND_ORIGIN}/health/ready`);
      if (res.status === 200) return nowMs();
    } catch {
      /* the backend is not listening yet */
    }
    if (nowMs() >= deadline) return null;
    await sleep(500);
  }
}

async function containerRunning(idOrName) {
  const res = await docker(['inspect', idOrName, '--format', '{{.State.Status}}']);
  return res.out.trim();
}

/** waitHealthy polls a container until its healthcheck passes (or it is simply running). */
async function waitHealthy(idOrName, timeoutMs = 120_000) {
  const deadline = nowMs() + timeoutMs;
  for (;;) {
    const res = await docker(['inspect', idOrName, '--format', '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}']);
    const [status, health] = res.out.trim().split('|');
    if (status === 'running' && (!health || health === 'healthy')) return true;
    if (nowMs() >= deadline) return false;
    await sleep(1_000);
  }
}

/**
 * heartbeatWithRetry keeps asking for the next heartbeat until one arrives. The reader connects
 * with no reconnects and a 5 s dial timeout, so a single call made while the broker is still
 * coming back fails outright — which is a property of the reader, not of the agent.
 */
async function heartbeatWithRetry(ctx, totalMs) {
  const deadline = nowMs() + totalMs;
  let last = null;
  for (;;) {
    last = await ctx.hb.once(Math.min(30_000, Math.max(5_000, deadline - nowMs())));
    if (last.heartbeat) return last;
    if (nowMs() >= deadline) return last;
    await sleep(2_000);
  }
}

/** openSource subscribes one client and waits until the agent reports a source is open. */
async function openSource(ctx, label, containerId, opts = {}) {
  const c = ctx.startClient(label, containerId, opts);
  await ctx.waitReady([c]);
  ctx.sendClient(c, `start ${label}`);
  const opened = await ctx.sampler.waitFor((hb) => Number(hb.activeLogStreams) >= 1,
    { fromMs: c.readyMs, timeoutMs: 40_000 * ctx.TIMEOUT_SCALE });
  return { client: c, opened };
}

/** firstPubAfter returns the first publication a client received at or after a host instant. */
const firstPubAfter = (c, fromMs) => c.pubs.find((p) => p.recvMs >= fromMs) ?? null;

async function waitForPub(c, fromMs, timeoutMs) {
  const deadline = nowMs() + timeoutMs;
  for (;;) {
    const hit = firstPubAfter(c, fromMs);
    if (hit) return hit;
    if (nowMs() >= deadline) return null;
    await sleep(200);
  }
}

async function waitForEnvelope(c, type, predicate, fromMs, timeoutMs) {
  const deadline = nowMs() + timeoutMs;
  for (;;) {
    const hit = c.envelopes.find((e) => e.recvMs >= fromMs && e.type === type && predicate(e.data));
    if (hit) return hit;
    if (nowMs() >= deadline) return null;
    await sleep(250);
  }
}

// ---------- drill 1 — kill -9 the backend ----------
// MVP_SCOPE.md:490. The backend is the only identity with publish permission on the agent's RPC
// subjects (nats-server.conf:79), so a killed backend *cannot* send a stop: the negative is
// structural, and this drill observes that it also holds in fact.
async function drill1(ctx) {
  const bound = {
    what: 'close_after_kill_s', op: '<=', value: ctx.K.KILL_CLOSE_BOUND_S,
    also: 'stop_rpc_lines == 0',
    derivation: `lease ${ctx.K.LEASE_S}s + idle grace ${ctx.K.IDLE_GRACE_S}s + 2 x sweep overshoot ${ctx.K.SWEEP_OVERSHOOT_S}s (X08 D13)`,
    injection: 'docker compose kill -s KILL backend',
  };
  log(`drill 1 bound (stated before the injection): close ${bound.op} ${bound.value}s and ${bound.also}`);

  const { client, opened } = await openSource(ctx, 'd1', ctx.steady.id);
  if (!opened) {
    await ctx.stopClient(client);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no source was open before the kill, so there was nothing to close' };
  }

  const killMs = nowMs(); // stamped before the command: the conservative end of the interval
  const killed = await compose(['kill', '-s', 'KILL', 'backend'], { timeoutMs: 60_000 });
  const killReturnedMs = nowMs();
  const status = await containerRunning(ctx.containers.backend);
  if (killed.code !== 0 || status === 'running') {
    await ctx.stopClient(client);
    return {
      bound, observed: { backend_status_after_kill: status }, verdict: 'INCONCLUSIVE',
      notes: `the kill did not stop the backend (status=${status}); the injection cannot be shown to have happened`,
    };
  }

  const closeLine = await waitForClose(ctx, ctx.steady.id, killMs, (bound.value + 45) * 1000);
  const closeMs = closeLine ? closeLine.atMs : nowMs();
  const zero = await ctx.sampler.waitFor((hb) => Number(hb.activeLogStreams) === 0,
    { fromMs: killMs, timeoutMs: 20_000 });
  const stops = stopRpcLines(ctx, killMs, closeMs);

  // Corroboration only, never a correction (R7): the judged number above is host-clock to
  // host-clock. This pair is daemon-clock to daemon-clock — when the daemon recorded the backend
  // exiting, and the timestamp the agent itself put on the close line — so a reader can see that
  // the `docker logs -f` tail contributes nothing to the figure.
  const finishedAt = (await docker(['inspect', ctx.containers.backend, '--format', '{{.State.FinishedAt}}'])).out.trim();
  const closeTs = closeLine ? parseLine(closeLine.text)?.time ?? null : null;
  const daemonDelta = finishedAt && closeTs ? (Date.parse(closeTs) - Date.parse(finishedAt)) / 1000 : null;

  const observed = {
    close_after_kill_s: closeLine ? r2((closeMs - killMs) / 1000) : null,
    kill_command_duration_s: r2((killReturnedMs - killMs) / 1000),
    close_after_kill_daemon_s: r2(daemonDelta),
    backend_finished_at: finishedAt || null,
    close_line_timestamp: closeTs,
    backend_status_after_kill: status,
    heartbeat_transition_s: zero ? r2((zero.atMs - killMs) / 1000) : null,
    stop_rpc_lines: stops.length,
    stop_rpc_suffixes: stops.map((o) => subjectSuffix(o.subject)),
    close_line: closeLine ? redact(closeLine.text) : null,
    heartbeat_line: zero ? redact(zero.line) : null,
  };

  // The client is stopped BEFORE the backend comes back, so the restarted backend — which starts
  // with an empty demand map — acquires nothing and the next drill starts from zero demand.
  observed.client_summary = await ctx.stopClient(client);
  log('drill 1: restoring the backend');
  await compose(['start', 'backend'], { timeoutMs: 180_000 });
  const readyMs = await backendReady();
  observed.backend_restored = readyMs !== null;

  let verdict = 'INCONCLUSIVE';
  let notes = 'no `stream closed after idle grace` line arrived for the steady container within the bound + 45s';
  if (closeLine) {
    const withinBound = observed.close_after_kill_s <= bound.value;
    const noStops = stops.length === 0;
    verdict = withinBound && noStops ? 'PASS' : 'FAIL';
    notes = `close ${observed.close_after_kill_s}s vs ${bound.value}s; ${stops.length} stop RPC line(s) between the kill and the close`;
  }
  return { bound, observed, verdict, notes };
}

// ---------- drill 2a — stop NATS under a chatty container ----------
// MVP_SCOPE.md:491. R2: the card's 60 s outage exceeds the 45 s lease by design, and the agent
// publishes no heartbeat at all while NATS is down, so the drop counters are read either side and
// never during. R4: docker stats MemUsage on cgroup v2 includes file cache and Go returns memory
// lazily, so the ceiling is a sanity bound on the *delta*, not a leak detector.
//
// This leg does NOT ask for a stream_warning, and that is a correction to the card rather than a
// weakening of it. While NATS is down every publish fails fast and the batch is abandoned at
// publishers.go:189: entries are added to log_entries_dropped_total, queue_overflow_total is
// untouched and no StreamWarning is minted ("counted, not warned" — publishers.go:182-188, spec
// MVP-M3-A11 D7). The queue therefore never fills, because it drains as fast as it fills. A
// warning needs an eviction, an eviction needs the queue to overrun, and the queue can only
// overrun when ingestion outpaces a WORKING publish path — which is drill 2b, with NATS up.
// Measured here: 3,867 `log batch publish failed` lines and zero `publish queue overflowed`
// across a 63 s outage; log_entries_dropped_total +318,768, queue_overflow_total +0.
async function drill2a(ctx) {
  const outageS = ctx.OUTAGE_SECONDS;
  const bound = {
    what: 'rss_peak_delta_mib', op: '<=', value: ctx.K.RSS_HEADROOM_MIB,
    also: 'log_entries_dropped_total strictly increases and the agent logs the publish-failure '
      + 'path; queue_overflow_total is expected NOT to move and no stream_warning is owed here '
      + `(that is drill 2b). The return within +${ctx.K.RSS_RETURN_TOLERANCE_MIB} MiB in `
      + `${ctx.K.RSS_RETURN_WINDOW_S}s is RECORDED, not judged: docker stats cannot see Go's `
      + 'lazily-returned heap (R4), so it is an instrument limit, not a property of the agent.',
    injection: `docker compose stop nats; ${outageS}s; docker compose start nats`,
    outage_seconds: outageS,
  };
  log(`drill 2a bound (stated before the injection): peak RSS delta ${bound.op} ${bound.value} MiB, log_entries_dropped_total strictly increases, no stream_warning owed`);

  const chatty = await ctx.startGenerator(ctx.CHATTY_NAME,
    ctx.chattyScript(ctx.CHATTY_RATE_LPS),
    // The harness bounds its own workload's host disk; the generator is a workload, not part of
    // the system under test, and the agent reads it through the Docker API either way.
    { logOpts: ['--log-opt', 'max-size=64m', '--log-opt', 'max-file=2'] });
  log(`generator ${ctx.CHATTY_NAME} ${chatty.id.slice(0, 12)} up`);

  const { client, opened } = await openSource(ctx, 'd2', chatty.id);
  const flowing = await waitForPub(client, 0, 60_000 * ctx.TIMEOUT_SCALE);
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    await docker(['rm', '-f', ctx.CHATTY_NAME], { timeoutMs: 60_000 });
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no chatty source was flowing before the outage' };
  }

  const rss = new RssSampler(ctx.containers.agent, ctx.K.RSS_SAMPLE_S * 1000).start();
  const baselineFrom = nowMs();
  await sleep(6 * ctx.K.RSS_SAMPLE_S * 1000); // six pre-outage samples
  const baseline = median(rss.between(baselineFrom, nowMs()).map((s) => s.mib));

  const before = await ctx.hb.once(30_000);
  const stopMs = nowMs();
  await compose(['stop', 'nats'], { timeoutMs: 120_000 });
  const natsStatus = await containerRunning(ctx.containers.nats);
  await sleep(outageS * 1000);
  await compose(['start', 'nats'], { timeoutMs: 180_000 });
  const natsHealthy = await waitHealthy(ctx.containers.nats, 120_000);
  const returnedMs = nowMs();
  log(`drill 2a: NATS returned after ${r2((returnedMs - stopMs) / 1000)}s (healthy=${natsHealthy})`);

  const after = await heartbeatWithRetry(ctx, 120_000);
  // No warning is owed on this leg, so nothing waits 150 s for one. A short look is still taken
  // so the record can say a warning did not arrive rather than that nobody looked; the
  // agent-side evidence (agent_warnings_delivered, from the stderr tail) is what settles it.
  const warning = await waitForEnvelope(client, 'stream_warning',
    (d) => d.reason === 'messages_dropped' && Number(d.count) > 0, stopMs, 20_000 * ctx.TIMEOUT_SCALE);

  await sleep(Math.max(0, ctx.K.RSS_RETURN_WINDOW_S * 1000 - (nowMs() - returnedMs)));
  rss.stop();
  const outageSamples = rss.between(stopMs, returnedMs + ctx.K.RSS_RETURN_WINDOW_S * 1000).map((s) => s.mib);
  const returnSamples = rss.between(returnedMs, returnedMs + ctx.K.RSS_RETURN_WINDOW_S * 1000).map((s) => s.mib);

  const closed = ctx.agentTail.lines
    .filter((l) => l.atMs >= stopMs)
    .map((l) => parseLine(l.text))
    .find((o) => o?.msg === CLOSE_MSG && o.container_id === chatty.id);

  // Diagnostic evidence, not a pass condition. The bound above asks for a stream_warning reaching
  // a subscribed client at or after the outage started — the card's "a stream_warning arrives when
  // it returns". This scan additionally records EVERY warning the agent says it delivered for this
  // container across the whole drill, with its offset from the outage start, so a reader can tell
  // "the warning path is dead" apart from "the warning was emitted, but not by this outage".
  const warningsDelivered = ctx.agentTail.lines
    .map((l) => ({ atMs: l.atMs, o: parseLine(l.text) }))
    .filter(({ o }) => o?.msg === WARNING_DELIVERED_MSG && o.container_id === chatty.id)
    .map(({ atMs, o }) => ({
      s_relative_to_outage_start: r2((atMs - stopMs) / 1000),
      dropped_entries: o.dropped_entries,
      stream_generation: o.stream_generation,
      line: redact(JSON.stringify(o)),
    }));
  const overflowLine = ctx.agentTail.lines
    .map((l) => parseLine(l.text))
    .find((o) => o?.msg === QUEUE_OVERFLOW_MSG && o.container_id === chatty.id);
  const publishFailedLines = ctx.agentTail.lines
    .filter((l) => l.atMs >= stopMs)
    .map((l) => parseLine(l.text))
    .filter((o) => o?.msg === PUBLISH_FAILED_MSG).length;

  const drops = (hb) => ({
    log_entries_dropped_total: Number(hb?.heartbeat?.logEntriesDroppedTotal ?? NaN),
    queue_overflow_total: Number(hb?.heartbeat?.queueOverflowTotal ?? NaN),
  });
  const d0 = drops(before);
  const d1 = drops(after);
  const peak = outageSamples.length ? Math.max(...outageSamples) : null;
  const returnLow = returnSamples.length ? Math.min(...returnSamples) : null;

  const observed = {
    chatty_generator: { image: ctx.GENERATOR_IMAGE, id: chatty.id, argv: chatty.argv },
    chatty_rate_lps: await ctx.generatorRate(ctx.CHATTY_NAME),
    nats_status_during_outage: natsStatus,
    nats_healthy_again: natsHealthy,
    outage_seconds: r2((returnedMs - stopMs) / 1000),
    rss_baseline_mib: r2(baseline),
    rss_peak_mib: r2(peak),
    rss_peak_delta_mib: peak !== null && baseline !== null ? r2(peak - baseline) : null,
    rss_return_low_mib: r2(returnLow),
    rss_return_delta_mib: returnLow !== null && baseline !== null ? r2(returnLow - baseline) : null,
    rss_samples: outageSamples.length,
    drops_before: d0,
    drops_after: d1,
    drops_delta: {
      log_entries_dropped_total: d1.log_entries_dropped_total - d0.log_entries_dropped_total,
      queue_overflow_total: d1.queue_overflow_total - d0.queue_overflow_total,
    },
    stream_warning: warning ? warning.data : null,
    stream_warning_received_s_after_outage_start: warning ? r2((warning.recvMs - stopMs) / 1000) : null,
    agent_warnings_delivered: warningsDelivered,
    publish_queue_overflow_line: overflowLine ? redact(JSON.stringify(overflowLine)) : null,
    // Positive evidence that the outage took the publish-failure path and not the eviction path.
    // This is the number that makes "no warning is owed here" a measurement rather than an excuse.
    publish_failed_lines: publishFailedLines,
    heartbeat_before: redact(before.line ?? ''),
    heartbeat_after: redact(after.line ?? ''),
    source_closed_during_outage: closed ? true : false,
    blind_window_s: r2((returnedMs - stopMs) / 1000),
  };

  observed.client_summary = await ctx.stopClient(client);
  // Whether the observer was still subscribed when the warning wait ended. The stream_warning
  // clause is a claim about what a client received, so it is only judgeable if there was one.
  observed.observer_closed = client.closed ?? null;
  observed.observer_present_through_wait = !client.closedMs;
  await docker(['rm', '-f', ctx.CHATTY_NAME], { timeoutMs: 60_000 });
  delete ctx.generators[ctx.CHATTY_NAME];

  if (!Number.isFinite(d0.log_entries_dropped_total) || !Number.isFinite(d1.log_entries_dropped_total)) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: 'a drop-counter heartbeat could not be read either side of the outage' };
  }
  // D15 ii — the injection is shown before any result is claimed. Here that is entries dropped,
  // corroborated by the agent naming the path it dropped them on.
  if (!(observed.drops_delta.log_entries_dropped_total > 0)) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: `log_entries_dropped_total did not strictly increase (${JSON.stringify(observed.drops_delta)}) — the outage cannot be shown to have dropped anything (D15 ii)`,
    };
  }
  if (publishFailedLines === 0) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: 'entries were dropped but the agent logged no publish failure, so the drop path this leg exercises is not evidenced (D15 ii)',
    };
  }
  const rssOk = observed.rss_peak_delta_mib !== null && observed.rss_peak_delta_mib <= ctx.K.RSS_HEADROOM_MIB;
  const evicted = observed.drops_delta.queue_overflow_total > 0;
  return {
    bound, observed,
    verdict: rssOk ? 'PASS' : 'FAIL',
    notes: `peak delta ${observed.rss_peak_delta_mib} MiB vs ${ctx.K.RSS_HEADROOM_MIB}; `
      + `log_entries_dropped_total +${observed.drops_delta.log_entries_dropped_total} over `
      + `${publishFailedLines} publish-failure lines; queue_overflow_total `
      + `+${observed.drops_delta.queue_overflow_total}${evicted ? ' (unexpected here — volume, not the outage; see 2b)' : ' as expected'}; `
      + `stream_warning ${warning ? 'observed (unexpected on this leg)' : 'not owed here'}; `
      + `return delta ${observed.rss_return_delta_mib} MiB recorded against ${ctx.K.RSS_RETURN_TOLERANCE_MIB}, not judged (R4)`,
  };
}

// ---------- drill 2b — outrun the publish path with NATS up ----------
// The other half of MVP_MILESTONE_3_TASK_LIST.md's drill 2. The card asks for a stream_warning,
// and this is the injection that produces one: queue.go:161 evicts the OLDEST batches when a
// batch takes the queue past MaxBytes, and queue.go:204 raises queue_overflow_total once per
// overflow EVENT and mints the warning. Eviction needs the queue to overrun, and the queue can
// only overrun while the publish path is WORKING and slower than ingestion — so NATS stays up
// and the workload, not an outage, is the injection.
//
// X08 D6 makes it reproducible through harness-owned parts only: (i) the burst is pre-built and
// released by one `cat`; (ii) the live witness is a --lean client; (iii) delivery counts if the
// witness OR channel history saw the warning, history being read from the agent's own
// `stream warning delivered` line on, before later batches can push it out of the 1,200-deep
// window; a window that stayed saturated with no witness is INCONCLUSIVE; (iv) 2b stays first.
async function drill2b(ctx) {
  const K = ctx.K;
  const lines = ctx.CHATTY_BURST_TOTAL_LINES;
  const bound = {
    what: 'queue_overflow_total', op: '>', value: 0,
    also: 'the agent logs a queue overflow with evicted_batches > 0, and a stream_warning with reason '
      + 'messages_dropped and count > 0 reaches the container\'s logs channel: a subscribed (lean) client '
      + 'received it, or the channel history held it',
    injection: `a pre-built ${lines}-line burst released by one cat with NATS up, then a 1 line/s trickle`,
    history_reads: `from the agent's \`${WARNING_DELIVERED_MSG}\` line, every ${K.HISTORY_POLL_MS} ms for ${K.HISTORY_POLL_S} s, limit 1200, stop at the first hit`,
  };
  log(`drill 2b bound (stated before the injection): queue_overflow_total ${bound.op} ${bound.value}, a stream_warning with count > 0 reaches the channel (live witness or history)`);

  const chatty = await ctx.startGenerator(ctx.CHATTY_NAME, ctx.burstScript(lines),
    // The harness bounds its own workload's host disk; the generator is a workload, not part of
    // the system under test, and the agent reads it through the Docker API either way.
    { logOpts: ['--log-opt', 'max-size=64m', '--log-opt', 'max-file=2'] });
  log(`generator ${ctx.CHATTY_NAME} ${chatty.id.slice(0, 12)} up`);
  const cleanupGenerator = async () => {
    await docker(['rm', '-f', ctx.CHATTY_NAME], { timeoutMs: 60_000 });
    delete ctx.generators[ctx.CHATTY_NAME];
  };

  if (!(await ctx.burstReady(ctx.CHATTY_NAME, 60_000 * ctx.TIMEOUT_SCALE))) {
    await cleanupGenerator();
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'the burst file was never built (no `x08 burst ready` line within 60 s)' };
  }

  const { client, opened } = await openSource(ctx, 'd2b', chatty.id, { lean: true });
  const flowing = await waitForPub(client, 0, 60_000 * ctx.TIMEOUT_SCALE);
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    await cleanupGenerator();
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no chatty source was flowing before the burst' };
  }

  const before = await ctx.hb.once(30_000);
  const fromMs = nowMs();
  const triggerIso = new Date().toISOString();
  await ctx.triggerBurst(ctx.CHATTY_NAME);
  log(`drill 2b: ${lines}-line burst released`);

  // Burst end on the daemon clock (R8: cross-clock against the trigger — recorded, never judged).
  const burstEnd = (async () => {
    const until = nowMs() + 120_000;
    while (nowMs() < until) {
      const res = await docker(['logs', '-t', '--tail', '3', chatty.id], { timeoutMs: 30_000 });
      const hit = `${res.out}${res.err}`.split('\n').find((l) => l.includes('x08 burst end'));
      if (hit) return hit.trim().split(/\s+/)[0];
      await sleep(1_000);
    }
    return null;
  })();

  const delivered = await ctx.agentTail.waitFor((text) => {
    const o = parseLine(text);
    return o?.msg === WARNING_DELIVERED_MSG && o.container_id === chatty.id;
  }, { fromMs, timeoutMs: 150_000 * ctx.TIMEOUT_SCALE });

  const channel = `${LOGS_NAMESPACE}:${HOST_ID}:${chatty.id}`;
  const apiKey = centrifugoApiKey();
  const reads = [];
  let inHistory = null;
  const readsUntil = nowMs() + K.HISTORY_POLL_S * 1000;
  for (;;) {
    const h = await channelHistory(channel, apiKey, 1200);
    const n = h.publications ? h.publications.length : null;
    const hit = (h.publications ?? []).find((p) => p?.data?.type === 'stream_warning' && Number(p.data.count) > 0);
    reads.push({ s_after_trigger: r2((nowMs() - fromMs) / 1000), status: h.status, publications: n, saturated: n === 1200, hit: Boolean(hit) });
    if (hit) {
      inHistory = hit;
      break;
    }
    if (nowMs() >= readsUntil) break;
    await sleep(K.HISTORY_POLL_MS);
  }
  const isWarning = (d) => d.reason === 'messages_dropped' && Number(d.count) > 0;
  const warning = await waitForEnvelope(client, 'stream_warning', isWarning, fromMs,
    client.alive ? K.HISTORY_POLL_S * 1000 : 0);

  const after = await heartbeatWithRetry(ctx, 120_000);
  const overflowLine = ctx.agentTail.lines
    .filter((l) => l.atMs >= fromMs)
    .map((l) => parseLine(l.text))
    .find((o) => o?.msg === QUEUE_OVERFLOW_MSG && o.container_id === chatty.id);
  const warningsDelivered = ctx.agentTail.lines
    .filter((l) => l.atMs >= fromMs)
    .map((l) => ({ atMs: l.atMs, o: parseLine(l.text) }))
    .filter(({ o }) => o?.msg === WARNING_DELIVERED_MSG && o.container_id === chatty.id)
    .map(({ atMs, o }) => ({
      s_relative_to_start: r2((atMs - fromMs) / 1000),
      dropped_entries: o.dropped_entries,
      stream_generation: o.stream_generation,
      line: redact(JSON.stringify(o)),
    }));

  const drops = (hb) => ({
    log_entries_dropped_total: Number(hb?.heartbeat?.logEntriesDroppedTotal ?? NaN),
    queue_overflow_total: Number(hb?.heartbeat?.queueOverflowTotal ?? NaN),
  });
  const d0 = drops(before);
  const d1 = drops(after);

  const observed = {
    chatty_generator: { image: ctx.GENERATOR_IMAGE, id: chatty.id, argv: chatty.argv },
    burst_total_lines: lines,
    burst_trigger_host_ts: triggerIso,
    burst_end_daemon_ts: await burstEnd,
    burst_note: 'trigger (host clock) → burst end (daemon clock) is cross-clock: recorded, never judged (R8)',
    drops_before: d0,
    drops_after: d1,
    drops_delta: {
      log_entries_dropped_total: d1.log_entries_dropped_total - d0.log_entries_dropped_total,
      queue_overflow_total: d1.queue_overflow_total - d0.queue_overflow_total,
    },
    publish_queue_overflow_line: overflowLine ? redact(JSON.stringify(overflowLine)) : null,
    agent_warnings_delivered: warningsDelivered,
    warning_delivered_line_s: delivered ? r2((delivered.atMs - fromMs) / 1000) : null,
    channel,
    history_reads: reads,
    stream_warning_in_channel: inHistory ? inHistory.data : null,
    stream_warning: warning ? warning.data : null,
    stream_warning_received_s_after_start: warning ? r2((warning.recvMs - fromMs) / 1000) : null,
    heartbeat_before: redact(before?.line ?? ''),
    heartbeat_after: redact(after?.line ?? ''),
  };

  observed.client_summary = await ctx.stopClient(client);
  observed.observer_closed = client.closed ?? null;
  await cleanupGenerator();

  if (!Number.isFinite(d0.queue_overflow_total) || !Number.isFinite(d1.queue_overflow_total)) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: 'a drop-counter heartbeat could not be read either side of the workload' };
  }
  if (!(observed.drops_delta.queue_overflow_total > 0) || !overflowLine) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: `queue_overflow_total moved by ${observed.drops_delta.queue_overflow_total} and the agent logged `
        + `${overflowLine ? 'an' : 'no'} overflow — the publish queue was not shown to have evicted, so there is `
        + 'nothing a stream_warning could report (D15 ii). Raise --burst-lines.',
    };
  }
  const head = `queue_overflow_total +${observed.drops_delta.queue_overflow_total}; agent delivered ${warningsDelivered.length} warning(s)`;
  if (warning || inHistory) {
    const paths = [
      warning ? `the lean client received it ${observed.stream_warning_received_s_after_start}s after the trigger` : null,
      inHistory ? `channel history held it (read ${reads.length}, ${reads[reads.length - 1].publications} publication(s))` : null,
    ].filter(Boolean).join('; ');
    return { bound, observed, verdict: 'PASS', notes: `${head}; witness: ${paths}` };
  }
  const c = observed.observer_closed;
  const witnessGone = c ? `the lean client closed ${c.code ?? '?'}${c.reason ? ` ${c.reason}` : ''}` : 'the lean client saw nothing';
  if (reads.length > 0 && reads.every((r) => r.saturated || r.status !== 200 || r.publications === null)) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: `${head}; all ${reads.length} history read(s) were saturated or failed and ${witnessGone} — the window was overrun and the witness dropped (D6 iii)`,
    };
  }
  return { bound, observed, verdict: 'FAIL', notes: `${head}; no stream_warning in ${reads.length} unsaturated history read(s), and ${witnessGone}` };
}

// ---------- drill 3 — stop the backend for 30 s ----------
// MVP_SCOPE.md:486. R3: OBS_LOGS' max_age 10m / max_bytes 1GB are placeholders
// (MVP_SCOPE.md:551), so this establishes sequence contiguity, NOT outage tolerance.
async function drill3(ctx) {
  const bound = {
    what: 'missing_sequences', op: '==', value: 0,
    also: 'the catch-up interval is recorded with no bound (MVP_SCOPE.md:551)',
    injection: `docker compose stop backend; ${ctx.K.BACKEND_OUTAGE_S}s; docker compose start backend`,
  };
  log(`drill 3 bound (stated before the injection): missing_sequences ${bound.op} ${bound.value}`);

  const { client, opened } = await openSource(ctx, 'd3', ctx.steady.id);
  const flowing = await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE);
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no source was flowing before the outage' };
  }
  await sleep(10_000); // a few batches on the live generation before the outage

  const stopMs = nowMs();
  await compose(['stop', 'backend'], { timeoutMs: 120_000 });
  const status = await containerRunning(ctx.containers.backend);
  if (status === 'running') {
    await ctx.stopClient(client);
    return { bound, observed: { backend_status_during_outage: status }, verdict: 'INCONCLUSIVE', notes: 'the backend did not stop' };
  }
  await sleep(ctx.K.BACKEND_OUTAGE_S * 1000);
  await compose(['start', 'backend'], { timeoutMs: 180_000 });
  const readyMs = await backendReady();
  const caughtUp = readyMs ? await waitForPub(client, readyMs, 180_000 * ctx.TIMEOUT_SCALE) : null;
  await sleep(15_000); // let the catch-up drain before the summary is taken

  const summary = await ctx.stopClient(client);
  const observed = {
    backend_status_during_outage: status,
    outage_seconds: r2((readyMs ?? nowMs()) - stopMs) / 1000,
    ready_to_first_caught_up_batch_s: readyMs && caughtUp ? r2((caughtUp.recvMs - readyMs) / 1000) : null,
    missing_sequences: summary?.missing_sequences ?? null,
    duplicate_publications: summary?.duplicate_publications ?? null,
    entries: summary?.entries ?? null,
    generations: summary?.generations ?? [],
    client_summary: summary,
  };
  if (!caughtUp) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: 'no publication arrived after the backend was ready again' };
  }
  return {
    bound, observed,
    verdict: observed.missing_sequences === 0 ? 'PASS' : 'FAIL',
    notes: `missing_sequences=${observed.missing_sequences}; caught up ${observed.ready_to_first_caught_up_batch_s}s after /health/ready returned 200 (recorded, not bounded)`,
  };
}

// ---------- drill 4 — force JetStream redelivery ----------
// MVP_SCOPE.md:487. `docker compose pause` SIGSTOPs the process so in-flight acks never land and
// ack_wait elapses — that IS the redelivery. A restart would re-create the consumer client and
// inject nothing, which is why D15 (ii) requires the counter to move before any result is claimed.
async function drill4(ctx) {
  const bound = {
    what: 'jetstream_consumer_redeliveries_total', op: 'strictly increases', value: null,
    also: 'duplicate_publications == 0',
    injection: `docker compose pause backend; ${ctx.K.REDELIVERY_PAUSE_S}s; docker compose unpause backend`,
  };
  log(`drill 4 bound (stated before the injection): ${bound.what} ${bound.op}, and ${bound.also}`);

  const { client, opened } = await openSource(ctx, 'd4', ctx.steady.id);
  const flowing = await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE);
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no source was flowing before the pause' };
  }

  const before = (await scrapeMetrics()).jetstream_consumer_redeliveries_total ?? null;
  await compose(['pause', 'backend'], { timeoutMs: 120_000 });
  const paused = await containerRunning(ctx.containers.backend);
  await sleep(ctx.K.REDELIVERY_PAUSE_S * 1000);
  await compose(['unpause', 'backend'], { timeoutMs: 120_000 });
  const readyMs = await backendReady();

  // Redeliveries are counted as the consumer works through the backlog, so the counter is polled
  // rather than read once.
  let after = before;
  const deadline = nowMs() + 90_000 * ctx.TIMEOUT_SCALE;
  while (nowMs() < deadline) {
    try {
      after = (await scrapeMetrics()).jetstream_consumer_redeliveries_total ?? after;
    } catch {
      /* the backend is still coming back */
    }
    if (after > before) break;
    await sleep(2_000);
  }
  await sleep(20_000); // let any duplicate publication reach the client before the summary

  const summary = await ctx.stopClient(client);
  const observed = {
    backend_status_while_paused: paused,
    pause_seconds: ctx.K.REDELIVERY_PAUSE_S,
    redeliveries_before: before,
    redeliveries_after: after,
    redeliveries_delta: after !== null && before !== null ? after - before : null,
    duplicate_publications: summary?.duplicate_publications ?? null,
    missing_sequences: summary?.missing_sequences ?? null,
    backend_ready: readyMs !== null,
    client_summary: summary,
  };
  if (!(observed.redeliveries_delta > 0)) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: `jetstream_consumer_redeliveries_total did not strictly increase (${before} → ${after}); the injection cannot be shown to have forced a redelivery (D15 ii)`,
    };
  }
  return {
    bound, observed,
    verdict: observed.duplicate_publications === 0 ? 'PASS' : 'FAIL',
    notes: `redeliveries +${observed.redeliveries_delta}; ${observed.duplicate_publications} duplicate publication(s) reached a subscribed client `
      + '(a publication-path figure, never a browser-row figure — D15 v)',
  };
}

// ---------- drill 5 — restart a container under a live viewer ----------
// MVP_SCOPE.md:496-497. `sequence` restarts at 0 for each new stream_generation
// (telemetry.proto:20), so the two generations' numeric ranges overlap by design; what "never
// mixed" means, and what is judged here, is that each generation occupies exactly one contiguous
// run in receipt order and no (generation, sequence) key was ever seen twice.
async function drill5(ctx) {
  const bound = {
    what: 'distinct_generations', op: '>=', value: 2,
    also: 'each generation occupies exactly one contiguous run in receipt order; duplicate_publications == 0',
    injection: `docker restart ${ctx.steady.name}`,
    timing: 'the restart → first new-generation publication interval is recorded with NO bound (the card states none)',
  };
  log(`drill 5 bound (stated before the injection): ${bound.what} ${bound.op} ${bound.value}, and ${bound.also}`);

  const { client, opened } = await openSource(ctx, 'd5', ctx.steady.id, { events: true });
  const flowing = await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE);
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no source was flowing before the restart' };
  }
  const genBefore = flowing.gen;

  const restartMs = nowMs();
  const res = await docker(['restart', ctx.steady.name], { timeoutMs: 120_000 });
  if (res.code !== 0) {
    await ctx.stopClient(client);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: `docker restart failed: ${res.err.trim()}` };
  }

  // The source ends with the container; the backend's next renew is answered "you hold no lease",
  // which it treats as a signal to Start again — that is what mints the second generation.
  let newGen = null;
  const deadline = nowMs() + 240_000 * ctx.TIMEOUT_SCALE;
  while (nowMs() < deadline && !newGen) {
    newGen = client.pubs.find((p) => p.recvMs >= restartMs && p.gen !== genBefore) ?? null;
    if (!newGen) await sleep(500);
  }
  await sleep(15_000);

  const events = client.envelopes
    .filter((e) => e.type === 'docker_event' && e.data.containerId === ctx.steady.id)
    .map((e) => ({ action: e.data.action, timestamp: e.data.timestamp, recv_s_since_restart: r2((e.recvMs - restartMs) / 1000) }));
  const statuses = client.envelopes
    .filter((e) => e.type === 'stream_status')
    .map((e) => ({ status: e.data.status, gen: e.data.streamGeneration, recv_s_since_restart: r2((e.recvMs - restartMs) / 1000) }));

  const summary = await ctx.stopClient(client);
  const runs = summary?.generation_runs ?? [];
  const gensInRuns = runs.map((r) => r.gen);
  const interleaved = gensInRuns.filter((g, i) => gensInRuns.indexOf(g) !== i);

  const observed = {
    generation_before: genBefore,
    generation_after: newGen?.gen ?? null,
    distinct_generations: (summary?.generations ?? []).length,
    generation_ranges: (summary?.generations ?? []).map((g) => ({ gen: g.gen, min: g.min, max: g.max, distinct: g.distinct })),
    generation_runs: runs.map((r) => ({ gen: r.gen, count: r.count })),
    interleaved_generations: interleaved,
    restart_to_first_new_generation_s: newGen ? r2((newGen.recvMs - restartMs) / 1000) : null,
    docker_events: events,
    stream_status_envelopes: statuses,
    duplicate_publications: summary?.duplicate_publications ?? null,
    missing_sequences: summary?.missing_sequences ?? null,
    note: 'sequence restarts at 0 for each stream_generation, so the two numeric ranges overlap by design; '
      + '"never mixed" is judged as one contiguous receipt-order run per generation.',
    client_summary: summary,
  };
  if (!newGen) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: 'no publication carrying a second generation arrived within 240s of the restart' };
  }
  const ok = observed.distinct_generations >= 2 && interleaved.length === 0 && observed.duplicate_publications === 0;
  return {
    bound, observed, verdict: ok ? 'PASS' : 'FAIL',
    notes: `${observed.distinct_generations} generation(s); ${runs.length} receipt-order run(s); `
      + `${interleaved.length} interleaving(s); first new-generation publication ${observed.restart_to_first_new_generation_s}s after the restart (recorded, not bounded)`,
  };
}

// ---------- drill 6 — the demand-decay chain ----------
// MVP_SCOPE.md §1.4. There is no unsubscribe proxy: demand only ever lapses by TTL
// (routes.go:169-171), which is why 6a's bound is 225 s and not "immediate".
// R1: the demand TTL clock starts at the LAST sub_refresh, not at the close, so the observed
// value legitimately lands anywhere in ≈[151 s, 225 s] depending on refresh phase. The phase
// offset below is DERIVED from the measured 54.033 s refresh interval (findings:241) and the
// harness's own subscribe instant — the backend logs an allowed refresh at debug, and the stack
// runs at LOG_LEVEL=info, which this task may not change (D16).
async function decayDrill(ctx, { id, silent, boundS, dwellS }) {
  const bound = {
    what: 'close_after_leave_s', op: '<=', value: boundS + ctx.K.SWEEP_OVERSHOOT_S,
    derivation: silent
      ? `silent detection ${ctx.K.SILENT_DETECT_S}s + demand TTL ${ctx.K.DEMAND_TTL_S}s + lease ${ctx.K.LEASE_S}s + idle grace ${ctx.K.IDLE_GRACE_S}s + sweep overshoot ${ctx.K.SWEEP_OVERSHOOT_S}s`
      : `demand TTL ${ctx.K.DEMAND_TTL_S}s + lease ${ctx.K.LEASE_S}s + idle grace ${ctx.K.IDLE_GRACE_S}s + sweep overshoot ${ctx.K.SWEEP_OVERSHOOT_S}s`,
    injection: silent ? 'client.mjs --silent-vanish: the socket is held and pings go unanswered' : 'the client sends a WebSocket close frame',
    measured_at: `BACKEND_DEMAND_ENTRY_TTL default ${ctx.K.DEMAND_TTL_S}s (the 120s floor is deliberately not measured — D7)`,
  };
  log(`drill ${id} bound (stated before the injection): ${bound.what} ${bound.op} ${bound.value}s`);

  const { client, opened } = await openSource(ctx, `d${id}`, ctx.steady.id, { silentVanish: silent });
  if (!opened) {
    await ctx.stopClient(client);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no source was open, so there was nothing to decay' };
  }
  await sleep(dwellS * 1000); // long enough for at least one sub_refresh to have happened

  ctx.sendClient(client, 'leave');
  const leaveDeadline = nowMs() + 15_000;
  while (nowMs() < leaveDeadline && !client.leftMs) await sleep(100);
  const leaveMs = client.leftMs ?? nowMs();
  const dwellActual = (leaveMs - client.readyMs) / 1000;

  const closeLine = await waitForClose(ctx, ctx.steady.id, leaveMs, (bound.value + 60) * 1000);
  const zero = await ctx.sampler.waitFor((hb) => Number(hb.activeLogStreams) === 0,
    { fromMs: leaveMs, timeoutMs: 25_000 });
  const disconnect = silent
    ? ctx.centrifugoTail.lines.find((l) => l.atMs >= leaveMs && /disconnect|closing|client closed|no pong/i.test(l.text))
    : null;

  const observed = {
    mode: silent ? 'silent-vanish' : 'clean-close',
    dwell_before_leave_s: r2(dwellActual),
    refresh_phase_offset_s: r2(dwellActual % ctx.K.REFRESH_INTERVAL_S),
    refresh_phase_offset_source: `derived from the measured ${ctx.K.REFRESH_INTERVAL_S}s Centrifugo refresh interval and this run's own subscribe instant, not observed in a log`,
    // A reconstruction of the chain for this run's own refresh phase, recorded so the spread R1
    // warns about is legible rather than mistaken for flakiness. The floor assumes the demand
    // sweep's courtesy Stop* lands, which drops the lease at once and leaves only the idle grace;
    // the ceiling assumes it is lost, which is the path the stated bound is a worst case for, and
    // adds the demand sweep tick, the full lease and the agent sweeper's two overshoots.
    expected_window_s: [
      r2(ctx.K.DEMAND_TTL_S - (dwellActual % ctx.K.REFRESH_INTERVAL_S) + ctx.K.IDLE_GRACE_S),
      r2(ctx.K.DEMAND_TTL_S - (dwellActual % ctx.K.REFRESH_INTERVAL_S)
        + (silent ? ctx.K.SILENT_DETECT_S : 0)
        + ctx.K.RENEW_INTERVAL_S + ctx.K.LEASE_S + ctx.K.IDLE_GRACE_S + 2 * ctx.K.SWEEP_OVERSHOOT_S),
    ],
    expected_window_note: 'floor = TTL − phase + idle grace (the demand sweep\'s courtesy Stop* lands); '
      + 'ceiling = + silent detection (6b only) + one demand-sweep tick + the full lease + two agent sweeper overshoots (the Stop* is lost). '
      + 'The stated bound above is the published worst case and is what the verdict is taken against.',
    close_after_leave_s: closeLine ? r2((closeLine.atMs - leaveMs) / 1000) : null,
    heartbeat_transition_s: zero ? r2((zero.atMs - leaveMs) / 1000) : null,
    close_line: closeLine ? redact(closeLine.text) : null,
    heartbeat_line: zero ? redact(zero.line) : null,
    centrifugo_disconnect_line: disconnect ? redact(disconnect.text) : null,
    client_closed_code: client.closedMs ? 'the socket closed' : 'the socket was still held at the close instant',
  };
  await ctx.stopClient(client);

  if (!closeLine) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: `no close line arrived within ${bound.value + 60}s of the client leaving` };
  }
  return {
    bound, observed,
    verdict: observed.close_after_leave_s <= bound.value ? 'PASS' : 'FAIL',
    notes: `closed ${observed.close_after_leave_s}s after the client left, against ${bound.value}s; refresh phase offset ${observed.refresh_phase_offset_s}s (R1: the spread is correct, not flakiness)`,
  };
}

const drill6a = (ctx) => decayDrill(ctx, { id: '6a', silent: false, boundS: ctx.K.DECAY_CLEAN_BOUND_S, dwellS: 60 });
const drill6b = (ctx) => decayDrill(ctx, { id: '6b', silent: true, boundS: ctx.K.DECAY_SILENT_BOUND_S, dwellS: 60 });

// ---------- drill 7 — three viewers, one container ----------
// MVP_SCOPE.md:489. The sweeper arms grace only when the LAST lease has gone and a renewal
// cancels a pending close (leases.go:110-127), which is why no flap is expected while clients
// leave one at a time. Every figure here is a headless-client figure; none is a browser figure
// and no number derives from counting rendered rows (D15 iv, v).
async function drill7(ctx) {
  const bound = {
    what: 'active_log_streams', op: '== 1 on every heartbeat while at least one client is subscribed',
    also: 'no heartbeat reads >= 2; a zero-demand control either side',
    injection: `${ctx.K.CLIENTS} headless clients subscribe to one container, then leave one by one`,
    window: 'judged from the first heartbeat that reads 1 after the first subscribe to the last client leaving; '
      + 'the open latency before that first 1 is recorded separately, because the demand chain takes time to open a source',
  };
  log(`drill 7 bound (stated before the injection): ${bound.what}`);

  const controlBefore = await ctx.sampler.waitFor((hb) => Number(hb.activeLogStreams) === 0,
    { fromMs: nowMs(), timeoutMs: (ctx.K.DECAY_CLEAN_BOUND_S + 90) * 1000 * ctx.TIMEOUT_SCALE });
  if (!controlBefore) {
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'the leading zero-demand control never read 0 — residual demand from an earlier drill was still live' };
  }

  const clients = [];
  const firstSubscribeMs = nowMs();
  for (let i = 0; i < ctx.K.CLIENTS; i += 1) {
    const c = ctx.startClient(`d7c${i}`, ctx.steady.id);
    await ctx.waitReady([c]);
    ctx.sendClient(c, `start d7c${i}`);
    clients.push(c);
    log(`drill 7: ${i + 1} client(s) subscribed`);
    await sleep(3 * ctx.K.HEARTBEAT_S * 1000);
  }
  const firstOne = await ctx.sampler.waitFor((hb) => Number(hb.activeLogStreams) === 1,
    { fromMs: firstSubscribeMs, timeoutMs: 60_000 * ctx.TIMEOUT_SCALE });
  if (!firstOne) {
    await ctx.killClients(clients);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no heartbeat read 1 after the clients subscribed' };
  }

  let lastLeaveMs = null;
  for (let i = clients.length - 1; i >= 0; i -= 1) {
    ctx.sendClient(clients[i], 'leave');
    const deadline = nowMs() + 10_000;
    while (nowMs() < deadline && !clients[i].leftMs) await sleep(100);
    lastLeaveMs = clients[i].leftMs ?? nowMs();
    log(`drill 7: ${i} client(s) left subscribed`);
    if (i > 0) await sleep(3 * ctx.K.HEARTBEAT_S * 1000);
  }

  const window = ctx.sampler.between(firstOne.atMs, lastLeaveMs).map((s) => Number(s.heartbeat.activeLogStreams));
  const controlAfter = await ctx.sampler.waitFor((hb) => Number(hb.activeLogStreams) === 0,
    { fromMs: lastLeaveMs, timeoutMs: (ctx.K.DECAY_CLEAN_BOUND_S + 90) * 1000 * ctx.TIMEOUT_SCALE });

  const summaries = [];
  for (const c of clients) summaries.push(await ctx.stopClient(c));

  const observed = {
    control_zero_demand_before: Number(controlBefore.heartbeat.activeLogStreams),
    control_zero_demand_before_line: redact(controlBefore.line),
    open_latency_s: r2((firstOne.atMs - firstSubscribeMs) / 1000),
    clients: clients.length,
    heartbeats_in_window: window.length,
    max_active_log_streams_in_window: window.length ? Math.max(...window) : null,
    min_active_log_streams_in_window: window.length ? Math.min(...window) : null,
    every_heartbeat_reads_one: window.length > 0 && window.every((v) => v === 1),
    window_readings: window,
    control_zero_demand_after: controlAfter ? Number(controlAfter.heartbeat.activeLogStreams) : null,
    control_zero_demand_after_s: controlAfter ? r2((controlAfter.atMs - lastLeaveMs) / 1000) : null,
    control_zero_demand_after_line: controlAfter ? redact(controlAfter.line) : null,
    heartbeat_line: redact(firstOne.line),
    client_summaries: summaries,
  };
  if (!window.length) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: 'no heartbeat fell inside the judged window' };
  }
  const ok = observed.every_heartbeat_reads_one && observed.control_zero_demand_before === 0 && observed.control_zero_demand_after === 0;
  return {
    bound, observed, verdict: ok ? 'PASS' : 'FAIL',
    notes: `${window.length} heartbeat(s) in the judged window, max ${observed.max_active_log_streams_in_window}, min ${observed.min_active_log_streams_in_window}; `
      + `zero-demand controls ${observed.control_zero_demand_before} / ${observed.control_zero_demand_after}`,
  };
}

// ============================================================================================
// MVP-M3-X06 — the five sweep legs (spec specs/spec_MVP-M3-X06.md §6.6) and the cross-leg
// nine-metric verdict (§6.2). Additive: MVP-M3-X05's nine legs and its default selection are
// untouched (X06 D18), and the same three verdicts and bound-before-injection rule apply.
//
// Every leg registers its restoration with onCleanup BEFORE it injects (D7 i) so a SIGINT
// cannot leave the stack degraded, and waits for a stopped service healthy before returning
// (D7 ii). Legs 8, 9 and 10 exist because MVP_SCOPE.md §3.7's last three metrics have a real
// increment site and no drill that drives it; legs 11 and 12 answer the Done-when's two
// log-hygiene clauses.
// ============================================================================================

// packages/logging/logging.go:27-36 — the seven MVP_SCOPE.md:336 structured-log fields, in
// scope order. This list is the union leg 12 checks against (D9).
const SCOPE_LOG_FIELDS = ['host_id', 'container_id', 'agent_id', 'request_id', 'requester_id',
  'stream_generation', 'batch_id'];

// The five emission sites of §6.3, by their `msg`. `rpc handled` is the lease path's real
// spelling (natsclient/streamcontrol.go:161, :234, :243); §6.3 describes it prosaically as
// "stream control rpc handled".
const FIELD_PATHS = [
  {
    path: 'log — agent', service: 'agent', msg: 'log batch flushed', d9_path: true,
    required: ['host_id', 'agent_id', 'container_id', 'stream_generation', 'batch_id'],
    not_applicable: { request_id: 'not a request/reply path', requester_id: 'not a request/reply path' },
  },
  {
    // NOT one of D9's four paths — a second view of the log path, and the only row whose named
    // emission site is no longer wired. `log batch consumed` is jetstream.NewLogHandler
    // (logs_consumer.go:66-72), M2's *interim* handler, which MVP-M3-B12/B13 replaced at
    // cmd/server/main.go:208 with centrifugo.NewLogBatchHandler. That handler emits NO success
    // line at any level (centrifugo/handler.go:37-48 logs only the malformed-batch Error), so the
    // backend's log path has no per-batch operational line to capture. Recorded, never required.
    path: 'log — backend', service: 'backend', msg: 'log batch consumed', d9_path: false,
    required: ['host_id', 'requester_id', 'container_id', 'stream_generation', 'batch_id'],
    not_applicable: { agent_id: 'bound only on the agent root (agent/main.go:79)', request_id: 'not a request/reply path' },
    not_captured_reason: "the named site is jetstream.NewLogHandler, M2's interim handler, unwired since "
      + 'cmd/server/main.go:208 took centrifugo.NewLogBatchHandler; that handler logs only failures, so the '
      + 'backend log path emits no per-batch success line at any level',
  },
  {
    path: 'stats', service: 'agent', msg: 'container stats published', d9_path: true,
    required: ['host_id', 'agent_id', 'container_id'],
    not_applicable: {
      batch_id: 'no batching on the stats path', stream_generation: 'no generation on the stats path',
      request_id: 'not a request/reply path', requester_id: 'not a request/reply path',
    },
  },
  {
    path: 'event', service: 'agent', msg: 'docker event published', d9_path: true,
    required: ['host_id', 'agent_id'],
    not_applicable: {
      container_id: 'host-scoped events carry no container', batch_id: 'no batching on the event path',
      stream_generation: 'no generation on the event path', request_id: 'not a request/reply path',
      requester_id: 'not a request/reply path',
    },
  },
  {
    path: 'lease', service: 'agent', msg: 'rpc handled', d9_path: true,
    required: ['host_id', 'agent_id', 'container_id', 'stream_generation', 'request_id', 'requester_id'],
    not_applicable: { batch_id: 'no batch exists at lease time' },
  },
];

// The subject root, assembled at run time. It is never written here as a quoted literal: the
// no-subject-literals gate walks every non-Markdown file including this one and the run's
// output directory (check-subject-literals/main.go:69, :74).
const SUBJECT_ROOT = ['o', 'b', 's', '.'].join('');

/**
 * scrub prepares one captured platform line for report.json. redact() rewrites a `subject`
 * attribute to its last two segments; this additionally blanks any other occurrence of the
 * subject root, because leg 12 captures whole lines from two services rather than the one
 * attribute an X05 drill matched on.
 */
const scrub = (text) => String(redact(text)).split(SUBJECT_ROOT).join('…');

/** pollMetric polls one /metrics family until `done(value)` or the deadline, recording each read. */
async function pollMetric(name, { everyMs = 1_000, forMs = 60_000, done = null } = {}) {
  const reads = [];
  const deadline = nowMs() + forMs;
  for (;;) {
    try {
      const v = (await scrapeMetrics())[name];
      if (typeof v === 'number') {
        reads.push({ atMs: nowMs(), value: v });
        if (done && done(v, reads)) return reads;
      }
    } catch {
      /* the backend is still coming back — a gap in the reads, not a failed poll */
    }
    if (nowMs() >= deadline) return reads;
    await sleep(everyMs);
  }
}

// ---------- leg 8 — nats_no_responder_total ----------
// The agent is the responder, so the agent is what is stopped. Stopping NATS instead would take
// the `r.nc.IsConnected()` early return at requests.go:310, which increments nothing and would
// let this leg PASS on an injection that cannot fire (X06 D6). The request goes through REST, so
// this leg names no subject at all.
async function drill8(ctx) {
  const bound = {
    what: 'nats_no_responder_total', op: 'strictly increases by at least', value: 1,
    injection: 'docker compose stop agent; one authenticated GET /api/v1/hosts/<host_id>/containers; docker compose up -d --wait agent',
    why_the_agent: "the agent is the responder; stopping NATS takes requests.go:310's IsConnected early return and increments nothing",
  };
  log(`drill 8 bound (stated before the injection): ${bound.what} ${bound.op} ${bound.value}`);

  const session = await ctx.backendSession();
  if (session.tokenStatus !== 200 || !session.cookies) {
    return {
      bound, observed: { login_status: session.loginStatus, token_status: session.tokenStatus },
      verdict: 'INCONCLUSIVE', notes: 'no authenticated session, so the session-guarded route could not be called',
    };
  }
  const before = (await scrapeMetrics())[bound.what] ?? null;

  let restored = false;
  onCleanup(async () => {
    if (!restored) await compose(['up', '-d', '--wait', '--wait-timeout', '120', 'agent'], { timeoutMs: 240_000 });
  });

  await compose(['stop', 'agent'], { timeoutMs: 180_000 });
  const agentState = await containerRunning(ctx.containers.agent);
  let status = null;
  let requestError = null;
  try {
    const res = await fetch(`${BACKEND_ORIGIN}/api/v1/hosts/${HOST_ID}/containers`, { headers: { Cookie: session.cookies } });
    status = res.status;
    await res.text();
  } catch (err) {
    requestError = String(err?.message ?? err);
  }
  const reads = await pollMetric(bound.what, { forMs: 30_000, done: (v) => before !== null && v > before });
  const after = reads.length ? reads[reads.length - 1].value : before;

  const up = await compose(['up', '-d', '--wait', '--wait-timeout', '120', 'agent'], { timeoutMs: 240_000 });
  restored = true;
  const rows = await composePs();
  const agentRow = rows.find((r) => r.Service === 'agent');
  const agentBack = agentRow?.State === 'running' && (!agentRow.Health || agentRow.Health === 'healthy');

  const observed = {
    agent_status_while_stopped: agentState,
    container_list_status: status,
    request_error: requestError ? scrub(requestError) : null,
    no_responders_before: before,
    no_responders_after: after,
    no_responders_delta: after !== null && before !== null ? after - before : null,
    agent_restored: agentBack,
    agent_restore_exit: up.code,
  };
  if (!(observed.no_responders_delta > 0)) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: `${bound.what} did not strictly increase (${before} → ${after}); the request may have returned on requests.go:310's IsConnected path, which increments nothing`,
    };
  }
  if (!agentBack) {
    return { bound, observed, verdict: 'FAIL', notes: `${bound.what} +${observed.no_responders_delta}, but the agent did not come back running/healthy` };
  }
  return {
    bound, observed, verdict: 'PASS',
    notes: `${bound.what} +${observed.no_responders_delta} across one session-guarded container list with the agent stopped (HTTP ${status}); the agent is back running/healthy. `
      + 'The agent restart mints a new session_id and zeroes heartbeat fields 8-13, which is why this leg runs last (D7 iii)',
  };
}

// ---------- leg 9 — centrifugo_publish_errors_total, and §29.7 (X08 D11) ----------
// centrifugo/client.go:157-158 counts one per FAILED ATTEMPT, not per publish, against a budget
// of 3 attempts / 3 s / 100 ms backoff (:29-33), and ONE counter is shared by two clients — the
// logs publisher (cmd/server/main.go:195) and the stats publisher (:251). The delta is therefore
// ~3x the failed publishes and is not attributable to one producer (R4). The leg must also finish
// well inside BACKEND_DEMAND_ENTRY_TTL = 150 s: it works BECAUSE the source stays open.
//
// X08 D11 folds §29.7 in: recovery (a fresh client receives within one ack_wait) is judged; the
// in-memory engine's history loss (MVP_SCOPE.md §10 :608, Q19 :420) is recorded as
// expected_by_design and never enters the verdict.
async function drill9(ctx) {
  const outageS = 20;
  const K = ctx.K;
  const bound = {
    what: 'centrifugo_publish_errors_total', op: 'strictly increases', value: null,
    also: `recovery_s <= ${K.CENTRIFUGO_RECOVERY_BOUND_S}: a fresh client receives a publication within one ack_wait of up --wait returning`,
    injection: `steady generator + 1 subscribed client; docker compose stop centrifugo; ${outageS}s; docker compose up -d --wait centrifugo`,
    multiplier: 'one increment per failed ATTEMPT (3 per publish at the default budget), summed over the logs and stats publishers',
    also_recorded: 'jetstream_consumer_redeliveries_total co-movement; the original client\'s close code; history epoch/offset before and after',
    expected_by_design: 'history loss on restart (in-memory engine) is recorded, never judged — MVP_SCOPE.md §10 :608, Q19 :420',
  };
  log(`drill 9 bound (stated before the injection): ${bound.what} ${bound.op}; recovery_s <= ${K.CENTRIFUGO_RECOVERY_BOUND_S}`);

  const { client, opened } = await openSource(ctx, 'd9', ctx.steady.id);
  const flowing = await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE);
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no source was flowing before the Centrifugo outage' };
  }

  const channel = `${LOGS_NAMESPACE}:${HOST_ID}:${ctx.steady.id}`;
  const apiKey = centrifugoApiKey();
  const hBefore = await channelHistory(channel, apiKey, 10);
  const keyOf = (p) => (p?.data?.type === 'log_batch' ? `${p.data.streamGeneration}:${p.data.entries?.[0]?.sequence}` : null);
  const preStop = (hBefore.publications ?? []).map(keyOf).filter(Boolean);

  const m0 = await scrapeMetrics();
  const before = m0[bound.what] ?? null;
  const redeliveriesBefore = m0.jetstream_consumer_redeliveries_total ?? null;

  let restored = false;
  onCleanup(async () => {
    if (!restored) await compose(['up', '-d', '--wait', '--wait-timeout', '120', 'centrifugo'], { timeoutMs: 240_000 });
  });

  const startedMs = nowMs();
  await compose(['stop', 'centrifugo'], { timeoutMs: 180_000 });
  const centrifugoState = await containerRunning(ctx.containers.centrifugo);
  // /metrics is on the backend's root mux, unauthenticated and independent of readiness
  // (api/routes.go:160), so the counter is scraped DURING the outage as well as after it.
  const duringReads = await pollMetric(bound.what, { everyMs: 2_000, forMs: outageS * 1_000 });
  await compose(['up', '-d', '--wait', '--wait-timeout', '120', 'centrifugo'], { timeoutMs: 240_000 });
  const upReturnedMs = nowMs();
  restored = true;
  const rows = await composePs();
  const centrifugoRow = rows.find((r) => r.Service === 'centrifugo');
  const centrifugoBack = centrifugoRow?.State === 'running' && (!centrifugoRow.Health || centrifugoRow.Health === 'healthy');

  // §29.7 — the history position after the restart, read before anything new is published to it.
  const hAfter = await channelHistory(channel, apiKey, 10);
  const afterKeys = new Set((hAfter.publications ?? []).map(keyOf).filter(Boolean));
  const historyLost = (hBefore.epoch !== null && hAfter.epoch !== hBefore.epoch)
    || !preStop.some((k) => afterKeys.has(k));

  // Recovery: a fresh client, subscribed after the restart, receives a publication.
  const fresh = ctx.startClient('d9r', ctx.steady.id);
  let recovered = null;
  let freshError = null;
  try {
    await ctx.waitReady([fresh], 30_000);
    ctx.sendClient(fresh, 'start d9r');
    recovered = await waitForPub(fresh, upReturnedMs, (K.CENTRIFUGO_RECOVERY_BOUND_S + 30) * 1000 * ctx.TIMEOUT_SCALE);
  } catch (err) {
    freshError = String(err?.message ?? err);
  }

  const m1 = await scrapeMetrics();
  const after = m1[bound.what] ?? (duringReads.length ? duringReads[duringReads.length - 1].value : before);
  const redeliveriesAfter = m1.jetstream_consumer_redeliveries_total ?? null;
  const elapsedS = r2((nowMs() - startedMs) / 1000);

  await ctx.stopClient(fresh);
  await ctx.stopClient(client);
  const closeCode = client.closed?.code ?? null;
  const observed = {
    centrifugo_status_while_stopped: centrifugoState,
    outage_seconds: outageS,
    leg_seconds_inside_demand_ttl: elapsedS,
    demand_entry_ttl_s: K.DEMAND_TTL_S,
    publish_errors_before: before,
    publish_errors_after: after,
    publish_errors_delta: after !== null && before !== null ? after - before : null,
    redeliveries_before: redeliveriesBefore,
    redeliveries_after: redeliveriesAfter,
    redeliveries_delta: redeliveriesAfter !== null && redeliveriesBefore !== null ? redeliveriesAfter - redeliveriesBefore : null,
    centrifugo_restored: centrifugoBack,
    client_closed: client.closed ?? null,
    original_client_close: { code: closeCode, reason: client.closed?.reason ?? null },
    non_terminal: closeCode !== null && closeCode >= 3000 && closeCode < 3500,
    recovery_s: recovered ? r2((recovered.recvMs - upReturnedMs) / 1000) : null,
    recovery_client_error: freshError ? scrub(freshError) : null,
    epoch_before: hBefore.epoch, offset_before: hBefore.offset,
    epoch_after: hAfter.epoch, offset_after: hAfter.offset,
    history_status: { before: hBefore.status, after: hAfter.status },
    pre_stop_publications_sampled: preStop.length,
    history_lost: historyLost,
  };
  const expected = { what: 'history loss on Centrifugo restart', observed: historyLost, citation: 'MVP_SCOPE.md §10 :608, Q19 :420' };
  const rec = (verdict, notes) => ({ bound, observed, expected_by_design: expected, verdict, notes });
  if (!(observed.publish_errors_delta > 0)) {
    return rec('INCONCLUSIVE', `${bound.what} did not strictly increase (${before} → ${after}); the outage cannot be shown to have refused a publish`);
  }
  if (!centrifugoBack) {
    return rec('FAIL', `${bound.what} +${observed.publish_errors_delta}, but centrifugo did not come back running/healthy`);
  }
  const recoveredOk = observed.recovery_s !== null && observed.recovery_s <= K.CENTRIFUGO_RECOVERY_BOUND_S;
  return rec(recoveredOk ? 'PASS' : 'FAIL',
    `${bound.what} +${observed.publish_errors_delta} over a ${outageS}s outage (attempts, summed over two clients — R4); `
    + `recovery ${observed.recovery_s ?? 'none'}s vs ${K.CENTRIFUGO_RECOVERY_BOUND_S}s${freshError ? ` (${observed.recovery_client_error})` : ''}; `
    + `original client closed ${closeCode ?? '?'} (non-terminal=${observed.non_terminal}); `
    + `redeliveries +${observed.redeliveries_delta}; leg ${elapsedS}s inside the ${K.DEMAND_TTL_S}s demand TTL`);
}

// ---------- leg 10 — jetstream_consumer_pending ----------
// PendingTracker sums NumPending across BOTH consumers and refreshes every DefaultInfoInterval
// = 5 s (logs_consumer.go:52, :84-111), so the poll window must exceed 5 s and no reading is
// attributable to one consumer. `docker compose pause` SIGSTOPs the backend: it delivers nothing
// while new publishes accumulate as pending. R3 — the backlog can drain before the first
// post-unpause scrape; that is INCONCLUSIVE with a remedy, never a soft PASS.
async function drill10(ctx) {
  const pauseS = 25;
  const bound = {
    what: 'jetstream_consumer_pending', op: 'reads > 0 on at least one scrape and returns to', value: 0,
    injection: `chatty generator at ~${ctx.CHATTY_RATE_LPS} lines/s; docker compose pause backend; ${pauseS}s; unpause; poll /metrics at ~1 Hz for <= 60 s`,
    reading: 'the sum across both consumers, refreshed every 5 s — never attributed to one consumer',
  };
  log(`drill 10 bound (stated before the injection): ${bound.what} ${bound.op} ${bound.value}`);

  const chatty = await ctx.startGenerator(ctx.CHATTY_NAME, ctx.chattyScript(ctx.CHATTY_RATE_LPS));
  const { client, opened } = await openSource(ctx, 'd10', chatty.id);
  const flowing = await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE);
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    await ctx.removeGenerator(ctx.CHATTY_NAME);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no chatty source was flowing before the pause' };
  }

  const before = (await scrapeMetrics())[bound.what] ?? null;

  let restored = false;
  onCleanup(async () => {
    if (!restored) await compose(['unpause', 'backend'], { timeoutMs: 120_000 });
  });

  await compose(['pause', 'backend'], { timeoutMs: 120_000 });
  const backendState = await containerRunning(ctx.containers.backend);
  await sleep(pauseS * 1_000);
  await compose(['unpause', 'backend'], { timeoutMs: 120_000 });
  restored = true;
  await backendReady();

  // Poll at ~1 Hz until the gauge has been seen above zero AND has come back to zero.
  let sawPositive = false;
  const reads = await pollMetric(bound.what, {
    everyMs: 1_000, forMs: 60_000 * ctx.TIMEOUT_SCALE,
    done: (v) => {
      if (v > 0) sawPositive = true;
      return sawPositive && v === 0;
    },
  });

  await ctx.stopClient(client);
  const achievedRate = await ctx.generatorRate(ctx.CHATTY_NAME);
  await ctx.removeGenerator(ctx.CHATTY_NAME);

  const values = reads.map((r) => r.value);
  const firstPositiveIndex = values.findIndex((v) => v > 0);
  const observed = {
    backend_status_while_paused: backendState,
    pause_seconds: pauseS,
    chatty_rate_requested_lps: ctx.CHATTY_RATE_LPS,
    chatty_rate_achieved_lps: achievedRate,
    pending_before: before,
    pending_scrapes: values,
    pending_scrape_count: values.length,
    pending_max: values.length ? Math.max(...values) : null,
    first_positive_scrape_index: firstPositiveIndex >= 0 ? firstPositiveIndex : null,
    pending_after: values.length ? values[values.length - 1] : null,
    returned_to_zero: values.length > 0 && values[values.length - 1] === 0,
  };
  if (!(observed.pending_max > 0)) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: `${bound.what} read 0 on all ${values.length} scrape(s): the backlog drained before the first scrape (R3). `
        + 'Remedy for the re-run: a higher --chatty-rate or a longer pause. A gauge that is genuinely never non-zero '
        + 'would instead be a real finding about PendingTracker, and this run cannot tell the two apart',
    };
  }
  return {
    bound, observed, verdict: observed.returned_to_zero ? 'PASS' : 'FAIL',
    notes: `${bound.what} peaked at ${observed.pending_max} (first non-zero on scrape ${observed.first_positive_scrape_index}) and `
      + `${observed.returned_to_zero ? 'returned to 0' : `was still ${observed.pending_after} after ${values.length} scrape(s)`}; `
      + 'the reading is the sum over both consumers',
  };
}

// ---------- leg 11 — the token spot check ----------
// MVP_SCOPE.md:338 / MVP_DESIGN.md:322-323. Clauses 1 and 2 are what stop this check passing
// vacuously on a token that never moved. D19: this record carries the token, the per-service hit
// COUNTS and the channel-history MATCH COUNT — never a matched publication and never a captured
// container line.
async function drill11(ctx) {
  const token = ctx.x06Token();
  const flowS = 25;
  const bound = {
    what: 'the run token in platform operational logs', op: 'equals', value: 0,
    also: "the token appears in the container's own logs (>= 1) and on its logs channel (>= 1 publication)",
    injection: `a generator printing the token once a second + 1 subscribed client; ${flowS}s of flow`,
    services_searched: ['agent', 'backend', 'centrifugo', 'nats'],
    token_form: 'X06TOKEN + 16 random hex characters — per run, no dot, never subject-shaped',
  };
  log(`drill 11 bound (stated before the injection): platform hits ${bound.op} ${bound.value}, and the injection is proven first`);

  const sinceIso = new Date(Date.now() - 5_000).toISOString().replace(/\.\d{3}Z$/, 'Z');
  const gen = await ctx.startGenerator(ctx.TOKEN_NAME,
    `i=0; while true; do i=$((i+1)); echo "${token} $i"; sleep 1; done`);
  const { client, opened } = await openSource(ctx, 'd11', gen.id);
  const flowing = opened ? await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE) : null;
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    await ctx.removeGenerator(ctx.TOKEN_NAME);
    return { bound, observed: { token }, verdict: 'INCONCLUSIVE', notes: 'no source opened on the token container, so the token never entered the platform' };
  }
  await sleep(flowS * 1_000);

  // Clause 1 — the injection occurred. Counted, never quoted (D19).
  const own = await docker(['logs', gen.id], { timeoutMs: 120_000 });
  const containerHits = `${own.out}\n${own.err}`.split('\n').filter((l) => l.includes(token)).length;

  // Clause 2 — it traversed agent → JetStream → backend → Centrifugo. Match COUNT only; the
  // logs namespace holds 1200 / 60 s, so this is asked promptly and a miss is reported as a miss.
  const channel = `${LOGS_NAMESPACE}:${HOST_ID}:${gen.id}`;
  const history = await channelHistory(channel, centrifugoApiKey(), 1200);
  const channelMatches = (history.publications ?? [])
    .filter((p) => JSON.stringify(p?.data ?? null).includes(token)).length;

  // Clause 3 — zero occurrences in the platform's own operational logs. These four containers
  // are the complete set of platform operational logs on this stack.
  const platformHits = {};
  for (const service of bound.services_searched) {
    const lines = await ctx.composeLogsSince(service, sinceIso);
    platformHits[service] = lines.filter((l) => l.includes(token)).length;
  }

  await ctx.stopClient(client);
  await ctx.removeGenerator(ctx.TOKEN_NAME);

  const totalPlatformHits = Object.values(platformHits).reduce((a, b) => a + b, 0);
  const observed = {
    token,
    window_since: sinceIso,
    flow_seconds: flowS,
    container_hits: containerHits,
    channel_namespace: LOGS_NAMESPACE,
    channel_history_status: history.status,
    channel_publications_retained: history.publications?.length ?? 0,
    channel_matches: channelMatches,
    platform_hits: platformHits,
    platform_hits_total: totalPlatformHits,
  };
  ctx.report.token_check = observed;

  if (containerHits === 0) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: "the token is not in the container's own logs, so clause 1 fails and no negative can be claimed" };
  }
  if (channelMatches === 0) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: `the token is in the container's own logs (${containerHits} line(s)) but no publication carrying it was held on its logs channel `
        + `(history status ${history.status}, ${observed.channel_publications_retained} publication(s) retained, 60 s ttl); clause 2 is a miss, not an absence`,
    };
  }
  if (totalPlatformHits > 0) {
    return {
      bound, observed, verdict: 'FAIL',
      notes: `container log content reached a platform operational log: ${Object.entries(platformHits).filter(([, n]) => n > 0).map(([s, n]) => `${s}=${n}`).join(' ')}. `
        + 'Recorded as a real finding and handed on — a measurement task does not fix the thing it measures',
    };
  }
  return {
    bound, observed, verdict: 'PASS',
    notes: `the token is in the container's own logs (${containerHits} line(s)) and on ${channelMatches} publication(s) held on its logs channel, `
      + "and in zero lines of the agent, backend, centrifugo and nats operational logs for the leg's window",
  };
}

// ---------- leg 12 — the four-path structured-log field set ----------
// FAIL-CLOSED (D8): three of the four paths emit no per-item line at the documented
// LOG_LEVEL=info default, so this leg runs only against agent and backend recreated at `debug`,
// verified through containerEnv. A level that did not take is INCONCLUSIVE — never a narrowed
// field set reported as the full one. D9 defines the assertion: each path's REQUIRED set in full
// on one real captured line, and the union across the paths is all seven MVP_SCOPE.md:336 fields.
//
// X08 D7: the debug phase is the leg's own. It recreates agent and backend with LOG_LEVEL=debug in
// the child's environment (the shell beats --env-file; .env is never edited), captures, and then
// recreates them back at .env's level — inline, on a throw, and on SIGINT through onCleanup. A
// level that was not restored is FAIL. It runs last: the recreate mints a new agent session.
async function drill12(ctx) {
  const bound = {
    what: 'the MVP_SCOPE.md:336 structured-log field set on the log, stats, event and lease paths',
    op: 'each path carries its required set in full; the union across paths equals', value: SCOPE_LOG_FIELDS,
    injection: 'agent + backend recreated with LOG_LEVEL=debug in the child environment (X08 D7), a capture, then recreated back',
    fail_closed: 'INCONCLUSIVE unless containerEnv reads LOG_LEVEL=debug on both agent and backend',
    restore: "FAIL unless containerEnv reads .env's LOG_LEVEL on both services afterwards",
  };
  log('drill 12 bound (stated before the capture): every field-set row carries its required set, union = the seven scope fields; the level is restored');

  const envLevel = envFileValue('LOG_LEVEL');
  const baseEnv = { ...process.env };
  delete baseEnv.LOG_LEVEL; // restore to .env's value even if the calling shell exported one
  const recreate = (env) => compose(['up', '-d', '--no-deps', '--wait', '--wait-timeout', '120', 'agent', 'backend'],
    { env, timeoutMs: 300_000 });
  let restoring = null;
  const restore = () => {
    restoring ??= (async () => {
      log(`drill 12: recreating agent + backend at .env's LOG_LEVEL=${envLevel}`);
      const res = await recreate(baseEnv);
      await ctx.refresh();
      const a = (await ctx.containerEnv(ctx.containers.agent)).LOG_LEVEL ?? null;
      const b = (await ctx.containerEnv(ctx.containers.backend)).LOG_LEVEL ?? null;
      const r = { exit: res.code, env_file_level: envLevel, agent: a, backend: b, ok: res.code === 0 && a === envLevel && b === envLevel };
      log(`drill 12: LOG_LEVEL restored=${r.ok} (agent=${a} backend=${b}, exit ${res.code})`);
      return r;
    })();
    return restoring;
  };
  onCleanup(restore); // SIGINT, or a throw before the inline restore below

  const up = await recreate({ ...baseEnv, LOG_LEVEL: 'debug' });
  await ctx.refresh(); // new container ids; the agent tail follows the recreated agent
  let rec;
  try {
    rec = await captureFields(ctx, bound);
  } catch (err) {
    await restore();
    throw err;
  }
  const restored = await restore();
  rec.observed = { ...(rec.observed ?? {}), debug_recreate_exit: up.code, log_level_restored: restored };
  if (!restored.ok) {
    rec.verdict = 'FAIL';
    rec.notes = `LOG_LEVEL was not restored to .env's ${envLevel} (agent=${restored.agent} backend=${restored.backend}, exit ${restored.exit}); ${rec.notes}`;
  } else {
    rec.notes = `${rec.notes}; LOG_LEVEL restored to ${envLevel}`;
  }
  return rec;
}

/** captureFields is leg 12's capture at debug (MVP-M3-X06 §6.3, D8, D9). */
async function captureFields(ctx, bound) {
  const agentEnv = await ctx.containerEnv(ctx.containers.agent);
  const backendEnv = await ctx.containerEnv(ctx.containers.backend);
  const levels = { agent: agentEnv.LOG_LEVEL ?? null, backend: backendEnv.LOG_LEVEL ?? null };
  if (levels.agent !== 'debug' || levels.backend !== 'debug') {
    return {
      bound, observed: { log_level: levels }, verdict: 'INCONCLUSIVE',
      notes: `LOG_LEVEL reads agent=${levels.agent} backend=${levels.backend}; three of the four paths emit no per-item line below debug, `
        + 'so the capture would report a narrowed field set as the full one (D8 is fail-closed)',
    };
  }

  const sinceIso = new Date(Date.now() - 5_000).toISOString().replace(/\.\d{3}Z$/, 'Z');
  // One workload with log AND stats demand: the agent publishes a stats sample only while a
  // stats stream is open, and a stats stream opens only when something subscribes to the stats
  // channel. Starting and then removing this container is also what produces the Docker events
  // the event path needs.
  const gen = await ctx.startGenerator(ctx.FIELDS_NAME,
    'i=0; while true; do i=$((i+1)); echo "x06 fields $i"; sleep 1; done');
  const { client, opened } = await openSource(ctx, 'd12', gen.id, { events: true, stats: true });
  const flowing = opened ? await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE) : null;
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    await ctx.removeGenerator(ctx.FIELDS_NAME);
    return { bound, observed: { log_level: levels }, verdict: 'INCONCLUSIVE', notes: 'no source opened, so none of the four paths emitted' };
  }
  await sleep(25_000); // batches flush, stats sample at 1 s, the lease rpc is already handled
  await ctx.stopClient(client);
  await ctx.removeGenerator(ctx.FIELDS_NAME); // the die/destroy Docker events
  await sleep(6_000);

  const lines = {
    agent: await ctx.composeLogsSince('agent', sinceIso),
    backend: await ctx.composeLogsSince('backend', sinceIso),
  };
  const fields = {};
  for (const row of FIELD_PATHS) {
    const all = lines[row.service];
    const parsed = all.map((l) => ({ raw: l, o: parseLine(l) })).filter((p) => p.o?.msg === row.msg);
    // The line judged is the first that carries the whole required set; if none does, the first
    // of that msg is recorded so the miss is visible rather than silent.
    const has = (o) => row.required.every((f) => o[f] !== undefined && o[f] !== '');
    const hit = parsed.find((p) => has(p.o)) ?? parsed[0] ?? null;
    const present = hit ? SCOPE_LOG_FIELDS.filter((f) => hit.o[f] !== undefined && hit.o[f] !== '') : [];
    fields[row.path] = {
      msg: row.msg, service: row.service, required: row.required,
      // D9 asserts four paths — log, stats, event, lease. A row with d9_path false is recorded
      // for completeness and is not part of the bound.
      d9_path: row.d9_path, lines_seen: parsed.length,
      present, missing: row.required.filter((f) => !present.includes(f)),
      not_applicable: row.not_applicable,
      not_captured_reason: parsed.length === 0 ? (row.not_captured_reason ?? null) : null,
      // D13 — log/slog does not dedupe: the agent root binds host_id and, before MVP-M6-A16,
      // LogicalKey.LogAttrs() and six natsclient loggers bound it again. A16 fixed it; expect 1.
      host_id_occurrences: hit ? (hit.raw.match(/"host_id"\s*:/g) ?? []).length : null,
      line: hit ? scrub(hit.raw) : null,
    };
  }

  // The bound is D9's: the four paths, and the union ACROSS THOSE FOUR being all seven fields.
  const judged = Object.entries(fields).filter(([, f]) => f.d9_path);
  const union = [...new Set(judged.flatMap(([, f]) => f.present))];
  const unionMissing = SCOPE_LOG_FIELDS.filter((f) => !union.includes(f));
  const rowsComplete = judged.filter(([, f]) => f.missing.length === 0).map(([p]) => p);
  const observed = {
    log_level: levels, window_since: sinceIso,
    paths: fields,
    union_present: union.slice().sort(), union_missing: unionMissing,
    rows_complete: rowsComplete.length, rows_total: judged.length,
    recorded_not_judged: Object.entries(fields).filter(([, f]) => !f.d9_path).map(([p]) => p),
    no_single_line_carries_all_seven: true,
  };
  ctx.report.log_fields = fields;

  const ok = rowsComplete.length === judged.length && unionMissing.length === 0;
  const incomplete = judged.filter(([, f]) => f.missing.length > 0);
  return {
    bound, observed, verdict: ok ? 'PASS' : 'FAIL',
    notes: ok
      ? `${rowsComplete.length}/${judged.length} D9 paths carry their required set in full and the union across them is all ${SCOPE_LOG_FIELDS.length} scope fields. `
        + 'No single line carries all seven: agent_id and requester_id are process-exclusive and batch_id exists only on the log path (D9)'
      : `${incomplete.map(([p, f]) => `${p} missing ${f.missing.join(',')} (${f.lines_seen} line(s) of "${f.msg}")`).join(' · ')}`
        + `${unionMissing.length ? `; union missing ${unionMissing.join(',')}` : ''}`,
  };
}

// ---------- the cross-leg nine-metric verdict (§6.2, S6) ----------
// One row per MVP_SCOPE.md §3.7 metric, resolved from THIS run. The five agent metrics are read
// off AgentHeartbeat — the agent opens no listener, so that message is its whole metric surface
// (invariant 3) — and the four backend metrics off GET /metrics via their driving leg. A counter
// read off the heartbeat is a SAMPLE: Core NATS is ephemeral and allowed to drop (invariant 6),
// and the heartbeat is never made durable to protect a counter read.
//
// D2 — active_docker_log_streams is observed as heartbeat field 8 `active_log_streams`. The
// divergence is deliberate and stops at field 8: fields 12 and 13 are named after their metrics.
const SWEEP_ROWS = [
  { metric: 'active_docker_log_streams', owner: 'agent', leg: '1, 7', route: 'heartbeat active_log_streams (field 8)', key: 'activeLogStreams', basis: 'gauge' },
  { metric: 'active_stream_leases', owner: 'agent', leg: '1, 7', route: 'heartbeat active_stream_leases (field 12)', key: 'activeStreamLeases', basis: 'gauge' },
  { metric: 'log_entries_dropped_total', owner: 'agent', leg: '2a', route: 'heartbeat field 10', key: 'logEntriesDroppedTotal', basis: 'counter', driver: '2a' },
  { metric: 'queue_overflow_total', owner: 'agent', leg: '2b', route: 'heartbeat field 11', key: 'queueOverflowTotal', basis: 'counter', driver: '2b' },
  { metric: 'jetstream_publish_errors_total', owner: 'agent', leg: '2a', route: 'heartbeat field 13', key: 'jetstreamPublishErrorsTotal', basis: 'counter', driver: '2a' },
  { metric: 'jetstream_consumer_pending', owner: 'backend', leg: '10', route: 'GET /metrics', from: '10', basis: 'excursion' },
  { metric: 'jetstream_consumer_redeliveries_total', owner: 'backend', leg: '4', route: 'GET /metrics', from: '4', before: 'redeliveries_before', after: 'redeliveries_after', basis: 'counter' },
  { metric: 'nats_no_responder_total', owner: 'backend', leg: '8', route: 'GET /metrics', from: '8', before: 'no_responders_before', after: 'no_responders_after', basis: 'counter' },
  { metric: 'centrifugo_publish_errors_total', owner: 'backend', leg: '9', route: 'GET /metrics', from: '9', before: 'publish_errors_before', after: 'publish_errors_after', basis: 'counter' },
];

/**
 * metricSweep resolves SWEEP_ROWS against the run's heartbeat samples and drill records.
 *
 * The agent rows are judged over the samples of the FIRST session_id seen, because an agent
 * restart mints a new session and zeroes fields 8-13 (telemetry.proto:98) — which is exactly
 * why leg 8 runs last (D7 iii). A row whose driving leg did not run is UNRESOLVED, not PASS.
 */
export function metricSweep(ctx, report) {
  const samples = ctx.sampler?.samples ?? [];
  const firstSession = samples.length ? samples[0].heartbeat?.sessionId : null;
  const session = samples.filter((s) => s.heartbeat?.sessionId === firstSession);
  const series = (key) => session.map((s) => Number(s.heartbeat?.[key])).filter((v) => Number.isFinite(v));

  const out = {};
  for (const row of SWEEP_ROWS) {
    const base = { owner: row.owner, leg: row.leg, route: row.route, before: null, after: null, verdict: 'UNRESOLVED', note: null };
    if (row.key) {
      const values = series(row.key);
      if (!values.length) {
        out[row.metric] = { ...base, note: `no heartbeat sample carried ${row.key}` };
        continue;
      }
      if (row.basis === 'gauge') {
        // 0 → >= 1 → 0, looked for as a pattern anywhere in the session rather than at the ends:
        // legs 9-11 open their own sources after the legs that drive this metric.
        const zeroAt = values.findIndex((v) => v === 0);
        const upAt = zeroAt < 0 ? -1 : values.findIndex((v, i) => i > zeroAt && v >= 1);
        const downAt = upAt < 0 ? -1 : values.findIndex((v, i) => i > upAt && v === 0);
        const ok = zeroAt >= 0 && upAt >= 0 && downAt >= 0;
        out[row.metric] = {
          ...base, before: 0, after: ok ? 0 : values[values.length - 1],
          peak: Math.max(...values), samples: values.length,
          verdict: ok ? 'PASS' : 'FAIL',
          note: ok
            ? `0 → ${values[upAt]} → 0 over ${values.length} heartbeat sample(s) of one session`
            : `no 0 → >= 1 → 0 excursion in ${values.length} sample(s) (max ${Math.max(...values)})`,
        };
        continue;
      }
      const before = values[0];
      const after = values[values.length - 1];
      // A counter that did not move because its driving leg could not show its injection is
      // INCONCLUSIVE, not FAIL (X05 D15 ii). Either way the row is not PASS and the run exits
      // non-zero — the distinction is what the record has to say about why.
      const driver = row.driver ? report.drills?.[row.driver] : null;
      const moved = after > before;
      let verdict = 'PASS';
      let note = `+${after - before} over ${values.length} heartbeat sample(s) of one session `
        + '(a sample off a droppable transport, not a durable total)';
      if (!moved) {
        const driverVerdict = driver?.verdict ?? null;
        verdict = driverVerdict === 'INCONCLUSIVE' || driverVerdict === null ? 'INCONCLUSIVE' : 'FAIL';
        note = `did not strictly increase (${before} → ${after}); leg ${row.leg} is its only driver in this run and recorded `
          + `${driverVerdict ?? 'nothing — it did not run'}`;
      }
      out[row.metric] = { ...base, before, after, samples: values.length, verdict, note };
      continue;
    }

    const drill = report.drills?.[row.from];
    if (!drill) {
      out[row.metric] = { ...base, note: `leg ${row.from} did not run in this selection` };
      continue;
    }
    const o = drill.observed ?? {};
    if (row.basis === 'excursion') {
      out[row.metric] = {
        ...base, before: o.pending_before ?? null, after: o.pending_after ?? null,
        peak: o.pending_max ?? null, samples: o.pending_scrape_count ?? null,
        verdict: drill.verdict === 'PASS' ? 'PASS' : drill.verdict,
        note: `leg ${row.from} ${drill.verdict}: peak ${o.pending_max}, returned to zero=${o.returned_to_zero}`,
      };
      continue;
    }
    const before = o[row.before] ?? null;
    const after = o[row.after] ?? null;
    const moved = before !== null && after !== null && after > before;
    out[row.metric] = {
      ...base, before, after,
      verdict: moved ? 'PASS' : (drill.verdict === 'PASS' ? 'FAIL' : drill.verdict),
      note: moved ? `+${after - before} on GET /metrics across leg ${row.from}` : `leg ${row.from} recorded ${before} → ${after}`,
    };
  }
  return out;
}

// ============================================================================================
// MVP-M5-X08 — legs 13, 14 and 15 (spec_MVP-M5-X08.md §6.3): the §29 rows no earlier leg judged.
// Same rules: bound stated first, restoration registered before the injection, three verdicts.
// ============================================================================================
const EXIT_TRIGGER = '/tmp/x08-exit';
const NATS_DISCONNECTED_MSG = 'nats disconnected'; // natsclient/client.go:107
const NATS_RECONNECTED_MSG = 'nats reconnected'; //   natsclient/client.go:109

const agentLine = (ctx, fromMs, toMs, msg) => ctx.agentTail.lines
  .find((l) => l.atMs >= fromMs && l.atMs <= toMs && parseLine(l.text)?.msg === msg) ?? null;

/** inspectState reads the fields legs 13 and 14 record off `docker inspect`. */
async function inspectState(idOrName) {
  const res = await docker(['inspect', idOrName, '--format',
    '{{.State.Status}}|{{.State.ExitCode}}|{{.State.FinishedAt}}|{{.RestartCount}}|{{.State.StartedAt}}']);
  const [status, exitCode, finishedAt, restartCount, startedAt] = res.out.trim().split('|');
  return { status, exit_code: Number(exitCode), finished_at: finishedAt, restart_count: Number(restartCount), started_at: startedAt };
}

const sleepUntil = async (ms) => {
  const d = ms - nowMs();
  if (d > 0) await sleep(d);
};

// ---------- leg 13 — §29.1 container exit (X08 D10) ----------
// The workload exits 0 by itself, which is §29.1; drill 5's `docker restart` is §29.2. The wire
// separates the two closes: STREAM_STATE_CONTAINER_STOPPED vs STREAM_STATE_ENDED
// (telemetry.proto:115-116), carried to the logs channel as stream_status `container_stopped`
// (envelope.go:71). An `ended`-only close is the wrong state, so FAIL. No reopen follows because
// a Start on an exited container answers CONTAINER_NOT_RUNNING (requests.go:284; R7).
async function drill13(ctx) {
  const K = ctx.K;
  const bound = {
    what: 'stream_status container_stopped on the generation live at the exit', op: 'arrives, and new generations ==', value: 0,
    also: `container_stopped within ${K.EXIT_OBSERVE_S}s; no publication of a new generation through t0 + ${K.NO_REOPEN_WINDOW_S}s; `
      + 'an `ended`-only close is FAIL (telemetry.proto:115-116)',
    timing: 'exit_to_container_stopped_s is recorded with NO bound (the card states none)',
    injection: `docker exec ${ctx.EXIT_NAME} touch ${EXIT_TRIGGER} — the workload leaves its loop and exits 0`,
  };
  log(`drill 13 bound (stated before the injection): container_stopped on the live generation within ${K.EXIT_OBSERVE_S}s, 0 new generations`);

  const gen = await ctx.startGenerator(ctx.EXIT_NAME,
    `i=0; while [ ! -f ${EXIT_TRIGGER} ]; do i=$((i+1)); echo "x08 exit $i"; sleep 1; done; exit 0`);
  const { client, opened } = await openSource(ctx, 'd13', gen.id, { events: true });
  const flowing = opened ? await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE) : null;
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    await ctx.removeGenerator(ctx.EXIT_NAME);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no source was flowing on the exit workload before the exit' };
  }

  const t0 = nowMs();
  const genBefore = client.pubs.filter((p) => p.recvMs <= t0).pop()?.gen ?? flowing.gen;
  const touched = await docker(['exec', gen.id, 'touch', EXIT_TRIGGER], { timeoutMs: 30_000 });
  let state = null;
  const exitBy = nowMs() + 10_000;
  for (;;) {
    state = await inspectState(gen.id);
    if (state.status === 'exited' || nowMs() >= exitBy) break;
    await sleep(250);
  }
  if (state.status !== 'exited') {
    await ctx.stopClient(client);
    await ctx.removeGenerator(ctx.EXIT_NAME);
    return {
      bound, observed: { container_state: state, exec_exit: touched.code }, verdict: 'INCONCLUSIVE',
      notes: `the workload did not exit within 10 s (status ${state.status}); the injection cannot be shown to have happened`,
    };
  }

  const stopped = await waitForEnvelope(client, 'stream_status',
    (d) => d.containerId === gen.id && d.status === 'container_stopped', t0, K.EXIT_OBSERVE_S * 1000);
  await sleepUntil(t0 + K.NO_REOPEN_WINDOW_S * 1000);
  const newGens = [...new Set(client.pubs.filter((p) => p.recvMs >= t0 && p.gen !== genBefore).map((p) => p.gen))];
  const statuses = client.envelopes
    .filter((e) => e.type === 'stream_status' && e.data.containerId === gen.id)
    .map((e) => ({ status: e.data.status, gen: e.data.streamGeneration, recv_s_after_exit: r2((e.recvMs - t0) / 1000) }));
  const events = client.envelopes
    .filter((e) => e.type === 'docker_event' && e.data.containerId === gen.id)
    .map((e) => ({ action: e.data.action, timestamp: e.data.timestamp, recv_s_after_exit: r2((e.recvMs - t0) / 1000) }));
  const hb = await ctx.hb.once(25_000);
  const summary = await ctx.stopClient(client);
  await ctx.removeGenerator(ctx.EXIT_NAME);

  const observed = {
    exit_generator: { image: ctx.GENERATOR_IMAGE, id: gen.id },
    container_state: state,
    generation_before: genBefore,
    exit_to_container_stopped_s: stopped ? r2((stopped.recvMs - t0) / 1000) : null,
    container_stopped_generation: stopped?.data.streamGeneration ?? null,
    new_generations: newGens,
    stream_status_envelopes: statuses,
    docker_events: events,
    heartbeat_after: hb.line ? redact(hb.line) : null,
    missing_sequences: summary?.missing_sequences ?? null,
    duplicate_publications: summary?.duplicate_publications ?? null,
  };
  const onLive = stopped && stopped.data.streamGeneration === genBefore;
  const ok = onLive && newGens.length === 0;
  const seen = statuses.map((s) => s.status).join(',') || 'none';
  return {
    bound, observed, verdict: ok ? 'PASS' : 'FAIL',
    notes: stopped
      ? `container_stopped ${observed.exit_to_container_stopped_s}s after the exit (exit code ${state.exit_code}) on ${onLive ? 'the live generation' : `generation ${observed.container_stopped_generation}, not the live one`}; `
        + `${newGens.length} new generation(s) through t0 + ${K.NO_REOPEN_WINDOW_S}s; stream_status seen: ${seen}`
      : `no container_stopped within ${K.EXIT_OBSERVE_S}s of the exit (stream_status seen: ${seen}); ${newGens.length} new generation(s)`,
  };
}

// ---------- leg 14 — §29.3 agent ↔ NATS partition (X08 D8) ----------
// Judged on MVP surfaces: the backend's degraded 503 (MVP_SCOPE.md:262, api/errors.go:46-50), the
// agent's reconnect within its backoff bound, the same session (no restart), and logs resuming.
// The architecture's heartbeat-expiry host state is not in the MVP — the backend consumes no
// AgentHeartbeat — so it is recorded as not applicable, never judged. 90 s outlasts stale
// detection (<= 80 s), so the reconnect path runs on every run. Only leg that alters Docker
// networking: its restore is registered first, and preflight check 9 catches a missed one.
async function drill14(ctx) {
  const K = ctx.K;
  const hbBound = K.NATS_RECONNECT_BOUND_S + K.HEARTBEAT_S;
  const bound = {
    what: 'reconnect_s', op: '<=', value: K.NATS_RECONNECT_BOUND_S,
    also: [
      `GET /api/v1/hosts/<host>/containers during the partition → 503, error host_unavailable, hostStatus degraded, in <= ${K.REQUEST_BOUND_S}s`,
      `a heartbeat with the same sessionId <= ${hbBound}s after the reconnect (reconnect ${K.NATS_RECONNECT_BOUND_S} + heartbeat ${K.HEARTBEAT_S})`,
      `logs resume at the subscribed client <= ${K.LOGS_RESUME_BOUND_S}s after the reconnect`,
      'agent RestartCount and StartedAt unchanged',
    ].join('; '),
    recorded_not_judged: `the idle-grace close inside the partition (expected: ${K.PARTITION_S} > ${K.KILL_CLOSE_BOUND_S}); generation before/after; `
      + 'drop and publish-error counters (counted, not warned — D9); the architecture\'s heartbeat-expiry host state (not in the MVP)',
    injection: `docker network disconnect <every network the agent shares with nats> <agent>; ${K.PARTITION_S}s; docker network connect --alias … back`,
  };
  log(`drill 14 bound (stated before the injection): 503 degraded <= ${K.REQUEST_BOUND_S}s; reconnect <= ${K.NATS_RECONNECT_BOUND_S}s; same session <= ${hbBound}s; logs <= ${K.LOGS_RESUME_BOUND_S}s; no restart`);

  const agent = ctx.containers.agent;
  const { client, opened } = await openSource(ctx, 'd14', ctx.steady.id);
  const flowing = opened ? await waitForPub(client, 0, 90_000 * ctx.TIMEOUT_SCALE) : null;
  if (!opened || !flowing) {
    await ctx.stopClient(client);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes: 'no source was flowing before the partition' };
  }
  const session = await ctx.backendSession();
  const hb0 = await heartbeatWithRetry(ctx, 30_000);
  const state0 = await inspectState(agent);
  const agentNets = (await networksOf(agent)) ?? {};
  const natsNets = (await networksOf(ctx.containers.nats)) ?? {};
  const shared = Object.keys(agentNets).filter((n) => Object.hasOwn(natsNets, n))
    .map((net) => ({ net, aliases: agentNets[net].aliases.filter((a) => a !== agent.slice(0, 12)) }));
  if (!shared.length || !hb0.heartbeat || session.tokenStatus !== 200) {
    await ctx.stopClient(client);
    return {
      bound, observed: { shared_networks: shared, heartbeat: Boolean(hb0.heartbeat), token_status: session.tokenStatus },
      verdict: 'INCONCLUSIVE', notes: 'no shared network, no baseline heartbeat or no session before the partition',
    };
  }

  const restoredNets = new Set();
  const reconnect = async () => {
    for (const s of shared) {
      if (restoredNets.has(s.net)) continue;
      const r = await networkConnect(s.net, agent, s.aliases);
      if (r.code === 0 || /already exists|already attached|already connected/i.test(r.err)) restoredNets.add(s.net);
      else log(`drill 14: reconnecting ${s.net} failed: ${r.err.trim()}`);
    }
  };
  onCleanup(reconnect); // registered BEFORE the injection (X06 D7 i)

  const genBefore = client.pubs[client.pubs.length - 1]?.gen ?? flowing.gen;
  const t0 = nowMs();
  for (const s of shared) await networkDisconnect(s.net, agent);
  const netsDuring = (await networksOf(agent)) ?? {};
  const stillAttached = shared.filter((s) => Object.hasOwn(netsDuring, s.net)).map((s) => s.net);
  if (stillAttached.length) {
    await reconnect();
    await ctx.stopClient(client);
    return { bound, observed: { still_attached: stillAttached }, verdict: 'INCONCLUSIVE', notes: `the disconnect was not shown: still attached to ${stillAttached.join(',')}` };
  }
  log(`drill 14: agent partitioned from ${shared.map((s) => s.net).join(',')} for ${K.PARTITION_S}s`);

  await sleepUntil(t0 + 10_000);
  const reqStart = nowMs();
  let request = { status: null, error: null, host_status: null, failure: null };
  try {
    const res = await fetch(`${BACKEND_ORIGIN}/api/v1/hosts/${HOST_ID}/containers`,
      { headers: { Cookie: session.cookies }, signal: AbortSignal.timeout(30_000) });
    const body = await res.json().catch(() => null);
    request = { status: res.status, error: body?.error ?? null, host_status: body?.hostStatus ?? null, failure: null };
  } catch (err) {
    request.failure = scrub(String(err?.message ?? err));
  }
  request.latency_s = r2((nowMs() - reqStart) / 1000);

  await sleepUntil(t0 + K.PARTITION_S * 1000);
  const t1 = nowMs();
  const disc = agentLine(ctx, t0, t1, NATS_DISCONNECTED_MSG);
  const idleClose = ctx.agentTail.lines.find((l) => l.atMs >= t0 && l.atMs <= t1
    && parseLine(l.text)?.msg === CLOSE_MSG && parseLine(l.text)?.container_id === ctx.steady.id) ?? null;
  await reconnect();
  const netsBack = (await networksOf(agent)) ?? {};
  log('drill 14: networks reconnected');

  const recon = await ctx.agentTail.waitFor((text) => parseLine(text)?.msg === NATS_RECONNECTED_MSG,
    { fromMs: t1, timeoutMs: 90_000 * ctx.TIMEOUT_SCALE });
  const hb1 = await ctx.sampler.waitFor(() => true, { fromMs: t1, timeoutMs: 90_000 * ctx.TIMEOUT_SCALE });
  const resumed = await waitForPub(client, t1, (K.LOGS_RESUME_BOUND_S + 60) * 1000 * ctx.TIMEOUT_SCALE);
  const state1 = await inspectState(agent);
  const summary = await ctx.stopClient(client);

  const counters = (h) => ({
    log_entries_dropped_total: Number(h?.logEntriesDroppedTotal ?? NaN),
    queue_overflow_total: Number(h?.queueOverflowTotal ?? NaN),
    jetstream_publish_errors_total: Number(h?.jetstreamPublishErrorsTotal ?? NaN),
  });
  const observed = {
    shared_networks: shared,
    networks_restored: shared.every((s) => Object.hasOwn(netsBack, s.net)),
    partition_s: r2((t1 - t0) / 1000),
    request_during_partition: request,
    nats_disconnected_s: disc ? r2((disc.atMs - t0) / 1000) : null,
    nats_disconnected_line: disc ? scrub(disc.text) : null,
    idle_grace_close_in_partition_s: idleClose ? r2((idleClose.atMs - t0) / 1000) : null,
    reconnect_s: recon ? r2((recon.atMs - t1) / 1000) : null,
    nats_reconnected_line: recon ? scrub(recon.text) : null,
    heartbeat_after_reconnect_s: hb1 ? r2((hb1.atMs - t1) / 1000) : null,
    session_before: hb0.heartbeat.sessionId ?? null,
    session_after: hb1?.heartbeat?.sessionId ?? null,
    logs_resumed_s: resumed ? r2((resumed.recvMs - t1) / 1000) : null,
    generation_before: genBefore,
    generation_after: resumed?.gen ?? null,
    counters_before: counters(hb0.heartbeat),
    counters_after: counters(hb1?.heartbeat),
    agent_before: { restart_count: state0.restart_count, started_at: state0.started_at },
    agent_after: { restart_count: state1.restart_count, started_at: state1.started_at, status: state1.status },
    host_state_on_heartbeat_expiry: 'not applicable in the MVP — the backend consumes no AgentHeartbeat (MVP_SCOPE.md:262)',
    missing_sequences: summary?.missing_sequences ?? null,
    duplicate_publications: summary?.duplicate_publications ?? null,
  };
  if (!disc) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: `no \`${NATS_DISCONNECTED_MSG}\` line by the end of the ${K.PARTITION_S}s partition — the agent was not shown to have lost NATS` };
  }
  const clauses = {
    degraded_503: request.status === 503 && request.error === 'host_unavailable' && request.host_status === 'degraded'
      && request.latency_s <= K.REQUEST_BOUND_S,
    reconnect: observed.reconnect_s !== null && observed.reconnect_s <= K.NATS_RECONNECT_BOUND_S,
    same_session: observed.heartbeat_after_reconnect_s !== null && observed.heartbeat_after_reconnect_s <= hbBound
      && observed.session_after === observed.session_before,
    logs_resumed: observed.logs_resumed_s !== null && observed.logs_resumed_s <= K.LOGS_RESUME_BOUND_S,
    no_restart: state1.restart_count === state0.restart_count && state1.started_at === state0.started_at,
  };
  observed.clauses = clauses;
  const failed = Object.entries(clauses).filter(([, ok]) => !ok).map(([k]) => k);
  return {
    bound, observed, verdict: failed.length ? 'FAIL' : 'PASS',
    notes: `GET ${request.status ?? request.failure} ${request.error ?? ''}/${request.host_status ?? ''} in ${request.latency_s}s; `
      + `disconnect seen ${observed.nats_disconnected_s}s in; reconnect ${observed.reconnect_s}s; heartbeat ${observed.heartbeat_after_reconnect_s}s `
      + `(same session=${observed.session_after === observed.session_before}); logs ${observed.logs_resumed_s}s; restart unchanged=${clauses.no_restart}`
      + `${failed.length ? `; failed: ${failed.join(',')}` : ''}`,
  };
}

// ---------- leg 15 — §29.8 slow client (X08 D12) ----------
// Invariant 5 at the Centrifugo→client boundary: the server bounds a client that cannot read
// fast enough (close 3008 slow, or 3012 no pong when pings queue behind the backlog — R2) while
// a normal client on the same channel, the agent, the backend and Centrifugo's own memory stay
// healthy. The browser's own buffer (BROWSER_LOG_BUFFER_MAX) is manual M3.
async function drill15(ctx) {
  const K = ctx.K;
  const hbGapBound = 2 * K.HEARTBEAT_S;
  const bound = {
    what: 'slow_cutoff_s', op: '<=', value: K.SLOW_CUTOFF_BOUND_S,
    also: [
      'the server closes the slow client with 3008 slow (or 3012 no pong)',
      `the control client stays subscribed with missing 0, duplicates 0 and a max receipt gap <= ${K.FAST_MAX_GAP_S}s`,
      `consecutive heartbeats <= ${hbGapBound}s apart`, 'agent heartbeat fields 10/11/13 unchanged',
      'every 2 s GET /health/ready returns 200', 'centrifugo_publish_errors_total delta 0',
      `Centrifugo RSS peak <= pre-injection median + ${K.RSS_HEADROOM_MIB} MiB`,
    ].join('; '),
    injection: `${ctx.SLOW_NAME} at ~${K.SLOW_LEG_RATE_LPS} lines/s; one client blocks ${ctx.SLOW_MS} ms per WebSocket message (client.mjs --slow-ms), one control client reads normally`,
  };
  log(`drill 15 bound (stated before the injection): slow client closed 3008/3012 within ${K.SLOW_CUTOFF_BOUND_S}s; control, agent, backend and Centrifugo healthy`);

  const gen = await ctx.startGenerator(ctx.SLOW_NAME, ctx.chattyScript(K.SLOW_LEG_RATE_LPS),
    { logOpts: ['--log-opt', 'max-size=64m', '--log-opt', 'max-file=2'] });
  const rss = new RssSampler(ctx.containers.centrifugo, K.RSS_SAMPLE_S * 1000).start();
  const rssFrom = nowMs();
  const fast = ctx.startClient('d15f', gen.id);
  const slow = ctx.startClient('d15s', gen.id, { slowMs: ctx.SLOW_MS });
  const abandon = async (notes) => {
    rss.stop();
    await ctx.killClients([fast, slow]);
    await ctx.removeGenerator(ctx.SLOW_NAME);
    return { bound, observed: {}, verdict: 'INCONCLUSIVE', notes };
  };
  try {
    await ctx.waitReady([fast, slow]);
  } catch (err) {
    return abandon(`the clients did not subscribe: ${scrub(String(err?.message ?? err))}`);
  }
  ctx.sendClient(fast, 'start d15f');
  const flowing = await waitForPub(fast, 0, 90_000 * ctx.TIMEOUT_SCALE);
  if (!flowing) return abandon('the control client saw no publication before the injection');

  // Baselines before the injection: 15 s of Centrifugo RSS, the counters, one heartbeat.
  await sleepUntil(rssFrom + 15_000);
  const rssBase = median(rss.between(rssFrom, nowMs()).map((s) => s.mib));
  const m0 = await scrapeMetrics();
  const hb0 = await ctx.hb.once(30_000);
  const apiKey = centrifugoApiKey();
  const info0 = await centrifugoInfo(apiKey);

  const t0 = nowMs();
  ctx.sendClient(slow, 'start d15s');
  const ready = [];
  const serverClients = [];
  const pollReady = async () => {
    try {
      const res = await fetch(`${BACKEND_ORIGIN}/health/ready`, { signal: AbortSignal.timeout(5_000) });
      ready.push(res.status);
    } catch {
      ready.push(0);
    }
    const info = await centrifugoInfo(apiKey);
    serverClients.push({ s: r2((nowMs() - t0) / 1000), clients: info?.clients ?? null });
  };
  const cutoffBy = t0 + K.SLOW_CUTOFF_BOUND_S * 1000;
  while (nowMs() < cutoffBy && !slow.closed) {
    await pollReady();
    await sleep(2_000);
  }
  const closed = slow.closed ?? null;
  const tailUntil = nowMs() + 20_000; // the control keeps flowing after the cut-off
  while (nowMs() < tailUntil) {
    await pollReady();
    await sleep(2_000);
  }
  const tEnd = nowMs();
  rss.stop();
  // The server's own disconnect code, from its next metrics snapshot (recorded; see centrifugoInfo).
  const newCodes = (info) => Object.entries(info?.disconnects ?? {})
    .filter(([code, v]) => v > 0 || !Object.hasOwn(info0?.disconnects ?? {}, code)).map(([code]) => Number(code));
  let serverCodes = [];
  const codesBy = nowMs() + 65_000;
  while (closed && info0 && nowMs() < codesBy) {
    serverCodes = newCodes(await centrifugoInfo(apiKey));
    if (serverCodes.length) break;
    await sleep(5_000);
  }
  const m1 = await scrapeMetrics();
  const hbs = ctx.sampler.between(t0 - hbGapBound * 1000, tEnd);
  const hbGaps = hbs.slice(1).map((s, i) => r2((s.atMs - hbs[i].atMs) / 1000));
  const hbLast = hbs[hbs.length - 1]?.heartbeat ?? null;
  const fields = (h) => [h?.logEntriesDroppedTotal, h?.queueOverflowTotal, h?.jetstreamPublishErrorsTotal].map((v) => String(v ?? '0'));
  const fastRecv = [t0, ...fast.pubs.filter((p) => p.recvMs >= t0).map((p) => p.recvMs), tEnd];
  const fastGap = r2(Math.max(...fastRecv.slice(1).map((v, i) => v - fastRecv[i])) / 1000);
  const fastAlive = !fast.closedMs;
  const fastSummary = await ctx.stopClient(fast);
  await ctx.stopClient(slow);
  const achieved = await ctx.generatorRate(ctx.SLOW_NAME);
  await ctx.removeGenerator(ctx.SLOW_NAME);
  const rssPeak = Math.max(...rss.between(t0, tEnd).map((s) => s.mib), -Infinity);

  const observed = {
    slow_ms: ctx.SLOW_MS,
    rate_requested_lps: K.SLOW_LEG_RATE_LPS,
    rate_achieved_lps: achieved,
    slow_close: closed ? { code: closed.code, reason: closed.reason } : null,
    slow_cutoff_s: closed ? r2((closed.atMs - t0) / 1000) : null,
    slow_cutoff_note: 'the close is stamped when the blocked client reaches it, after its backlog — an upper bound on the server-side instant',
    server_disconnect_codes: serverCodes,
    server_clients: serverClients,
    control_subscribed_throughout: fastAlive,
    control_max_gap_s: fastGap,
    control_missing_sequences: fastSummary?.missing_sequences ?? null,
    control_duplicate_publications: fastSummary?.duplicate_publications ?? null,
    control_entries: fastSummary?.entries ?? null,
    heartbeat_gaps_s: hbGaps,
    heartbeat_fields_before: fields(hb0.heartbeat),
    heartbeat_fields_after: fields(hbLast),
    ready_polls: ready.length,
    ready_non_200: ready.filter((s) => s !== 200).length,
    publish_errors_delta: (m1.centrifugo_publish_errors_total ?? 0) - (m0.centrifugo_publish_errors_total ?? 0),
    centrifugo_rss_baseline_mib: r2(rssBase),
    centrifugo_rss_peak_mib: Number.isFinite(rssPeak) ? r2(rssPeak) : null,
    centrifugo_rss_delta_mib: Number.isFinite(rssPeak) && rssBase !== null ? r2(rssPeak - rssBase) : null,
  };
  const clauses = {
    cutoff: observed.slow_cutoff_s !== null && observed.slow_cutoff_s <= K.SLOW_CUTOFF_BOUND_S,
    control: fastAlive && observed.control_missing_sequences === 0 && observed.control_duplicate_publications === 0
      && fastGap <= K.FAST_MAX_GAP_S,
    heartbeats: hbGaps.length > 0 && hbGaps.every((g) => g <= hbGapBound),
    agent_fields: hbLast !== null && fields(hb0.heartbeat).join() === fields(hbLast).join(),
    ready: ready.length > 0 && observed.ready_non_200 === 0,
    publish_errors: observed.publish_errors_delta === 0,
    centrifugo_rss: observed.centrifugo_rss_delta_mib !== null && observed.centrifugo_rss_delta_mib <= K.RSS_HEADROOM_MIB,
  };
  observed.clauses = clauses;
  if (!closed) {
    return { bound, observed, verdict: 'INCONCLUSIVE', notes: `the slow client was never cut off within ${K.SLOW_CUTOFF_BOUND_S}s — the injection was not shown (remedy: a larger --slow-ms)` };
  }
  // "The server closes the slow client with 3008 (or 3012)": the server's own code when it was
  // observed, else the code the client saw. Any other code is not the bound this leg observes.
  const bounded = (code) => code === 3008 || code === 3012;
  const codeOk = serverCodes.length ? serverCodes.some(bounded) : bounded(closed.code);
  const codes = `server code(s) [${serverCodes.join(',') || 'not observed'}], client saw ${closed.code}`;
  if (!codeOk) {
    return {
      bound, observed, verdict: 'INCONCLUSIVE',
      notes: `the slow client was cut off ${observed.slow_cutoff_s}s in with ${codes} — not 3008/3012, so not the bound this leg `
        + `observes (§6.3); the other clauses read ${Object.entries(clauses).map(([k, ok]) => `${k}=${ok}`).join(' ')}`,
    };
  }
  const failed = Object.entries(clauses).filter(([, ok]) => !ok).map(([k]) => k);
  return {
    bound, observed, verdict: failed.length ? 'FAIL' : 'PASS',
    notes: `slow client cut off after ${observed.slow_cutoff_s}s (${codes}); control gap ${fastGap}s missing ${observed.control_missing_sequences} dup ${observed.control_duplicate_publications}; `
      + `heartbeat gaps max ${hbGaps.length ? Math.max(...hbGaps) : '—'}s; ready ${ready.length - observed.ready_non_200}/${ready.length}; `
      + `Centrifugo RSS +${observed.centrifugo_rss_delta_mib} MiB; publish errors +${observed.publish_errors_delta}${failed.length ? `; failed: ${failed.join(',')}` : ''}`,
  };
}

// ---------- the registry and the X08 headline (§6.2) ----------
// Each leg's headline timing, read off its own observed record; the bound is the leg's stated one.
const HEADLINES = {
  '1': { name: 'close_after_kill_s', op: '<=', bound: (K) => K.KILL_CLOSE_BOUND_S },
  '2b': { name: 'stream_warning_received_s_after_start' },
  '3': { name: 'ready_to_first_caught_up_batch_s' },
  '5': { name: 'restart_to_first_new_generation_s' },
  '6a': { name: 'close_after_leave_s', op: '<=', bound: (K) => K.DECAY_CLEAN_BOUND_S + K.SWEEP_OVERSHOOT_S },
  '6b': { name: 'close_after_leave_s', op: '<=', bound: (K) => K.DECAY_SILENT_BOUND_S + K.SWEEP_OVERSHOOT_S },
  '9': { name: 'recovery_s', op: '<=', bound: (K) => K.CENTRIFUGO_RECOVERY_BOUND_S },
  '13': { name: 'exit_to_container_stopped_s' },
  '14': { name: 'reconnect_s', op: '<=', bound: (K) => K.NATS_RECONNECT_BOUND_S },
  '15': { name: 'slow_cutoff_s', op: '<=', bound: (K) => K.SLOW_CUTOFF_BOUND_S },
};

const LEGS = {
  '1': drill1, '2a': drill2a, '2b': drill2b, '3': drill3, '4': drill4, '5': drill5, '6a': drill6a, '6b': drill6b,
  '7': drill7, '8': drill8, '9': drill9, '10': drill10, '11': drill11, '12': drill12,
  '13': drill13, '14': drill14, '15': drill15,
};

export const DRILLS = Object.fromEntries(Object.entries(LEGS).map(([id, fn]) => [id, async (ctx) => {
  const rec = await fn(ctx);
  const h = HEADLINES[id];
  rec.timing = h
    ? { name: h.name, value_s: rec.observed?.[h.name] ?? null, op: h.op ?? null, bound_s: h.bound ? h.bound(ctx.K) : null }
    : null;
  return rec;
}]));
