"use client";

/**
 * Hosts & Agents (ARCHITECTURE.md §19 registration, §17–18 agent identity).
 *
 * The registry an administrator keeps: which Docker hosts exist, whether their agent is
 * reporting, and the enrollment flow that turns a new machine into a host. Everything an agent
 * is *not* allowed to do is stated in words here, because that is what an operator wants to
 * confirm before mounting a Docker socket.
 */

import { Ban, Boxes, Check, CircleCheck, Clock, Copy, Ellipsis, KeyRound, LoaderCircle, Plus, Server } from "lucide-react";
import { useRouter } from "next/navigation";
import { useEffect, useMemo, useState } from "react";

import { formatDateTime, formatRelative } from "@/lib/format";
import { useNow } from "@/lib/hooks";
import { useWorldVersion } from "@/mock/hooks";
import { world } from "@/mock/world";
import { Toolbar } from "@/shell/AppShell";
import type { Host } from "@/types/api";
import { IconButton, Segmented, Select } from "@/ui/controls";
import { Badge, Banner, HostBadge, ScopeTag, copyText, toast } from "@/ui/feedback";
import { Confirm, Menu, MenuItem, MenuSeparator, Sheet } from "@/ui/overlay";

const CURRENT_AGENT = "0.4.2";
const GB = 1024 ** 3;

function isOlder(version: string, than: string): boolean {
  const a = version.split(".").map(Number);
  const b = than.split(".").map(Number);
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    if ((a[i] ?? 0) !== (b[i] ?? 0)) return (a[i] ?? 0) < (b[i] ?? 0);
  }
  return false;
}

const ENVIRONMENT_LABEL: Record<Host["environment"], string> = { production: "Production", staging: "Staging", lab: "Lab" };

type Pending = { kind: "rotate" | "revoke"; host: Host } | null;

export function AgentsPage(): React.JSX.Element {
  useWorldVersion();
  useNow(5000);
  const router = useRouter();
  const hosts = world.hosts();
  const [selectedId, setSelectedId] = useState<string | null>(hosts[0]?.hostId ?? null);
  const [pending, setPending] = useState<Pending>(null);
  const [adding, setAdding] = useState(false);
  const selected = hosts.find((h) => h.hostId === selectedId);
  const reporting = hosts.filter((h) => h.status === "online").length;

  return (
    <>
      <Toolbar title="Hosts & Agents" subtitle={`${reporting} of ${hosts.length} agents reporting`}>
        <button type="button" className="btn btn--primary" onClick={() => setAdding(true)}>
          <Plus />
          Add Host
        </button>
      </Toolbar>

      <div className="page">
        <div className="page__inner page-enter">
          <div className="page__head">
            <div className="col">
              <h1 className="t-title1 adm-h1">
                Hosts &amp; Agents
                <ScopeTag scope="later" section="§19" />
              </h1>
              <p className="page__lede">
                Each Docker host runs one read-only agent. The agent connects outbound to the messaging layer, so a host never needs an open port and the Docker socket never leaves the
                machine.
              </p>
            </div>
          </div>

          <div className="card adm-table-card">
            <table className="table table--hover">
              <thead>
                <tr>
                  <th>Host</th>
                  <th>Status</th>
                  <th className="adm-col-wide">Environment</th>
                  <th>Agent</th>
                  <th className="adm-col-wide">Docker</th>
                  <th>Last heartbeat</th>
                  <th>Streams</th>
                  <th className="adm-menu-col">
                    <span className="sr-only">Actions</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {hosts.map((host) => (
                  <tr key={host.hostId} className={host.hostId === selectedId ? "is-selected" : ""} onClick={() => setSelectedId(host.hostId)}>
                    <td>
                      <div className="adm-cell-2">
                        <span className="t-body-strong t-truncate">{host.name}</span>
                        <span className="inline-id t-truncate">{host.hostId}</span>
                      </div>
                    </td>
                    <td>
                      <HostBadge status={host.status} />
                    </td>
                    <td className="adm-col-wide adm-muted-cell">{ENVIRONMENT_LABEL[host.environment]}</td>
                    <td>
                      <div className="row adm-nowrap">
                        <span className="t-num">{host.agentVersion}</span>
                        {isOlder(host.agentVersion, CURRENT_AGENT) && <Badge tone="orange">Update available</Badge>}
                      </div>
                    </td>
                    <td className="adm-col-wide adm-muted-cell t-num">{host.dockerVersion}</td>
                    <td className="adm-muted-cell">{formatRelative(host.lastSeenAt)}</td>
                    <td className="adm-muted-cell t-num">
                      {host.activeLogStreams} logs · {host.activeStatsStreams} stats
                    </td>
                    <td className="adm-menu-col">
                      <Menu
                        align="right"
                        trigger={(props) => (
                          <IconButton
                            label={`Actions for ${host.name}`}
                            aria-expanded={props["aria-expanded"]}
                            aria-haspopup={props["aria-haspopup"]}
                            onClick={(e) => {
                              e.stopPropagation();
                              props.onClick(e);
                            }}
                          >
                            <Ellipsis />
                          </IconButton>
                        )}
                      >
                        <MenuItem icon={Boxes} onSelect={() => router.push(`/hosts/${host.hostId}`)}>
                          View Containers
                        </MenuItem>
                        <MenuSeparator />
                        <MenuItem icon={KeyRound} onSelect={() => setPending({ kind: "rotate", host })}>
                          Rotate Credentials…
                        </MenuItem>
                        <MenuItem icon={Ban} danger onSelect={() => setPending({ kind: "revoke", host })}>
                          Revoke Agent…
                        </MenuItem>
                      </Menu>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          {selected && <Inspector key={selected.hostId} host={selected} onRotate={() => setPending({ kind: "rotate", host: selected })} onRevoke={() => setPending({ kind: "revoke", host: selected })} />}
        </div>
      </div>

      <Confirm
        open={pending?.kind === "rotate"}
        onClose={() => setPending(null)}
        onConfirm={() => toast(`New credentials issued for ${pending?.host.name}`)}
        icon={
          <span className="tile tile--lg tile--orange">
            <KeyRound />
          </span>
        }
        title={`Rotate credentials for “${pending?.host.name}”?`}
        body="The agent receives a new identity on its next heartbeat and the old one is revoked. Streams continue without interruption."
        confirmLabel="Rotate"
      />
      <Confirm
        open={pending?.kind === "revoke"}
        onClose={() => setPending(null)}
        onConfirm={() => toast(`Agent on ${pending?.host.name} revoked`)}
        icon={
          <span className="tile tile--lg tile--red">
            <Ban />
          </span>
        }
        title={`Revoke the agent on “${pending?.host.name}”?`}
        body="Its credentials stop working immediately and the host goes offline. To bring it back you will need to enroll the agent again."
        confirmLabel="Revoke Agent"
        destructive
      />

      {adding && <AddHostSheet onClose={() => setAdding(false)} onAdded={setSelectedId} />}
    </>
  );
}

// ---------------------------------------------------------------- inspector
function Inspector({ host, onRotate, onRevoke }: { host: Host; onRotate: () => void; onRevoke: () => void }): React.JSX.Element {
  return (
    <section className="card adm-inspector" aria-label={`${host.name} details`}>
      <div className="adm-inspector__head">
        <span className="tile tile--lg tile--ink">
          <Server />
        </span>
        <div className="col grow">
          <h2 className="t-title3 t-truncate">{host.name}</h2>
          <span className="t-secondary t-truncate">{host.description}</span>
        </div>
        <HostBadge status={host.status} />
        <button type="button" className="btn" onClick={onRotate}>
          <KeyRound />
          Rotate Credentials…
        </button>
        <button type="button" className="btn btn--danger" onClick={onRevoke}>
          Revoke Agent…
        </button>
      </div>

      <div className="adm-inspector__body">
        <div className="adm-inspector__col">
          <h3 className="t-section">Identity</h3>
          <dl className="adm-kv">
            <dt>Host ID</dt>
            <dd className="inline-id">{host.hostId}</dd>
            <dt>Agent ID</dt>
            <dd className="inline-id">{host.agentId}</dd>
            <dt>Enrolled</dt>
            <dd>{formatDateTime(host.enrolledAt)}</dd>
            <dt>NATS identity</dt>
            <dd>mTLS certificate · expires in 71 days</dd>
            <dt>Permitted scope</dt>
            <dd>May publish only its own host’s telemetry and heartbeat; may receive only its own commands.</dd>
            <dt>Machine</dt>
            <dd>
              {host.os} · {host.cpuCores} cores · {Math.round(host.memoryBytes / GB)} GB · Docker {host.dockerVersion}
            </dd>
            <dt>Location</dt>
            <dd>
              {ENVIRONMENT_LABEL[host.environment]} · {host.region}
            </dd>
          </dl>
        </div>
        <div className="adm-inspector__col">
          <h3 className="t-section">Security posture</h3>
          <ul className="adm-posture">
            <li>
              <CircleCheck />
              <span>
                No inbound port
                <small>The agent only dials out. Nothing on this host listens for the backend.</small>
              </span>
            </li>
            <li>
              <CircleCheck />
              <span>
                Read-only Docker operations
                <small>List, inspect, logs, stats and events. No exec, no generic Docker proxy.</small>
              </span>
            </li>
            <li>
              <CircleCheck />
              <span>
                TLS to NATS
                <small>Server certificate verified; the agent presents its own certificate.</small>
              </span>
            </li>
          </ul>
        </div>
      </div>
    </section>
  );
}

// ---------------------------------------------------------------- add host
type Method = "docker" | "systemd" | "binary";
const STEPS = ["Name the host", "Install the agent", "Connect"] as const;
const HOST_ID_PATTERN = /^[a-z0-9_-]+$/;

function slugify(name: string): string {
  const slug = name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
  return slug ? `host_${slug}` : "";
}

function newToken(): string {
  const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789";
  return `enr_${Array.from({ length: 32 }, () => alphabet[Math.floor(Math.random() * alphabet.length)]).join("")}`;
}

function AddHostSheet({ onClose, onAdded }: { onClose: () => void; onAdded: (hostId: string) => void }): React.JSX.Element {
  const [step, setStep] = useState(0);
  const [name, setName] = useState("production-03");
  const [hostId, setHostId] = useState(slugify("production-03"));
  const [idEdited, setIdEdited] = useState(false);
  const [environment, setEnvironment] = useState<Host["environment"]>("production");
  const [method, setMethod] = useState<Method>("docker");
  const [online, setOnline] = useState(false);
  // eslint-disable-next-line react-hooks/use-memo
  const token = useMemo(newToken, []);

  const idError = !hostId ? "Enter an ID." : !HOST_ID_PATTERN.test(hostId) ? "Use lowercase letters, digits, _ and - only." : world.host(hostId) && !online ? "Another host already uses this ID." : null;
  const canContinue = name.trim().length > 0 && idError === null;

  // Step 3: the backend marks the host online when it sees the first heartbeat (§19 step 8).
  useEffect(() => {
    if (step !== 2 || online) return;
    const timer = window.setTimeout(() => {
      if (!world.host(hostId)) {
        world.addHost({
          hostId,
          name: name.trim(),
          description: "Enrolled just now",
          status: "online",
          lastSeenAt: new Date().toISOString(),
          environment,
          region: "eu-central",
          agentId: `agent_${Math.random().toString(16).slice(2, 8)}`,
          agentVersion: CURRENT_AGENT,
          dockerVersion: "28.3.1",
          os: "Ubuntu 24.04 LTS",
          cpuCores: 8,
          memoryBytes: 32 * GB,
          activeLogStreams: 0,
          activeStatsStreams: 0,
          enrolledAt: new Date().toISOString(),
        });
      }
      setOnline(true);
      onAdded(hostId);
    }, 3500);
    return () => window.clearTimeout(timer);
  }, [step, online, hostId, name, environment, onAdded]);

  const commands: Record<Method, string> = {
    docker: [
      "docker run -d --name frondro-agent \\",
      "  --restart unless-stopped \\",
      "  -v /var/run/docker.sock:/var/run/docker.sock:ro \\",
      `  -e ENROLLMENT_TOKEN=${token} \\`,
      `  -e HOST_ID=${hostId} \\`,
      `  registry.example.com/frondro/agent:${CURRENT_AGENT}`,
    ].join("\n"),
    systemd: ["curl -fsSL https://frondro.example.com/install.sh | sudo sh -s -- \\", `  --host-id ${hostId} \\`, `  --token ${token}`, "sudo systemctl enable --now frondro-agent"].join("\n"),
    binary: [`curl -fsSLO https://frondro.example.com/releases/${CURRENT_AGENT}/frondro-agent-linux-amd64`, "chmod +x frondro-agent-linux-amd64", `HOST_ID=${hostId} ENROLLMENT_TOKEN=${token} ./frondro-agent-linux-amd64`].join("\n"),
  };

  const footer =
    step === 0 ? (
      <>
        <button type="button" className="btn" onClick={onClose}>
          Cancel
        </button>
        <button type="button" className="btn btn--primary" disabled={!canContinue} onClick={() => setStep(1)}>
          Continue
        </button>
      </>
    ) : step === 1 ? (
      <>
        <button type="button" className="btn" onClick={() => setStep(0)}>
          Back
        </button>
        <button type="button" className="btn btn--primary" onClick={() => setStep(2)}>
          I’ve Run the Command
        </button>
      </>
    ) : (
      <>
        {!online && (
          <button type="button" className="btn" onClick={() => setStep(1)}>
            Back
          </button>
        )}
        <button type="button" className="btn btn--primary" disabled={!online} onClick={onClose}>
          Done
        </button>
      </>
    );

  return (
    <Sheet
      open
      onClose={onClose}
      size="wide"
      title="Add Host"
      subtitle="Register a Docker host and enroll its agent."
      icon={
        <span className="tile tile--lg tile--blue">
          <Server />
        </span>
      }
      footer={footer}
    >
      <ol className="adm-steps" aria-label="Progress">
        {STEPS.map((label, i) => (
          <li key={label} className="row grow" style={{ flex: i === STEPS.length - 1 ? "none" : undefined }}>
            <span className={`adm-step ${i === step ? "is-current" : i < step ? "is-done" : ""}`} aria-current={i === step ? "step" : undefined}>
              <span className="adm-step__num">{i < step ? <Check /> : i + 1}</span>
              {label}
            </span>
            {i < STEPS.length - 1 && <span className="adm-step__rule" />}
          </li>
        ))}
      </ol>

      {step === 0 && (
        <div className="adm-form">
          <label className="field">
            <span className="field__label">Name</span>
            <input
              className="input"
              autoFocus
              value={name}
              placeholder="production-03"
              spellCheck={false}
              onChange={(e) => {
                setName(e.target.value);
                if (!idEdited) setHostId(slugify(e.target.value));
              }}
            />
            <span className="field__hint">Shown in the sidebar. You can change it later.</span>
          </label>
          <div className="adm-form__pair">
            <label className="field">
              <span className="field__label">Host ID</span>
              <input
                className={`input mono ${idError ? "is-invalid" : ""}`}
                value={hostId}
                spellCheck={false}
                aria-invalid={idError !== null}
                onChange={(e) => {
                  setHostId(e.target.value);
                  setIdEdited(true);
                }}
              />
              <span className={`field__hint ${idError ? "adm-hint--error" : ""}`}>{idError ?? "Permanent. It becomes part of message subjects and channel names, so it must be subject-safe."}</span>
            </label>
            <div className="field">
              <span className="field__label">Environment</span>
              <Select<Host["environment"]>
                label="Environment"
                value={environment}
                onChange={setEnvironment}
                options={[
                  { value: "production", label: "Production" },
                  { value: "staging", label: "Staging" },
                  { value: "lab", label: "Lab" },
                ]}
              />
            </div>
          </div>
        </div>
      )}

      {step === 1 && (
        <div>
          <div className="field">
            <span className="field__label">Enrollment token</span>
            <div className="codeblock">
              {token}
              <IconButton label="Copy token" onClick={() => void copyText(token, "Token copied")}>
                <Copy />
              </IconButton>
            </div>
          </div>
          <div className="adm-token-note">
            <Clock />
            Single use · expires in 15 minutes
          </div>

          <div className="adm-install-head">
            <span className="t-body-strong grow">Run this on {name.trim() || "the host"}</span>
            <Segmented<Method>
              label="Install method"
              value={method}
              onChange={setMethod}
              options={[
                { value: "docker", label: "Docker" },
                { value: "systemd", label: "systemd" },
                { value: "binary", label: "Binary" },
              ]}
            />
          </div>
          <div className="codeblock">
            {commands[method]}
            <IconButton label="Copy command" onClick={() => void copyText(commands[method], "Command copied")}>
              <Copy />
            </IconButton>
          </div>

          <div className="adm-banner-round">
            <Banner tone="warn">Mounting the Docker socket gives the agent privileged access to this host. Run it only on machines you control. It needs no inbound port.</Banner>
          </div>
        </div>
      )}

      {step === 2 && (
        <div className="adm-wait" role="status">
          <span className={`adm-wait__icon ${online ? "is-ok" : ""}`}>{online ? <Check /> : <LoaderCircle className="spin" />}</span>
          <h3 className="t-title3">{online ? `${name.trim()} is online` : "Waiting for first heartbeat…"}</h3>
          <p className="t-secondary" style={{ maxWidth: 380 }}>
            {online ? "The agent enrolled and is reporting. Its containers are available now." : "This usually takes a few seconds after the agent starts. You can leave this open."}
          </p>
          <ul className="adm-wait__list">
            <li className="is-ok">
              <CircleCheck />
              Host registered as <span className="inline-id">{hostId}</span>
            </li>
            <li className={online ? "is-ok" : ""}>
              {online ? <CircleCheck /> : <LoaderCircle className="spin" />}
              Enrollment token redeemed; agent identity issued
            </li>
            <li className={online ? "is-ok" : ""}>
              {online ? <CircleCheck /> : <LoaderCircle className="spin" />}
              First heartbeat received
            </li>
          </ul>
        </div>
      )}
    </Sheet>
  );
}
