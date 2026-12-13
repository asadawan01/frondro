"use client";

/**
 * Users & Access (ARCHITECTURE.md §15 authentication, §16 authorization).
 *
 * The policy model is the one §16 sketches: a person has a role, plus grants per host that are
 * either "every container" or a named few. The screen edits that and nothing else. It says
 * plainly that the backend enforces it, because what the browser hides is not access control.
 */

import { Fingerprint, Info, KeyRound, Send, ShieldCheck, UserPlus, UserSearch } from "lucide-react";
import { useEffect, useMemo, useState } from "react";

import { avatarStyle, formatRelative, initials } from "@/lib/format";
import { useAsync } from "@/lib/hooks";
import { useWorldVersion } from "@/mock/hooks";
import { api } from "@/mock/api";
import { world } from "@/mock/world";
import { Toolbar } from "@/shell/AppShell";
import type { AccessGrant, Role, User } from "@/types/api";
import { Checkbox, SearchField, Segmented, Select, Switch } from "@/ui/controls";
import { Badge, Empty, HostDot, ScopeTag, SkeletonRows, toast } from "@/ui/feedback";
import { Sheet } from "@/ui/overlay";

type RoleFilter = "all" | Role;

const ROLE_LABEL: Record<Role, string> = { admin: "Admin", operator: "Operator", viewer: "Viewer" };
const ROLE_TONE: Record<Role, "purple" | "blue" | "gray"> = { admin: "purple", operator: "blue", viewer: "gray" };
const ROLE_HELP: [Role, string][] = [
  ["viewer", "Watch logs and stats."],
  ["operator", "Also start, stop and restart containers."],
  ["admin", "Also manage hosts, people and access."],
];

function grantFor(user: User, hostId: string): "all" | string[] {
  if (user.access === "all") return "all";
  return user.access.find((g) => g.hostId === hostId)?.containers ?? [];
}

function withGrant(user: User, hostId: string, containers: "all" | string[]): User {
  const current: AccessGrant[] = user.access === "all" ? world.hosts().map((h) => ({ hostId: h.hostId, containers: "all" as const })) : user.access;
  const rest = current.filter((g) => g.hostId !== hostId);
  const empty = containers !== "all" && containers.length === 0;
  return { ...user, access: empty ? rest : [...rest, { hostId, containers }] };
}

export function UsersPage(): React.JSX.Element {
  useWorldVersion();
  const loaded = useAsync(() => api.listUsers(), []);
  const [people, setPeople] = useState<User[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState<RoleFilter>("all");
  const [inviting, setInviting] = useState(false);
  const [passwordSignIn, setPasswordSignIn] = useState(true);
  const [requireSso, setRequireSso] = useState(true);

  useEffect(() => {
    if (loaded.status !== "ready") return;
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setPeople(loaded.data.map((u) => ({ ...u })));
    setSelectedId((current) => current ?? loaded.data[0]?.userId ?? null);
  }, [loaded.status, loaded.data]);

  const visible = useMemo(() => {
    const q = query.trim().toLowerCase();
    return people.filter((u) => (filter === "all" || u.role === filter) && (!q || `${u.displayName} ${u.email}`.toLowerCase().includes(q)));
  }, [people, query, filter]);

  const selected = people.find((u) => u.userId === selectedId);
  const count = (role: Role): number => people.filter((u) => u.role === role).length;

  const update = (next: User, message: string): void => {
    setPeople((list) => list.map((u) => (u.userId === next.userId ? next : u)));
    toast(message);
  };

  return (
    <>
      <Toolbar title="Users & Access" subtitle={loaded.status === "ready" ? `${people.length} people` : undefined}>
        <button type="button" className="btn btn--primary" onClick={() => setInviting(true)}>
          <UserPlus />
          Invite User
        </button>
      </Toolbar>

      <div className="page">
        <div className="page__inner page-enter">
          <div className="page__head">
            <div className="col">
              <h1 className="t-title1 adm-h1">
                Users &amp; Access
                <ScopeTag scope="later" section="§16" />
              </h1>
              <p className="page__lede">Decide who can sign in, what they are allowed to do, and which hosts and containers they can see.</p>
            </div>
          </div>

          <div className="adm-users">
            <div className="adm-users__left">
              <section className="card" aria-label="People">
                <div className="adm-userlist__head">
                  <SearchField value={query} onChange={setQuery} placeholder="Search people" />
                  <Segmented<RoleFilter>
                    label="Filter by role"
                    value={filter}
                    onChange={setFilter}
                    options={[
                      { value: "all", label: "All", count: people.length },
                      { value: "admin", label: "Admins", count: count("admin") },
                      { value: "operator", label: "Operators", count: count("operator") },
                      { value: "viewer", label: "Viewers", count: count("viewer") },
                    ]}
                  />
                </div>
                {loaded.status === "loading" ? (
                  <SkeletonRows rows={5} />
                ) : visible.length === 0 ? (
                  <Empty icon={UserSearch} title="No one matches">
                    Try a different name, or clear the role filter.
                  </Empty>
                ) : (
                  <div className="adm-userlist" role="listbox" aria-label="People">
                    {visible.map((user) => (
                      <button
                        key={user.userId}
                        type="button"
                        role="option"
                        aria-selected={user.userId === selectedId}
                        className={`adm-userrow ${user.userId === selectedId ? "is-selected" : ""} ${user.status === "suspended" ? "is-dim" : ""}`}
                        onClick={() => setSelectedId(user.userId)}
                      >
                        <span className="avatar" style={avatarStyle(user.email)}>
                          {initials(user.displayName)}
                        </span>
                        <span className="col">
                          <span className="adm-userrow__name t-truncate">{user.displayName}</span>
                          <span className="adm-userrow__email t-truncate">{user.email}</span>
                        </span>
                        <span className="adm-userrow__meta">
                          <Badge tone={ROLE_TONE[user.role]}>{ROLE_LABEL[user.role]}</Badge>
                          {user.status === "invited" ? <Badge tone="blue">Invited</Badge> : user.status === "suspended" ? <Badge>Suspended</Badge> : <span>{formatRelative(user.lastActiveAt)}</span>}
                        </span>
                      </button>
                    ))}
                  </div>
                )}
              </section>

              <section aria-label="Sign-in">
                <h2 className="t-section group-title">
                  Sign-in <ScopeTag scope="later" section="§15" />
                </h2>
                <div className="group">
                  <div className="group__row">
                    <span className="tile tile--blue">
                      <Fingerprint />
                    </span>
                    <span className="group__label">
                      Identity provider
                      <small>OIDC · accounts.example.com</small>
                    </span>
                    <Badge tone="green" icon={ShieldCheck}>
                      Connected
                    </Badge>
                  </div>
                  <div className="group__row">
                    <span className="group__label">
                      Password sign-in
                      <small>For accounts that are not in the identity provider.</small>
                    </span>
                    <Switch label="Password sign-in" checked={passwordSignIn} onChange={setPasswordSignIn} />
                  </div>
                  <div className="group__row">
                    <span className="group__label">Require SSO for administrators</span>
                    <Switch label="Require SSO for administrators" checked={requireSso} onChange={setRequireSso} />
                  </div>
                </div>
              </section>
            </div>

            {selected ? <PersonInspector key={selected.userId} user={selected} onChange={update} /> : <section className="card">{loaded.status === "loading" ? <SkeletonRows rows={6} /> : <Empty icon={UserSearch} title="Select a person" />}</section>}
          </div>
        </div>
      </div>

      {inviting && <InviteSheet onClose={() => setInviting(false)} />}
    </>
  );
}

// ---------------------------------------------------------------- inspector
function PersonInspector({ user, onChange }: { user: User; onChange: (next: User, message: string) => void }): React.JSX.Element {
  const seesEverything = user.role === "admin" || user.access === "all";

  const setRole = (role: Role): void => {
    if (role === user.role) return;
    const access = role === "admin" ? ("all" as const) : user.access === "all" ? world.hosts().map((h) => ({ hostId: h.hostId, containers: "all" as const })) : user.access;
    onChange({ ...user, role, access }, `${user.displayName} is now ${role === "admin" ? "an" : "a"} ${ROLE_LABEL[role].toLowerCase()}`);
  };

  return (
    <section className="card" aria-label={user.displayName}>
      <div className="adm-person">
        <span className="avatar avatar--lg" style={avatarStyle(user.email)}>
          {initials(user.displayName)}
        </span>
        <div className="col grow">
          <h2 className="t-title3 t-truncate">{user.displayName}</h2>
          <span className="t-secondary t-truncate">{user.email}</span>
          <span className="adm-person__id">
            {user.identity === "oidc" ? <Fingerprint /> : <KeyRound />}
            {user.identity === "oidc" ? "Single sign-on (OIDC)" : "Password"}
            <span className="t-tertiary">· {user.status === "invited" ? "Invitation pending" : user.status === "suspended" ? "Suspended" : `Active ${formatRelative(user.lastActiveAt)}`}</span>
          </span>
        </div>
      </div>

      <div className="adm-block">
        <div className="adm-block__head">
          <h3 className="t-headline grow">Role</h3>
          <Segmented<Role>
            label="Role"
            value={user.role}
            onChange={setRole}
            options={[
              { value: "viewer", label: "Viewer" },
              { value: "operator", label: "Operator" },
              { value: "admin", label: "Admin" },
            ]}
          />
        </div>
        <ul className="adm-roles">
          {ROLE_HELP.map(([role, help]) => (
            <li key={role} className={role === user.role ? "is-current" : ""}>
              <b>{ROLE_LABEL[role]}</b>
              {help}
            </li>
          ))}
        </ul>
      </div>

      <div className="adm-block">
        <div className="adm-block__head">
          <h3 className="t-headline grow">Access</h3>
        </div>
        {seesEverything ? (
          <div className="adm-note-row">
            <Info />
            Administrators can see every host and container.
          </div>
        ) : (
          <div className="adm-access">
            {world.hosts().map((host) => {
              const grant = grantFor(user, host.hostId);
              const names = [...new Set(world.containers(host.hostId).map((c) => c.name))];
              const picked = grant === "all" ? names : grant;
              return (
                <div key={host.hostId} className="group">
                  <div className="group__row">
                    <HostDot status={host.status} />
                    <span className="group__label">
                      {host.name}
                      <small>{grant === "all" ? "Every container, including ones added later" : picked.length === 0 ? "No access" : `${picked.length} of ${names.length} containers`}</small>
                    </span>
                    <span className="t-footnote t-secondary">All containers</span>
                    <Switch label={`All containers on ${host.name}`} checked={grant === "all"} onChange={(on) => onChange(withGrant(user, host.hostId, on ? "all" : []), "Access updated")} />
                  </div>
                  {grant !== "all" &&
                    (names.length === 0 ? (
                      <div className="group__row adm-access__child t-secondary t-footnote">No containers reported. The host’s agent is offline.</div>
                    ) : (
                      names.map((name) => {
                        const on = grant.includes(name);
                        return (
                          <div key={name} className="group__row adm-access__child">
                            <Checkbox label={`${name} on ${host.name}`} checked={on} onChange={(next) => onChange(withGrant(user, host.hostId, next ? [...grant, name] : grant.filter((n) => n !== name)), "Access updated")} />
                            <span className="group__label">{name}</span>
                          </div>
                        );
                      })
                    ))}
                </div>
              );
            })}
          </div>
        )}
        <p className="group-note" style={{ marginLeft: 0 }}>
          Access is enforced by the backend on every subscription. Hiding something here is not what protects it.
        </p>
      </div>
    </section>
  );
}

// ---------------------------------------------------------------- invite
function InviteSheet({ onClose }: { onClose: () => void }): React.JSX.Element {
  const [email, setEmail] = useState("");
  const [role, setRole] = useState<Role>("viewer");
  const [hostIds, setHostIds] = useState<string[]>([]);
  const valid = /^\S+@\S+\.\S+$/.test(email.trim());

  const toggle = (hostId: string, on: boolean): void => setHostIds((ids) => (on ? [...ids, hostId] : ids.filter((id) => id !== hostId)));

  return (
    <Sheet
      open
      onClose={onClose}
      title="Invite User"
      subtitle="They will get an email with a link to sign in."
      icon={
        <span className="tile tile--lg tile--blue">
          <UserPlus />
        </span>
      }
      footer={
        <>
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button
            type="button"
            className="btn btn--primary"
            disabled={!valid}
            onClick={() => {
              toast(`Invitation sent to ${email.trim()}`);
              onClose();
            }}
          >
            <Send />
            Send Invite
          </button>
        </>
      }
    >
      <div className="adm-form">
        <label className="field">
          <span className="field__label">Email</span>
          <input className="input" type="email" autoFocus value={email} placeholder="name@example.com" spellCheck={false} onChange={(e) => setEmail(e.target.value)} />
        </label>
        <div className="field">
          <span className="field__label">Role</span>
          <Select<Role>
            label="Role"
            value={role}
            onChange={setRole}
            options={[
              { value: "viewer", label: "Viewer — watch logs and stats" },
              { value: "operator", label: "Operator — also start, stop and restart" },
              { value: "admin", label: "Admin — also manage hosts, people and access" },
            ]}
          />
        </div>
        <div className="field">
          <span className="field__label">Hosts</span>
          {role === "admin" ? (
            <div className="adm-note-row">
              <Info />
              Administrators can see every host and container.
            </div>
          ) : (
            <div className="adm-checklist">
              {world.hosts().map((host) => (
                <label key={host.hostId}>
                  <Checkbox label={host.name} checked={hostIds.includes(host.hostId)} onChange={(on) => toggle(host.hostId, on)} />
                  <span className="grow">{host.name}</span>
                  <span className="t-caption t-secondary">{host.environment}</span>
                </label>
              ))}
            </div>
          )}
          <span className="field__hint">You can narrow access to specific containers after they accept.</span>
        </div>
      </div>
    </Sheet>
  );
}
