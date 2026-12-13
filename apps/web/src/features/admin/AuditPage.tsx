"use client";

/**
 * Audit Log (ARCHITECTURE.md §47).
 *
 * Who did what, to what, from where, and whether it was allowed. It records the fact of access,
 * never the content: container log lines do not appear here.
 */

import { Check, Cog, Download, EyeOff, SearchX, ShieldAlert } from "lucide-react";
import { Fragment, useMemo, useState } from "react";

import { avatarStyle, formatDay, formatDateTime, initials } from "@/lib/format";
import { useAsync } from "@/lib/hooks";
import { api } from "@/mock/api";
import { Toolbar } from "@/shell/AppShell";
import type { AuditCategory, AuditEvent } from "@/types/api";
import { SearchField, Select } from "@/ui/controls";
import { Badge, Empty, ScopeTag, SkeletonRows, toast } from "@/ui/feedback";

type CategoryFilter = "all" | AuditCategory;

const CATEGORY_OPTIONS: { value: CategoryFilter; label: string }[] = [
  { value: "all", label: "All activity" },
  { value: "auth", label: "Sign-in" },
  { value: "host", label: "Hosts" },
  { value: "agent", label: "Agents" },
  { value: "permission", label: "Permissions" },
  { value: "container", label: "Containers" },
  { value: "access", label: "Access" },
];

function Actor({ event }: { event: AuditEvent }): React.JSX.Element {
  const person = event.actor.includes("@");
  return (
    <div className="adm-actor">
      {person ? (
        <span className="avatar avatar--sm" style={avatarStyle(event.actor)}>
          {initials(event.actor.replace(/[@.]/g, " "))}
        </span>
      ) : (
        <span className="tile adm-tile-sm" title="Automated">
          <Cog />
        </span>
      )}
      <div className="adm-cell-2">
        <span className={`t-truncate ${person ? "" : "inline-id"}`}>{event.actor}</span>
        <small className="adm-sub t-num">{event.ip}</small>
      </div>
    </div>
  );
}

export function AuditPage(): React.JSX.Element {
  const loaded = useAsync(() => api.listAudit(), []);
  const [query, setQuery] = useState("");
  const [category, setCategory] = useState<CategoryFilter>("all");

  const rows = useMemo(() => {
    if (loaded.status !== "ready") return [];
    const q = query.trim().toLowerCase();
    return loaded.data
      .filter((e) => (category === "all" || e.category === category) && (!q || `${e.actor} ${e.target} ${e.action}`.toLowerCase().includes(q)))
      .sort((a, b) => Date.parse(b.timestamp) - Date.parse(a.timestamp));
  }, [loaded.status, loaded.data, query, category]);

  const filtered = query.trim() !== "" || category !== "all";
  let lastDay = "";

  return (
    <>
      <Toolbar title="Audit Log" subtitle={loaded.status === "ready" ? `${rows.length} ${rows.length === 1 ? "event" : "events"}${filtered ? " match" : ""}` : undefined}>
        <SearchField value={query} onChange={setQuery} placeholder="Actor or target" style={{ width: 200 }} />
        <Select<CategoryFilter> label="Category" value={category} onChange={setCategory} options={CATEGORY_OPTIONS} style={{ width: 150 }} />
        <button type="button" className="btn btn--ghost" disabled={rows.length === 0} onClick={() => toast(`Exported ${rows.length} events to CSV`)}>
          <Download />
          Export CSV
        </button>
      </Toolbar>

      <div className="page">
        <div className="page__inner page-enter">
          <div className="page__head">
            <div className="col">
              <h1 className="t-title1 adm-h1">
                Audit Log
                <ScopeTag scope="later" section="§47" />
              </h1>
              <p className="page__lede">Sign-ins, host and agent changes, permission changes, container operations, and refused access. Kept for 400 days.</p>
            </div>
          </div>

          <div className="card adm-table-card">
            {loaded.status === "loading" ? (
              <SkeletonRows rows={8} />
            ) : rows.length === 0 ? (
              <Empty
                icon={SearchX}
                title="No matching events"
                actions={
                  <button
                    type="button"
                    className="btn"
                    onClick={() => {
                      setQuery("");
                      setCategory("all");
                    }}
                  >
                    Clear Filters
                  </button>
                }
              >
                Nothing in the audit trail matches this search and category.
              </Empty>
            ) : (
              <table className="table table--hover adm-audit">
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Actor</th>
                    <th>Action</th>
                    <th className="adm-col-wide">Target</th>
                    <th>Detail</th>
                    <th>Outcome</th>
                    <th className="adm-col-wide">IP address</th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((event) => {
                    const day = formatDay(event.timestamp);
                    const header = day !== lastDay ? day : null;
                    // eslint-disable-next-line react-hooks/immutability
                    lastDay = day;
                    return (
                      <Fragment key={event.auditId}>
                        {header && (
                          <tr className="adm-dayhead">
                            <td colSpan={7}>{header}</td>
                          </tr>
                        )}
                        <tr>
                          <td className="adm-muted-cell t-num">{formatDateTime(event.timestamp)}</td>
                          <td>
                            <Actor event={event} />
                          </td>
                          <td>
                            <div className="adm-cell-2">
                              <span className="inline-id adm-nowrap">{event.action}</span>
                              <small className="adm-sub">{event.target}</small>
                            </div>
                          </td>
                          <td className="adm-col-wide">{event.target}</td>
                          <td className="adm-wrap-cell">{event.detail}</td>
                          <td>
                            {event.outcome === "success" ? (
                              <Badge tone="green" icon={Check}>
                                Success
                              </Badge>
                            ) : (
                              <Badge tone="red" icon={ShieldAlert}>
                                Denied
                              </Badge>
                            )}
                          </td>
                          <td className="adm-col-wide adm-muted-cell t-num">{event.ip}</td>
                        </tr>
                      </Fragment>
                    );
                  })}
                </tbody>
              </table>
            )}
          </div>

          <p className="group-note adm-foot">
            <EyeOff />
            Container log content is never written to the audit trail.
          </p>
        </div>
      </div>
    </>
  );
}
