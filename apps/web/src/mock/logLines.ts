/**
 * Believable log lines per container profile. The shapes are the ones real images emit, because
 * a log viewer designed against lorem ipsum gets row width, wrapping and stderr volume wrong.
 * Note postgres and redis: they really do write everything to stderr, which is exactly the case
 * the stderr treatment has to survive without turning the whole pane red.
 */

import type { LogStream } from "@/types/envelopes";

import type { Profile } from "./world";

export type Line = { stream: LogStream; message: string };

const pick = <T,>(items: readonly T[]): T => items[Math.floor(Math.random() * items.length)]!;
const int = (min: number, max: number): number => Math.floor(min + Math.random() * (max - min + 1));
const chance = (p: number): boolean => Math.random() < p;
const hex = (n: number): string => Array.from({ length: n }, () => int(0, 15).toString(16)).join("");
const pad = (n: number, width = 2): string => String(n).padStart(width, "0");

const PATHS = [
  "/", "/products", "/products/4821", "/products/977/reviews", "/cart", "/checkout", "/api/v1/orders",
  "/api/v1/orders?page=2", "/api/v1/session", "/api/v1/search?q=lamp", "/static/app.3f9a1c.js",
  "/static/app.71be02.css", "/healthz", "/favicon.ico", "/api/v1/inventory/sku/LMP-220",
] as const;
const AGENTS = [
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/19.0 Safari/605.1.15",
  "Mozilla/5.0 (iPhone; CPU iPhone OS 19_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/139.0.0.0 Safari/537.36",
  "kube-probe/1.33",
  "curl/8.12.1",
] as const;
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"] as const;

const ip = (): string => `${pick([10, 172, 192])}.${int(16, 31)}.${int(0, 255)}.${int(2, 254)}`;
const status = (): number => (chance(0.9) ? pick([200, 200, 200, 200, 204, 301, 304]) : pick([400, 401, 404, 404, 499, 500, 502]));

function nginx(at: Date): Line {
  const s = status();
  const stamp = `${pad(at.getUTCDate())}/${MONTHS[at.getUTCMonth()]}/${at.getUTCFullYear()}:${pad(at.getUTCHours())}:${pad(at.getUTCMinutes())}:${pad(at.getUTCSeconds())} +0000`;
  if (s >= 500 && chance(0.5)) {
    return {
      stream: "stderr",
      message: `${at.getUTCFullYear()}/${pad(at.getUTCMonth() + 1)}/${pad(at.getUTCDate())} ${pad(at.getUTCHours())}:${pad(at.getUTCMinutes())}:${pad(at.getUTCSeconds())} [error] 31#31: *${int(1000, 99999)} upstream timed out (110: Operation timed out) while reading response header from upstream, client: ${ip()}, server: shop.example.com, upstream: "http://172.18.0.5:8080${pick(PATHS)}"`,
    };
  }
  return {
    stream: "stdout",
    message: `${ip()} - - [${stamp}] "${pick(["GET", "GET", "GET", "POST", "PUT"])} ${pick(PATHS)} HTTP/1.1" ${s} ${int(120, 48000)} "-" "${pick(AGENTS)}" rt=${(Math.random() * 0.4).toFixed(3)}`,
  };
}

function api(): Line[] {
  const rid = hex(16);
  const path = pick(PATHS.filter((p) => p.startsWith("/api")));
  const roll = Math.random();
  if (roll < 0.03) {
    return [
      { stream: "stderr", message: `level=error msg="upstream request failed" service=inventory err="context deadline exceeded" attempt=3 request_id=${rid}` },
      { stream: "stderr", message: `goroutine 4821 [running]:` },
      { stream: "stderr", message: `\tshop/internal/inventory.(*Client).Reserve(0xc0004a2000, {0x1a2b3c0, 0xc000b1e1e0}, {0xc00071c0a0, 0x7})` },
      { stream: "stderr", message: `\t\t/src/internal/inventory/client.go:142 +0x2b5` },
      { stream: "stderr", message: `\tshop/internal/orders.(*Service).Checkout(0xc000128f00, {0x1a2b3c0, 0xc000b1e1e0}, 0xc000a54000)` },
      { stream: "stderr", message: `\t\t/src/internal/orders/checkout.go:88 +0x4f1` },
    ];
  }
  if (roll < 0.1) {
    return [{ stream: "stderr", message: `level=warn msg="slow query" table=orders duration=${int(400, 1900)}ms rows=${int(1, 900)} request_id=${rid}` }];
  }
  if (roll < 0.16) {
    return [{ stream: "stdout", message: `level=debug msg="cache ${pick(["hit", "hit", "miss"])}" key=session:${hex(8)} ttl=${int(30, 3600)}s request_id=${rid}` }];
  }
  return [
    {
      stream: "stdout",
      message: `level=info msg="request completed" method=${pick(["GET", "GET", "POST"])} path=${path} status=${status()} duration=${(Math.random() * 80 + 2).toFixed(1)}ms bytes=${int(200, 9000)} user_id=${int(1000, 9999)} request_id=${rid}`,
    },
  ];
}

function postgres(at: Date): Line {
  const ts = `${at.getUTCFullYear()}-${pad(at.getUTCMonth() + 1)}-${pad(at.getUTCDate())} ${pad(at.getUTCHours())}:${pad(at.getUTCMinutes())}:${pad(at.getUTCSeconds())}.${pad(at.getUTCMilliseconds(), 3)} UTC`;
  const pid = int(60, 900);
  const body = pick([
    `LOG:  checkpoint starting: time`,
    `LOG:  checkpoint complete: wrote ${int(12, 900)} buffers (${(Math.random() * 3).toFixed(1)}%); 0 WAL file(s) added, 0 removed, 1 recycled; write=${(Math.random() * 20).toFixed(3)} s, sync=0.0${int(10, 99)} s`,
    `LOG:  duration: ${(Math.random() * 900 + 200).toFixed(3)} ms  statement: SELECT o.id, o.total, c.email FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.created_at > now() - interval '1 day' ORDER BY o.created_at DESC LIMIT 50`,
    `LOG:  automatic vacuum of table "shop.public.order_items": index scans: 1`,
    `LOG:  connection received: host=172.18.0.${int(3, 9)} port=${int(30000, 60000)}`,
    `LOG:  connection authorized: user=shop database=shop application_name=api`,
    `WARNING:  there is already a transaction in progress`,
    `ERROR:  duplicate key value violates unique constraint "orders_idempotency_key_key"`,
  ]);
  return { stream: "stderr", message: `${ts} [${pid}] ${body}` };
}

function redis(at: Date): Line {
  const ts = `${pad(at.getUTCDate())} ${MONTHS[at.getUTCMonth()]} ${at.getUTCFullYear()} ${pad(at.getUTCHours())}:${pad(at.getUTCMinutes())}:${pad(at.getUTCSeconds())}.${pad(at.getUTCMilliseconds(), 3)}`;
  return {
    stream: "stdout",
    message: `1:M ${ts} ${pick([
      `* ${int(10, 900)} changes in 60 seconds. Saving...`,
      `* Background saving started by pid ${int(200, 900)}`,
      `* DB saved on disk`,
      `* Background saving terminated with success`,
      `* Background append only file rewriting started by pid ${int(200, 900)}`,
      `# WARNING: ${int(1, 4)} slow commands in the last 10 seconds`,
    ])}`,
  };
}

function worker(at: Date): Line[] {
  const ts = at.toISOString().replace(/\.\d+Z$/, "Z");
  const job = pick(["send_email", "generate_invoice", "sync_inventory", "resize_image", "reindex_product"]);
  const id = hex(12);
  const roll = Math.random();
  if (roll < 0.06) {
    return [
      { stream: "stderr", message: `[${ts}] ERROR job=${job} id=${id} failed after ${int(2, 5)} attempts: smtp: 451 4.7.1 try again later` },
      { stream: "stderr", message: `[${ts}] ERROR job=${job} id=${id} moved to dead-letter queue` },
    ];
  }
  if (roll < 0.16) return [{ stream: "stderr", message: `[${ts}] WARN  job=${job} id=${id} retry ${int(1, 3)}/5 in ${int(2, 60)}s: connection reset by peer` }];
  if (roll < 0.55) return [{ stream: "stdout", message: `[${ts}] INFO  job=${job} id=${id} started queue=${pick(["default", "mail"])}` }];
  return [{ stream: "stdout", message: `[${ts}] INFO  job=${job} id=${id} completed in ${int(12, 2400)}ms` }];
}

function tailscale(): Line {
  return {
    stream: "stderr",
    message: pick([
      `magicsock: derp-${int(1, 12)} connected; connGen=${int(1, 4)}`,
      `magicsock: disco: node [${hex(5)}] d:${hex(16)} now using ${ip()}:41641 mtu=1360`,
      `wgengine: Reconfig: configuring userspace WireGuard config (with ${int(1, 5)}/${int(8, 14)} peers)`,
      `peer configuration updated`,
      `control: NetInfo: NetInfo{varies=false hairpin= ipv6=true udp=true derp=#${int(1, 12)} portmap= link=""}`,
      `health(warnable=no-derp-connection): ok`,
      `Accept: TCP{100.${int(64, 127)}.${int(0, 255)}.${int(1, 254)}:${int(30000, 60000)} > 100.101.4.7:443} ${int(40, 1500)} tcp ok`,
      `request completed`,
    ]),
  };
}

function traefik(at: Date): Line {
  return {
    stream: "stdout",
    message: `{"time":"${at.toISOString()}","level":"info","entryPoint":"websecure","RequestHost":"shop.example.com","RequestPath":"${pick(PATHS)}","DownstreamStatus":${status()},"Duration":${int(800000, 90000000)},"ServiceName":"web@docker","ClientAddr":"${ip()}:${int(30000, 60000)}"}`,
  };
}

function nats(at: Date): Line {
  const ts = `${at.getUTCFullYear()}/${pad(at.getUTCMonth() + 1)}/${pad(at.getUTCDate())} ${pad(at.getUTCHours())}:${pad(at.getUTCMinutes())}:${pad(at.getUTCSeconds())}.${pad(at.getUTCMilliseconds(), 3)}${pad(int(0, 999), 3)}`;
  return {
    stream: "stderr",
    message: `[1] ${ts} ${pick([
      `[INF] ${ip()}:${int(30000, 60000)} - cid:${int(10, 900)} - Client connection created`,
      `[INF] JetStream consumer 'backend-realtime-logs' caught up`,
      `[DBG] ${ip()}:${int(30000, 60000)} - cid:${int(10, 900)} - Client Ping Timer`,
      `[WRN] ${ip()}:${int(30000, 60000)} - cid:${int(10, 900)} - Readloop processing time: 2.${int(1, 9)}s`,
      `[INF] Stream OBS_LOGS: ${int(200, 900)} MB of 1 GB used`,
    ])}`,
  };
}

const STARTUP: Record<Profile, string[]> = {
  api: [`level=info msg="config loaded" path=/etc/api.yaml`, `level=info msg="database pool ready" max_conns=20`, `level=info msg="listening" addr=:8080 version=2.14.0`],
  nginx: [`/docker-entrypoint.sh: Configuration complete; ready for start up`, `nginx/1.29.0: start worker processes`],
  postgres: [`LOG:  starting PostgreSQL 17.4 on x86_64-pc-linux-musl`, `LOG:  database system is ready to accept connections`],
  redis: [`1:M * Ready to accept connections tcp`],
  worker: [`INFO  worker booted concurrency=8 queues=default,mail`],
  tailscale: [`boot: starting tailscaled`, `logtail started`, `Switching ipn state NoState -> Running`],
  traefik: [`{"level":"info","msg":"Traefik version 3.4.0 built on 2026-06-11"}`, `{"level":"info","msg":"Starting provider *docker.Provider"}`],
  nats: [`[1] [INF] Starting nats-server`, `[1] [INF] Server is ready`],
  mailhog: [`[HTTP] Binding to address: 0.0.0.0:8025`, `[SMTP] Binding to address: 0.0.0.0:1025`],
  job: [`migrate: connecting to postgres://shop@postgres:5432/shop`, `migrate: 20260905_add_idempotency_key ... ok`, `migrate: 20260911_orders_index ... ok`, `migrate: done (2 applied)`],
  crashloop: [`thumbnailer 0.9.1 starting`, `loading libvips 8.17.0`, `connecting to queue amqp://rabbit:5672`],
};

const CRASH: Line[] = [
  { stream: "stderr", message: `panic: dial tcp 172.18.0.12:5672: connect: connection refused` },
  { stream: "stderr", message: `` },
  { stream: "stderr", message: `goroutine 1 [running]:` },
  { stream: "stderr", message: `main.mustConnect({0xc00001e0c0, 0x18})` },
  { stream: "stderr", message: `\t/src/cmd/thumbnailer/main.go:61 +0x1a5` },
  { stream: "stderr", message: `main.main()` },
  { stream: "stderr", message: `\t/src/cmd/thumbnailer/main.go:34 +0x8c` },
  { stream: "stderr", message: `exit status 2` },
];

/** Average lines per second, so tails and bursts are paced like the real service. */
export const RATE: Record<Profile, number> = {
  nginx: 7,
  api: 4.5,
  traefik: 5,
  worker: 1.6,
  postgres: 0.7,
  nats: 0.6,
  tailscale: 0.4,
  redis: 0.15,
  mailhog: 0.05,
  job: 0,
  crashloop: 0.8,
};

export function startupLines(profile: Profile): Line[] {
  return STARTUP[profile].map((message) => ({ stream: profile === "postgres" ? "stderr" : "stdout", message }));
}

export function crashLines(): Line[] {
  return CRASH;
}

/** One "tick" of output: usually a single line, sometimes a multi-line burst (a stack trace). */
export function nextLines(profile: Profile, at: Date): Line[] {
  switch (profile) {
    case "nginx":
      return [nginx(at)];
    case "api":
      return api();
    case "postgres":
      return [postgres(at)];
    case "redis":
      return [redis(at)];
    case "worker":
      return worker(at);
    case "tailscale":
      return [tailscale()];
    case "traefik":
      return [traefik(at)];
    case "nats":
      return [nats(at)];
    case "mailhog":
      return [{ stream: "stdout", message: `[APIv1] KEEPALIVE /api/v1/events` }];
    case "crashloop":
      return chance(0.25) ? CRASH : [{ stream: "stdout", message: pick(STARTUP.crashloop) }];
    case "job":
      return [];
  }
}
