# GARA

GARA is a Go HTTP/HTTPS gateway service that accepts incoming HTTP/HTTPS requests and tunnels them over internal WebSocket connections to started backend/client applications, streaming responses back to callers in real time.

---

## Features

- **Primary HTTP & HTTPS Servers**: Independently enable and configure HTTP and/or HTTPS listeners (TLS 1.2+ for HTTPS). WebSocket upgrades are blocked on the primary HTTP/HTTPS ports.
- **Internal WebSocket Tunnel**: Dedicated internal WebSocket server starts first so client applications can connect before public traffic is accepted.
- **Path-Prefix Application Routing**: Routes `/<application_name>/<subpath>` to the connected application matching `<application_name>`. Paths starting with `/__` are reserved for internal endpoints.
- **Multi-Instance Routing via `app_id`**: Supports an optional `app_id` HTTP header (canonical 36-character UUID, matched case-insensitively) so multiple instances sharing the same `application_name` can run side by side without collision.
- **Round-Robin Load Balancing**: Multiple WebSocket workers connected under the same application key (`<application_name>` or `<application_name>:<app_id>`) receive requests in round-robin order.
- **Per-Application Concurrency Limits**: Enforces in-flight request limits per application (default `512`, returning `429 Too Many Requests` with `Retry-After: 1` when saturated). Request bodies are capped at 10 MiB.
- **Streaming Responses**: Streams response headers and binary body chunks from WebSocket workers back to HTTP/HTTPS clients with immediate flushing.
- **Optional Health & Runtime Metrics Endpoints**: Configurable `health-path` endpoint and optional runtime metrics JSON endpoint (configurable via `metrics-enabled` and `metrics-path`, defaulting to `/__metrics`) reporting running applications, active workers, live in-flight transactions, request counters, and Go runtime stats.
- **GitHub Application Deployment (`/__deploy`) & Auto-Start**: Pulls GitHub repositories by version/tag or `"latest"` via `github_go_lib` (supporting `GITHUB_TOKEN` from environment variable or YAML config), evaluates the project type (Go, Java, JavaScript/TypeScript, Python), installs/builds required libraries, dynamically generates a managed startup script (`start.ps1` on Windows, `start.sh` on Linux/macOS — ignoring any startup script in the GitHub repo), stores metadata in `app_info.json` under `deploy.apps-path`, and automatically runs generated startup scripts on GARA startup.
- **Multi-Node Cluster Discovery & Persistent WebSocket Mesh**: Optional multi-node clustering (`cluster.enabled: true`) with UDP LAN broadcast discovery, optional static YAML peer list, handshake peer gossip, dedicated inter-node WebSocket port (`11807`), optional shared-secret authentication (`GARA_CLUSTER_TOKEN` / `cluster.auth-token`, HMAC-SHA256 on UDP packets and constant-time header check on WebSocket upgrades), automatic reconnection with exponential backoff, HTTP/HTTPS availability broadcasts, periodic heartbeats with RTT tracking, graceful `node_bye` disconnect, and cluster peer visibility via `/__cluster` and `/__metrics`.
- **Dispatching Groups & Group-Aware Multi-Node Routing**: Define isolated workload dispatching groups in YAML (`dispatch.groups` sized by `percent` or fixed node `count`, with a mandatory `"normal"` default group) and map applications (`dispatch.apps`) to groups behind an extensible `DispatchConfigProvider` interface. The deterministic lowest-`NodeID` coordinator assigns active nodes to one or more groups and broadcasts assignments over the cluster WebSocket mesh; incoming HTTP/HTTPS requests are served locally when the receiving node belongs to the application's group, or transparently proxied and streamed in real time over the inter-node WebSocket mesh to a peer node in that group.
- **Graceful Shutdown**: Handles `SIGINT` and `SIGTERM` with a 10-second graceful shutdown timeout across all servers.

---

## Requirements

- Go `1.26+` (see [go.mod](go.mod))

---

## Build & Test

```bash
# Build the binary
go build -o gara .

# Run all unit tests
go test -v ./...
```

---

## Configuration

GARA requires a YAML configuration file at startup, provided via either:

1. The `-config <path>` command-line flag (takes precedence), or
2. The `GARA_CONFIG` environment variable.

### Example `gara_config.yaml`

```yaml
# GARA application startup config

https:
  active: true
  port: 8443
  cert-file: "/data/certs/fullchain.pem"
  key-file: "/data/certs/privkey.pem"
  header-timeout: 5s
  read-timeout: 15s
  write-timeout: 5m
  idle-timeout: 60s
  health-path: "/gara_health"
  metrics-enabled: false
  metrics-path: "/__metrics"

http:
  active: true
  port: 8080
  header-timeout: 5s
  read-timeout: 15s
  write-timeout: 5m
  idle-timeout: 60s
  health-path: "/gara_health"
  metrics-enabled: true
  metrics-path: "/__metrics"

tunnel:
  internal-ws-port: 11806
  read-timeout: 10s
  write-timeout: 10s
  idle-timeout: 120s
  start-path: "/__start/{application_name}"

github:
  # Optional PAT for accessing private repos / higher rate limits.
  # The GITHUB_TOKEN environment variable takes precedence if set.
  token: ""

deploy:
  # Local directory where deployed apps and app_info.json metadata are stored.
  apps-path: "/data/apps"
  # Configurable HTTP/HTTPS endpoint path for deployments (defaults to "/__deploy").
  path: "/__deploy"

cluster:
  enabled: false
  # Optional unique node identifier; auto-generated if omitted.
  node-id: ""
  # Dedicated inter-node WebSocket port (must not collide with HTTP, HTTPS, or tunnel ports).
  port: 11807
  # Optional host:port advertised to peer nodes; auto-resolved if empty.
  advertise-addr: ""
  ws-path: "/__cluster/ws"
  status-path: "/__cluster"
  # Optional shared secret for cluster auth (GARA_CLUSTER_TOKEN env var takes precedence).
  auth-token: ""
  # Optional static seed peers (host:port or ws://host:port/path).
  peers: []
  # UDP LAN broadcast discovery settings.
  discovery-enabled: true
  discovery-port: 11808
  discovery-addr: "255.255.255.255"
  discovery-interval: 5s
  heartbeat-interval: 10s
  peer-timeout: 30s
  reconnect-interval: 3s
  read-timeout: 10s
  write-timeout: 10s
  idle-timeout: 120s

dispatch:
  # Dispatching groups define workload partitions across cluster nodes.
  # Each group specifies EITHER percent (1-100) OR count (>= 1).
  # A "normal" group is always required; unmapped applications default to "normal".
  groups:
    - name: "heavy"
      count: 1
    - name: "normal"
      percent: 75
  # Optional mapping of application names to dispatching groups.
  apps:
    video_encoder: "heavy"
    billing: "normal"
```

### Configuration Reference

#### `https`

| Property | Type | Default | Description |
| --- | --- | --- | --- |
| `active` | `bool` | `false` | Enable/disable the primary HTTPS server. |
| `port` | `int` | `443` | TCP port for the HTTPS server (`1`–`65535`). |
| `cert-file` | `string` | `""` | Path to TLS certificate file (required when `https.active` is `true`). |
| `key-file` | `string` | `""` | Path to TLS private key file (required when `https.active` is `true`). |
| `header-timeout` | `duration` | `5s` | Maximum time to read request headers (`ReadHeaderTimeout`). |
| `read-timeout` | `duration` | `15s` | Maximum duration for reading the entire request (`ReadTimeout`). |
| `write-timeout` | `duration` | `5m` | Maximum duration before timing out response writes (`WriteTimeout`; keep high or `0` for long streams). |
| `idle-timeout` | `duration` | `60s` | Maximum keep-alive idle time (`IdleTimeout`). |
| `health-path` | `string` | `""` | Optional GET health endpoint path (e.g. `"/gara_health"`). Disabled when omitted/empty. |
| `metrics-enabled` | `bool` | `false` | Enable/disable the runtime metrics endpoint on HTTPS. |
| `metrics-path` | `string` | `"/__metrics"` | Configurable GET path for the HTTPS runtime metrics endpoint when `metrics-enabled` is `true`. |

#### `http`

| Property | Type | Default | Description |
| --- | --- | --- | --- |
| `active` | `bool` | `true` | Enable/disable the primary HTTP server. |
| `port` | `int` | `80` | TCP port for the HTTP server (`1`–`65535`). |
| `header-timeout` | `duration` | `5s` | Maximum time to read request headers. |
| `read-timeout` | `duration` | `15s` | Maximum duration for reading the entire request. |
| `write-timeout` | `duration` | `5m` | Maximum duration before timing out response writes. |
| `idle-timeout` | `duration` | `60s` | Maximum keep-alive idle time. |
| `health-path` | `string` | `""` | Optional GET health endpoint path (e.g. `"/gara_health"`). Disabled when omitted/empty. |
| `metrics-enabled` | `bool` | `false` | Enable/disable the runtime metrics endpoint on HTTP. |
| `metrics-path` | `string` | `"/__metrics"` | Configurable GET path for the HTTP runtime metrics endpoint when `metrics-enabled` is `true`. |

#### `tunnel`

| Property | Type | Default | Description |
| --- | --- | --- | --- |
| `internal-ws-port` | `int` | `11806` | TCP port for the internal WebSocket tunnel server (`1`–`65535`). |
| `read-timeout` | `duration` | `10s` | Read/header timeout for the internal WebSocket HTTP server. |
| `write-timeout` | `duration` | `10s` | Write timeout configuration for the tunnel. |
| `idle-timeout` | `duration` | `120s` | Idle timeout for the internal WebSocket HTTP server. |
| `start-path` | `string` | `""` | Route pattern containing `{application_name}` used by workers to connect (e.g. `"/__start/{application_name}"`). |

#### `github`

| Property | Type | Default | Description |
| --- | --- | --- | --- |
| `token` | `string` | `""` | Optional GitHub Personal Access Token (`GITHUB_TOKEN`). If the `GITHUB_TOKEN` environment variable is set, it overrides this YAML property. |
| `api-base-url` | `string` | `""` | Optional GitHub REST API base URL override (defaults to `https://api.github.com`). |

#### `deploy`

| Property | Type | Default | Description |
| --- | --- | --- | --- |
| `apps-path` | `string` | `""` | Local directory where deployed applications and their `app_info.json` metadata are stored. When configured, enables the deploy endpoint and auto-starts installed apps at startup. |
| `path` | `string` | `"/__deploy"` | Configurable GET/POST endpoint path for listing and deploying applications. |

#### `cluster`

| Property | Type | Default | Description |
| --- | --- | --- | --- |
| `enabled` | `bool` | `false` | Enable/disable multi-node cluster discovery and persistent inter-node WebSocket mesh. |
| `node-id` | `string` | `""` | Optional unique node identifier. Auto-generated (`<hostname>-<random_hex>`) when omitted. |
| `port` | `int` | `11807` | Dedicated TCP port for the cluster WebSocket server (`1`–`65535`). Must not collide with `tunnel.internal-ws-port` or active `http.port`/`https.port`. |
| `advertise-addr` | `string` | `""` | Optional `host:port` advertised to peers. Auto-resolved from the bound address/local IP when omitted. |
| `ws-path` | `string` | `"/__cluster/ws"` | WebSocket route path on the dedicated cluster port. |
| `status-path` | `string` | `"/__cluster"` | GET HTTP/HTTPS endpoint path exposing live cluster peer status JSON. |
| `auth-token` | `string` | `""` | Optional shared cluster secret. Overridden by the `GARA_CLUSTER_TOKEN` environment variable when set. Verified via constant-time comparison on `X-Gara-Cluster-Token` WebSocket headers and HMAC-SHA256 (`auth_mac`) on UDP discovery datagrams (plaintext secret is never transmitted over UDP). |
| `peers` | `[]string` | `[]` | Optional static peer addresses (`host:port` or `ws://host:port/path`). |
| `discovery-enabled` | `bool` | `true` | Enable/disable UDP LAN broadcast discovery. |
| `discovery-port` | `int` | `11808` | UDP port used for LAN broadcast announcements and listening (`1`–`65535`). |
| `discovery-addr` | `string` | `"255.255.255.255"` | UDP destination broadcast/multicast address for announcements. |
| `discovery-interval` | `duration` | `5s` | Interval between UDP discovery announcements. |
| `heartbeat-interval` | `duration` | `10s` | Interval between `node_heartbeat` frames and WebSocket Ping keepalives. |
| `peer-timeout` | `duration` | `30s` | Read deadline for peer liveness (must be greater than `heartbeat-interval`). |
| `reconnect-interval` | `duration` | `3s` | Initial reconnect delay for known peers (exponential backoff capped at `30s`). |
| `read-timeout` | `duration` | `10s` | Read/header timeout for the dedicated cluster WebSocket HTTP server. |
| `write-timeout` | `duration` | `10s` | Write timeout for cluster WebSocket frames. |
| `idle-timeout` | `duration` | `120s` | Idle timeout for the dedicated cluster WebSocket HTTP server. |

#### `dispatch`

| Property | Type | Default | Description |
| --- | --- | --- | --- |
| `groups` | `[]object` | `[{name: "normal", percent: 100}]` | Ordered list of dispatching groups. Must not be empty if explicitly specified, and **must include a `"normal"` group**. Group names must be unique and non-empty. |
| `groups[].name` | `string` | — | Unique dispatching group name (e.g., `"normal"`, `"heavy"`, `"batch"`). |
| `groups[].percent` | `int` | `0` | Percentage of active cluster nodes assigned to this group (`1`–`100`, rounded up with `ceil` and clamped to `[1, active_nodes]`). Mutually exclusive with `count`. |
| `groups[].count` | `int` | `0` | Fixed number of active cluster nodes assigned to this group (`>= 1`, clamped to active node count). Mutually exclusive with `percent`. |
| `apps` | `map[string]string` | `{}` | Optional mapping of `<application_name>` to a dispatching group name defined in `dispatch.groups`. Any application not listed defaults to `"normal"`. |

---

## Running GARA

Using the `-config` flag:

```bash
./gara -config /path/to/gara_config.yaml
```

Using the `GARA_CONFIG` environment variable:

```bash
# Linux / macOS
export GARA_CONFIG=/path/to/gara_config.yaml
./gara
```

```powershell
# Windows PowerShell
$env:GARA_CONFIG = "C:\data\config\gara_test_config.yaml"
.\gara.exe
```

---

## How to Use

### 1. Start (Connect) a Client Application over WebSocket

Backend/client applications connect to GARA's internal WebSocket port using the configured `tunnel.start-path`, substituting `{application_name}`:

```text
ws://localhost:11806/__start/<application_name>
```

- **Optional `app_id` header**: Include `app_id: <uuid>` (e.g. `11111111-1111-1111-1111-111111111111`) during the WebSocket handshake to isolate multiple instances with the same `application_name`. Invalid non-UUID values are rejected with `400 Bad Request`.
- **Keepalive**: GARA applies a 90-second read deadline on connected WebSocket workers, refreshed on incoming frames and WebSocket `Pong` messages.
- **Horizontal Scaling**: Connecting multiple WebSockets with the same `application_name` (and same `app_id`, if used) adds workers to the round-robin pool for that application.

### 2. Send HTTP/HTTPS Requests

Call GARA's primary HTTP or HTTPS listener with the application name as the first path segment:

```bash
# Route to application "billing" (subpath "/invoices", query "page=1")
curl http://localhost:8080/billing/invoices?page=1

# Route to a specific instance of "billing" using the optional app_id header
curl -H "app_id: 11111111-1111-1111-1111-111111111111" \
     https://localhost:8443/billing/invoices?page=1
```

#### Common Gateway Responses

| Status | Meaning |
| --- | --- |
| `400 Bad Request` | Invalid `app_id` header (not a valid UUID), WebSocket upgrade attempted on HTTP/HTTPS port, or unreadable request body. |
| `404 Not Found` | Empty path, unknown `/__...` internal path, or `/__metrics` requested when `metrics-enabled` is `false`. |
| `429 Too Many Requests` | Application in-flight concurrency limit reached (includes `Retry-After: 1`). |
| `502 Bad Gateway` | No connected WebSocket worker for the target application, tunnel write failure, or upstream worker error before headers were sent. |

---

### 3. WebSocket Tunnel Wire Protocol

#### GARA → Worker (Incoming HTTP Request)

1. GARA sends a **TextMessage** containing JSON (`TunnelRequestMeta`):
   ```json
   {
     "type": "http_request",
     "id": "a1b2c3d4e5f60708090a0b0c",
     "app_name": "billing",
     "method": "POST",
     "path": "/invoices",
     "query": "page=1",
     "headers": {
       "Content-Type": ["application/json"]
     },
     "has_body": true,
     "app_id": "11111111-1111-1111-1111-111111111111",
     "start_ts": 1764950400000000000
   }
   ```
   - `start_ts` is the Unix timestamp in nanoseconds when GARA received the request.
   - Hop-by-hop headers (`Connection`, `Keep-Alive`, `Proxy-Authenticate`, `Proxy-Authorization`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`) are stripped before forwarding.
2. If `has_body` is `true`, GARA immediately sends a **BinaryMessage** containing the raw request body bytes (up to 10 MiB).

#### Worker → GARA (Streamed HTTP Response)

Workers reply using **TextMessage** frames (`TunnelStreamFrame`) matched by request `id`:

1. **Start response** (`http_response_start`) — sent once with HTTP status code and headers:
   ```json
   {
     "type": "http_response_start",
     "id": "a1b2c3d4e5f60708090a0b0c",
     "status": 200,
     "headers": {
       "Content-Type": ["application/json"]
     }
   }
   ```
2. **Response body chunks** (`http_response_chunk`) — repeatable; when `has_body` is `true`, follow immediately with a **BinaryMessage** containing the chunk bytes:
   ```json
   {
     "type": "http_response_chunk",
     "id": "a1b2c3d4e5f60708090a0b0c",
     "has_body": true
   }
   ```
3. **End response** (`http_response_end`) — terminates the stream (optionally includes `error` if the worker failed before sending headers):
   ```json
   {
     "type": "http_response_end",
     "id": "a1b2c3d4e5f60708090a0b0c"
   }
   ```

---

### 4. Health Check Endpoint

When `health-path` is configured under `http` and/or `https` (e.g. `health-path: "/gara_health"`):

```bash
curl http://localhost:8080/gara_health
```

Returns `200 OK`:

```json
{"status":"ok"}
```

---

### 5. Live Runtime Metrics (`metrics-path`, default `/__metrics`)

When `metrics-enabled: true` is configured under `http` and/or `https`, GARA exposes a `GET` runtime metrics endpoint at the configured `metrics-path` (default `"/__metrics"`) with `Cache-Control: no-store`:

```bash
curl http://localhost:8080/__metrics
```

Example response:

```json
{
  "timestamp": "2026-12-05T17:10:00Z",
  "started_at": "2026-12-05T17:00:00Z",
  "uptime_seconds": 600.12,
  "summary": {
    "applications_running": 2,
    "active_workers": 2,
    "inflight_transactions": 1,
    "total_requests": 42,
    "completed_requests": 40,
    "failed_requests": 1,
    "rejected_requests": 0
  },
  "applications": [
    {
      "app_key": "billing:11111111-1111-1111-1111-111111111111",
      "app_name": "billing",
      "app_id": "11111111-1111-1111-1111-111111111111",
      "dispatch_group": "normal",
      "status": "running",
      "started_at": "2026-12-05T17:01:00Z",
      "active_workers": 1,
      "workers": [
        {
          "remote_addr": "127.0.0.1:54321",
          "connected_at": "2026-12-05T17:01:00Z"
        }
      ],
      "inflight_transactions": 1,
      "max_inflight": 256,
      "total_requests": 15,
      "completed_requests": 14,
      "failed_requests": 0,
      "rejected_requests": 0
    }
  ],
  "inflight_transactions": [
    {
      "id": "a1b2c3d4e5f60708090a0b0c",
      "app_key": "billing:11111111-1111-1111-1111-111111111111",
      "app_name": "billing",
      "app_id": "11111111-1111-1111-1111-111111111111",
      "method": "POST",
      "path": "/invoices",
      "worker_addr": "127.0.0.1:54321",
      "started_at": "2026-12-05T17:09:59.500Z",
      "duration_ms": 500
    }
  ],
  "runtime": {
    "goroutines": 14,
    "memory_alloc_bytes": 1234567,
    "memory_sys_bytes": 12345678,
    "num_gc": 2
  }
}
```

---

### 6. Deploying Applications from GitHub (`/__deploy`)

When `deploy.apps-path` is configured, GARA registers `POST` and `GET` handlers at `deploy.path` (default `/__deploy`) on active HTTP and HTTPS servers.

Any `start.sh` or `start.ps1` shipped inside the GitHub repository is **ignored**. Instead, GARA evaluates the downloaded repository, installs/builds its dependencies, and dynamically generates its own managed startup script:
- **Windows**: `<apps-path>/<app_name>/start.ps1` (PowerShell)
- **Linux / macOS**: `<apps-path>/<app_name>/start.sh` (POSIX shell)

#### Supported Project Types & Automatic Setup

| Project Type | Detection | `runtime_version` | Dependency & Build Steps | Generated Startup Script Behavior |
| --- | --- | --- | --- | --- |
| **Go (`go`)** | `go.mod` or `.go` files | Optional (read from `go.mod`) | Reads `go.mod` (Go version, module, dependencies), runs `go mod download` and `go build -o <installDir>/bin/<app_name> <entry_point>` | Executes the compiled binary in `bin/` (`.exe` on Windows) |
| **Java (`java`)** | `pom.xml` (Maven) or `build.gradle*` (Gradle) | **Required** (e.g. `"21"`, `"17"`) | Parses `pom.xml` (dependencies), runs `mvn -B package -DskipTests dependency:copy-dependencies -DoutputDirectory=<installDir>/lib` | Resolves `JAVA_HOME_<ver>` / `JAVA_HOME` / `java`, sets `CLASSPATH` (`;` on Windows, `:` on Unix) with compiled classes, target JARs, and `lib/*`, and launches `java -cp` (or `java -jar`) |
| **JavaScript / TypeScript** | `package.json` (`tsconfig.json` / `.ts` for TS) | **Required** (e.g. `"20"`, `"20.11.0"`) | Parses `package.json`, runs `npm ci` / `npm install` (and `npm run build` for TS when defined) | Resolves `NODE_HOME_<ver>` (or `nvm` on Unix), sets `NODE_PATH` and `node_modules/.bin` on `PATH`, and launches `node`, `npx tsx`, or `npm run` |
| **Python (`python`)** | `requirements.txt`, `pyproject.toml`, `setup.py`, or `.py` | **Required** (e.g. `"3.12"`, `"3.11"`) | Parses `requirements.txt`, installs libraries into `<installDir>/lib` via `pip install --target` | Sets `PYTHONPATH`, resolves `PYTHON_HOME_<ver>` / `py -<ver>` (Windows) / `python<ver>` (Unix), and runs the entry point |

#### Deploy a Go Application (Specific Version or Tag)

```bash
curl -X POST http://localhost:8080/__deploy \
  -H "Content-Type: application/json" \
  -d '{
    "repo": "TreyVanderpool/my_go_app",
    "version": "v1.0.0",
    "app_name": "my_go_app",
    "entry_point": "./cmd/server",
    "start": true
  }'
```

#### Deploy a Java (Maven) Application Using `"latest"`

Pass `"version": "latest"` to automatically resolve the latest version in order:
1. Latest GitHub Release tag (`/releases/latest`)
2. Most recent Git tag (`/tags?per_page=1`)
3. Repository default branch

```bash
curl -X POST http://localhost:8080/__deploy \
  -H "Content-Type: application/json" \
  -d '{
    "repo": "https://github.com/TreyVanderpool/my_java_app",
    "version": "latest",
    "entry_point": "com.example.myjavaapp.Main",
    "runtime_version": "21"
  }'
```

Request fields:
- `repo` *(required)*: GitHub repository in `owner/repo` or full GitHub URL format (or specify `owner` and `repo` separately).
- `version` *(required, alias `tag`)*: Tag/branch/commit version to pull, or `"latest"`.
- `entry_point` *(required)*: Application entry point (e.g., `./cmd/server` or `.` for Go, `com.example.Main` or `target/app.jar` for Java, `src/index.js` for Node.js, `app/main.py` for Python).
- `runtime_version` *(required for `java`, `javascript`, `typescript`, `python`; alias `env_version`)*: Runtime environment version to run under (e.g. `"21"` for Java, `"20"` for Node.js, `"3.12"` for Python). Optional for Go (read from `go.mod`).
- `app_name` *(optional)*: Local application name (defaults to the repository name; cannot start with `__`).
- `args` *(optional)*: Array of CLI arguments appended to the start command in the generated startup script.
- `start` *(optional, default `false`)*: If `true`, immediately executes the dynamically generated startup script after deployment.

#### List Deployed Applications

```bash
curl http://localhost:8080/__deploy
```

#### Local Storage & Auto-Start on GARA Startup

Deployed applications are stored under `deploy.apps-path`:

```text
<apps-path>/
  <app_name>/
    app_info.json       # Stored repo, version, detected project/dependencies, and deployment metadata
    start.ps1 / start.sh # Dynamically generated by GARA (Windows: start.ps1, Unix: start.sh; repo scripts ignored)
    bin/                # Compiled binaries (e.g., Go)
    lib/                # Downloaded libraries (e.g., Maven JARs, Python packages)
    app/                # Extracted repository contents
```

When GARA starts (after the internal WebSocket tunnel server is listening), it reads all installed applications from `deploy.apps-path` and executes each application's GARA-generated startup script (`start.ps1` via PowerShell on Windows, `start.sh` on Unix) if present, passing `GARA_APP_NAME`, `GARA_APP_DIR`, and `GARA_INTERNAL_WS_PORT` in the process environment.

---

### 7. Multi-Node Clustering & Inter-Node WebSockets (`/__cluster`)

When `cluster.enabled: true` is configured, each GARA node starts a dedicated cluster WebSocket server on `cluster.port` (default `11807`), discovers peer nodes, announces when its primary HTTP/HTTPS servers are up and available, and maintains persistent bidirectional WebSocket connections across the cluster.

#### Peer Discovery

1. **UDP LAN Broadcast Discovery (`cluster.discovery-enabled: true`)**:
   - Nodes broadcast JSON `ClusterDiscoveryPacket` datagrams (`magic: "gara-cluster-v1"`) to `discovery-addr:discovery-port` immediately on startup, when HTTP/HTTPS availability updates, and every `discovery-interval`.
   - When `auth-token` / `GARA_CLUSTER_TOKEN` is set, packets include an HMAC-SHA256 hex digest in `auth_mac`; the raw secret is never sent over UDP.
   - Unspecified advertised hosts (`0.0.0.0` / `::`) are automatically resolved to the UDP sender's IP address.
2. **Static Peer List (`cluster.peers`)**:
   - Nodes dial configured static peers (`host:port` or `ws://host:port/path`) and automatically reconnect with bounded exponential backoff (`reconnect-interval` up to `30s`).
3. **Peer Gossip**:
   - Connected nodes exchange `known_peers` during `node_hello` handshakes (and periodic heartbeats) so newly joined nodes learn about other peers in the mesh.

#### Inter-Node WebSocket Wire Protocol

Connections are authenticated via the `X-Gara-Cluster-Token` header when a cluster token is configured (`401 Unauthorized` on mismatch). Duplicate simultaneous connections between two nodes are resolved deterministically (`selfNodeID < remoteNodeID` keeps outbound, `selfNodeID > remoteNodeID` keeps inbound).

JSON `TextMessage` frame types (`ClusterMessage`):

| Message `type` | Purpose |
| --- | --- |
| `node_hello` | Bidirectional handshake carrying `node` (`ClusterNodeInfo`) and `known_peers`. Self-connections are rejected. |
| `node_heartbeat` | Periodic keepalive carrying current `node` info, `known_peers`, and `sent_at` (Unix nanoseconds); paired with WebSocket `Ping` frames. |
| `node_heartbeat_ack` | Reply echoing `sent_at` in `reply_to` so the sender measures and tracks `last_rtt_ms`. |
| `node_status` | Broadcast immediately when a node's HTTP/HTTPS servers become `"available"` or status changes. |
| `node_bye` | Sent during graceful shutdown before closing peer sockets so peers mark the node `"disconnected"`. |
| `dispatch_assignment` | Broadcast by the lowest-`NodeID` coordinator whenever cluster membership or dispatch config changes, carrying `coordinator_id`, monotonic `epoch`, and per-node `assignments`. |
| `cluster_proxy_request` | Forwards an incoming HTTP/HTTPS request (`proxy_id`, `proxy_req`) to a peer assigned to the target dispatching group; followed immediately by a `BinaryMessage` when `proxy_req.has_body` is `true`. |
| `cluster_proxy_response_start` | Streams response HTTP status and headers (`proxy_frame`) back to the originating node. |
| `cluster_proxy_response_chunk` | Streams response body chunks (`proxy_frame`); followed immediately by a `BinaryMessage` when `proxy_frame.has_body` is `true`. |
| `cluster_proxy_response_end` | Terminates a proxied response stream (carrying optional `error` if execution failed before headers were sent). |
| `cluster_proxy_cancel` | Notifies the target node to cancel an in-flight proxied request when the originating HTTP caller disconnects. |

#### Dispatching Groups & Group-Aware Multi-Node Routing

1. **Dispatching Group Configuration & Extensibility**:
   - Groups are defined under `dispatch.groups` in YAML (defaulting to a single `"normal"` group at `100%` when omitted). Each group specifies **either** `percent` (`1`–`100`) **or** `count` (`>= 1`), never both and never neither.
   - At least one `"normal"` group must always exist; any application not mapped in `dispatch.apps` defaults to `"normal"`.
   - Lookup is abstracted behind the `DispatchConfigProvider` interface (`StaticDispatchProvider` for YAML) so future HTTP API or database-backed providers can be plugged in without changing routing or cluster code.
2. **Deterministic Coordinator & Multi-Group Assignment**:
   - Among all active nodes (`{self} ∪ connected peers`), the node with the lexicographically lowest `NodeID` acts automatically as the **dispatch coordinator**.
   - Whenever nodes start, join, or leave, the coordinator runs `AssignDispatchGroups` using a deterministic **spread-first / least-loaded** algorithm:
     - Active node IDs are sorted ascending and groups are allocated in config order.
     - For each group, nodes are ranked by fewest assigned groups first (tie-breaking by `NodeID` ascending), filling isolated nodes before overlapping multiple groups onto a single node.
     - A node can be assigned one or more groups; any active node left unassigned after explicit group allocations falls back to `"normal"`.
   - The coordinator increments `dispatch_epoch` and broadcasts `dispatch_assignment` over the persistent cluster WebSocket mesh.
3. **Group-Aware Tunnel Request Routing**:
   - Worker applications connect to each GARA node's internal WebSocket port (`/__start/{application_name}`).
   - When `cluster.enabled: false` (single-node mode), all HTTP/HTTPS requests execute locally as before.
   - When `cluster.enabled: true`:
     - GARA resolves the target application's dispatching group (`dispatch.apps[app_name]` or `"normal"`).
     - If the local node **is assigned** to that group, GARA executes the request locally via `TunnelStart` (and if no local worker is connected while another node in the same group is connected, falls back to proxying to that peer).
     - If the local node **is not assigned** to that group, GARA protects the local node and forwards the request over the persistent inter-node WebSocket mesh (round-robin across connected peers assigned to that group), streaming response status, headers, and binary chunks back to the caller in real time.

#### Cluster Status Endpoint (`/__cluster`) & Metrics Integration (`/__metrics`)

When clustering is enabled:
- Active HTTP/HTTPS servers expose `GET /<cluster.status-path>` (default `/__cluster`, `Cache-Control: no-store`, WebSocket upgrades rejected with `400 Bad Request`).
- `/__metrics` also includes the `cluster` snapshot object when clustering is enabled (omitted when disabled), and each entry in `applications` reports its resolved `dispatch_group`.

```bash
curl http://localhost:8080/__cluster
```

Example response:

```json
{
  "enabled": true,
  "self": {
    "node_id": "node-a",
    "advertise_addr": "10.0.0.10:11807",
    "ws_path": "/__cluster/ws",
    "http_active": true,
    "http_port": 8080,
    "https_active": false,
    "status": "available",
    "started_at": "2026-12-20T23:00:00Z",
    "dispatch_groups": ["heavy"]
  },
  "coordinator_id": "node-a",
  "dispatch_epoch": 2,
  "dispatch_groups": [
    { "name": "heavy", "count": 1 },
    { "name": "normal", "percent": 75 }
  ],
  "app_dispatch_groups": {
    "video_encoder": "heavy",
    "billing": "normal"
  },
  "connected_peers": 1,
  "known_peers": 1,
  "peers": [
    {
      "node_id": "node-b",
      "advertise_addr": "10.0.0.11:11807",
      "remote_addr": "10.0.0.11:11807",
      "direction": "outbound",
      "source": "udp",
      "status": "connected",
      "http_active": true,
      "http_port": 8080,
      "https_active": false,
      "started_at": "2026-12-20T22:59:50Z",
      "connected_at": "2026-12-20T23:00:01Z",
      "last_seen": "2026-12-20T23:00:11Z",
      "last_rtt_ms": 1,
      "dispatch_groups": ["normal"]
    }
  ]
}
```

