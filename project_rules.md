# Project Rules — GARA

This document defines the architecture, functionality, coding standards, testing rules, and agent workflow guidelines for the **GARA** project. All agents (`project-manager`, `developer`, and `tester`) must read and follow this file before planning, coding, or writing tests.

---

## 1. Project Overview

- **Project Name**: GARA
- **Module**: `gara` (`go.mod`)
- **Primary Language**: Go (`1.26.9` / Go `1.26+`)
- **Core Purpose**: GARA is a primary **HTTP and/or HTTPS gateway server** (configured via a YAML startup config file) that accepts incoming HTTP/HTTPS requests and **tunnels them over internal WebSocket connections** to connected sub-project worker applications, streaming responses back to callers in real time.
- **Additional Capabilities**:
  - Dedicated internal WebSocket server for sub-project worker connections (`tunnel.internal-ws-port` / `tunnel.start-path`).
  - Optional per-listener health check (`health-path`) and live runtime metrics (`metrics-enabled` / `metrics-path`) endpoints.
  - Optional GitHub-based sub-project deployment endpoint (`/__deploy`) that downloads repositories, builds/installs dependencies, dynamically generates OS-specific startup scripts (`start.ps1` / `start.sh`), persists `app_info.json`, and auto-starts deployed apps on GARA startup.
  - Optional multi-node cluster discovery, persistent inter-node WebSocket mesh, and dispatching-group routing (`cluster.enabled`, dedicated `cluster.port` / `cluster.ws-path`, UDP LAN broadcast discovery + static YAML peers + peer gossip, availability broadcasts, heartbeats/auto-reconnect, `dispatch.groups` / `dispatch.apps` coordinator-assigned routing over inter-node WS, and status visibility via `/__cluster` and `/__metrics`).

---

## 2. Current Architecture & Functionality

### 2.1 Startup & Lifecycle (`init.go`, `gara.go`)

1. **Configuration Loading (`InitializeGARA`)**:
   - Loads defaults via `defaultGARAConfig()` and merges YAML from `-config <path>` (takes precedence) or the `GARA_CONFIG` environment variable.
   - Resolves `github.token` from YAML (overridden by `GITHUB_TOKEN`) and `cluster.auth-token` from YAML (overridden by `GARA_CLUSTER_TOKEN`) when set.
   - Validates active HTTP/HTTPS ports (`1`–`65535`), HTTPS `cert-file`/`key-file`, non-negative timeouts, non-empty `metrics-path` when `metrics-enabled: true`, non-empty `deploy.path` when `deploy.apps-path` is set, valid `tunnel.internal-ws-port`, valid `dispatch` configuration (`dispatch.groups` defaults to `normal: 100%` when omitted, explicit configs must be non-empty, include `"normal"`, use mutually exclusive `percent` `1..100` or `count >= 1`, unique names, and valid `dispatch.apps` references), and (when `cluster.enabled: true`) cluster port bounds & collision checks against `tunnel.internal-ws-port` and active HTTP/HTTPS ports, non-empty `cluster.ws-path`/`cluster.status-path`, discovery settings, `peer-timeout > heartbeat-interval`, positive `reconnect-interval`, and non-negative cluster timeouts. Fails fast (panics) on invalid startup configuration.
2. **Startup Order (`main`)**:
   - Initializes `TunnelStart` registry (32 FNV-1a pending-stream shards, default in-flight limit `512`, optional per-app overrides) and attaches `StaticDispatchProvider` (`SetDispatchProvider`).
   - Starts the **internal WebSocket server first** (`startInternalWSServer`) and waits until its TCP listener is bound so sub-projects can connect before public traffic arrives.
   - If `deploy.apps-path` is configured, creates `DeployManager` and calls `StartDeployedApps()` to launch previously deployed sub-projects.
   - If `cluster.enabled: true`, creates `ClusterManager`, attaches the dispatch provider (`SetDispatchProvider`) and `TunnelStart` (`SetTunnelStart`), binds its dedicated cluster WebSocket listener (`Start()`), starts UDP discovery (if enabled) and static peer connections, reconciles dispatching groups, and attaches it to `TunnelStart` (`SetClusterManager`).
   - Starts the **primary HTTPS server** (`https.active: true`, TLS `1.2+`) and/or **primary HTTP server** (`http.active: true`) based on the startup config.
   - If clustering is enabled, broadcasts server availability (`clusterMgr.SetAvailability(..., "available")`) to connected peers.
3. **Graceful Shutdown (`waitForShutdown`)**:
   - Handles `SIGINT` and `SIGTERM` (as well as fatal listener errors) and shuts down `ClusterManager` (broadcasting `node_bye` and closing peer/UDP sockets) plus all active HTTP, HTTPS, and internal WS servers cleanly with a 10-second timeout.

### 2.2 Primary HTTP/HTTPS Servers & Internal Endpoints (`gara.go`)

Both active HTTP and HTTPS servers use `newPrimaryMuxWithCluster(...)` (with `newPrimaryMux(...)` preserved as a wrapper for non-cluster callers):
- **WebSocket Restriction**: WebSocket upgrade requests on primary HTTP/HTTPS ports are explicitly rejected with `400 Bad Request` (including on `/__metrics` and `/__cluster`).
- **Health Endpoint** (`GET /<health-path>`, optional per listener): Returns `200 OK` with `{"status":"ok"}`.
- **Runtime Metrics Endpoint** (`GET /<metrics-path>`, default `/__metrics`, enabled per listener via `metrics-enabled: true`): Sets `Cache-Control: no-store` and returns a `MetricsSnapshot` JSON payload containing uptime, summary counts, running/draining applications, connected workers, live in-flight transactions, Go runtime memory/goroutine/GC stats, and an optional `cluster` snapshot when clustering is enabled.
- **Cluster Status Endpoint** (`GET /<cluster.status-path>`, default `/__cluster`, enabled when `cluster.enabled: true`): Sets `Cache-Control: no-store` and returns a `ClusterSnapshot` JSON payload describing the local node and all known/connected cluster peers.
- **Deploy Endpoint** (`GET` and `POST /<deploy.path>`, default `/__deploy`, enabled when `deploy.apps-path` is set): Lists deployed applications (`GET`) or deploys a GitHub repository (`POST`).
- **Pass-Through Tunnel Handler** (`/`): Routes all remaining HTTP/HTTPS requests to connected WebSocket sub-project workers.

### 2.3 WebSocket Tunneling & Sub-Project Routing (`gara.go`, `types.go`)

- **Worker Connection (`startHandler`)**:
  - Sub-projects connect to the internal WebSocket port using `tunnel.start-path` containing `{application_name}` (e.g., `ws://localhost:11806/__start/<application_name>`).
  - Optional `app_id` header (canonical 36-char UUID, matched case-insensitively) isolates multiple instances sharing the same `application_name`. Invalid UUIDs are rejected with `400 Bad Request`.
  - Registry key (`buildAppKey`): `<application_name>` or `<application_name>:<lowercase_app_id>`.
  - Keepalive: 90-second read deadline refreshed on incoming frames and WebSocket `Pong` messages.
- **Incoming HTTP/HTTPS Request Routing (`primaryPassThroughHandler`)**:
  - `parseAppPrefix` extracts `/<application_name>/<subpath>` (defaulting subpath to `/`). Empty paths and unhandled `/__...` paths return `404 Not Found`.
  - Validates optional `app_id` header (`400 Bad Request` if malformed).
  - Strips hop-by-hop headers (`Connection`, `Keep-Alive`, `Proxy-Authenticate`, `Proxy-Authorization`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`).
  - Buffers request body up to `maxRequestBody` (`10 MiB`).
  - Resolves the target dispatching group via `TunnelStart.ResolveAppGroup(appName)` (defaults to `"normal"`). In single-node mode (`clusterMgr == nil`), routes locally. In cluster mode, executes locally when `clusterMgr.IsSelfInGroup(targetGroup)` is true (falling back to a peer in `targetGroup` if no local worker is connected and error is not `ErrTooManyInFlight`), or forwards directly over the inter-node cluster WebSocket (`clusterMgr.OpenProxyStream`) when the local node is not assigned to `targetGroup`.
  - Enforces per-app in-flight semaphore limits (inheriting base `application_name` limit when `app_id` is used); saturated apps return `429 Too Many Requests` with `Retry-After: 1` (including when propagated from a remote cluster peer).
  - Load-balances across multiple workers under the same app key via round-robin (`pickWorker`), and across multiple peers in the same dispatching group via per-group round-robin.
  - Returns `502 Bad Gateway` when no worker or eligible group node is connected or tunnel/proxy delivery fails.
- **Tunnel Wire Protocol**:
  - **GARA → Worker**:
    1. `TextMessage` JSON (`TunnelRequestMeta`): `type: "http_request"`, `id` (24-char hex), `app_name`, `method`, `path`, `query`, `headers`, `has_body`, optional `app_id`, `start_ts` (Unix nanoseconds).
    2. If `has_body: true`, immediately followed by a `BinaryMessage` with the raw request body (serialized per worker under `writeMu` with 10s write deadlines).
  - **Worker → GARA** (streamed via `TunnelStreamFrame`, flushed immediately via `http.ResponseController`):
    1. `http_response_start`: HTTP `status` (defaults to `200` if `<= 0`) and response `headers`.
    2. `http_response_chunk` (repeatable): when `has_body: true`, paired with the immediately following `BinaryMessage` chunk.
    3. `http_response_end`: terminates the stream (optional `error` returns `502 Bad Gateway` if response headers were not yet sent).

### 2.4 Sub-Project Deployment & Auto-Start (`deploy.go`, `project.go`)

- Uses `github.com/TreyVanderpool/github_go_lib` to fetch repo metadata and download tar.gz archives.
- Resolves `"latest"` in order: latest GitHub Release → latest Git tag → repository default branch.
- Enforces safety limits: `1 MiB` deploy JSON body cap, `256 MiB` extracted size cap, `50,000` max files, and strict path-traversal rejection during tar.gz extraction (`extractTarGz`).
- **Always ignores any `start.sh` or `start.ps1` shipped inside a GitHub repo.**
- Evaluates project type (`go`, `java` Maven/Gradle, `javascript`/`typescript` Node/npm, `python` pip/Python), parses dependency manifests (`go.mod`, `pom.xml`, `package.json`, `requirements.txt`), requires `runtime_version` (alias `env_version`) for non-Go runtimes, runs build/install commands, and dynamically generates `<apps-path>/<app_name>/start.ps1` (Windows) or `start.sh` (Unix) plus atomic `app_info.json`.
- Launched sub-project processes receive `GARA_APP_NAME`, `GARA_APP_DIR`, and `GARA_INTERNAL_WS_PORT` in their environment.

### 2.5 Multi-Node Cluster Discovery & Inter-Node WebSocket Mesh (`cluster.go`)

- **Dedicated Cluster WebSocket Server**: Listens on `cluster.port` (default `11807`) at `GET /<cluster.ws-path>` (default `/__cluster/ws`), isolated from primary HTTP/HTTPS ports and `tunnel.internal-ws-port`.
- **Authentication**: When `cluster.auth-token` (or `GARA_CLUSTER_TOKEN`) is configured, inbound WS upgrades require `X-Gara-Cluster-Token` verified with `crypto/subtle.ConstantTimeCompare` (`401 Unauthorized` on mismatch). UDP discovery packets carry an HMAC-SHA256 `auth_mac` digest verified with `hmac.Equal`; plaintext secrets are never broadcast over UDP.
- **Node Discovery**:
  - **UDP LAN Discovery** (`discovery-enabled: true`, `discovery-port: 11808`, `discovery-addr: "255.255.255.255"`): Periodically broadcasts `ClusterDiscoveryPacket` (`magic: "gara-cluster-v1"`) and listens for peer announcements, resolving unspecified hosts (`0.0.0.0` / `::`) to the UDP sender's IP. UDP bind/send errors degrade gracefully with warnings.
  - **Static YAML Peers & Gossip**: Static `cluster.peers` entries (`host:port` or `ws://...`) and `known_peers` exchanged in `node_hello` / `node_heartbeat` frames automatically expand the mesh (`source`: `"static"`, `"udp"`, `"gossip"`, or `"inbound"`).
- **Persistent Bidirectional Mesh & Wire Protocol**:
  - JSON `ClusterMessage` types: `node_hello`, `node_heartbeat` (+ WebSocket `Ping`), `node_heartbeat_ack` (echoes `sent_at` in `reply_to` for `last_rtt_ms`), `node_status` (broadcast via `SetAvailability`), `node_bye` (broadcast on graceful shutdown), `dispatch_assignment` (coordinator-broadcast group assignments with monotonic `epoch`), and `cluster_proxy_request` / `cluster_proxy_response_start` / `cluster_proxy_response_chunk` / `cluster_proxy_response_end` / `cluster_proxy_cancel` (cross-node streaming HTTP proxying with atomic `writeJSONAndBinary` framing under per-connection `writeMu`).
  - Self-connections are rejected/ignored. Simultaneous mutual dials resolve deterministically (`selfNodeID < remoteNodeID` keeps `"outbound"`, `selfNodeID > remoteNodeID` keeps `"inbound"`) to maintain a single persistent connection per peer pair without flapping.
  - Read deadlines use `peer-timeout` (refreshed on frames and `Pong`), unexpected drops on known targets trigger bounded exponential-backoff reconnection (starting at `reconnect-interval`, capped at `30s`), and `Shutdown()` is idempotent (and subsequent `Start()` calls return an error).

### 2.6 Dispatching Groups & Group-Aware Routing (`dispatch.go`, `cluster.go`, `gara.go`)

- **Configuration & Extensible Provider (`dispatch.go`)**:
  - `dispatch.groups` defines named dispatching groups sized by either `percent` (`1`–`100`, using `ceil` clamped to `[1, N]`) or `count` (`>= 1`, clamped to `[1, N]`), requiring at least one `"normal"` group.
  - `dispatch.apps` maps application names to defined dispatching groups; unmapped applications default to `"normal"`.
  - Backed by the `DispatchConfigProvider` interface (`Groups()`, `AppGroup(appName)`, `AppMappings()`) with a thread-safe `StaticDispatchProvider` implementation (and `Update()`) so future HTTP API or database config sources can be integrated without changing routing or cluster code.
- **Deterministic Coordinator Assignment**:
  - `AssignDispatchGroups(nodeIDs, groups)` deterministically assigns active nodes to one or more groups using a spread-first / least-loaded algorithm (tie-breaking lexicographically by `NodeID`), assigning `"normal"` to any node left with zero groups after explicit allocations.
  - The lowest active `NodeID` in `{self} ∪ connected peers` automatically serves as coordinator (`CoordinatorID`), recomputing assignments and broadcasting `dispatch_assignment` with an incrementing `DispatchEpoch` whenever nodes start, join, leave, or fail over. Stale epochs and non-coordinator messages are ignored.
- **Cross-Node Proxy Streaming**:
  - Target peers execute `cluster_proxy_request` strictly locally against their `TunnelStart` (preventing proxy loops), stream response headers/chunks/end back over the persistent cluster WebSocket, propagate `429 Retry-After: 1` on `ErrTooManyInFlight`, and clean up promptly on `cluster_proxy_cancel`, peer disconnect (`failProxiesForPeer`), or shutdown (`failAllProxies`).
  - `/__cluster` exposes `coordinator_id`, `dispatch_epoch`, `dispatch_groups`, `app_dispatch_groups`, and per-node `dispatch_groups`; `/__metrics` exposes `applications[].dispatch_group` alongside the embedded `cluster` snapshot.

---

## 3. Repository Structure

```text
.
├── gara.go           # main(), HTTP/HTTPS/WS server setup, TunnelStart registry, routing, streaming, metrics, shutdown
├── init.go           # Default config, YAML loading, -config / GARA_CONFIG / GITHUB_TOKEN / GARA_CLUSTER_TOKEN resolution, startup validation
├── types.go          # Shared config, RTI, tunnel wire protocol, metrics, cluster, dispatch, deploy, and project metadata structs
├── cluster.go        # ClusterManager, UDP LAN discovery, static/gossip peer mesh, coordinator assignment, cross-node WS proxying, /__cluster handler
├── dispatch.go       # DispatchConfigProvider, StaticDispatchProvider, dispatch validation, deterministic AssignDispatchGroups algorithm
├── deploy.go         # DeployManager, GitHub archive download/extraction, app_info.json persistence, auto-start, /__deploy handler
├── project.go        # Language/project detection, manifest parsers, build/dependency prep, start.sh/start.ps1 generation
├── gara_test.go      # Tunneling, app_id UUID routing, concurrency limits, and metrics tests
├── init_test.go      # YAML config, env precedence, defaults, cluster/dispatch config, and validation panic tests
├── cluster_test.go   # Multi-node mesh, tie-breaking, auth/HMAC, UDP discovery, coordinator failover, cross-node group routing, and /__cluster tests
├── dispatch_test.go  # Dispatch validation, StaticDispatchProvider concurrency/updates, and AssignDispatchGroups matrix tests
├── deploy_test.go    # Mock GitHub deploy, multi-language setup, cross-OS start scripts, validation, and security tests
├── tests/            # Reserved for additional test suites/fixtures
├── go.mod / go.sum   # Go module definition (go 1.26.9) and pinned dependencies
├── go.work           # Local-only (gitignored) Go workspace pointing to ../github_go_lib
├── README.md         # Public usage, configuration, wire protocol, cluster, and deployment documentation
└── project_rules.md  # Project guidelines and structure (this file)
```

---

## 4. Coding Guidelines (Developer)

1. **Package & File Organization**:
   - Keep application code in `package main` organized by responsibility across the existing files (`gara.go`, `init.go`, `types.go`, `cluster.go`, `dispatch.go`, `deploy.go`, `project.go`).
   - Place shared structs, config types, and JSON/YAML payload definitions in `types.go`.
   - Only introduce new files or subpackages when a feature is substantial and explicitly planned by `project-manager`.
2. **Code Style & Consistency**:
   - Follow standard Go idioms and keep code clean and `gofmt`-formatted.
   - Maintain the repository's function banner comments (`//-------------------------------------------------------------------` / `// Function: <Name>`) when adding functions to files that use them.
   - Keep external dependencies minimal: prefer the Go standard library. Currently approved third-party modules are `github.com/gorilla/websocket`, `gopkg.in/yaml.v3`, and `github.com/TreyVanderpool/github_go_lib`. Do not add new third-party dependencies unless explicitly approved in the plan.
3. **Error Handling & Reliability**:
   - Always check and wrap errors with context (`fmt.Errorf("...: %w", err)`). Use sentinel errors (`ErrTooManyInFlight`, `ErrInvalidDeployRequest`, `ErrUnsupportedProjectType`) for typed HTTP status mapping.
   - Reserve `panic` / `log.Fatalf` strictly for fatal startup initialization errors in `InitializeGARA()` and `main()`. Never panic in HTTP or WebSocket request handlers.
   - Ensure atomic file writes (temp file + rename) for persisted metadata and generated scripts.
4. **Concurrency & Streaming Safety**:
   - Protect all shared mutable state (`TunnelStart.apps`, `pendingShard`, `WSWorkerConn.writeMu`, `ClusterManager.mu`, `ClusterManager.proxyMu`, `clusterPeerConn.writeMu`, `StaticDispatchProvider.mu`, `DeployManager.mu`) properly and avoid holding locks while performing network I/O or blocking channel operations. Keep `ClusterManager.proxyMu` separate from `ClusterManager.mu` to prevent lock-order deadlocks, and write paired JSON + binary frames atomically under `clusterPeerConn.writeMu` (`writeJSONAndBinary`).
   - Always clean up pending streams, semaphore slots, peer connections, and idle app entries via `defer` / `sync.Once`—including on client disconnects (`r.Context().Done()`), worker/peer disconnects, and write failures.
   - Flush streamed response headers and chunks promptly using `http.ResponseController`.
5. **Security Invariants**:
   - Never allow WebSocket upgrades on the primary HTTP/HTTPS servers (including `/__metrics` and `/__cluster`).
   - Preserve reserved `/__` route boundaries and reject `app_name` values starting with `__` or containing path separators/traversal.
   - Preserve hop-by-hop header stripping, UUID validation for `app_id`, constant-time cluster auth token checks (`X-Gara-Cluster-Token`), HMAC-SHA256 verification on UDP discovery packets (never broadcast plaintext secrets), request/archive size and file-count caps, shell/PowerShell argument quoting, and tar extraction path containment checks.
6. **Testability**:
   - Keep side-effectful operations injectable on structs (e.g., `DeployManager.cmdRunner`, `scriptRunner`, `targetOS`, `githubBaseURL`; `ClusterManager.listenAddr`, `discoveryListenAddr`, `discoveryTargetAddr`, `wsDialer`, `onMessage`) so tests never require live external network access, LAN broadcast privileges, or host build tools.
7. **Verification Before Handoff**:
   - Run compilation and static checks before finishing:
     ```powershell
     go build ./...
     go vet ./...
     ```
   - *(Note: `go.work` is gitignored and references `../github_go_lib`. In sandboxed or isolated environments where `../github_go_lib` is not accessible, run Go commands with `$env:GOWORK='off'`.)*

---

## 5. Testing Guidelines (Tester)

1. **Test Placement & Scope**:
   - Place Go tests in co-located `*_test.go` files in `package main` aligned with the production file (`gara_test.go`, `init_test.go`, `cluster_test.go`, `dispatch_test.go`, `deploy_test.go`, or `project_test.go` as needed).
   - Never modify non-test production source files. If a test exposes a bug in production code, report the failing test and root-cause evidence to `project-manager`.
2. **Test Patterns & Isolation**:
   - Use `httptest.NewServer` / `httptest.NewTLSServer` and `websocket.DefaultDialer` for end-to-end HTTP/HTTPS-to-WebSocket tunnel tests.
   - Use `t.TempDir()`, `t.Setenv()`, ephemeral loopback bindings (`127.0.0.1:0`), mock HTTP servers (like `startMockGitHubServer`), and fake `cmdRunner` / `scriptRunner` hooks—never make live external network calls or depend on LAN broadcast permissions, host-installed runtimes, or credentials.
   - When testing `InitializeGARA()`, always save and restore `os.Args` and `flag.CommandLine` (`flag.NewFlagSet("gara", flag.ContinueOnError)`).
   - Prefer table-driven tests with `t.Run(...)` for validation and edge-case matrices.
3. **Required Coverage Areas**:
   - Startup config loading, defaults, env/flag precedence (`GARA_CONFIG`, `GITHUB_TOKEN`, `GARA_CLUSTER_TOKEN`), and invalid config validation (including cluster port collisions and timing constraints).
   - HTTP/HTTPS pass-through routing, streaming chunks, header forwarding/stripping, `app_id` UUID isolation, round-robin load balancing, concurrency limits (`429`), missing/disconnected workers (`502`), and WebSocket rejection on primary ports (`400`).
   - Health, metrics, and cluster status endpoints (enabled, disabled, custom paths, `Cache-Control: no-store`, WS upgrade rejection, live in-flight & counter accuracy, cluster snapshot inclusion/omission).
   - Multi-node cluster discovery, coordinator assignment, and persistent WS mesh (static peers, transitive gossip, mutual-dial tie-breaking, self-connection rejection, WS token auth & UDP HMAC verification, loopback UDP discovery, availability broadcasts, heartbeats & RTT, unexpected disconnect auto-reconnect, graceful `Shutdown()` / `node_bye` idempotency, lowest-`NodeID` coordinator failover/rejoin, stale-epoch rejection).
   - Dispatching groups and cross-node routing (`dispatch.groups` / `dispatch.apps` YAML validation, `StaticDispatchProvider` defensive copies/updates/concurrency, `AssignDispatchGroups` percent/count/overlap/fallback determinism, group-isolated cross-node forwarding with binary bodies & concurrent multi-stream proxying, per-group round-robin, local-group peer fallback, `429`/`502`/disconnect/cancel propagation, and single-node backwards compatibility).
   - Deployment validation, version resolution, cross-OS script generation (`linux`/`windows`), security checks (path traversal, command injection characters, reserved prefixes), and error status mapping.
4. **Test Execution Commands**:
   - `tester` is explicitly permitted to execute bash and shell commands to run test cases, test scripts, and test verification commands.
   ```powershell
   go test -v ./...
   ```
   *(If `go.work` points to an inaccessible sibling directory in the current environment, prefix with `$env:GOWORK='off';` in PowerShell or `GOWORK=off` in bash.)*

---

## 6. Agent Workflow Rules

- **Project Manager (`project-manager`)**: Always reads `project_rules.md` first, evaluates tasks against these rules, creates a concrete plan, and delegates strictly sequentially—waiting for each subagent to complete before starting the next in a brand-new session.
- **Developer (`developer`)**: Owns Go production code only (`*.go`, `go.mod`, `go.sum`, and documentation updates when requested). Never writes or edits `*_test.go` files.
- **Tester (`tester`)**: Owns test case design, `*_test.go` files, and test execution only, and is permitted to execute bash/shell commands for running test cases. Never modifies production code; reports defects back to `project-manager`.
