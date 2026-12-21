package main

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type GARAConfig struct {
	HTTPS    HTTPSConfig    `yaml:"https"`
	HTTP     HTTPConfig     `yaml:"http"`
	Tunnel   TunnelConfig   `yaml:"tunnel"`
	GitHub   GitHubConfig   `yaml:"github"`
	Deploy   DeployConfig   `yaml:"deploy"`
	Cluster  ClusterConfig  `yaml:"cluster"`
	Dispatch DispatchConfig `yaml:"dispatch"`
}

type DispatchGroupConfig struct {
	Name    string `yaml:"name" json:"name"`
	Percent int    `yaml:"percent,omitempty" json:"percent,omitempty"`
	Count   int    `yaml:"count,omitempty" json:"count,omitempty"`
}

type DispatchConfig struct {
	Groups []DispatchGroupConfig `yaml:"groups" json:"groups"`
	Apps   map[string]string     `yaml:"apps,omitempty" json:"apps,omitempty"`
}

type ClusterConfig struct {
	Enabled             bool          `yaml:"enabled"`
	NodeID              string        `yaml:"node-id"`
	Port                int           `yaml:"port"`
	AdvertiseAddr       string        `yaml:"advertise-addr"`
	WSPath              string        `yaml:"ws-path"`
	StatusPath          string        `yaml:"status-path"`
	AuthToken           string        `yaml:"auth-token"`
	Peers               []string      `yaml:"peers"`
	DiscoveryEnabled    bool          `yaml:"discovery-enabled"`
	DiscoveryPort       int           `yaml:"discovery-port"`
	DiscoveryAddr       string        `yaml:"discovery-addr"`
	DiscoveryInterval   time.Duration `yaml:"discovery-interval"`
	HeartbeatInterval   time.Duration `yaml:"heartbeat-interval"`
	PeerTimeout         time.Duration `yaml:"peer-timeout"`
	ReconnectInterval   time.Duration `yaml:"reconnect-interval"`
	RegistrationTimeout time.Duration `yaml:"registration-timeout"`
	ReadTimeout         time.Duration `yaml:"read-timeout"`
	WriteTimeout        time.Duration `yaml:"write-timeout"`
	IdleTimeout         time.Duration `yaml:"idle-timeout"`
}

type GitHubConfig struct {
	Token      string `yaml:"token"`
	APIBaseURL string `yaml:"api-base-url"`
}

type DeployConfig struct {
	AppsPath string `yaml:"apps-path"`
	Path     string `yaml:"path"`
}

type HTTPSConfig struct {
	Active         bool          `yaml:"active"`
	Port           int           `yaml:"port"`
	CertFile       string        `yaml:"cert-file"`
	KeyFile        string        `yaml:"key-file"`
	HeaderTimeout  time.Duration `yaml:"header-timeout"`
	ReadTimeout    time.Duration `yaml:"read-timeout"`
	WriteTimeout   time.Duration `yaml:"write-timeout"`
	IdleTimeout    time.Duration `yaml:"idle-timeout"`
	HealthPath     string        `yaml:"health-path"`
	MetricsEnabled bool          `yaml:"metrics-enabled"`
	MetricsPath    string        `yaml:"metrics-path"`
}

type HTTPConfig struct {
	Active         bool          `yaml:"active"`
	Port           int           `yaml:"port"`
	HeaderTimeout  time.Duration `yaml:"header-timeout"`
	ReadTimeout    time.Duration `yaml:"read-timeout"`
	WriteTimeout   time.Duration `yaml:"write-timeout"`
	IdleTimeout    time.Duration `yaml:"idle-timeout"`
	HealthPath     string        `yaml:"health-path"`
	MetricsEnabled bool          `yaml:"metrics-enabled"`
	MetricsPath    string        `yaml:"metrics-path"`
}

type TunnelConfig struct {
	InternalWSPort int           `yaml:"internal-ws-port"`
	ReadTimeout    time.Duration `yaml:"read-timeout"`
	WriteTimeout   time.Duration `yaml:"write-timeout"`
	IdleTimeout    time.Duration `yaml:"idle-timeout"`
	StartPath      string        `yaml:"start-path"`
}

// Main RunTimeInfo used through the application.
type RTI struct {
	Config GARAConfig
}

// TunnelRequestMeta is sent as a TextMessage over the internal WebSocket.
// If HasBody is true, a BinaryMessage containing the raw request body follows.
type TunnelRequestMeta struct {
	Type    string              `json:"type"` // "http_request"
	ID      string              `json:"id"`
	AppName string              `json:"app_name"`
	Method  string              `json:"method"`
	Path    string              `json:"path"`
	Query   string              `json:"query"`
	Headers map[string][]string `json:"headers"`
	HasBody bool                `json:"has_body"`
	AppID   string              `json:"app_id,omitempty"`
	StartTS int64               `json:"start_ts,omitempty"`
}

// TunnelStreamFrame is sent as a TextMessage by the upstream worker to stream
// HTTP response headers, binary body chunks, and completion/errors.
// Supported Type values:
//   - "http_response_start": Status + Headers written once at stream start.
//   - "http_response_chunk": Followed by a BinaryMessage when HasBody is true.
//   - "http_response_end":   Terminates the stream (optional Error).
type TunnelStreamFrame struct {
	Type    string              `json:"type"`
	ID      string              `json:"id"`
	Status  int                 `json:"status,omitempty"`
	Headers map[string][]string `json:"headers,omitempty"`
	HasBody bool                `json:"has_body,omitempty"`
	Error   string              `json:"error,omitempty"`
}

type StreamEvent struct {
	frame TunnelStreamFrame
	body  []byte
}

type PendingStream struct {
	eventsCh    chan StreamEvent
	awaitingBin bool
	reqID       string
	appKey      string
	appName     string
	appID       string
	method      string
	path        string
	workerAddr  string
	startedAt   time.Time
}

type WSWorkerConn struct {
	conn        *websocket.Conn
	appID       string
	remoteAddr  string
	connectedAt time.Time
	writeMu     sync.Mutex
	closeOnce   sync.Once
}

type MetricsSnapshot struct {
	Timestamp            time.Time                    `json:"timestamp"`
	StartedAt            time.Time                    `json:"started_at"`
	UptimeSeconds        float64                      `json:"uptime_seconds"`
	Summary              MetricsSummary               `json:"summary"`
	Applications         []AppMetrics                 `json:"applications"`
	InFlightTransactions []InFlightTransactionMetrics `json:"inflight_transactions"`
	Runtime              RuntimeMetrics               `json:"runtime"`
	Cluster              *ClusterSnapshot             `json:"cluster,omitempty"`
}

type MetricsSummary struct {
	ApplicationsRunning  int   `json:"applications_running"`
	ActiveWorkers        int   `json:"active_workers"`
	InFlightTransactions int   `json:"inflight_transactions"`
	TotalRequests        int64 `json:"total_requests"`
	CompletedRequests    int64 `json:"completed_requests"`
	FailedRequests       int64 `json:"failed_requests"`
	RejectedRequests     int64 `json:"rejected_requests"`
}

type AppMetrics struct {
	AppKey               string          `json:"app_key"`
	AppName              string          `json:"app_name"`
	AppID                string          `json:"app_id,omitempty"`
	DispatchGroup        string          `json:"dispatch_group,omitempty"`
	Status               string          `json:"status"`
	StartedAt            time.Time       `json:"started_at"`
	ActiveWorkers        int             `json:"active_workers"`
	Workers              []WorkerMetrics `json:"workers"`
	InFlightTransactions int             `json:"inflight_transactions"`
	MaxInFlight          int             `json:"max_inflight"`
	TotalRequests        int64           `json:"total_requests"`
	CompletedRequests    int64           `json:"completed_requests"`
	FailedRequests       int64           `json:"failed_requests"`
	RejectedRequests     int64           `json:"rejected_requests"`
}

type WorkerMetrics struct {
	RemoteAddr  string    `json:"remote_addr"`
	ConnectedAt time.Time `json:"connected_at"`
}

type InFlightTransactionMetrics struct {
	ID         string    `json:"id"`
	AppKey     string    `json:"app_key"`
	AppName    string    `json:"app_name"`
	AppID      string    `json:"app_id,omitempty"`
	Method     string    `json:"method"`
	Path       string    `json:"path"`
	WorkerAddr string    `json:"worker_addr,omitempty"`
	StartedAt  time.Time `json:"started_at"`
	DurationMs int64     `json:"duration_ms"`
}

type RuntimeMetrics struct {
	Goroutines       int    `json:"goroutines"`
	MemoryAllocBytes uint64 `json:"memory_alloc_bytes"`
	MemorySysBytes   uint64 `json:"memory_sys_bytes"`
	NumGC            uint32 `json:"num_gc"`
}

type DeployRequest struct {
	Owner          string   `json:"owner,omitempty"`
	Repo           string   `json:"repo"`
	Version        string   `json:"version"`
	Tag            string   `json:"tag,omitempty"`
	AppName        string   `json:"app_name,omitempty"`
	EntryPoint     string   `json:"entry_point"`
	RuntimeVersion string   `json:"runtime_version,omitempty"`
	EnvVersion     string   `json:"env_version,omitempty"`
	Args           []string `json:"args,omitempty"`
	Start          bool     `json:"start,omitempty"`
}

type ProjectDependency struct {
	Name     string `json:"name"`
	Version  string `json:"version,omitempty"`
	Scope    string `json:"scope,omitempty"`
	Indirect bool   `json:"indirect,omitempty"`
}

type ProjectInfo struct {
	Type           string              `json:"type"`
	BuildTool      string              `json:"build_tool,omitempty"`
	Module         string              `json:"module,omitempty"`
	RuntimeVersion string              `json:"runtime_version,omitempty"`
	EntryPoint     string              `json:"entry_point"`
	Args           []string            `json:"args,omitempty"`
	BinaryPath     string              `json:"binary_path,omitempty"`
	LibraryDir     string              `json:"library_dir,omitempty"`
	Dependencies   []ProjectDependency `json:"dependencies,omitempty"`
}

type DeployedAppInfo struct {
	AppName          string       `json:"app_name"`
	Owner            string       `json:"owner"`
	Repo             string       `json:"repo"`
	FullName         string       `json:"full_name"`
	RepoURL          string       `json:"repo_url,omitempty"`
	Description      string       `json:"description,omitempty"`
	DefaultBranch    string       `json:"default_branch,omitempty"`
	Private          bool         `json:"private"`
	RequestedVersion string       `json:"requested_version"`
	ResolvedVersion  string       `json:"resolved_version"`
	VersionSource    string       `json:"version_source"`
	InstallDir       string       `json:"install_dir"`
	SourceDir        string       `json:"source_dir"`
	Project          *ProjectInfo `json:"project,omitempty"`
	HasStartScript   bool         `json:"has_start_script"`
	StartScriptPath  string       `json:"start_script_path,omitempty"`
	DeployedAt       time.Time    `json:"deployed_at"`
}

type DeployResponse struct {
	Status  string          `json:"status"`
	Started bool            `json:"started,omitempty"`
	App     DeployedAppInfo `json:"app"`
}

// ClusterNodeInfo describes a GARA node's identity, cluster endpoint,
// and active HTTP/HTTPS server availability.
type ClusterNodeInfo struct {
	NodeID         string    `json:"node_id"`
	AdvertiseAddr  string    `json:"advertise_addr"`
	WSPath         string    `json:"ws_path"`
	HTTPActive     bool      `json:"http_active"`
	HTTPPort       int       `json:"http_port,omitempty"`
	HTTPSActive    bool      `json:"https_active"`
	HTTPSPort      int       `json:"https_port,omitempty"`
	Status         string    `json:"status"`
	StartedAt      time.Time `json:"started_at"`
	DispatchGroups []string  `json:"dispatch_groups,omitempty"`
}

// ClusterMessage is sent as a JSON TextMessage over persistent inter-node WebSockets.
// Supported Type values:
//   - "node_hello":                   Initial bidirectional handshake carrying node info and known peers.
//   - "node_heartbeat":               Periodic liveness probe with sender timestamp.
//   - "node_heartbeat_ack":           Reply echoing SentAt in ReplyTo for RTT calculation.
//   - "node_status":                  Broadcast when HTTP/HTTPS availability or node status changes.
//   - "node_bye":                     Graceful disconnect notice sent before node shutdown.
//   - "dispatch_assignment":          Coordinator broadcast assigning dispatching groups to active nodes.
//   - "cluster_proxy_request":        Forwarded tunnel HTTP request (paired with BinaryMessage if ProxyReq.HasBody).
//   - "cluster_proxy_response_start": Streamed response status and headers for a proxied request.
//   - "cluster_proxy_response_chunk": Streamed response body chunk (paired with BinaryMessage if ProxyFrame.HasBody).
//   - "cluster_proxy_response_end":   Stream termination (with optional error) for a proxied request.
//   - "cluster_proxy_cancel":         Cancellation notice when the originating HTTP caller disconnects.
type ClusterMessage struct {
	Type          string              `json:"type"`
	Node          ClusterNodeInfo     `json:"node"`
	KnownPeers    []string            `json:"known_peers,omitempty"`
	SentAt        int64               `json:"sent_at,omitempty"`
	ReplyTo       int64               `json:"reply_to,omitempty"`
	CoordinatorID string              `json:"coordinator_id,omitempty"`
	Epoch         int64               `json:"epoch,omitempty"`
	Assignments   map[string][]string `json:"assignments,omitempty"`
	ProxyID       string              `json:"proxy_id,omitempty"`
	ProxyReq      *TunnelRequestMeta  `json:"proxy_req,omitempty"`
	ProxyFrame    *TunnelStreamFrame  `json:"proxy_frame,omitempty"`
}

// ClusterDiscoveryPacket is broadcast as a UDP JSON datagram for LAN peer discovery.
// When AuthToken is configured, AuthMAC carries an HMAC-SHA256 hex digest (never the raw secret).
type ClusterDiscoveryPacket struct {
	Magic   string          `json:"magic"`
	Node    ClusterNodeInfo `json:"node"`
	AuthMAC string          `json:"auth_mac,omitempty"`
}

// ClusterPeerMetrics reports runtime status and metadata for a single discovered or connected peer.
type ClusterPeerMetrics struct {
	NodeID         string    `json:"node_id"`
	AdvertiseAddr  string    `json:"advertise_addr"`
	RemoteAddr     string    `json:"remote_addr,omitempty"`
	Direction      string    `json:"direction"`
	Source         string    `json:"source"`
	Status         string    `json:"status"`
	HTTPActive     bool      `json:"http_active"`
	HTTPPort       int       `json:"http_port,omitempty"`
	HTTPSActive    bool      `json:"https_active"`
	HTTPSPort      int       `json:"https_port,omitempty"`
	StartedAt      time.Time `json:"started_at,omitempty"`
	ConnectedAt    time.Time `json:"connected_at,omitempty"`
	LastSeen       time.Time `json:"last_seen,omitempty"`
	LastRTTMs      int64     `json:"last_rtt_ms"`
	DispatchGroups []string  `json:"dispatch_groups,omitempty"`
}

// ClusterSnapshot captures the current multi-node cluster state for /__cluster and /__metrics.
type ClusterSnapshot struct {
	Enabled           bool                  `json:"enabled"`
	Self              ClusterNodeInfo       `json:"self"`
	CoordinatorID     string                `json:"coordinator_id,omitempty"`
	DispatchEpoch     int64                 `json:"dispatch_epoch,omitempty"`
	DispatchGroups    []DispatchGroupConfig `json:"dispatch_groups,omitempty"`
	AppDispatchGroups map[string]string     `json:"app_dispatch_groups,omitempty"`
	ConnectedPeers    int                   `json:"connected_peers"`
	KnownPeers        int                   `json:"known_peers"`
	Peers             []ClusterPeerMetrics  `json:"peers"`
}
