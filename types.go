package main

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type GARAConfig struct {
	HTTPS  HTTPSConfig  `yaml:"https"`
	HTTP   HTTPConfig   `yaml:"http"`
	Tunnel TunnelConfig `yaml:"tunnel"`
	GitHub GitHubConfig `yaml:"github"`
	Deploy DeployConfig `yaml:"deploy"`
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
	Active        bool          `yaml:"active"`
	Port          int           `yaml:"port"`
	CertFile      string        `yaml:"cert-file"`
	KeyFile       string        `yaml:"key-file"`
	HeaderTimeout time.Duration `yaml:"header-timeout"`
	ReadTimeout   time.Duration `yaml:"read-timeout"`
	WriteTimeout  time.Duration `yaml:"write-timeout"`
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
  StartPath   string           `yaml:"start-path"`
}

// Main RunTimeInfo used through the application.
type RTI struct {
	Config            GARAConfig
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
}

type MetricsSnapshot struct {
	Timestamp            time.Time                    `json:"timestamp"`
	StartedAt            time.Time                    `json:"started_at"`
	UptimeSeconds        float64                      `json:"uptime_seconds"`
	Summary              MetricsSummary               `json:"summary"`
	Applications         []AppMetrics                 `json:"applications"`
	InFlightTransactions []InFlightTransactionMetrics `json:"inflight_transactions"`
	Runtime              RuntimeMetrics               `json:"runtime"`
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
