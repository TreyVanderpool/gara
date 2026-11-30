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
}

type HTTPSConfig struct {
	Active        bool          `yaml:"active"`
	Port          int           `yaml:"port"`
	CertFile      string        `yaml:"cert-file"`
	KeyFile       string        `yaml:"key-file"`
	HeaderTimeout time.Duration `yaml:"header-timeout"`
	ReadTimeout   time.Duration `yaml:"read-timeout"`
	WriteTimeout  time.Duration `yaml:"write-timeout"`
	IdleTimeout   time.Duration `yaml:"idle-timeout"`
  HealthPath    string        `yaml:"health-path"`
}

type HTTPConfig struct {
	Active        bool          `yaml:"active"`
	Port          int           `yaml:"port"`
	HeaderTimeout time.Duration `yaml:"header-timeout"`
	ReadTimeout   time.Duration `yaml:"read-timeout"`
	WriteTimeout  time.Duration `yaml:"write-timeout"`
	IdleTimeout   time.Duration `yaml:"idle-timeout"`
  HealthPath    string        `yaml:"health-path"`
}

type TunnelConfig struct {
	InternalWSPort int           `yaml:"internal-ws-port"`
	ReadTimeout    time.Duration `yaml:"read-timeout"`
	WriteTimeout   time.Duration `yaml:"write-timeout"`
	IdleTimeout    time.Duration `yaml:"idle-timeout"`
  RegisterPath   string        `yaml:"register-path"`
}

type RTI struct {
	Config            GARAConfig
	// ServerCertificate string
	// ServerPrivateKey  string
	// StartHTTPServer   bool
	// StartHTTPSServer  bool
	// HTTPServerPort    int
	// HTTPSServerPort   int
	// InternalWSPort    int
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
}

type WSWorkerConn struct {
	conn    *websocket.Conn
	writeMu sync.Mutex
}
