package main

import (
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestInitializeGARAFromYAML(t *testing.T) {
	yamlContent := `# GARA application startup config

https:
  active: true
  # Port for the HTTPS server to listen on
  port: 8443
  cert-file: "/data/certs/fullchain.pem"
  key-file: "/data/certs/privkey.pem"
  header-timeout: 5s
  read-timeout: 10s
  write-timeout: 5s
  idle-timeout: 60s

http:
  active: true
  # Port for the HTTP server to listen on
  port: 8080
  header-timeout: 5s
  read-timeout: 10s
  write-timeout: 5s
  idle-timeout: 60s

tunnel:
  # Port for the internal WebSocket server to listen on
  internal-ws-port: 9090
  read-timeout: 10s
  write-timeout: 5s
  idle-timeout: 60s
`
	cfgPath := filepath.Join(t.TempDir(), "gara_test_config.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("failed writing temp config: %v", err)
	}

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara", "-config", cfgPath}

	rti := InitializeGARA()

	if !rti.Config.HTTPS.Active || rti.Config.HTTPS.Port != 8443 {
		t.Fatalf("unexpected HTTPS config fields: active=%v port=%d", rti.Config.HTTPS.Active, rti.Config.HTTPS.Port)
	}
	if rti.Config.HTTPS.CertFile != "/data/certs/fullchain.pem" || rti.Config.HTTPS.KeyFile != "/data/certs/privkey.pem" {
		t.Fatalf("unexpected cert/key: cert=%q key=%q", rti.Config.HTTPS.CertFile, rti.Config.HTTPS.KeyFile)
	}
	if !rti.Config.HTTP.Active || rti.Config.HTTP.Port != 8080 {
		t.Fatalf("unexpected HTTP config fields: active=%v port=%d", rti.Config.HTTP.Active, rti.Config.HTTP.Port)
	}
	if rti.Config.Tunnel.InternalWSPort != 9090 {
		t.Fatalf("unexpected InternalWSPort: %d", rti.Config.Tunnel.InternalWSPort)
	}
	if rti.Config.HTTPS.MetricsEnabled || rti.Config.HTTP.MetricsEnabled {
		t.Fatalf("expected metrics-enabled to default to false, got https=%v http=%v", rti.Config.HTTPS.MetricsEnabled, rti.Config.HTTP.MetricsEnabled)
	}
	if rti.Config.HTTPS.MetricsPath != defaultMetricsPath || rti.Config.HTTP.MetricsPath != defaultMetricsPath {
		t.Fatalf("expected metrics-path to default to %q, got https=%q http=%q", defaultMetricsPath, rti.Config.HTTPS.MetricsPath, rti.Config.HTTP.MetricsPath)
	}

	if rti.Config.HTTPS.HeaderTimeout != 5*time.Second ||
		rti.Config.HTTPS.ReadTimeout != 10*time.Second ||
		rti.Config.HTTPS.WriteTimeout != 5*time.Second ||
		rti.Config.HTTPS.IdleTimeout != 60*time.Second {
		t.Fatalf("unexpected HTTPS timeouts: %+v", rti.Config.HTTPS)
	}

	if rti.Config.HTTP.HeaderTimeout != 5*time.Second ||
		rti.Config.HTTP.ReadTimeout != 10*time.Second ||
		rti.Config.HTTP.WriteTimeout != 5*time.Second ||
		rti.Config.HTTP.IdleTimeout != 60*time.Second {
		t.Fatalf("unexpected HTTP timeouts: %+v", rti.Config.HTTP)
	}

	if rti.Config.Tunnel.ReadTimeout != 10*time.Second ||
		rti.Config.Tunnel.WriteTimeout != 5*time.Second ||
		rti.Config.Tunnel.IdleTimeout != 60*time.Second {
		t.Fatalf("unexpected Tunnel timeouts: %+v", rti.Config.Tunnel)
	}
}

func TestInitializeGARAFromEnvVar(t *testing.T) {
	yamlContent := `https:
  active: false
http:
  active: true
  port: 8081
tunnel:
  internal-ws-port: 9091
`
	cfgPath := filepath.Join(t.TempDir(), "gara_env.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("failed writing temp config: %v", err)
	}

	t.Setenv(envConfigFile, cfgPath)

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara"}

	rti := InitializeGARA()

	if rti.Config.HTTPS.Active {
		t.Fatalf("expected HTTPS.Active=false")
	}
	if !rti.Config.HTTP.Active || rti.Config.HTTP.Port != 8081 {
		t.Fatalf("unexpected HTTP config: active=%v port=%d", rti.Config.HTTP.Active, rti.Config.HTTP.Port)
	}
	if rti.Config.Tunnel.InternalWSPort != 9091 {
		t.Fatalf("expected InternalWSPort=9091, got %d", rti.Config.Tunnel.InternalWSPort)
	}
}

func TestInitializeGARAConfigFlagOverridesEnvVar(t *testing.T) {
	tmpDir := t.TempDir()

	envCfgPath := filepath.Join(tmpDir, "env_config.yaml")
	envYAML := `http:
  active: true
  port: 8081
tunnel:
  internal-ws-port: 9091
`
	if err := os.WriteFile(envCfgPath, []byte(envYAML), 0o600); err != nil {
		t.Fatalf("failed writing env config: %v", err)
	}

	flagCfgPath := filepath.Join(tmpDir, "flag_config.yaml")
	flagYAML := `http:
  active: true
  port: 8082
tunnel:
  internal-ws-port: 9092
`
	if err := os.WriteFile(flagCfgPath, []byte(flagYAML), 0o600); err != nil {
		t.Fatalf("failed writing flag config: %v", err)
	}

	t.Setenv(envConfigFile, envCfgPath)

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara", "-config", flagCfgPath}

	rti := InitializeGARA()

	if rti.Config.HTTP.Port != 8082 || rti.Config.Tunnel.InternalWSPort != 9092 {
		t.Fatalf("expected flag config ports (8082, 9092), got (%d, %d)", rti.Config.HTTP.Port, rti.Config.Tunnel.InternalWSPort)
	}
}

func TestInitializeGARAMissingConfig(t *testing.T) {
	t.Setenv(envConfigFile, "")

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara"}

	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("expected panic when both -config flag and %s env var are missing", envConfigFile)
		}
	}()

	InitializeGARA()
}

func TestInitializeGARAMetricsEnabledFromYAML(t *testing.T) {
	yamlContent := `https:
  active: true
  port: 8443
  cert-file: "/data/certs/fullchain.pem"
  key-file: "/data/certs/privkey.pem"
  metrics-enabled: true
  metrics-path: "/custom_https_metrics"
http:
  active: true
  port: 8080
  metrics-enabled: false
  metrics-path: "/custom_http_metrics"
tunnel:
  internal-ws-port: 9090
`
	cfgPath := filepath.Join(t.TempDir(), "gara_metrics.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("failed writing temp config: %v", err)
	}

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara", "-config", cfgPath}

	rti := InitializeGARA()

	if !rti.Config.HTTPS.MetricsEnabled {
		t.Fatalf("expected HTTPS.MetricsEnabled=true")
	}
	if rti.Config.HTTPS.MetricsPath != "/custom_https_metrics" {
		t.Fatalf("expected HTTPS.MetricsPath=%q, got %q", "/custom_https_metrics", rti.Config.HTTPS.MetricsPath)
	}
	if rti.Config.HTTP.MetricsEnabled {
		t.Fatalf("expected HTTP.MetricsEnabled=false")
	}
	if rti.Config.HTTP.MetricsPath != "/custom_http_metrics" {
		t.Fatalf("expected HTTP.MetricsPath=%q, got %q", "/custom_http_metrics", rti.Config.HTTP.MetricsPath)
	}
}

func TestInitializeGARAMetricsEnabledEmptyPathPanics(t *testing.T) {
	yamlContent := `http:
  active: true
  port: 8080
  metrics-enabled: true
  metrics-path: ""
tunnel:
  internal-ws-port: 9090
`
	cfgPath := filepath.Join(t.TempDir(), "gara_empty_metrics_path.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("failed writing temp config: %v", err)
	}

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara", "-config", cfgPath}

	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("expected panic when metrics-enabled is true and metrics-path is empty")
		}
	}()

	InitializeGARA()
}

func TestInitializeGARAGitHubTokenAndDeployConfigFromYAML(t *testing.T) {
	t.Setenv(envGitHubToken, "")

	yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
github:
  token: "ghp_from_yaml_123"
deploy:
  apps-path: "/data/apps"
  path: "/__deploy"
`
	cfgPath := filepath.Join(t.TempDir(), "gara_deploy.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("failed writing temp config: %v", err)
	}

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara", "-config", cfgPath}

	rti := InitializeGARA()

	if rti.Config.GitHub.Token != "ghp_from_yaml_123" {
		t.Fatalf("expected GitHub.Token from YAML, got %q", rti.Config.GitHub.Token)
	}
	if rti.Config.Deploy.AppsPath != "/data/apps" {
		t.Fatalf("expected Deploy.AppsPath=%q, got %q", "/data/apps", rti.Config.Deploy.AppsPath)
	}
	if rti.Config.Deploy.Path != "/__deploy" {
		t.Fatalf("expected Deploy.Path=%q, got %q", "/__deploy", rti.Config.Deploy.Path)
	}
}

func TestInitializeGARAGitHubTokenEnvOverridesYAML(t *testing.T) {
	t.Setenv(envGitHubToken, "ghp_from_env_999")

	yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
github:
  token: "ghp_from_yaml_123"
deploy:
  apps-path: "/data/apps"
`
	cfgPath := filepath.Join(t.TempDir(), "gara_token_env.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("failed writing temp config: %v", err)
	}

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara", "-config", cfgPath}

	rti := InitializeGARA()

	if rti.Config.GitHub.Token != "ghp_from_env_999" {
		t.Fatalf("expected GITHUB_TOKEN env var to override YAML, got %q", rti.Config.GitHub.Token)
	}
	if rti.Config.Deploy.Path != defaultDeployPath {
		t.Fatalf("expected default Deploy.Path=%q, got %q", defaultDeployPath, rti.Config.Deploy.Path)
	}
}

func runInitializeGARAWithYAML(t *testing.T, yamlContent string) *RTI {
	t.Helper()

	cfgPath := filepath.Join(t.TempDir(), "gara_cluster_test.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("failed writing temp config: %v", err)
	}

	origArgs := os.Args
	origCommandLine := flag.CommandLine
	defer func() {
		os.Args = origArgs
		flag.CommandLine = origCommandLine
	}()

	flag.CommandLine = flag.NewFlagSet("gara", flag.ContinueOnError)
	os.Args = []string{"gara", "-config", cfgPath}

	return InitializeGARA()
}

func TestInitializeGARAClusterDefaultsWhenOmitted(t *testing.T) {
	t.Setenv(envClusterToken, "")

	yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
`
	rti := runInitializeGARAWithYAML(t, yamlContent)
	c := rti.Config.Cluster

	if c.Enabled {
		t.Fatalf("expected Cluster.Enabled=false by default")
	}
	if c.NodeID != "" {
		t.Fatalf("expected Cluster.NodeID to default to empty, got %q", c.NodeID)
	}
	if c.Port != defaultClusterPort {
		t.Fatalf("expected Cluster.Port=%d, got %d", defaultClusterPort, c.Port)
	}
	if c.AdvertiseAddr != "" {
		t.Fatalf("expected Cluster.AdvertiseAddr empty by default, got %q", c.AdvertiseAddr)
	}
	if c.WSPath != defaultClusterWSPath {
		t.Fatalf("expected Cluster.WSPath=%q, got %q", defaultClusterWSPath, c.WSPath)
	}
	if c.StatusPath != defaultClusterStatusPath {
		t.Fatalf("expected Cluster.StatusPath=%q, got %q", defaultClusterStatusPath, c.StatusPath)
	}
	if c.AuthToken != "" {
		t.Fatalf("expected Cluster.AuthToken empty by default, got %q", c.AuthToken)
	}
	if len(c.Peers) != 0 {
		t.Fatalf("expected Cluster.Peers empty by default, got %v", c.Peers)
	}
	if !c.DiscoveryEnabled {
		t.Fatalf("expected Cluster.DiscoveryEnabled=true by default")
	}
	if c.DiscoveryPort != defaultClusterDiscoveryPort {
		t.Fatalf("expected Cluster.DiscoveryPort=%d, got %d", defaultClusterDiscoveryPort, c.DiscoveryPort)
	}
	if c.DiscoveryAddr != defaultClusterDiscoveryAddr {
		t.Fatalf("expected Cluster.DiscoveryAddr=%q, got %q", defaultClusterDiscoveryAddr, c.DiscoveryAddr)
	}
	if c.DiscoveryInterval != 5*time.Second ||
		c.HeartbeatInterval != 10*time.Second ||
		c.PeerTimeout != 30*time.Second ||
		c.ReconnectInterval != 3*time.Second ||
		c.RegistrationTimeout != 3*time.Second ||
		c.ReadTimeout != 10*time.Second ||
		c.WriteTimeout != 10*time.Second ||
		c.IdleTimeout != 120*time.Second {
		t.Fatalf("unexpected default cluster durations: %+v", c)
	}
}

func TestInitializeGARAClusterFullYAMLAndPeersTrimming(t *testing.T) {
	t.Setenv(envClusterToken, "")

	yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  node-id: "  node-west-1  "
  port: 12807
  advertise-addr: " 10.0.0.15:12807 "
  ws-path: " /__custom_ws "
  status-path: " /__custom_status "
  auth-token: " yaml-secret-token "
  peers:
    - " 10.0.0.16:12807 "
    - ""
    - "   "
    - "ws://10.0.0.17:12807/__custom_ws"
  discovery-enabled: true
  discovery-port: 12808
  discovery-addr: " 10.0.0.255 "
  discovery-interval: 2s
  heartbeat-interval: 4s
  peer-timeout: 12s
  reconnect-interval: 1s
  read-timeout: 6s
  write-timeout: 7s
  idle-timeout: 90s
`
	rti := runInitializeGARAWithYAML(t, yamlContent)
	c := rti.Config.Cluster

	if !c.Enabled {
		t.Fatalf("expected Cluster.Enabled=true")
	}
	if c.NodeID != "node-west-1" {
		t.Fatalf("expected trimmed NodeID=%q, got %q", "node-west-1", c.NodeID)
	}
	if c.Port != 12807 {
		t.Fatalf("expected Port=12807, got %d", c.Port)
	}
	if c.AdvertiseAddr != "10.0.0.15:12807" {
		t.Fatalf("expected trimmed AdvertiseAddr=%q, got %q", "10.0.0.15:12807", c.AdvertiseAddr)
	}
	if c.WSPath != "/__custom_ws" {
		t.Fatalf("expected trimmed WSPath=%q, got %q", "/__custom_ws", c.WSPath)
	}
	if c.StatusPath != "/__custom_status" {
		t.Fatalf("expected trimmed StatusPath=%q, got %q", "/__custom_status", c.StatusPath)
	}
	if c.AuthToken != "yaml-secret-token" {
		t.Fatalf("expected trimmed AuthToken=%q, got %q", "yaml-secret-token", c.AuthToken)
	}
	if len(c.Peers) != 2 || c.Peers[0] != "10.0.0.16:12807" || c.Peers[1] != "ws://10.0.0.17:12807/__custom_ws" {
		t.Fatalf("expected trimmed non-empty Peers, got %#v", c.Peers)
	}
	if !c.DiscoveryEnabled || c.DiscoveryPort != 12808 || c.DiscoveryAddr != "10.0.0.255" {
		t.Fatalf("unexpected discovery config: enabled=%v port=%d addr=%q", c.DiscoveryEnabled, c.DiscoveryPort, c.DiscoveryAddr)
	}
	if c.DiscoveryInterval != 2*time.Second ||
		c.HeartbeatInterval != 4*time.Second ||
		c.PeerTimeout != 12*time.Second ||
		c.ReconnectInterval != 1*time.Second ||
		c.ReadTimeout != 6*time.Second ||
		c.WriteTimeout != 7*time.Second ||
		c.IdleTimeout != 90*time.Second {
		t.Fatalf("unexpected parsed cluster durations: %+v", c)
	}
}

func TestInitializeGARAClusterTokenEnvOverridesYAML(t *testing.T) {
	yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  auth-token: "yaml-cluster-token"
`
	t.Run("env_overrides_yaml", func(t *testing.T) {
		t.Setenv(envClusterToken, "  env-cluster-token-override  ")
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if rti.Config.Cluster.AuthToken != "env-cluster-token-override" {
			t.Fatalf("expected %s to override YAML token, got %q", envClusterToken, rti.Config.Cluster.AuthToken)
		}
	})

	t.Run("whitespace_env_preserves_yaml", func(t *testing.T) {
		t.Setenv(envClusterToken, "   ")
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if rti.Config.Cluster.AuthToken != "yaml-cluster-token" {
			t.Fatalf("expected YAML token preserved when env is whitespace, got %q", rti.Config.Cluster.AuthToken)
		}
	})
}

func TestInitializeGARAClusterValidationPanics(t *testing.T) {
	tests := []struct {
		name string
		yaml string
	}{
		{
			name: "port_zero",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  port: 0
`,
		},
		{
			name: "port_above_65535",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  port: 70000
`,
		},
		{
			name: "port_collides_with_tunnel_internal_ws_port",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 11807
cluster:
  enabled: true
  port: 11807
`,
		},
		{
			name: "port_collides_with_active_http_port",
			yaml: `http:
  active: true
  port: 11807
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  port: 11807
`,
		},
		{
			name: "port_collides_with_active_https_port",
			yaml: `http:
  active: false
https:
  active: true
  port: 11807
  cert-file: "/tmp/cert.pem"
  key-file: "/tmp/key.pem"
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  port: 11807
`,
		},
		{
			name: "empty_ws_path",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  ws-path: ""
`,
		},
		{
			name: "slash_only_ws_path",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  ws-path: "/"
`,
		},
		{
			name: "empty_status_path",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  status-path: ""
`,
		},
		{
			name: "slash_only_status_path",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  status-path: "/"
`,
		},
		{
			name: "discovery_port_zero",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  discovery-enabled: true
  discovery-port: 0
`,
		},
		{
			name: "discovery_port_out_of_range",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  discovery-enabled: true
  discovery-port: 70000
`,
		},
		{
			name: "discovery_addr_empty",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  discovery-enabled: true
  discovery-addr: "   "
`,
		},
		{
			name: "discovery_interval_zero",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  discovery-enabled: true
  discovery-interval: 0s
`,
		},
		{
			name: "discovery_interval_negative",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  discovery-enabled: true
  discovery-interval: -2s
`,
		},
		{
			name: "heartbeat_interval_zero",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  heartbeat-interval: 0s
`,
		},
		{
			name: "peer_timeout_zero",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  peer-timeout: 0s
`,
		},
		{
			name: "peer_timeout_equal_to_heartbeat_interval",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  heartbeat-interval: 5s
  peer-timeout: 5s
`,
		},
		{
			name: "peer_timeout_less_than_heartbeat_interval",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  heartbeat-interval: 10s
  peer-timeout: 5s
`,
		},
		{
			name: "reconnect_interval_zero",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  reconnect-interval: 0s
`,
		},
		{
			name: "negative_read_timeout",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  read-timeout: -1s
`,
		},
		{
			name: "negative_write_timeout",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  write-timeout: -1s
`,
		},
		{
			name: "negative_idle_timeout",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  idle-timeout: -1s
`,
		},
		{
			name: "negative_registration_timeout",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  registration-timeout: -1s
`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected panic for invalid cluster config case %q", tc.name)
				}
			}()
			runInitializeGARAWithYAML(t, tc.yaml)
		})
	}
}

func TestInitializeGARAClusterValidationSkippedWhenDisabledOrInactive(t *testing.T) {
	t.Run("disabled_cluster_skips_validation", func(t *testing.T) {
		yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: false
  port: 0
  ws-path: ""
  heartbeat-interval: 0s
`
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if rti.Config.Cluster.Enabled {
			t.Fatalf("expected Cluster.Enabled=false")
		}
	})

	t.Run("discovery_disabled_skips_discovery_validation", func(t *testing.T) {
		yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  discovery-enabled: false
  discovery-port: 0
  discovery-addr: ""
  discovery-interval: 0s
`
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if !rti.Config.Cluster.Enabled || rti.Config.Cluster.DiscoveryEnabled {
			t.Fatalf("unexpected cluster flags: enabled=%v discovery=%v", rti.Config.Cluster.Enabled, rti.Config.Cluster.DiscoveryEnabled)
		}
	})

	t.Run("no_collision_with_inactive_http_or_https_port", func(t *testing.T) {
		yamlContent := `http:
  active: false
  port: 11807
https:
  active: false
  port: 11807
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  port: 11807
`
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if rti.Config.Cluster.Port != 11807 {
			t.Fatalf("expected Cluster.Port=11807, got %d", rti.Config.Cluster.Port)
		}
	})
}

func TestInitializeGARADispatchDefaultsWhenOmitted(t *testing.T) {
	yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
`
	rti := runInitializeGARAWithYAML(t, yamlContent)
	wantGroups := []DispatchGroupConfig{
		{Name: defaultDispatchGroup, Percent: 100},
	}
	if !reflect.DeepEqual(rti.Config.Dispatch.Groups, wantGroups) {
		t.Fatalf("expected default Dispatch.Groups=%+v, got %+v", wantGroups, rti.Config.Dispatch.Groups)
	}
	if len(rti.Config.Dispatch.Apps) != 0 {
		t.Fatalf("expected default Dispatch.Apps empty, got %+v", rti.Config.Dispatch.Apps)
	}
}

func TestInitializeGARADispatchFullYAMLAndTrimming(t *testing.T) {
	yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "  normal  "
      percent: 50
    - name: " high-cpu "
      percent: 25
    - name: "  long-running"
      count: 2
  apps:
    " analytics ": " high-cpu "
    "  reports  ": "long-running  "
    "billing": "normal"
`
	rti := runInitializeGARAWithYAML(t, yamlContent)

	wantGroups := []DispatchGroupConfig{
		{Name: "normal", Percent: 50},
		{Name: "high-cpu", Percent: 25},
		{Name: "long-running", Count: 2},
	}
	if !reflect.DeepEqual(rti.Config.Dispatch.Groups, wantGroups) {
		t.Fatalf("Dispatch.Groups = %+v, want %+v", rti.Config.Dispatch.Groups, wantGroups)
	}

	wantApps := map[string]string{
		"analytics": "high-cpu",
		"reports":   "long-running",
		"billing":   "normal",
	}
	if !reflect.DeepEqual(rti.Config.Dispatch.Apps, wantApps) {
		t.Fatalf("Dispatch.Apps = %+v, want %+v", rti.Config.Dispatch.Apps, wantApps)
	}
}

func TestInitializeGARADispatchValidationPanics(t *testing.T) {
	tests := []struct {
		name string
		yaml string
	}{
		{
			name: "explicit_empty_groups",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups: []
`,
		},
		{
			name: "missing_normal_group",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "high-cpu"
      percent: 50
`,
		},
		{
			name: "empty_group_name",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 100
    - name: ""
      percent: 25
`,
		},
		{
			name: "whitespace_only_group_name",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 100
    - name: "   "
      count: 1
`,
		},
		{
			name: "duplicate_group_name",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 50
    - name: "normal"
      percent: 50
`,
		},
		{
			name: "duplicate_group_name_after_trim",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 50
    - name: "high-cpu"
      percent: 25
    - name: "  high-cpu  "
      count: 1
`,
		},
		{
			name: "both_percent_and_count_specified",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 50
      count: 2
`,
		},
		{
			name: "neither_percent_nor_count_specified",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
`,
		},
		{
			name: "negative_percent",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: -5
`,
		},
		{
			name: "percent_above_100",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 105
`,
		},
		{
			name: "negative_count",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      count: -2
`,
		},
		{
			name: "empty_app_name",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 100
  apps:
    "   ": "normal"
`,
		},
		{
			name: "empty_app_group_name",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 100
  apps:
    "billing": "   "
`,
		},
		{
			name: "app_mapped_to_undefined_group",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 100
  apps:
    "analytics": "gpu-pool"
`,
		},
		{
			name: "duplicate_app_name_after_trim",
			yaml: `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
dispatch:
  groups:
    - name: "normal"
      percent: 100
  apps:
    "billing": "normal"
    " billing ": "normal"
`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("expected panic for invalid dispatch config case %q", tc.name)
				}
			}()
			runInitializeGARAWithYAML(t, tc.yaml)
		})
	}
}

func TestInitializeGARAClusterRegistrationTimeout(t *testing.T) {
	t.Run("default_is_3_seconds", func(t *testing.T) {
		yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
`
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if rti.Config.Cluster.RegistrationTimeout != 3*time.Second {
			t.Fatalf("expected default RegistrationTimeout=3s, got %v", rti.Config.Cluster.RegistrationTimeout)
		}
	})

	t.Run("custom_positive_duration_from_yaml", func(t *testing.T) {
		yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  registration-timeout: 7500ms
`
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if rti.Config.Cluster.RegistrationTimeout != 7500*time.Millisecond {
			t.Fatalf("expected RegistrationTimeout=7500ms, got %v", rti.Config.Cluster.RegistrationTimeout)
		}
	})

	t.Run("explicit_zero_duration_is_valid", func(t *testing.T) {
		yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: true
  registration-timeout: 0s
`
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if rti.Config.Cluster.RegistrationTimeout != 0 {
			t.Fatalf("expected RegistrationTimeout=0, got %v", rti.Config.Cluster.RegistrationTimeout)
		}
	})

	t.Run("negative_value_ignored_when_cluster_disabled", func(t *testing.T) {
		yamlContent := `http:
  active: true
  port: 8080
tunnel:
  internal-ws-port: 9090
cluster:
  enabled: false
  registration-timeout: -2s
`
		rti := runInitializeGARAWithYAML(t, yamlContent)
		if rti.Config.Cluster.Enabled {
			t.Fatalf("expected Cluster.Enabled=false")
		}
		if rti.Config.Cluster.RegistrationTimeout != -2*time.Second {
			t.Fatalf("expected raw parsed RegistrationTimeout=-2s when cluster disabled, got %v", rti.Config.Cluster.RegistrationTimeout)
		}
	})
}
