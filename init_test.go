package main

import (
	"flag"
	"os"
	"path/filepath"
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
