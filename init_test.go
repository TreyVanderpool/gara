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

	if !rti.StartHTTPSServer || rti.HTTPSServerPort != 8443 {
		t.Fatalf("unexpected HTTPS RTI fields: active=%v port=%d", rti.StartHTTPSServer, rti.HTTPSServerPort)
	}
	if rti.ServerCertificate != "/data/certs/fullchain.pem" || rti.ServerPrivateKey != "/data/certs/privkey.pem" {
		t.Fatalf("unexpected cert/key: cert=%q key=%q", rti.ServerCertificate, rti.ServerPrivateKey)
	}
	if !rti.StartHTTPServer || rti.HTTPServerPort != 8080 {
		t.Fatalf("unexpected HTTP RTI fields: active=%v port=%d", rti.StartHTTPServer, rti.HTTPServerPort)
	}
	if rti.InternalWSPort != 9090 {
		t.Fatalf("unexpected InternalWSPort: %d", rti.InternalWSPort)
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

	if rti.StartHTTPSServer {
		t.Fatalf("expected StartHTTPSServer=false")
	}
	if !rti.StartHTTPServer || rti.HTTPServerPort != 8081 {
		t.Fatalf("unexpected HTTP config: active=%v port=%d", rti.StartHTTPServer, rti.HTTPServerPort)
	}
	if rti.InternalWSPort != 9091 {
		t.Fatalf("expected InternalWSPort=9091, got %d", rti.InternalWSPort)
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

	if rti.HTTPServerPort != 8082 || rti.InternalWSPort != 9092 {
		t.Fatalf("expected flag config ports (8082, 9092), got (%d, %d)", rti.HTTPServerPort, rti.InternalWSPort)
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
