package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	envConfigFile      = "GARA_CONFIG"
	envGitHubToken     = "GITHUB_TOKEN"
	defaultMetricsPath = "/__metrics"
	defaultDeployPath  = "/__deploy"
)

func defaultGARAConfig() GARAConfig {
	return GARAConfig{
		HTTPS: HTTPSConfig{
			Active:         false,
			Port:           443,
			HeaderTimeout:  5 * time.Second,
			ReadTimeout:    15 * time.Second,
			WriteTimeout:   5 * time.Minute,
			IdleTimeout:    60 * time.Second,
			MetricsEnabled: false,
			MetricsPath:    defaultMetricsPath,
		},
		HTTP: HTTPConfig{
			Active:         true,
			Port:           80,
			HeaderTimeout:  5 * time.Second,
			ReadTimeout:    15 * time.Second,
			WriteTimeout:   5 * time.Minute,
			IdleTimeout:    60 * time.Second,
			MetricsEnabled: false,
			MetricsPath:    defaultMetricsPath,
		},
		Tunnel: TunnelConfig{
			InternalWSPort: 11806,
			ReadTimeout:    10 * time.Second,
			WriteTimeout:   10 * time.Second,
			IdleTimeout:    120 * time.Second,
		},
		Deploy: DeployConfig{
			Path: defaultDeployPath,
		},
	}
}

func loadGARAConfig( asConfigFile string, acConfig *GARAConfig ) error {
	laData, err := os.ReadFile( asConfigFile )
	if err != nil {
		return fmt.Errorf( "reading config file %q: %w", asConfigFile, err )
	}

	if err := yaml.Unmarshal( laData, acConfig ); err != nil {
		return fmt.Errorf( "parsing YAML config file %q: %w", asConfigFile, err )
	}

	return nil
}

func InitializeGARA() *RTI {
	lcConfig := defaultGARAConfig()

	lsConfigFile := flag.String( "config", "", fmt.Sprintf( "file name to YAML configuration file (overrides %s environment variable)", envConfigFile ) )
	flag.Parse()

	lsConfigPath := strings.TrimSpace( *lsConfigFile )

	if lsConfigPath == "" {
		lsConfigPath = strings.TrimSpace( os.Getenv( envConfigFile ) )
	}

	if lsConfigPath == "" {
		panic( fmt.Sprintf( "Config file is required: specify -config <path> or set %s", envConfigFile ) )
	}

	if err := loadGARAConfig( lsConfigPath, &lcConfig ); err != nil {
		panic( err.Error() )
	}

	lcConfig.GitHub.Token = strings.TrimSpace( lcConfig.GitHub.Token )
	if lsEnvToken := strings.TrimSpace( os.Getenv( envGitHubToken ) ); lsEnvToken != "" {
		lcConfig.GitHub.Token = lsEnvToken
	}
	lcConfig.GitHub.APIBaseURL = strings.TrimSpace( lcConfig.GitHub.APIBaseURL )
	lcConfig.Deploy.AppsPath = strings.TrimSpace( lcConfig.Deploy.AppsPath )
	lcConfig.Deploy.Path = strings.TrimSpace( lcConfig.Deploy.Path )

	if lcConfig.Deploy.AppsPath != "" && strings.Trim( lcConfig.Deploy.Path, "/" ) == "" {
		panic( "Deploy apps-path is configured but deploy.path is empty" )
	}

	if lcConfig.HTTP.Active {
		if lcConfig.HTTP.Port < 1 || lcConfig.HTTP.Port > 65535 {
			panic( "Invalid HTTP server port: " + fmt.Sprint( lcConfig.HTTP.Port ) )
		}
		if lcConfig.HTTP.MetricsEnabled && strings.Trim( strings.TrimSpace( lcConfig.HTTP.MetricsPath ), "/" ) == "" {
			panic( "HTTP metrics are enabled but metrics-path is empty" )
		}
	}

	if lcConfig.HTTPS.Active {
		if lcConfig.HTTPS.Port < 1 || lcConfig.HTTPS.Port > 65535 {
			panic( "Invalid HTTPS server port: " + fmt.Sprint( lcConfig.HTTPS.Port ) )
		}
		if lcConfig.HTTPS.CertFile == "" || lcConfig.HTTPS.KeyFile == "" {
			panic( "HTTPS server is active but cert-file or key-file is empty" )
		}
		if lcConfig.HTTPS.MetricsEnabled && strings.Trim( strings.TrimSpace( lcConfig.HTTPS.MetricsPath ), "/" ) == "" {
			panic( "HTTPS metrics are enabled but metrics-path is empty" )
		}
	}

	if lcConfig.Tunnel.InternalWSPort < 1 || lcConfig.Tunnel.InternalWSPort > 65535 {
		panic( "Invalid internal WebSocket port: " + fmt.Sprint( lcConfig.Tunnel.InternalWSPort ) )
	}

	if lcConfig.HTTPS.HeaderTimeout < 0 || lcConfig.HTTPS.ReadTimeout < 0 || lcConfig.HTTPS.WriteTimeout < 0 || lcConfig.HTTPS.IdleTimeout < 0 {
		panic( "Invalid HTTPS timeout configuration: timeouts must be non-negative" )
	}

	if lcConfig.HTTP.HeaderTimeout < 0 || lcConfig.HTTP.ReadTimeout < 0 || lcConfig.HTTP.WriteTimeout < 0 || lcConfig.HTTP.IdleTimeout < 0 {
		panic( "Invalid HTTP timeout configuration: timeouts must be non-negative" )
	}

	if lcConfig.Tunnel.ReadTimeout < 0 || lcConfig.Tunnel.WriteTimeout < 0 || lcConfig.Tunnel.IdleTimeout < 0 {
		panic( "Invalid tunnel timeout configuration: timeouts must be non-negative" )
	}

	lcRTI := &RTI{
		Config:            lcConfig,
		// ServerCertificate: lcConfig.HTTPS.CertFile,
		// ServerPrivateKey:  lcConfig.HTTPS.KeyFile,
		// StartHTTPServer:   lcConfig.HTTP.Active,
		// StartHTTPSServer:  lcConfig.HTTPS.Active,
		// HTTPServerPort:    lcConfig.HTTP.Port,
		// HTTPSServerPort:   lcConfig.HTTPS.Port,
		// InternalWSPort:    lcConfig.Tunnel.InternalWSPort,
	}

	return lcRTI
}