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
	envConfigFile               = "GARA_CONFIG"
	envGitHubToken              = "GITHUB_TOKEN"
	envClusterToken             = "GARA_CLUSTER_TOKEN"
	defaultMetricsPath          = "/__metrics"
	defaultDeployPath           = "/__deploy"
	defaultClusterPort          = 11807
	defaultClusterWSPath        = "/__cluster/ws"
	defaultClusterStatusPath    = "/__cluster"
	defaultClusterDiscoveryPort = 11808
	defaultClusterDiscoveryAddr = "255.255.255.255"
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
		Cluster: ClusterConfig{
			Enabled:           false,
			Port:              defaultClusterPort,
			WSPath:            defaultClusterWSPath,
			StatusPath:        defaultClusterStatusPath,
			DiscoveryEnabled:  true,
			DiscoveryPort:     defaultClusterDiscoveryPort,
			DiscoveryAddr:     defaultClusterDiscoveryAddr,
			DiscoveryInterval: 5 * time.Second,
			HeartbeatInterval: 10 * time.Second,
			PeerTimeout:         30 * time.Second,
			ReconnectInterval:   3 * time.Second,
			RegistrationTimeout: 3 * time.Second,
			ReadTimeout:         10 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       120 * time.Second,
		},
		Dispatch: defaultDispatchConfig(),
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

	lcConfig.Cluster.NodeID = strings.TrimSpace( lcConfig.Cluster.NodeID )
	lcConfig.Cluster.AdvertiseAddr = strings.TrimSpace( lcConfig.Cluster.AdvertiseAddr )
	lcConfig.Cluster.WSPath = strings.TrimSpace( lcConfig.Cluster.WSPath )
	lcConfig.Cluster.StatusPath = strings.TrimSpace( lcConfig.Cluster.StatusPath )
	lcConfig.Cluster.AuthToken = strings.TrimSpace( lcConfig.Cluster.AuthToken )
	if lsClusterToken := strings.TrimSpace( os.Getenv( envClusterToken ) ); lsClusterToken != "" {
		lcConfig.Cluster.AuthToken = lsClusterToken
	}
	lcConfig.Cluster.DiscoveryAddr = strings.TrimSpace( lcConfig.Cluster.DiscoveryAddr )
	if len( lcConfig.Cluster.Peers ) > 0 {
		laPeers := make( []string, 0, len( lcConfig.Cluster.Peers ) )
		for _, lsPeer := range lcConfig.Cluster.Peers {
			if lsTrimmed := strings.TrimSpace( lsPeer ); lsTrimmed != "" {
				laPeers = append( laPeers, lsTrimmed )
			}
		}
		lcConfig.Cluster.Peers = laPeers
	}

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

	if lcConfig.Cluster.Enabled {
		if lcConfig.Cluster.Port < 1 || lcConfig.Cluster.Port > 65535 {
			panic( "Invalid cluster server port: " + fmt.Sprint( lcConfig.Cluster.Port ) )
		}
		if lcConfig.Cluster.Port == lcConfig.Tunnel.InternalWSPort {
			panic( "Invalid cluster server port: collides with tunnel.internal-ws-port" )
		}
		if lcConfig.HTTP.Active && lcConfig.Cluster.Port == lcConfig.HTTP.Port {
			panic( "Invalid cluster server port: collides with http.port" )
		}
		if lcConfig.HTTPS.Active && lcConfig.Cluster.Port == lcConfig.HTTPS.Port {
			panic( "Invalid cluster server port: collides with https.port" )
		}
		if strings.Trim( lcConfig.Cluster.WSPath, "/" ) == "" {
			panic( "Cluster is enabled but cluster.ws-path is empty" )
		}
		if strings.Trim( lcConfig.Cluster.StatusPath, "/" ) == "" {
			panic( "Cluster is enabled but cluster.status-path is empty" )
		}
		if lcConfig.Cluster.DiscoveryEnabled {
			if lcConfig.Cluster.DiscoveryPort < 1 || lcConfig.Cluster.DiscoveryPort > 65535 {
				panic( "Invalid cluster discovery port: " + fmt.Sprint( lcConfig.Cluster.DiscoveryPort ) )
			}
			if lcConfig.Cluster.DiscoveryAddr == "" {
				panic( "Cluster discovery is enabled but cluster.discovery-addr is empty" )
			}
			if lcConfig.Cluster.DiscoveryInterval <= 0 {
				panic( "Invalid cluster discovery-interval: must be positive" )
			}
		}
		if lcConfig.Cluster.HeartbeatInterval <= 0 {
			panic( "Invalid cluster heartbeat-interval: must be positive" )
		}
		if lcConfig.Cluster.PeerTimeout <= 0 {
			panic( "Invalid cluster peer-timeout: must be positive" )
		}
		if lcConfig.Cluster.PeerTimeout <= lcConfig.Cluster.HeartbeatInterval {
			panic( "Invalid cluster peer-timeout: must be greater than heartbeat-interval" )
		}
		if lcConfig.Cluster.ReconnectInterval <= 0 {
			panic( "Invalid cluster reconnect-interval: must be positive" )
		}
		if lcConfig.Cluster.RegistrationTimeout < 0 {
			panic( "Invalid cluster registration-timeout: must be non-negative" )
		}
		if lcConfig.Cluster.ReadTimeout < 0 || lcConfig.Cluster.WriteTimeout < 0 || lcConfig.Cluster.IdleTimeout < 0 {
			panic( "Invalid cluster timeout configuration: timeouts must be non-negative" )
		}
	}

	if len( lcConfig.Dispatch.Groups ) == 0 {
		panic( "dispatch.groups must not be empty and must include a \"normal\" group" )
	}
	lcNormDispatch, err := ValidateAndNormalizeDispatchConfig( lcConfig.Dispatch )
	if err != nil {
		panic( "Invalid dispatch configuration: " + err.Error() )
	}
	lcConfig.Dispatch = lcNormDispatch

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