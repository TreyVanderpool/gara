package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

const (
	pendingShardCount = 32
	defaultMaxInFlight  = 512
	maxRequestBody    = 10 << 20 // 10 MiB buffered request body cap
)

var (
	gcRTI					*RTI
	ErrTooManyInFlight = errors.New( "application in-flight request limit reached" )
)


func main() {
	gcRTI = InitializeGARA()
	lcWaitGroup := &sync.WaitGroup{}
	lcErrorChannel := make( chan error, 4 )
	var primaryHTTPS *http.Server
	var primaryHTTP *http.Server
	var clusterMgr *ClusterManager

	reg := NewTunnelStart( 512, map[string]int{
		"billing": 256,
		"search":  1024,
	} )

	dispatchProvider, err := NewStaticDispatchProvider( gcRTI.Config.Dispatch )
	if err != nil {
		log.Fatalf( "failed to initialize dispatch config provider: %v", err )
	}
	reg.SetDispatchProvider( dispatchProvider )

	// Start the internal WebSocket server first.
	// Make sure it's up and running before accepting any HTTP requests that need
	// to be tunneled to the internal WebSocket workers.
	internalWS, err := startInternalWSServer( reg, lcWaitGroup, lcErrorChannel )

	if err != nil {
		log.Fatalf( "failed to start internal WS server: %v", err )
	}

	var deployMgr *DeployManager
	if gcRTI.Config.Deploy.AppsPath != "" {
		deployMgr = NewDeployManager( gcRTI.Config )
		deployMgr.SetDispatchProvider( dispatchProvider )
		deployMgr.SetTunnelStart( reg )
	}

	if gcRTI.Config.Cluster.Enabled {
		clusterMgr = NewClusterManager( gcRTI.Config.Cluster )
		clusterMgr.SetDispatchProvider( dispatchProvider )
		clusterMgr.SetTunnelStart( reg )
		clusterMgr.SetErrorChannel( lcErrorChannel )
		if err := clusterMgr.Start(); err != nil {
			log.Fatalf( "failed to start cluster manager: %v", err )
		}
		reg.SetClusterManager( clusterMgr )

		regCtx, regCancel := context.WithTimeout( context.Background(), gcRTI.Config.Cluster.RegistrationTimeout )
		assignedGroups := bootstrapClusterApps( regCtx, clusterMgr, deployMgr )
		regCancel()
		log.Printf( "cluster registration complete: node_id=%s coordinator=%s dispatch_groups=%v",
			clusterMgr.NodeID(), clusterMgr.CoordinatorID(), assignedGroups )
	} else if deployMgr != nil {
		// Single-node mode: start all previously deployed applications.
		deployMgr.StartDeployedApps()
	}

	if gcRTI.Config.HTTPS.Active {
		primaryHTTPS = startHTTPSServer( reg, deployMgr, clusterMgr, lcWaitGroup, lcErrorChannel )
	}

	if gcRTI.Config.HTTP.Active {
		primaryHTTP = startHTTPServer( reg, deployMgr, clusterMgr, lcWaitGroup, lcErrorChannel )
	}

	if clusterMgr != nil {
		clusterMgr.SetAvailability(
			gcRTI.Config.HTTP.Active,
			gcRTI.Config.HTTP.Port,
			gcRTI.Config.HTTPS.Active,
			gcRTI.Config.HTTPS.Port,
			"available",
		)
	}

	waitForShutdown( primaryHTTPS, primaryHTTP, internalWS, clusterMgr, deployMgr, lcWaitGroup, lcErrorChannel )
}

//-------------------------------------------------------------------
// Function: bootstrapClusterApps
//-------------------------------------------------------------------
func bootstrapClusterApps( ctx context.Context, clusterMgr *ClusterManager, deployMgr *DeployManager ) []string {
	if clusterMgr == nil {
		if deployMgr != nil {
			deployMgr.StartDeployedApps()
		}
		return nil
	}

	assignedGroups := clusterMgr.WaitForInitialAssignment( ctx )

	if deployMgr != nil {
		clusterMgr.SetOnDispatchGroupsChanged( func( groups []string ) {
			deployMgr.ReconcileAppsForGroups( context.Background(), groups )
		} )
		assignedGroups = clusterMgr.SelfDispatchGroups()
		deployMgr.ReconcileAppsForGroups( context.Background(), assignedGroups )
	} else {
		assignedGroups = clusterMgr.SelfDispatchGroups()
	}

	return assignedGroups
}

//-------------------------------------------------------------------
// Function: normalizeMetricsPath
//-------------------------------------------------------------------
func normalizeMetricsPath( asMetricsPath string ) string {
	lsPath := strings.TrimPrefix( strings.TrimSpace( asMetricsPath ), "/" )
	if lsPath == "" {
		lsPath = strings.TrimPrefix( defaultMetricsPath, "/" )
	}
	return lsPath
}

//-------------------------------------------------------------------
// Function: newPrimaryMux
//-------------------------------------------------------------------
func newPrimaryMux( acTunnel *TunnelStart, asHealthPath string, abMetricsEnabled bool, asMetricsPath string, acDeployMgr *DeployManager, asDeployPath string ) *http.ServeMux {
	return newPrimaryMuxWithCluster( acTunnel, asHealthPath, abMetricsEnabled, asMetricsPath, acDeployMgr, asDeployPath, nil, "" )
}

//-------------------------------------------------------------------
// Function: newPrimaryMuxWithCluster
//-------------------------------------------------------------------
func newPrimaryMuxWithCluster( acTunnel *TunnelStart, asHealthPath string, abMetricsEnabled bool, asMetricsPath string, acDeployMgr *DeployManager, asDeployPath string, acClusterMgr *ClusterManager, asClusterStatusPath string ) *http.ServeMux {
	primaryMux := http.NewServeMux()
	if lsHealthPath := strings.TrimPrefix( strings.TrimSpace( asHealthPath ), "/" ); lsHealthPath != "" {
		primaryMux.HandleFunc( fmt.Sprintf( "GET /%s", lsHealthPath ), func(w http.ResponseWriter, r *http.Request ) {
			w.Header().Set( "Content-Type", "application/json" )
			w.WriteHeader( http.StatusOK )
			_ = json.NewEncoder(w).Encode( map[string]string{ "status": "ok" } )
		})
	}
	if abMetricsEnabled {
		lsMetricsPath := normalizeMetricsPath( asMetricsPath )
		primaryMux.HandleFunc( fmt.Sprintf( "GET /%s", lsMetricsPath ), metricsHandler( acTunnel ) )
	}
	if acDeployMgr != nil && acDeployMgr.appsPath != "" {
		lsDeployPath := normalizeDeployPath( asDeployPath )
		handler := deployHandler( acDeployMgr )
		primaryMux.HandleFunc( fmt.Sprintf( "GET /%s", lsDeployPath ), handler )
		primaryMux.HandleFunc( fmt.Sprintf( "POST /%s", lsDeployPath ), handler )
	}
	if acClusterMgr != nil {
		lsClusterStatusPath := normalizeClusterStatusPath( asClusterStatusPath )
		primaryMux.HandleFunc( fmt.Sprintf( "GET /%s", lsClusterStatusPath ), clusterStatusHandler( acClusterMgr ) )
	}
	primaryMux.HandleFunc( "/", primaryPassThroughHandler( acTunnel ) )
	return primaryMux
}

//-------------------------------------------------------------------
// Function: startHTTPSServer
//-------------------------------------------------------------------
func startHTTPSServer( acTunnel *TunnelStart, acDeployMgr *DeployManager, acClusterMgr *ClusterManager, acWaitGroup *sync.WaitGroup, acErrorChannel chan error ) ( *http.Server ) {
	primaryMux := newPrimaryMuxWithCluster( acTunnel, gcRTI.Config.HTTPS.HealthPath, gcRTI.Config.HTTPS.MetricsEnabled, gcRTI.Config.HTTPS.MetricsPath, acDeployMgr, gcRTI.Config.Deploy.Path, acClusterMgr, gcRTI.Config.Cluster.StatusPath )

	primaryHTTPS := &http.Server{
		Addr:              fmt.Sprintf(":%d", gcRTI.Config.HTTPS.Port),
		Handler:           primaryMux,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12},
		ReadHeaderTimeout: gcRTI.Config.HTTPS.HeaderTimeout,
		ReadTimeout:       gcRTI.Config.HTTPS.ReadTimeout,
		// Keep WriteTimeout high or 0 for long-lived streamed responses.
		WriteTimeout: 		 gcRTI.Config.HTTPS.WriteTimeout,
		IdleTimeout:  		 gcRTI.Config.HTTPS.IdleTimeout,
	}

	acWaitGroup.Add( 1 )

	go func() {
		defer acWaitGroup.Done()
		log.Printf("Primary HTTPS server listening on https://localhost%s (no WS)", primaryHTTPS.Addr)
		if gcRTI.Config.HTTPS.MetricsEnabled {
			log.Printf("HTTPS metrics endpoint enabled at https://localhost%s/%s", primaryHTTPS.Addr, normalizeMetricsPath( gcRTI.Config.HTTPS.MetricsPath ))
		}
		if acDeployMgr != nil && acDeployMgr.appsPath != "" {
			log.Printf("HTTPS deploy endpoint enabled at https://localhost%s/%s", primaryHTTPS.Addr, normalizeDeployPath( gcRTI.Config.Deploy.Path ))
		}
		if acClusterMgr != nil {
			log.Printf("HTTPS cluster status endpoint enabled at https://localhost%s/%s", primaryHTTPS.Addr, normalizeClusterStatusPath( gcRTI.Config.Cluster.StatusPath ))
		}
		if err := primaryHTTPS.ListenAndServeTLS( gcRTI.Config.HTTPS.CertFile, gcRTI.Config.HTTPS.KeyFile ); err != nil && ! errors.Is(err, http.ErrServerClosed) {
			acErrorChannel <- err
		}
	}()

	return primaryHTTPS
}

//-------------------------------------------------------------------
// Function: startHTTPServer
//-------------------------------------------------------------------
func startHTTPServer( acTunnel *TunnelStart, acDeployMgr *DeployManager, acClusterMgr *ClusterManager, acWaitGroup *sync.WaitGroup, acErrorChannel chan error ) ( *http.Server ) {
	primaryMux := newPrimaryMuxWithCluster( acTunnel, gcRTI.Config.HTTP.HealthPath, gcRTI.Config.HTTP.MetricsEnabled, gcRTI.Config.HTTP.MetricsPath, acDeployMgr, gcRTI.Config.Deploy.Path, acClusterMgr, gcRTI.Config.Cluster.StatusPath )

	primaryHTTP := &http.Server{
		Addr:              fmt.Sprintf( ":%d", gcRTI.Config.HTTP.Port ),
		Handler:           primaryMux,
		ReadHeaderTimeout: gcRTI.Config.HTTP.HeaderTimeout,
		ReadTimeout:       gcRTI.Config.HTTP.ReadTimeout,
		WriteTimeout:      gcRTI.Config.HTTP.WriteTimeout,
		IdleTimeout:       gcRTI.Config.HTTP.IdleTimeout,
	}

	acWaitGroup.Add( 1 )

	go func() {
		defer acWaitGroup.Done()
		log.Printf( "Primary HTTP server listening on http://localhost%s (no WS)", primaryHTTP.Addr )
		if gcRTI.Config.HTTP.MetricsEnabled {
			log.Printf( "HTTP metrics endpoint enabled at http://localhost%s/%s", primaryHTTP.Addr, normalizeMetricsPath( gcRTI.Config.HTTP.MetricsPath ) )
		}
		if acDeployMgr != nil && acDeployMgr.appsPath != "" {
			log.Printf( "HTTP deploy endpoint enabled at http://localhost%s/%s", primaryHTTP.Addr, normalizeDeployPath( gcRTI.Config.Deploy.Path ) )
		}
		if acClusterMgr != nil {
			log.Printf( "HTTP cluster status endpoint enabled at http://localhost%s/%s", primaryHTTP.Addr, normalizeClusterStatusPath( gcRTI.Config.Cluster.StatusPath ) )
		}
		if err := primaryHTTP.ListenAndServe(); err != nil && !errors.Is( err, http.ErrServerClosed ) {
			acErrorChannel <- err
		}
	}()

	return primaryHTTP
}

//-------------------------------------------------------------------
// Function: startInternalWSServer
//-------------------------------------------------------------------
func startInternalWSServer( acTunnel *TunnelStart, acWaitGroup *sync.WaitGroup, acErrorChannel chan error ) ( *http.Server, error ) {
	lcInternalWSMux := http.NewServeMux()
	lcInternalWSMux.HandleFunc( fmt.Sprintf( "GET /%s", strings.TrimPrefix( gcRTI.Config.Tunnel.StartPath, "/" ) ), startHandler( acTunnel ) )

	lcWSServer := &http.Server{
		Addr:              fmt.Sprintf( ":%d", gcRTI.Config.Tunnel.InternalWSPort ),
		Handler:           lcInternalWSMux,
		ReadHeaderTimeout: gcRTI.Config.Tunnel.ReadTimeout,
		ReadTimeout:       gcRTI.Config.Tunnel.ReadTimeout,
		IdleTimeout:       gcRTI.Config.Tunnel.IdleTimeout,
	}

	lcListener, err := net.Listen( "tcp", lcWSServer.Addr )

	if err != nil {
		return nil, fmt.Errorf( "failed to listen on %s: %w", lcWSServer.Addr, err )
	}

	lcReady := make( chan struct{} )
	acWaitGroup.Add( 1 )

	go func() {
		defer acWaitGroup.Done()
		log.Printf( "Internal WS start server listening on ws://localhost%s/%s",
			lcWSServer.Addr, strings.TrimPrefix( gcRTI.Config.Tunnel.StartPath, "/" ) )
		close( lcReady )
		if err := lcWSServer.Serve( lcListener ); err != nil && !errors.Is( err, http.ErrServerClosed ) {
			acErrorChannel <- err
		}
	}()

	<-lcReady

	return lcWSServer, nil
}

//-------------------------------------------------------------------
// Function: waitForShutdown
//-------------------------------------------------------------------
func waitForShutdown( acHTTPSServer, acHTTPServer, acWSServer *http.Server, acClusterMgr *ClusterManager, acDeployMgr *DeployManager, acWaitGroup *sync.WaitGroup, acErrorChannel chan error ) {
	lcMainContext, lcCancelFunc := signal.NotifyContext( context.Background(), os.Interrupt, syscall.SIGTERM )
	defer lcCancelFunc()

	// Wait for all servers to exit, then close the error channel.
	go func() {
		acWaitGroup.Wait()
		close( acErrorChannel )
	}()

	select {
		case err := <-acErrorChannel:
			if err != nil {
				log.Fatalf( "server error: %v", err )
			}
		case <-lcMainContext.Done():
			log.Println( "shutting down all servers..." )
			shutdownCtx, cancel := context.WithTimeout( context.Background(), 10*time.Second )
			defer cancel()

			if acClusterMgr != nil {
				if err := acClusterMgr.Shutdown( shutdownCtx ); err != nil {
					log.Printf( "cluster manager shutdown error: %v", err )
				}
			}
			if acHTTPSServer != nil { acHTTPSServer.Shutdown( shutdownCtx ) }
			if acHTTPServer != nil { acHTTPServer.Shutdown( shutdownCtx ) }
			if acDeployMgr != nil {
				if err := acDeployMgr.Shutdown( shutdownCtx ); err != nil {
					log.Printf( "deploy manager shutdown error: %v", err )
				}
			}
			if acWSServer != nil { acWSServer.Shutdown( shutdownCtx ) }
			log.Println( "all servers stopped cleanly" )
	}
}

//-------------------------------------------------------------------
// Function: sendRequest
//-------------------------------------------------------------------
func (w *WSWorkerConn) sendRequest(meta TunnelRequestMeta, body []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()

	meta.HasBody = len(body) > 0
	_ = w.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err := w.conn.WriteJSON(meta); err != nil {
		return err
	}

	if len(body) > 0 {
		_ = w.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if err := w.conn.WriteMessage(websocket.BinaryMessage, body); err != nil {
			return err
		}
	}
	return nil
}

//-------------------------------------------------------------------
// Function: close
//-------------------------------------------------------------------
func (w *WSWorkerConn) close() {
	if w == nil {
		return
	}
	w.closeOnce.Do(func() {
		if w.conn == nil {
			return
		}
		w.writeMu.Lock()
		_ = w.conn.SetWriteDeadline(time.Now().Add(time.Second))
		_ = w.conn.WriteMessage(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "application stopped"),
		)
		w.writeMu.Unlock()
		_ = w.conn.Close()
	})
}

type pendingShard struct {
	mu      sync.Mutex
	entries map[string]*PendingStream
	// lastChunkID tracks the most recent stream ID expecting a paired binary chunk frame.
	lastChunkID string
}

type appState struct {
	appName           string
	appID             string
	startedAt         time.Time
	workers           []*WSWorkerConn
	rrIndex           int
	sem               chan struct{}
	totalRequests     atomic.Int64
	completedRequests atomic.Int64
	failedRequests    atomic.Int64
	rejectedRequests  atomic.Int64
}

// TunnelStart manages active WebSocket connections, per-app concurrency limits,
// and a sharded map of active streaming responses.
type TunnelStart struct {
	mu               sync.RWMutex
	apps             map[string]*appState
	defaultLimit     int
	appLimits        map[string]int
	startedAt        time.Time
	clusterMgr       *ClusterManager
	dispatchProvider DispatchConfigProvider

	totalRequests     atomic.Int64
	completedRequests atomic.Int64
	failedRequests    atomic.Int64
	rejectedRequests  atomic.Int64

	shards [pendingShardCount]pendingShard
}

//-------------------------------------------------------------------
// Function: SetClusterManager
//-------------------------------------------------------------------
func (r *TunnelStart) SetClusterManager(cm *ClusterManager) {
	r.mu.Lock()
	r.clusterMgr = cm
	r.mu.Unlock()
}

//-------------------------------------------------------------------
// Function: getClusterManager
//-------------------------------------------------------------------
func (r *TunnelStart) getClusterManager() *ClusterManager {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.clusterMgr
}

//-------------------------------------------------------------------
// Function: SetDispatchProvider
//-------------------------------------------------------------------
func (r *TunnelStart) SetDispatchProvider(p DispatchConfigProvider) {
	r.mu.Lock()
	r.dispatchProvider = p
	r.mu.Unlock()
}

//-------------------------------------------------------------------
// Function: ResolveAppGroup
//-------------------------------------------------------------------
func (r *TunnelStart) ResolveAppGroup(appName string) string {
	r.mu.RLock()
	provider := r.dispatchProvider
	clusterMgr := r.clusterMgr
	r.mu.RUnlock()

	if provider != nil {
		return provider.AppGroup(appName)
	}
	if clusterMgr != nil {
		return clusterMgr.ResolveAppGroup(appName)
	}
	return defaultDispatchGroup
}

//-------------------------------------------------------------------
// Function: NewTunnelStart
//-------------------------------------------------------------------
func NewTunnelStart(defaultLimit int, perAppLimits map[string]int) *TunnelStart {
	if defaultLimit <= 0 {
		defaultLimit = defaultMaxInFlight
	}
	copiedLimits := make(map[string]int, len(perAppLimits))
	for k, v := range perAppLimits {
		if v > 0 {
			copiedLimits[k] = v
		}
	}

	reg := &TunnelStart{
		apps:         make(map[string]*appState),
		defaultLimit: defaultLimit,
		appLimits:    copiedLimits,
		startedAt:    time.Now().UTC(),
	}
	for i := range reg.shards {
		reg.shards[i].entries = make(map[string]*PendingStream)
	}
	return reg
}

//-------------------------------------------------------------------
// Function: shardFor
//-------------------------------------------------------------------
func (r *TunnelStart) shardFor(reqID string) *pendingShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(reqID))
	idx := binary.BigEndian.Uint32(h.Sum(nil)) % pendingShardCount
	return &r.shards[idx]
}

//-------------------------------------------------------------------
// Function: getOrCreateAppLocked
//-------------------------------------------------------------------
func (r *TunnelStart) getOrCreateAppLocked(appKey string) *appState {
	st, ok := r.apps[appKey]
	if ok {
		return st
	}
	baseName, appID, hasID := strings.Cut(appKey, ":")
	limit := r.defaultLimit
	if custom, exists := r.appLimits[appKey]; exists && custom > 0 {
		limit = custom
	} else if hasID {
		if custom, exists := r.appLimits[baseName]; exists && custom > 0 {
			limit = custom
		}
	}
	st = &appState{
		appName:   baseName,
		appID:     appID,
		startedAt: time.Now().UTC(),
		sem:       make(chan struct{}, limit),
	}
	r.apps[appKey] = st
	return st
}

//-------------------------------------------------------------------
// Function: start
//-------------------------------------------------------------------
func (r *TunnelStart) start(appKey string, appID string, conn *websocket.Conn) *WSWorkerConn {
	remoteAddr := ""
	if conn != nil && conn.RemoteAddr() != nil {
		remoteAddr = conn.RemoteAddr().String()
	}
	w := &WSWorkerConn{
		conn:        conn,
		appID:       appID,
		remoteAddr:  remoteAddr,
		connectedAt: time.Now().UTC(),
	}
	r.mu.Lock()
	st := r.getOrCreateAppLocked(appKey)
	st.workers = append(st.workers, w)
	r.mu.Unlock()
	log.Printf("started internal websocket for app=%q (remote=%s)", appKey, remoteAddr)
	return w
}

//-------------------------------------------------------------------
// Function: stop
//-------------------------------------------------------------------
func (r *TunnelStart) stop(appKey string, target *WSWorkerConn) {
	r.mu.Lock()
	st, ok := r.apps[appKey]
	if ok {
		filtered := st.workers[:0]
		for _, item := range st.workers {
			if item != target {
				filtered = append(filtered, item)
			}
		}
		st.workers = filtered
		if len(st.workers) == 0 {
			st.rrIndex = 0
			if len(st.sem) == 0 {
				delete(r.apps, appKey)
			}
		}
	}
	r.mu.Unlock()
	target.close()
	log.Printf("started internal websocket for app=%q", appKey)
}

//-------------------------------------------------------------------
// Function: DisconnectApp
//-------------------------------------------------------------------
func (r *TunnelStart) DisconnectApp(appName string) int {
	appName = strings.TrimSpace(appName)
	if r == nil || appName == "" {
		return 0
	}

	var workersToClose []*WSWorkerConn

	r.mu.Lock()
	for appKey, st := range r.apps {
		if st.appName != appName {
			continue
		}
		if len(st.workers) > 0 {
			workersToClose = append(workersToClose, st.workers...)
			st.workers = nil
			st.rrIndex = 0
		}
		if len(st.sem) == 0 {
			delete(r.apps, appKey)
		}
	}
	r.mu.Unlock()

	for _, w := range workersToClose {
		w.close()
	}

	if len(workersToClose) > 0 {
		log.Printf("disconnected %d internal websocket worker(s) for app=%q", len(workersToClose), appName)
	}
	return len(workersToClose)
}

//-------------------------------------------------------------------
// Function: cleanupIdleApp
//-------------------------------------------------------------------
func (r *TunnelStart) cleanupIdleApp(appKey string, st *appState) {
	r.mu.Lock()
	if cur, ok := r.apps[appKey]; ok && cur == st && len(st.workers) == 0 && len(st.sem) == 0 {
		delete(r.apps, appKey)
	}
	r.mu.Unlock()
}

//-------------------------------------------------------------------
// Function: acquireAppSlot
//-------------------------------------------------------------------
func (r *TunnelStart) acquireAppSlot(ctx context.Context, appName string) (*appState, bool, error) {
	r.mu.Lock()
	st, ok := r.apps[appName]
	if !ok || len(st.workers) == 0 {
		r.mu.Unlock()
		return nil, false, nil
	}
	sem := st.sem
	r.mu.Unlock()

	select {
	case sem <- struct{}{}:
		return st, true, nil
	case <-ctx.Done():
		return nil, false, ctx.Err()
	default:
		st.totalRequests.Add(1)
		st.rejectedRequests.Add(1)
		r.totalRequests.Add(1)
		r.rejectedRequests.Add(1)
		return nil, false, ErrTooManyInFlight
	}
}

//-------------------------------------------------------------------
// Function: pickWorker
//-------------------------------------------------------------------
func (r *TunnelStart) pickWorker(st *appState) (*WSWorkerConn, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(st.workers) == 0 {
		return nil, false
	}
	idx := st.rrIndex % len(st.workers)
	st.rrIndex = (idx + 1) % len(st.workers)
	return st.workers[idx], true
}

//-------------------------------------------------------------------
// Function: openStream
//-------------------------------------------------------------------
func (r *TunnelStart) openStream(appName string, meta TunnelRequestMeta, body []byte) (*PendingStream, func(bool), error) {
	st, hasWorkers, err := r.acquireAppSlot(context.Background(), appName)
	if err != nil {
		return nil, nil, err
	}
	if !hasWorkers {
		r.totalRequests.Add(1)
		r.failedRequests.Add(1)
		return nil, nil, fmt.Errorf("no started websocket for application %q", appName)
	}

	worker, ok := r.pickWorker(st)
	if !ok {
		<-st.sem
		r.cleanupIdleApp(appName, st)
		st.totalRequests.Add(1)
		st.failedRequests.Add(1)
		r.totalRequests.Add(1)
		r.failedRequests.Add(1)
		return nil, nil, fmt.Errorf("no started websocket for application %q", appName)
	}

	startedAt := time.Now().UTC()
	if meta.StartTS > 0 {
		startedAt = time.Unix(0, meta.StartTS).UTC()
	}

	stream := &PendingStream{
		// Buffer chunks so bursty upstream writes don't block the worker reader loop.
		eventsCh:   make(chan StreamEvent, 64),
		reqID:      meta.ID,
		appKey:     appName,
		appName:    meta.AppName,
		appID:      meta.AppID,
		method:     meta.Method,
		path:       meta.Path,
		workerAddr: worker.remoteAddr,
		startedAt:  startedAt,
	}

	st.totalRequests.Add(1)
	r.totalRequests.Add(1)

	sh := r.shardFor(meta.ID)
	sh.mu.Lock()
	sh.entries[meta.ID] = stream
	sh.mu.Unlock()

	var once sync.Once
	cleanup := func(success bool) {
		once.Do(func() {
			sh.mu.Lock()
			delete(sh.entries, meta.ID)
			if sh.lastChunkID == meta.ID {
				sh.lastChunkID = ""
			}
			sh.mu.Unlock()
			<-st.sem
			if success {
				st.completedRequests.Add(1)
				r.completedRequests.Add(1)
			} else {
				st.failedRequests.Add(1)
				r.failedRequests.Add(1)
			}
			r.cleanupIdleApp(appName, st)
		})
	}

	if err := worker.sendRequest(meta, body); err != nil {
		cleanup(false)
		return nil, nil, fmt.Errorf("failed sending request to websocket tunnel: %w", err)
	}

	return stream, cleanup, nil
}

//-------------------------------------------------------------------
// Function: metricsSnapshot
//-------------------------------------------------------------------
func (r *TunnelStart) metricsSnapshot() MetricsSnapshot {
	now := time.Now().UTC()

	apps := make([]AppMetrics, 0)
	appsRunning := 0
	activeWorkers := 0

	r.mu.RLock()
	clusterMgr := r.clusterMgr
	for appKey, st := range r.apps {
		workerCount := len(st.workers)
		inflightCount := len(st.sem)
		if workerCount == 0 && inflightCount == 0 {
			continue
		}

		status := "running"
		if workerCount == 0 {
			status = "draining"
		} else {
			appsRunning++
		}
		activeWorkers += workerCount

		workers := make([]WorkerMetrics, 0, workerCount)
		for _, w := range st.workers {
			workers = append(workers, WorkerMetrics{
				RemoteAddr:  w.remoteAddr,
				ConnectedAt: w.connectedAt,
			})
		}

		apps = append(apps, AppMetrics{
			AppKey:               appKey,
			AppName:              st.appName,
			AppID:                st.appID,
			Status:               status,
			StartedAt:            st.startedAt,
			ActiveWorkers:        workerCount,
			Workers:              workers,
			InFlightTransactions: inflightCount,
			MaxInFlight:          cap(st.sem),
			TotalRequests:        st.totalRequests.Load(),
			CompletedRequests:    st.completedRequests.Load(),
			FailedRequests:       st.failedRequests.Load(),
			RejectedRequests:     st.rejectedRequests.Load(),
		})
	}
	r.mu.RUnlock()

	for i := range apps {
		apps[i].DispatchGroup = r.ResolveAppGroup(apps[i].AppName)
	}

	sort.Slice(apps, func(i, j int) bool {
		return apps[i].AppKey < apps[j].AppKey
	})

	inflight := make([]InFlightTransactionMetrics, 0)
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.Lock()
		for _, entry := range sh.entries {
			durMs := now.Sub(entry.startedAt).Milliseconds()
			if durMs < 0 {
				durMs = 0
			}
			inflight = append(inflight, InFlightTransactionMetrics{
				ID:         entry.reqID,
				AppKey:     entry.appKey,
				AppName:    entry.appName,
				AppID:      entry.appID,
				Method:     entry.method,
				Path:       entry.path,
				WorkerAddr: entry.workerAddr,
				StartedAt:  entry.startedAt,
				DurationMs: durMs,
			})
		}
		sh.mu.Unlock()
	}

	sort.Slice(inflight, func(i, j int) bool {
		if inflight[i].StartedAt.Equal(inflight[j].StartedAt) {
			return inflight[i].ID < inflight[j].ID
		}
		return inflight[i].StartedAt.Before(inflight[j].StartedAt)
	})

	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	uptime := now.Sub(r.startedAt).Seconds()
	if uptime < 0 {
		uptime = 0
	}

	var clusterSnap *ClusterSnapshot
	if clusterMgr != nil {
		snap := clusterMgr.Snapshot()
		clusterSnap = &snap
	}

	return MetricsSnapshot{
		Timestamp:     now,
		StartedAt:     r.startedAt,
		UptimeSeconds: uptime,
		Summary: MetricsSummary{
			ApplicationsRunning:  appsRunning,
			ActiveWorkers:        activeWorkers,
			InFlightTransactions: len(inflight),
			TotalRequests:        r.totalRequests.Load(),
			CompletedRequests:    r.completedRequests.Load(),
			FailedRequests:       r.failedRequests.Load(),
			RejectedRequests:     r.rejectedRequests.Load(),
		},
		Applications:         apps,
		InFlightTransactions: inflight,
		Runtime: RuntimeMetrics{
			Goroutines:       runtime.NumGoroutine(),
			MemoryAllocBytes: memStats.Alloc,
			MemorySysBytes:   memStats.Sys,
			NumGC:            memStats.NumGC,
		},
		Cluster: clusterSnap,
	}
}

//-------------------------------------------------------------------
// Function: metricsHandler
//-------------------------------------------------------------------
func metricsHandler(reg *TunnelStart) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			http.Error(w, "websockets are not supported on primary http/https ports", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(reg.metricsSnapshot())
	}
}

//-------------------------------------------------------------------
// Function: handleStreamTextFrame
//-------------------------------------------------------------------
func (r *TunnelStart) handleStreamTextFrame(frame TunnelStreamFrame) {
	sh := r.shardFor(frame.ID)
	sh.mu.Lock()
	st, ok := sh.entries[frame.ID]
	if !ok {
		sh.mu.Unlock()
		return
	}

	if frame.Type == "http_response_chunk" && frame.HasBody {
		st.awaitingBin = true
		sh.lastChunkID = frame.ID
		sh.mu.Unlock()
		return
	}

	sh.mu.Unlock()

	select {
	case st.eventsCh <- StreamEvent{frame: frame}:
	default:
	}
}

//-------------------------------------------------------------------
// Function: handleStreamBinaryChunk
//-------------------------------------------------------------------
func (r *TunnelStart) handleStreamBinaryChunk(worker *WSWorkerConn, data []byte) {
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.Lock()
		if sh.lastChunkID != "" {
			id := sh.lastChunkID
			st, ok := sh.entries[id]
			if ok && st.awaitingBin {
				st.awaitingBin = false
				sh.lastChunkID = ""
				sh.mu.Unlock()

				copied := make([]byte, len(data))
				copy(copied, data)

				select {
				case st.eventsCh <- StreamEvent{
					frame: TunnelStreamFrame{
						Type:    "http_response_chunk",
						ID:      id,
						HasBody: true,
					},
					body: copied,
				}:
				default:
				}
				return
			}
		}
		sh.mu.Unlock()
	}
	log.Printf("unmatched binary chunk (%d bytes) from worker %s", len(data), worker.conn.RemoteAddr())
}

//-------------------------------------------------------------------
// Function: newRequestID
//-------------------------------------------------------------------
func newRequestID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

//-------------------------------------------------------------------
// Function: parseAppPrefix
//-------------------------------------------------------------------
func parseAppPrefix(path string) (appName string, subPath string, ok bool) {
	trimmed := strings.TrimPrefix(path, "/")
	if trimmed == "" || strings.HasPrefix(trimmed, "__") {
		return "", "", false
	}
	if idx := strings.IndexByte(trimmed, '/'); idx >= 0 {
		appName = trimmed[:idx]
		subPath = trimmed[idx:]
		return appName, subPath, appName != ""
	}
	return trimmed, "/", true
}

//-------------------------------------------------------------------
// Function: getAppIDHeader
//-------------------------------------------------------------------
func getAppIDHeader(acReq *http.Request) string {
	appID := strings.TrimSpace(acReq.Header.Get("app_id"))
	if appID == "" {
		if vals, ok := acReq.Header["app_id"]; ok && len(vals) > 0 {
			appID = strings.TrimSpace(vals[0])
		}
	}
	return appID
}

//-------------------------------------------------------------------
// Function: isValidUUID
//-------------------------------------------------------------------
func isValidUUID(asVal string) bool {
	if len(asVal) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		c := asVal[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
				return false
			}
		}
	}
	return true
}

//-------------------------------------------------------------------
// Function: buildAppKey
//-------------------------------------------------------------------
func buildAppKey(asAppName, asAppID string) string {
	if asAppID == "" {
		return asAppName
	}
	return fmt.Sprintf("%s:%s", asAppName, strings.ToLower(asAppID))
}

//-------------------------------------------------------------------
// Function: startHandler
//-------------------------------------------------------------------
func startHandler(reg *TunnelStart) http.HandlerFunc {
	upgrader := websocket.Upgrader{
		ReadBufferSize:  8192,
		WriteBufferSize: 8192,
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}

	return func(w http.ResponseWriter, r *http.Request) {
		appName := strings.TrimSpace(r.PathValue("application_name"))
		if appName == "" {
			http.Error(w, "missing application_name", http.StatusBadRequest)
			return
		}

		appID := getAppIDHeader(r)
		if appID != "" && !isValidUUID(appID) {
			http.Error(w, "invalid app_id header: must be a valid UUID", http.StatusBadRequest)
			return
		}

		appKey := buildAppKey(appName, appID)

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("internal ws upgrade failed for app=%q: %v", appKey, err)
			return
		}

		worker := reg.start(appKey, appID, conn)
		defer reg.stop(appKey, worker)

		_ = conn.SetReadDeadline(time.Now().Add(90 * time.Second))
		conn.SetPongHandler(func(string) error {
			return conn.SetReadDeadline(time.Now().Add(90 * time.Second))
		})

		for {
			msgType, msg, err := conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					log.Printf("internal ws closed unexpectedly for app=%q: %v", appKey, err)
				}
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(90 * time.Second))

			switch msgType {
			case websocket.TextMessage:
				var frame TunnelStreamFrame
				if err := json.Unmarshal(msg, &frame); err == nil && frame.ID != "" {
					switch frame.Type {
					case "http_response_start", "http_response_chunk", "http_response_end":
						reg.handleStreamTextFrame(frame)
					}
				}
			case websocket.BinaryMessage:
				reg.handleStreamBinaryChunk(worker, msg)
			}
		}
	}
}

//-------------------------------------------------------------------
// Function: primaryPassThroughHandler
//-------------------------------------------------------------------
func primaryPassThroughHandler(reg *TunnelStart) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		startTS := time.Now().UnixNano()

		if websocket.IsWebSocketUpgrade(r) {
			http.Error(w, "websockets are not supported on primary http/https ports", http.StatusBadRequest)
			return
		}

		appName, subPath, ok := parseAppPrefix(r.URL.Path)
		if !ok {
			http.NotFound(w, r)
			return
		}

		appID := getAppIDHeader(r)
		if appID != "" && !isValidUUID(appID) {
			http.Error(w, "invalid app_id header: must be a valid UUID", http.StatusBadRequest)
			return
		}

		appKey := buildAppKey(appName, appID)

		bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBody))
		if err != nil {
			http.Error(w, "failed reading request body", http.StatusBadRequest)
			return
		}

		fwdHeaders := make(map[string][]string)
		for k, vals := range r.Header {
			switch strings.ToLower(k) {
			case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade":
				continue
			}
			copied := make([]string, len(vals))
			copy(copied, vals)
			fwdHeaders[k] = copied
		}

		reqID := newRequestID()
		meta := TunnelRequestMeta{
			Type:    "http_request",
			ID:      reqID,
			AppName: appName,
			Method:  r.Method,
			Path:    subPath,
			Query:   r.URL.RawQuery,
			Headers: fwdHeaders,
			HasBody: len(bodyBytes) > 0,
			AppID:   appID,
			StartTS: startTS,
		}

		targetGroup := reg.ResolveAppGroup(appName)
		clusterMgr := reg.getClusterManager()

		var (
			stream  *PendingStream
			cleanup func(bool)
		)
		if clusterMgr == nil {
			stream, cleanup, err = reg.openStream(appKey, meta, bodyBytes)
		} else if clusterMgr.IsSelfInGroup(targetGroup) {
			stream, cleanup, err = reg.openStream(appKey, meta, bodyBytes)
			if err != nil && !errors.Is(err, ErrTooManyInFlight) {
				if proxyStream, proxyCleanup, proxyErr := clusterMgr.OpenProxyStream(r.Context(), targetGroup, meta, bodyBytes); proxyErr == nil {
					stream, cleanup, err = proxyStream, proxyCleanup, nil
				}
			}
		} else {
			stream, cleanup, err = clusterMgr.OpenProxyStream(r.Context(), targetGroup, meta, bodyBytes)
		}
		if err != nil {
			switch {
			case errors.Is(err, ErrTooManyInFlight):
				w.Header().Set("Retry-After", "1")
				http.Error(w, err.Error(), http.StatusTooManyRequests)
			default:
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
			return
		}
		reqSucceeded := false
		defer func() {
			cleanup(reqSucceeded)
		}()

		rc := http.NewResponseController(w)
		headersSent := false

		for {
			select {
			case ev, ok := <-stream.eventsCh:
				if !ok {
					return
				}

				switch ev.frame.Type {
				case "http_response_start":
					if headersSent {
						continue
					}
					for k, vals := range ev.frame.Headers {
						for _, v := range vals {
							w.Header().Add(k, v)
						}
					}
					statusCode := ev.frame.Status
					if statusCode <= 0 {
						statusCode = http.StatusOK
					}
					w.WriteHeader(statusCode)
					headersSent = true
					_ = rc.Flush()

				case "http_response_chunk":
					if !headersSent {
						w.WriteHeader(http.StatusOK)
						headersSent = true
					}
					if len(ev.body) > 0 {
						if _, err := w.Write(ev.body); err != nil {
							return
						}
						_ = rc.Flush()
					}

				case "http_response_end":
					if ev.frame.Error != "" {
						if !headersSent {
							http.Error(w, ev.frame.Error, http.StatusBadGateway)
						}
					} else {
						reqSucceeded = true
					}
					_ = rc.Flush()
					return
				}

			case <-r.Context().Done():
				return
			}
		}
	}
}
