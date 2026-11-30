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
	"strings"
	"sync"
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
	lcErrorChannel := make( chan error, 3 )
	var primaryHTTPS *http.Server
	var primaryHTTP *http.Server

	reg := NewTunnelRegistry( 512, map[string]int{
		"billing": 256,
		"search":  1024,
	} )

	// Start the internal WebSocket server first.
	// Make sure it's up and running before accepting any HTTP requests that need
	// to be tunneled to the internal WebSocket workers.
	internalWS, err := startInternalWSServer( reg, lcWaitGroup, lcErrorChannel )

	if err != nil {
		log.Fatalf( "failed to start internal WS server: %v", err )
	}

	if gcRTI.Config.HTTPS.Active {
		primaryHTTPS = startHTTPSServer( reg, lcWaitGroup, lcErrorChannel )
	}

	if gcRTI.Config.HTTP.Active {
		primaryHTTP = startHTTPServer( reg, lcWaitGroup, lcErrorChannel )
	}

	waitForShutdown( primaryHTTP, primaryHTTPS, internalWS, lcWaitGroup, lcErrorChannel )
}

//-------------------------------------------------------------------
// Function: startHTTPSServer
//-------------------------------------------------------------------
func startHTTPSServer( acTunnel *TunnelRegistry, acWaitGroup *sync.WaitGroup, acErrorChannel chan error ) ( *http.Server ) {
	primaryMux := http.NewServeMux()
	if lsHealthPath := strings.TrimPrefix( gcRTI.Config.HTTPS.HealthPath, "/" ); lsHealthPath != "" {
		primaryMux.HandleFunc( fmt.Sprintf( "GET /%s", lsHealthPath ), func(w http.ResponseWriter, r *http.Request ) {
			w.Header().Set( "Content-Type", "application/json" )
			w.WriteHeader( http.StatusOK )
			_ = json.NewEncoder(w).Encode( map[string]string{ "status": "ok" } )
		})
	}
	primaryMux.HandleFunc( "/", primaryPassThroughHandler( acTunnel ) )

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
		if err := primaryHTTPS.ListenAndServeTLS( gcRTI.Config.HTTPS.CertFile, gcRTI.Config.HTTPS.KeyFile ); err != nil && ! errors.Is(err, http.ErrServerClosed) {
			acErrorChannel <- err
		}
	}()

	return primaryHTTPS
}

//-------------------------------------------------------------------
// Function: startHTTPServer
//-------------------------------------------------------------------
func startHTTPServer( acTunnel *TunnelRegistry, acWaitGroup *sync.WaitGroup, acErrorChannel chan error ) ( *http.Server ) {
	primaryMux := http.NewServeMux()
	if lsHealthPath := strings.TrimPrefix( gcRTI.Config.HTTP.HealthPath, "/" ); lsHealthPath != "" {
		primaryMux.HandleFunc( fmt.Sprintf( "GET /%s", lsHealthPath ), func(w http.ResponseWriter, r *http.Request ) {
			w.Header().Set( "Content-Type", "application/json" )
			w.WriteHeader( http.StatusOK )
			_ = json.NewEncoder(w).Encode( map[string]string{ "status": "ok" } )
		})
	}
	primaryMux.HandleFunc( "/", primaryPassThroughHandler( acTunnel ) )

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
		if err := primaryHTTP.ListenAndServe(); err != nil && !errors.Is( err, http.ErrServerClosed ) {
			acErrorChannel <- err
		}
	}()

	return primaryHTTP
}

//-------------------------------------------------------------------
// Function: startInternalWSServer
//-------------------------------------------------------------------
func startInternalWSServer( acTunnel *TunnelRegistry, acWaitGroup *sync.WaitGroup, acErrorChannel chan error ) ( *http.Server, error ) {
	lcInternalWSMux := http.NewServeMux()
	lcInternalWSMux.HandleFunc( fmt.Sprintf( "GET /%s", strings.TrimPrefix( gcRTI.Config.Tunnel.RegisterPath, "/" ) ), registerHandler( acTunnel ) )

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
		log.Printf( "Internal WS registration server listening on ws://localhost%s/%s",
			lcWSServer.Addr, strings.TrimPrefix( gcRTI.Config.Tunnel.RegisterPath, "/" ) )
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
func waitForShutdown( acHTTPSServer, acHTTPServer, acWSServer *http.Server, acWaitGroup *sync.WaitGroup, acErrorChannel chan error ) {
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

			if acHTTPSServer != nil { acHTTPSServer.Shutdown( shutdownCtx ) }
			if acHTTPServer != nil { acHTTPServer.Shutdown( shutdownCtx ) }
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
	_ = w.conn.Close()
}

type pendingShard struct {
	mu      sync.Mutex
	entries map[string]*PendingStream
	// lastChunkID tracks the most recent stream ID expecting a paired binary chunk frame.
	lastChunkID string
}

type appState struct {
	workers []*WSWorkerConn
	rrIndex int
	sem     chan struct{}
}

// TunnelRegistry manages active WebSocket connections, per-app concurrency limits,
// and a sharded map of active streaming responses.
type TunnelRegistry struct {
	mu           sync.RWMutex
	apps         map[string]*appState
	defaultLimit int
	appLimits    map[string]int

	shards [pendingShardCount]pendingShard
}

//-------------------------------------------------------------------
// Function: NewTunnelRegistry
//-------------------------------------------------------------------
func NewTunnelRegistry(defaultLimit int, perAppLimits map[string]int) *TunnelRegistry {
	if defaultLimit <= 0 {
		defaultLimit = defaultMaxInFlight
	}
	copiedLimits := make(map[string]int, len(perAppLimits))
	for k, v := range perAppLimits {
		if v > 0 {
			copiedLimits[k] = v
		}
	}

	reg := &TunnelRegistry{
		apps:         make(map[string]*appState),
		defaultLimit: defaultLimit,
		appLimits:    copiedLimits,
	}
	for i := range reg.shards {
		reg.shards[i].entries = make(map[string]*PendingStream)
	}
	return reg
}

//-------------------------------------------------------------------
// Function: shardFor
//-------------------------------------------------------------------
func (r *TunnelRegistry) shardFor(reqID string) *pendingShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(reqID))
	idx := binary.BigEndian.Uint32(h.Sum(nil)) % pendingShardCount
	return &r.shards[idx]
}

//-------------------------------------------------------------------
// Function: getOrCreateAppLocked
//-------------------------------------------------------------------
func (r *TunnelRegistry) getOrCreateAppLocked(appKey string) *appState {
	st, ok := r.apps[appKey]
	if ok {
		return st
	}
	limit := r.defaultLimit
	if custom, exists := r.appLimits[appKey]; exists && custom > 0 {
		limit = custom
	} else if baseName, _, hasID := strings.Cut(appKey, ":"); hasID {
		if custom, exists := r.appLimits[baseName]; exists && custom > 0 {
			limit = custom
		}
	}
	st = &appState{
		sem: make(chan struct{}, limit),
	}
	r.apps[appKey] = st
	return st
}

//-------------------------------------------------------------------
// Function: register
//-------------------------------------------------------------------
func (r *TunnelRegistry) register(appKey string, appID string, conn *websocket.Conn) *WSWorkerConn {
	w := &WSWorkerConn{
		conn:  conn,
		appID: appID,
	}
	r.mu.Lock()
	st := r.getOrCreateAppLocked(appKey)
	st.workers = append(st.workers, w)
	r.mu.Unlock()
	log.Printf("registered internal websocket for app=%q (remote=%s)", appKey, conn.RemoteAddr())
	return w
}

//-------------------------------------------------------------------
// Function: unregister
//-------------------------------------------------------------------
func (r *TunnelRegistry) unregister(appKey string, target *WSWorkerConn) {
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
	log.Printf("unregistered internal websocket for app=%q", appKey)
}

//-------------------------------------------------------------------
// Function: acquireAppSlot
//-------------------------------------------------------------------
func (r *TunnelRegistry) acquireAppSlot(ctx context.Context, appName string) (*appState, bool, error) {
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
		return nil, false, ErrTooManyInFlight
	}
}

//-------------------------------------------------------------------
// Function: pickWorker
//-------------------------------------------------------------------
func (r *TunnelRegistry) pickWorker(st *appState) (*WSWorkerConn, bool) {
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
func (r *TunnelRegistry) openStream(appName string, meta TunnelRequestMeta, body []byte) (*PendingStream, func(), error) {
	st, hasWorkers, err := r.acquireAppSlot(context.Background(), appName)
	if err != nil {
		return nil, nil, err
	}
	if !hasWorkers {
		return nil, nil, fmt.Errorf("no registered websocket for application %q", appName)
	}

	worker, ok := r.pickWorker(st)
	if !ok {
		<-st.sem
		return nil, nil, fmt.Errorf("no registered websocket for application %q", appName)
	}

	stream := &PendingStream{
		// Buffer chunks so bursty upstream writes don't block the worker reader loop.
		eventsCh: make(chan StreamEvent, 64),
	}

	sh := r.shardFor(meta.ID)
	sh.mu.Lock()
	sh.entries[meta.ID] = stream
	sh.mu.Unlock()

	cleanup := func() {
		sh.mu.Lock()
		delete(sh.entries, meta.ID)
		if sh.lastChunkID == meta.ID {
			sh.lastChunkID = ""
		}
		sh.mu.Unlock()
		<-st.sem
	}

	if err := worker.sendRequest(meta, body); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("failed sending request to websocket tunnel: %w", err)
	}

	return stream, cleanup, nil
}

//-------------------------------------------------------------------
// Function: handleStreamTextFrame
//-------------------------------------------------------------------
func (r *TunnelRegistry) handleStreamTextFrame(frame TunnelStreamFrame) {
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
func (r *TunnelRegistry) handleStreamBinaryChunk(worker *WSWorkerConn, data []byte) {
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
// Function: registerHandler
//-------------------------------------------------------------------
func registerHandler(reg *TunnelRegistry) http.HandlerFunc {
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

		worker := reg.register(appKey, appID, conn)
		defer reg.unregister(appKey, worker)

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
func primaryPassThroughHandler(reg *TunnelRegistry) http.HandlerFunc {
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

		stream, cleanup, err := reg.openStream(appKey, meta, bodyBytes)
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
		defer cleanup()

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
					if ev.frame.Error != "" && !headersSent {
						http.Error(w, ev.frame.Error, http.StatusBadGateway)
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
