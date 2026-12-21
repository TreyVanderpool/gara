package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	clusterDiscoveryMagic      = "gara-cluster-v1"
	clusterAuthHeader          = "X-Gara-Cluster-Token"
	clusterMaxReconnectBackoff = 30 * time.Second
	clusterHandshakeTimeout    = 10 * time.Second
	clusterMaxUDPDatagramSize  = 65535
)

var (
	errClusterSelfConnection = errors.New("cluster peer is self")
	errClusterSuperseded     = errors.New("cluster connection superseded by tie-breaker")
)

type clusterPeerConn struct {
	conn         *websocket.Conn
	direction    string
	remoteAddr   string
	remoteID     string
	connectedAt  time.Time
	writeTimeout time.Duration

	writeMu    sync.Mutex
	closeOnce  sync.Once
	superseded atomic.Bool
	gotBye     atomic.Bool
}

// -------------------------------------------------------------------
// Function: writeJSON
// -------------------------------------------------------------------
func (p *clusterPeerConn) writeJSON(msg ClusterMessage) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	timeout := p.writeTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	_ = p.conn.SetWriteDeadline(time.Now().Add(timeout))
	return p.conn.WriteJSON(msg)
}

// -------------------------------------------------------------------
// Function: writeJSONAndBinary
// -------------------------------------------------------------------
func (p *clusterPeerConn) writeJSONAndBinary(msg ClusterMessage, body []byte) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	timeout := p.writeTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	_ = p.conn.SetWriteDeadline(time.Now().Add(timeout))
	if err := p.conn.WriteJSON(msg); err != nil {
		return err
	}
	if len(body) > 0 {
		_ = p.conn.SetWriteDeadline(time.Now().Add(timeout))
		if err := p.conn.WriteMessage(websocket.BinaryMessage, body); err != nil {
			return err
		}
	}
	return nil
}

// -------------------------------------------------------------------
// Function: writePing
// -------------------------------------------------------------------
func (p *clusterPeerConn) writePing() error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	timeout := p.writeTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	_ = p.conn.SetWriteDeadline(time.Now().Add(timeout))
	return p.conn.WriteMessage(websocket.PingMessage, nil)
}

// -------------------------------------------------------------------
// Function: writeClose
// -------------------------------------------------------------------
func (p *clusterPeerConn) writeClose() {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	_ = p.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_ = p.conn.WriteMessage(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseGoingAway, "node shutting down"),
	)
}

// -------------------------------------------------------------------
// Function: close
// -------------------------------------------------------------------
func (p *clusterPeerConn) close() {
	p.closeOnce.Do(func() {
		if p.conn != nil {
			_ = p.conn.Close()
		}
	})
}

type clusterPeerState struct {
	nodeID         string
	advertiseAddr  string
	remoteAddr     string
	direction      string
	source         string
	status         string
	httpActive     bool
	httpPort       int
	httpsActive    bool
	httpsPort      int
	startedAt      time.Time
	connectedAt    time.Time
	lastSeen       time.Time
	lastRTTMs      int64
	dispatchGroups []string
}

type clusterProxyEntry struct {
	stream     *PendingStream
	peerNodeID string
	doneCh     chan struct{}
}

type inboundProxyEntry struct {
	peerNodeID string
	cancel     context.CancelFunc
}

type clusterPeerTarget struct {
	addr        string
	wsURL       string
	source      string
	nodeID      string
	status      string
	loopRunning bool
	stopped     bool
}

// ClusterManager coordinates multi-node discovery (UDP broadcast, static YAML peers,
// and handshake gossip) and persistent bidirectional inter-node WebSocket connections.
type ClusterManager struct {
	cfg ClusterConfig

	// Testable / injectable overrides (set prior to Start).
	listenAddr          string
	discoveryListenAddr string
	discoveryTargetAddr string
	wsDialer            *websocket.Dialer
	onMessage           func(remoteNodeID string, msg ClusterMessage)

	mu                      sync.RWMutex
	self                    ClusterNodeInfo
	boundAddr               string
	udpBoundAddr            string
	peers                   map[string]*clusterPeerState
	knownTargets            map[string]*clusterPeerTarget
	activeConns             map[string]*clusterPeerConn
	wsServer                *http.Server
	udpListen               net.PacketConn
	udpSend                 net.PacketConn
	errCh                   chan error
	started                 bool
	shuttingDown            bool
	wakeCh                  chan struct{}
	dispatchProvider        DispatchConfigProvider
	tunnelReg               *TunnelStart
	coordinatorID           string
	dispatchEpoch           int64
	assignedNodeCount       int
	expectedStaticPeers     int
	dispatchStateCh         chan struct{}
	onDispatchGroupsChanged func(groups []string)
	dispatchNotifyCh        chan struct{}
	dispatchNotifierOnce    sync.Once
	unsubDispatch           func()
	groupRR                 map[string]int

	proxyMu        sync.Mutex
	pendingProxies map[string]*clusterProxyEntry
	inboundCancels map[string]*inboundProxyEntry

	announceNowCh chan struct{}
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	shutdownOnce  sync.Once
	shutdownErr   error
}

// -------------------------------------------------------------------
// Function: NewClusterManager
// -------------------------------------------------------------------
func NewClusterManager(cfg ClusterConfig) *ClusterManager {
	cfg.NodeID = strings.TrimSpace(cfg.NodeID)
	if cfg.NodeID == "" {
		cfg.NodeID = generateClusterNodeID()
	}
	if cfg.Port <= 0 {
		cfg.Port = defaultClusterPort
	}
	cfg.WSPath = "/" + normalizeClusterPath(cfg.WSPath, defaultClusterWSPath)
	cfg.StatusPath = "/" + normalizeClusterPath(cfg.StatusPath, defaultClusterStatusPath)
	cfg.AdvertiseAddr = strings.TrimSpace(cfg.AdvertiseAddr)
	cfg.AuthToken = strings.TrimSpace(cfg.AuthToken)
	cfg.DiscoveryAddr = strings.TrimSpace(cfg.DiscoveryAddr)
	if cfg.DiscoveryAddr == "" {
		cfg.DiscoveryAddr = defaultClusterDiscoveryAddr
	}
	if cfg.DiscoveryPort <= 0 {
		cfg.DiscoveryPort = defaultClusterDiscoveryPort
	}
	if cfg.DiscoveryInterval <= 0 {
		cfg.DiscoveryInterval = 5 * time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 10 * time.Second
	}
	if cfg.PeerTimeout <= 0 {
		cfg.PeerTimeout = 30 * time.Second
		if cfg.PeerTimeout <= cfg.HeartbeatInterval {
			cfg.PeerTimeout = cfg.HeartbeatInterval * 3
		}
	}
	if cfg.ReconnectInterval <= 0 {
		cfg.ReconnectInterval = 3 * time.Second
	}
	if cfg.ReadTimeout < 0 {
		cfg.ReadTimeout = 10 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	if cfg.IdleTimeout < 0 {
		cfg.IdleTimeout = 120 * time.Second
	}

	ctx, cancel := context.WithCancel(context.Background())
	defaultProvider, _ := NewStaticDispatchProvider(defaultDispatchConfig())

	cm := &ClusterManager{
		cfg: cfg,
		self: ClusterNodeInfo{
			NodeID:    cfg.NodeID,
			WSPath:    cfg.WSPath,
			Status:    "starting",
			StartedAt: time.Now().UTC(),
		},
		peers:            make(map[string]*clusterPeerState),
		knownTargets:     make(map[string]*clusterPeerTarget),
		activeConns:      make(map[string]*clusterPeerConn),
		wakeCh:           make(chan struct{}),
		dispatchProvider: defaultProvider,
		coordinatorID:    cfg.NodeID,
		dispatchStateCh:  make(chan struct{}),
		dispatchNotifyCh: make(chan struct{}, 1),
		groupRR:          make(map[string]int),
		pendingProxies:   make(map[string]*clusterProxyEntry),
		inboundCancels:   make(map[string]*inboundProxyEntry),
		announceNowCh:    make(chan struct{}, 1),
		ctx:              ctx,
		cancel:           cancel,
	}
	cm.reconcileDispatchGroups(false)
	return cm
}

// -------------------------------------------------------------------
// Function: SetDispatchProvider
// -------------------------------------------------------------------
func (cm *ClusterManager) SetDispatchProvider(p DispatchConfigProvider) {
	if p == nil {
		p, _ = NewStaticDispatchProvider(defaultDispatchConfig())
	}

	var newUnsub func()
	if sp, ok := p.(*StaticDispatchProvider); ok {
		newUnsub = sp.AddOnUpdate(cm.ReconcileDispatchGroups)
	}

	cm.mu.Lock()
	oldUnsub := cm.unsubDispatch
	if cm.shuttingDown {
		cm.unsubDispatch = nil
		cm.mu.Unlock()
		if oldUnsub != nil {
			oldUnsub()
		}
		if newUnsub != nil {
			newUnsub()
		}
		return
	}
	cm.dispatchProvider = p
	cm.unsubDispatch = newUnsub
	cm.mu.Unlock()

	if oldUnsub != nil {
		oldUnsub()
	}

	cm.reconcileDispatchGroups(true)
}

// -------------------------------------------------------------------
// Function: ReconcileDispatchGroups
// -------------------------------------------------------------------
func (cm *ClusterManager) ReconcileDispatchGroups() {
	cm.reconcileDispatchGroups(true)
}

// -------------------------------------------------------------------
// Function: SetOnDispatchGroupsChanged
// -------------------------------------------------------------------
func (cm *ClusterManager) SetOnDispatchGroupsChanged(fn func(groups []string)) {
	cm.mu.Lock()
	cm.onDispatchGroupsChanged = fn
	if fn != nil && !cm.shuttingDown {
		cm.dispatchNotifierOnce.Do(func() {
			cm.wg.Add(1)
			go cm.runDispatchNotifier()
		})
	}
	cm.mu.Unlock()
}

// -------------------------------------------------------------------
// Function: WaitForInitialAssignment
// -------------------------------------------------------------------
func (cm *ClusterManager) WaitForInitialAssignment(ctx context.Context) []string {
	if ctx == nil {
		timeout := cm.cfg.RegistrationTimeout
		if timeout <= 0 {
			timeout = 3 * time.Second
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), timeout)
		defer cancel()
	}

	for {
		cm.mu.RLock()
		if cm.shuttingDown {
			groups := cloneStrings(cm.self.DispatchGroups)
			cm.mu.RUnlock()
			return groups
		}

		// Standalone node (no static peers and UDP discovery disabled): ready immediately.
		if cm.expectedStaticPeers == 0 && !cm.cfg.DiscoveryEnabled {
			groups := cloneStrings(cm.self.DispatchGroups)
			cm.mu.RUnlock()
			return groups
		}

		minPeers := cm.expectedStaticPeers
		if minPeers == 0 {
			minPeers = 1
		}

		electedCoord := cm.self.NodeID
		for id := range cm.activeConns {
			if id < electedCoord {
				electedCoord = id
			}
		}

		if len(cm.activeConns) >= minPeers &&
			cm.coordinatorID == electedCoord &&
			cm.dispatchEpoch > 0 &&
			cm.assignedNodeCount >= minPeers+1 {
			groups := cloneStrings(cm.self.DispatchGroups)
			cm.mu.RUnlock()
			return groups
		}

		ch := cm.dispatchStateCh
		cm.mu.RUnlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return cm.SelfDispatchGroups()
		case <-cm.ctx.Done():
			return cm.SelfDispatchGroups()
		}
	}
}

// -------------------------------------------------------------------
// Function: SetTunnelStart
// -------------------------------------------------------------------
func (cm *ClusterManager) SetTunnelStart(reg *TunnelStart) {
	cm.mu.Lock()
	cm.tunnelReg = reg
	cm.mu.Unlock()
}

// -------------------------------------------------------------------
// Function: CoordinatorID
// -------------------------------------------------------------------
func (cm *ClusterManager) CoordinatorID() string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.coordinatorID
}

// -------------------------------------------------------------------
// Function: SelfDispatchGroups
// -------------------------------------------------------------------
func (cm *ClusterManager) SelfDispatchGroups() []string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cloneStrings(cm.self.DispatchGroups)
}

// -------------------------------------------------------------------
// Function: IsSelfInGroup
// -------------------------------------------------------------------
func (cm *ClusterManager) IsSelfInGroup(group string) bool {
	group = strings.TrimSpace(group)
	if group == "" {
		group = defaultDispatchGroup
	}
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	for _, g := range cm.self.DispatchGroups {
		if g == group {
			return true
		}
	}
	return false
}

// -------------------------------------------------------------------
// Function: PeersInGroup
// -------------------------------------------------------------------
func (cm *ClusterManager) PeersInGroup(group string) []string {
	group = strings.TrimSpace(group)
	if group == "" {
		group = defaultDispatchGroup
	}
	cm.mu.RLock()
	result := make([]string, 0)
	for id := range cm.activeConns {
		if p, ok := cm.peers[id]; ok {
			for _, g := range p.dispatchGroups {
				if g == group {
					result = append(result, id)
					break
				}
			}
		}
	}
	cm.mu.RUnlock()
	sort.Strings(result)
	return result
}

// -------------------------------------------------------------------
// Function: ResolveAppGroup
// -------------------------------------------------------------------
func (cm *ClusterManager) ResolveAppGroup(appName string) string {
	cm.mu.RLock()
	provider := cm.dispatchProvider
	cm.mu.RUnlock()
	if provider == nil {
		return defaultDispatchGroup
	}
	return provider.AppGroup(appName)
}

// -------------------------------------------------------------------
// Function: SetErrorChannel
// -------------------------------------------------------------------
func (cm *ClusterManager) SetErrorChannel(errCh chan error) {
	cm.mu.Lock()
	cm.errCh = errCh
	cm.mu.Unlock()
}

// -------------------------------------------------------------------
// Function: NodeID
// -------------------------------------------------------------------
func (cm *ClusterManager) NodeID() string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.self.NodeID
}

// -------------------------------------------------------------------
// Function: ListenAddr
// -------------------------------------------------------------------
func (cm *ClusterManager) ListenAddr() string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.boundAddr
}

// -------------------------------------------------------------------
// Function: AdvertiseAddr
// -------------------------------------------------------------------
func (cm *ClusterManager) AdvertiseAddr() string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.self.AdvertiseAddr
}

// -------------------------------------------------------------------
// Function: DiscoveryListenAddr
// -------------------------------------------------------------------
func (cm *ClusterManager) DiscoveryListenAddr() string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.udpBoundAddr
}

// -------------------------------------------------------------------
// Function: Start
// -------------------------------------------------------------------
func (cm *ClusterManager) Start() error {
	cm.mu.Lock()
	if cm.shuttingDown {
		cm.mu.Unlock()
		return errors.New("cluster manager already shut down")
	}
	if cm.started {
		cm.mu.Unlock()
		return nil
	}
	listenAddr := strings.TrimSpace(cm.listenAddr)
	if listenAddr == "" {
		listenAddr = fmt.Sprintf(":%d", cm.cfg.Port)
	}
	cm.mu.Unlock()

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("failed to listen on cluster address %s: %w", listenAddr, err)
	}

	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	boundPort := cm.cfg.Port
	if ok && tcpAddr != nil {
		boundPort = tcpAddr.Port
	}

	resolvedAdvertise := resolveClusterAdvertiseAddr(cm.cfg.AdvertiseAddr, listenAddr, boundPort)

	wsMux := http.NewServeMux()
	wsPath := normalizeClusterPath(cm.cfg.WSPath, defaultClusterWSPath)
	wsMux.HandleFunc(fmt.Sprintf("GET /%s", wsPath), cm.wsHandler())

	wsServer := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           wsMux,
		ReadHeaderTimeout: cm.cfg.ReadTimeout,
		ReadTimeout:       cm.cfg.ReadTimeout,
		IdleTimeout:       cm.cfg.IdleTimeout,
	}

	cm.mu.Lock()
	cm.wsServer = wsServer
	cm.boundAddr = ln.Addr().String()
	cm.self.AdvertiseAddr = resolvedAdvertise
	cm.started = true
	cm.mu.Unlock()

	cm.reconcileDispatchGroups(false)

	ready := make(chan struct{})
	cm.wg.Add(1)
	go func() {
		defer cm.wg.Done()
		log.Printf("Cluster WS server listening on ws://%s/%s (node_id=%s advertise=%s)",
			ln.Addr().String(), wsPath, cm.NodeID(), resolvedAdvertise)
		close(ready)
		if serveErr := wsServer.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			cm.reportError(fmt.Errorf("cluster ws server error: %w", serveErr))
		}
	}()
	<-ready

	// Count unique non-self static peer targets for registration readiness tracking.
	staticTargets := make(map[string]struct{}, len(cm.cfg.Peers))
	for _, rawPeer := range cm.cfg.Peers {
		normAddr, _, ok := normalizeClusterPeerTarget(rawPeer, cm.cfg.WSPath)
		if !ok || cm.isSelfAddr(normAddr) {
			continue
		}
		staticTargets[normAddr] = struct{}{}
	}
	cm.mu.Lock()
	cm.expectedStaticPeers = len(staticTargets)
	cm.broadcastDispatchStateLocked()
	cm.mu.Unlock()

	// Start UDP LAN discovery if enabled.
	if cm.cfg.DiscoveryEnabled {
		cm.startUDPDiscovery()
	}

	// Register and dial configured static peers.
	for _, rawPeer := range cm.cfg.Peers {
		cm.addPeerTarget(rawPeer, "", "", "static")
	}

	return nil
}

// -------------------------------------------------------------------
// Function: SetAvailability
// -------------------------------------------------------------------
func (cm *ClusterManager) SetAvailability(httpActive bool, httpPort int, httpsActive bool, httpsPort int, status string) {
	cm.mu.Lock()
	cm.self.HTTPActive = httpActive
	if httpActive {
		cm.self.HTTPPort = httpPort
	} else {
		cm.self.HTTPPort = 0
	}
	cm.self.HTTPSActive = httpsActive
	if httpsActive {
		cm.self.HTTPSPort = httpsPort
	} else {
		cm.self.HTTPSPort = 0
	}
	if trimmed := strings.TrimSpace(status); trimmed != "" {
		cm.self.Status = trimmed
	}
	selfCopy := cm.self
	selfCopy.DispatchGroups = cloneStrings(cm.self.DispatchGroups)
	cm.mu.Unlock()

	cm.BroadcastMessage(ClusterMessage{
		Type:   "node_status",
		Node:   selfCopy,
		SentAt: time.Now().UnixNano(),
	})

	// Trigger an immediate UDP announcement if discovery is active.
	select {
	case cm.announceNowCh <- struct{}{}:
	default:
	}
}

// -------------------------------------------------------------------
// Function: BroadcastMessage
// -------------------------------------------------------------------
func (cm *ClusterManager) BroadcastMessage(msg ClusterMessage) {
	cm.mu.RLock()
	conns := make([]*clusterPeerConn, 0, len(cm.activeConns))
	for _, c := range cm.activeConns {
		conns = append(conns, c)
	}
	cm.mu.RUnlock()

	for _, c := range conns {
		if err := c.writeJSON(msg); err != nil {
			log.Printf("cluster broadcast (%s) to peer %s failed: %v", msg.Type, c.remoteID, err)
		}
	}
}

// -------------------------------------------------------------------
// Function: Shutdown
// -------------------------------------------------------------------
func (cm *ClusterManager) Shutdown(ctx context.Context) error {
	cm.shutdownOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
		}

		cm.mu.Lock()
		cm.shuttingDown = true
		cm.self.Status = "shutting_down"
		selfCopy := cm.self
		selfCopy.DispatchGroups = cloneStrings(cm.self.DispatchGroups)

		conns := make([]*clusterPeerConn, 0, len(cm.activeConns))
		for _, c := range cm.activeConns {
			conns = append(conns, c)
		}
		wsServer := cm.wsServer
		udpListen := cm.udpListen
		udpSend := cm.udpSend
		unsubDispatch := cm.unsubDispatch
		cm.unsubDispatch = nil
		cm.broadcastDispatchStateLocked()
		cm.mu.Unlock()

		if unsubDispatch != nil {
			unsubDispatch()
		}

		// Broadcast node_bye to all connected peers before closing sockets.
		byeMsg := ClusterMessage{
			Type:   "node_bye",
			Node:   selfCopy,
			SentAt: time.Now().UnixNano(),
		}
		for _, c := range conns {
			_ = c.writeJSON(byeMsg)
			c.writeClose()
		}

		// Cancel context so announcer and reconnect loops exit.
		cm.cancel()
		cm.notifyReconnect()

		// Close UDP sockets to unblock ReadFrom.
		if udpListen != nil {
			_ = udpListen.Close()
		}
		if udpSend != nil {
			_ = udpSend.Close()
		}

		// Close all active peer connections so read loops exit promptly.
		for _, c := range conns {
			c.close()
		}

		// Fail all in-flight outbound proxy streams and cancel inbound proxy executions.
		cm.failAllProxies("cluster node shutting down")

		// Shut down the dedicated cluster WS HTTP server.
		if wsServer != nil {
			if err := wsServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				cm.shutdownErr = fmt.Errorf("cluster ws server shutdown: %w", err)
			}
		}

		// Wait for all internal goroutines to exit cleanly.
		done := make(chan struct{})
		go func() {
			cm.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-ctx.Done():
			if cm.shutdownErr == nil {
				cm.shutdownErr = ctx.Err()
			}
		}
	})

	return cm.shutdownErr
}

// -------------------------------------------------------------------
// Function: Snapshot
// -------------------------------------------------------------------
func (cm *ClusterManager) Snapshot() ClusterSnapshot {
	cm.mu.RLock()
	selfCopy := cm.self
	selfCopy.DispatchGroups = cloneStrings(cm.self.DispatchGroups)
	enabled := cm.cfg.Enabled
	coordinatorID := cm.coordinatorID
	dispatchEpoch := cm.dispatchEpoch
	provider := cm.dispatchProvider

	peers := make([]ClusterPeerMetrics, 0, len(cm.peers)+len(cm.knownTargets))
	seenNodeIDs := make(map[string]bool, len(cm.peers))
	seenAddrs := make(map[string]bool, len(cm.peers))
	connectedPeers := 0

	for _, p := range cm.peers {
		seenNodeIDs[p.nodeID] = true
		if p.advertiseAddr != "" {
			seenAddrs[p.advertiseAddr] = true
		}
		if p.status == "connected" {
			connectedPeers++
		}
		peers = append(peers, ClusterPeerMetrics{
			NodeID:         p.nodeID,
			AdvertiseAddr:  p.advertiseAddr,
			RemoteAddr:     p.remoteAddr,
			Direction:      p.direction,
			Source:         p.source,
			Status:         p.status,
			HTTPActive:     p.httpActive,
			HTTPPort:       p.httpPort,
			HTTPSActive:    p.httpsActive,
			HTTPSPort:      p.httpsPort,
			StartedAt:      p.startedAt,
			ConnectedAt:    p.connectedAt,
			LastSeen:       p.lastSeen,
			LastRTTMs:      p.lastRTTMs,
			DispatchGroups: cloneStrings(p.dispatchGroups),
		})
	}

	for _, t := range cm.knownTargets {
		if t.nodeID != "" && seenNodeIDs[t.nodeID] {
			continue
		}
		if seenAddrs[t.addr] {
			continue
		}
		status := t.status
		if status == "" {
			status = "reconnecting"
		}
		peers = append(peers, ClusterPeerMetrics{
			NodeID:        t.nodeID,
			AdvertiseAddr: t.addr,
			Direction:     "outbound",
			Source:        t.source,
			Status:        status,
		})
	}
	cm.mu.RUnlock()

	var dispatchGroups []DispatchGroupConfig
	var appDispatchGroups map[string]string
	if provider != nil {
		dispatchGroups = provider.Groups()
		mappings := provider.AppMappings()
		if len(mappings) > 0 {
			appDispatchGroups = mappings
		}
	}

	sort.Slice(peers, func(i, j int) bool {
		if peers[i].NodeID != peers[j].NodeID {
			if peers[i].NodeID == "" {
				return false
			}
			if peers[j].NodeID == "" {
				return true
			}
			return peers[i].NodeID < peers[j].NodeID
		}
		return peers[i].AdvertiseAddr < peers[j].AdvertiseAddr
	})

	return ClusterSnapshot{
		Enabled:           enabled,
		Self:              selfCopy,
		CoordinatorID:     coordinatorID,
		DispatchEpoch:     dispatchEpoch,
		DispatchGroups:    dispatchGroups,
		AppDispatchGroups: appDispatchGroups,
		ConnectedPeers:    connectedPeers,
		KnownPeers:        len(peers),
		Peers:             peers,
	}
}

// -------------------------------------------------------------------
// Function: BuildDiscoveryPacket
// -------------------------------------------------------------------
func (cm *ClusterManager) BuildDiscoveryPacket() ([]byte, error) {
	cm.mu.RLock()
	selfCopy := cm.self
	token := cm.cfg.AuthToken
	cm.mu.RUnlock()

	pkt := ClusterDiscoveryPacket{
		Magic: clusterDiscoveryMagic,
		Node:  selfCopy,
	}
	if token != "" {
		pkt.AuthMAC = computeDiscoveryMAC(pkt, token)
	}

	data, err := json.Marshal(pkt)
	if err != nil {
		return nil, fmt.Errorf("marshaling discovery packet: %w", err)
	}
	return data, nil
}

// -------------------------------------------------------------------
// Function: HandleDiscoveryPacket
// -------------------------------------------------------------------
func (cm *ClusterManager) HandleDiscoveryPacket(data []byte, senderIP string) bool {
	if len(data) == 0 {
		return false
	}

	var pkt ClusterDiscoveryPacket
	if err := json.Unmarshal(data, &pkt); err != nil {
		return false
	}

	if pkt.Magic != clusterDiscoveryMagic {
		return false
	}

	pkt.Node.NodeID = strings.TrimSpace(pkt.Node.NodeID)
	if pkt.Node.NodeID == "" {
		return false
	}

	cm.mu.RLock()
	selfID := cm.self.NodeID
	token := cm.cfg.AuthToken
	shuttingDown := cm.shuttingDown
	cm.mu.RUnlock()

	if shuttingDown || pkt.Node.NodeID == selfID {
		return false
	}

	if token != "" && !verifyDiscoveryMAC(pkt, token) {
		return false
	}

	resolvedAddr := resolvePeerAdvertiseAddr(pkt.Node.AdvertiseAddr, senderIP)
	if resolvedAddr == "" || cm.isSelfAddr(resolvedAddr) {
		return false
	}

	wsPath := pkt.Node.WSPath
	if strings.Trim(strings.TrimSpace(wsPath), "/") == "" {
		wsPath = cm.cfg.WSPath
	}

	// Update peer metadata if already tracked, and ensure outbound dial loop is active.
	cm.mu.Lock()
	if existing, ok := cm.peers[pkt.Node.NodeID]; ok {
		existing.advertiseAddr = resolvedAddr
		existing.httpActive = pkt.Node.HTTPActive
		existing.httpPort = pkt.Node.HTTPPort
		existing.httpsActive = pkt.Node.HTTPSActive
		existing.httpsPort = pkt.Node.HTTPSPort
		if !pkt.Node.StartedAt.IsZero() {
			existing.startedAt = pkt.Node.StartedAt
		}
		existing.lastSeen = time.Now().UTC()
	}
	cm.mu.Unlock()

	cm.addPeerTarget(resolvedAddr, wsPath, pkt.Node.NodeID, "udp")
	return true
}

// -------------------------------------------------------------------
// Function: startUDPDiscovery
// -------------------------------------------------------------------
func (cm *ClusterManager) startUDPDiscovery() {
	listenAddr := strings.TrimSpace(cm.discoveryListenAddr)
	if listenAddr == "" {
		listenAddr = fmt.Sprintf(":%d", cm.cfg.DiscoveryPort)
	}

	targetAddrStr := strings.TrimSpace(cm.discoveryTargetAddr)
	if targetAddrStr == "" {
		targetAddrStr = net.JoinHostPort(cm.cfg.DiscoveryAddr, strconv.Itoa(cm.cfg.DiscoveryPort))
	}

	// Start UDP listener (resilient: log warning on failure rather than crashing).
	udpConn, err := net.ListenPacket("udp", listenAddr)
	if err != nil {
		log.Printf("cluster UDP discovery listener bind failed on %s (continuing without UDP receive): %v", listenAddr, err)
	} else {
		cm.mu.Lock()
		cm.udpListen = udpConn
		cm.udpBoundAddr = udpConn.LocalAddr().String()
		cm.mu.Unlock()

		cm.wg.Add(1)
		go cm.runUDPListener(udpConn)
	}

	// Start UDP announcer.
	targetUDPAddr, err := net.ResolveUDPAddr("udp", targetAddrStr)
	if err != nil {
		log.Printf("cluster UDP discovery target %q resolve failed (continuing without UDP announce): %v", targetAddrStr, err)
		return
	}

	sendNetwork := "udp4"
	if targetUDPAddr.IP != nil && targetUDPAddr.IP.To4() == nil {
		sendNetwork = "udp6"
	}

	sendConn, err := net.ListenPacket(sendNetwork, ":0")
	if err != nil {
		log.Printf("cluster UDP discovery sender bind failed (continuing without UDP announce): %v", err)
		return
	}

	cm.mu.Lock()
	cm.udpSend = sendConn
	cm.mu.Unlock()

	cm.wg.Add(1)
	go cm.runUDPAnnouncer(sendConn, targetUDPAddr)
}

// -------------------------------------------------------------------
// Function: runUDPListener
// -------------------------------------------------------------------
func (cm *ClusterManager) runUDPListener(conn net.PacketConn) {
	defer cm.wg.Done()
	defer conn.Close()

	buf := make([]byte, clusterMaxUDPDatagramSize)
	for {
		n, addr, err := conn.ReadFrom(buf)
		if err != nil {
			if cm.isShuttingDown() || cm.ctx.Err() != nil {
				return
			}
			// Handle temporary errors gracefully; exit on closed socket.
			if errors.Is(err, net.ErrClosed) {
				return
			}
			log.Printf("cluster UDP discovery read error: %v", err)
			return
		}

		senderIP := ""
		if udpAddr, ok := addr.(*net.UDPAddr); ok && udpAddr.IP != nil {
			senderIP = udpAddr.IP.String()
		} else if addr != nil {
			if host, _, splitErr := net.SplitHostPort(addr.String()); splitErr == nil {
				senderIP = host
			}
		}

		packetCopy := make([]byte, n)
		copy(packetCopy, buf[:n])
		cm.HandleDiscoveryPacket(packetCopy, senderIP)
	}
}

// -------------------------------------------------------------------
// Function: runUDPAnnouncer
// -------------------------------------------------------------------
func (cm *ClusterManager) runUDPAnnouncer(conn net.PacketConn, target *net.UDPAddr) {
	defer cm.wg.Done()
	defer conn.Close()

	sendOnce := func() {
		payload, err := cm.BuildDiscoveryPacket()
		if err != nil {
			log.Printf("cluster UDP discovery packet build failed: %v", err)
			return
		}
		if _, err := conn.WriteTo(payload, target); err != nil {
			if !cm.isShuttingDown() && cm.ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
				log.Printf("cluster UDP discovery send to %s failed: %v", target.String(), err)
			}
		}
	}

	// Announce immediately upon startup.
	sendOnce()

	ticker := time.NewTicker(cm.cfg.DiscoveryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-cm.ctx.Done():
			return
		case <-cm.announceNowCh:
			sendOnce()
		case <-ticker.C:
			sendOnce()
		}
	}
}

// -------------------------------------------------------------------
// Function: wsHandler
// -------------------------------------------------------------------
func (cm *ClusterManager) wsHandler() http.HandlerFunc {
	upgrader := websocket.Upgrader{
		ReadBufferSize:  8192,
		WriteBufferSize: 8192,
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}

	return func(w http.ResponseWriter, r *http.Request) {
		if cm.cfg.AuthToken != "" {
			gotToken := r.Header.Get(clusterAuthHeader)
			if subtle.ConstantTimeCompare([]byte(gotToken), []byte(cm.cfg.AuthToken)) != 1 {
				http.Error(w, "unauthorized cluster token", http.StatusUnauthorized)
				return
			}
		}

		if cm.isShuttingDown() {
			http.Error(w, "cluster node shutting down", http.StatusServiceUnavailable)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("cluster ws upgrade failed from %s: %v", r.RemoteAddr, err)
			return
		}

		cm.wg.Add(1)
		defer cm.wg.Done()

		_ = cm.servePeerConnection(conn, "inbound", "inbound", nil)
	}
}

// -------------------------------------------------------------------
// Function: addPeerTarget
// -------------------------------------------------------------------
func (cm *ClusterManager) addPeerTarget(rawAddr string, wsPath string, nodeID string, source string) {
	if wsPath == "" {
		wsPath = cm.cfg.WSPath
	}
	normAddr, wsURL, ok := normalizeClusterPeerTarget(rawAddr, wsPath)
	if !ok || cm.isSelfAddr(normAddr) {
		return
	}

	cm.mu.Lock()
	if cm.shuttingDown {
		cm.mu.Unlock()
		return
	}
	if nodeID != "" && nodeID == cm.self.NodeID {
		cm.mu.Unlock()
		return
	}

	target, exists := cm.knownTargets[normAddr]
	if !exists {
		initialStatus := "reconnecting"
		target = &clusterPeerTarget{
			addr:   normAddr,
			wsURL:  wsURL,
			source: source,
			nodeID: nodeID,
			status: initialStatus,
		}
		if cm.hasActiveConnForTargetLocked(target) {
			target.status = "connected"
		}
		cm.knownTargets[normAddr] = target
	} else {
		// Prefer static > udp > gossip for source attribution.
		if peerSourcePriority(source) > peerSourcePriority(target.source) {
			target.source = source
		}
		if wsURL != "" && target.wsURL == "" {
			target.wsURL = wsURL
		}
		if nodeID != "" && target.nodeID == "" {
			target.nodeID = nodeID
		}
		if cm.hasActiveConnForTargetLocked(target) {
			target.status = "connected"
		}
		target.stopped = false
	}

	if !target.loopRunning {
		target.loopRunning = true
		cm.wg.Add(1)
		go cm.runOutboundLoop(target)
	}
	cm.mu.Unlock()
}

// -------------------------------------------------------------------
// Function: runOutboundLoop
// -------------------------------------------------------------------
func (cm *ClusterManager) runOutboundLoop(target *clusterPeerTarget) {
	defer cm.wg.Done()
	defer func() {
		cm.mu.Lock()
		target.loopRunning = false
		cm.mu.Unlock()
	}()

	backoff := cm.cfg.ReconnectInterval
	if backoff <= 0 {
		backoff = 3 * time.Second
	}

	for {
		if cm.ctx.Err() != nil || cm.isShuttingDown() {
			return
		}

		// If this peer already has an active connection (e.g., inbound won tie-break),
		// wait until the connection drops or the manager shuts down.
		cm.mu.RLock()
		stopped := target.stopped
		alreadyConnected := cm.hasActiveConnForTargetLocked(target)
		wakeCh := cm.wakeCh
		cm.mu.RUnlock()

		if stopped {
			return
		}

		if alreadyConnected {
			backoff = cm.cfg.ReconnectInterval
			select {
			case <-cm.ctx.Done():
				return
			case <-wakeCh:
				continue
			}
		}

		err := cm.dialAndServeTarget(target)
		if cm.ctx.Err() != nil || cm.isShuttingDown() {
			return
		}

		if errors.Is(err, errClusterSelfConnection) {
			cm.mu.Lock()
			if target.source == "static" && cm.expectedStaticPeers > 0 {
				cm.expectedStaticPeers--
			}
			target.stopped = true
			delete(cm.knownTargets, target.addr)
			cm.broadcastDispatchStateLocked()
			cm.mu.Unlock()
			return
		}

		if errors.Is(err, errClusterSuperseded) {
			backoff = cm.cfg.ReconnectInterval
			continue
		}

		cm.mu.Lock()
		if target.stopped {
			cm.mu.Unlock()
			return
		}
		if err != nil && !cm.hasActiveConnForTargetLocked(target) {
			if target.nodeID != "" {
				if p, ok := cm.peers[target.nodeID]; ok && p.status != "disconnected" {
					p.status = "reconnecting"
				}
			}
			if target.status != "disconnected" {
				target.status = "reconnecting"
			}
		}
		wakeCh = cm.wakeCh
		cm.mu.Unlock()

		timer := time.NewTimer(backoff)
		select {
		case <-cm.ctx.Done():
			timer.Stop()
			return
		case <-wakeCh:
			timer.Stop()
			backoff = cm.cfg.ReconnectInterval
		case <-timer.C:
			backoff *= 2
			if backoff > clusterMaxReconnectBackoff {
				backoff = clusterMaxReconnectBackoff
			}
		}
	}
}

// -------------------------------------------------------------------
// Function: dialAndServeTarget
// -------------------------------------------------------------------
func (cm *ClusterManager) dialAndServeTarget(target *clusterPeerTarget) error {
	cm.mu.RLock()
	wsURL := target.wsURL
	source := target.source
	token := cm.cfg.AuthToken
	dialer := cm.wsDialer
	cm.mu.RUnlock()

	if dialer == nil {
		dialer = &websocket.Dialer{
			HandshakeTimeout: clusterHandshakeTimeout,
		}
	}

	hdr := http.Header{}
	if token != "" {
		hdr.Set(clusterAuthHeader, token)
	}

	dialCtx, cancel := context.WithTimeout(cm.ctx, clusterHandshakeTimeout)
	defer cancel()

	conn, _, err := dialer.DialContext(dialCtx, wsURL, hdr)
	if err != nil {
		return err
	}

	return cm.servePeerConnection(conn, "outbound", source, target)
}

// -------------------------------------------------------------------
// Function: servePeerConnection
// -------------------------------------------------------------------
func (cm *ClusterManager) servePeerConnection(conn *websocket.Conn, direction string, source string, target *clusterPeerTarget) error {
	remoteAddr := ""
	if conn.RemoteAddr() != nil {
		remoteAddr = conn.RemoteAddr().String()
	}

	peerConn := &clusterPeerConn{
		conn:         conn,
		direction:    direction,
		remoteAddr:   remoteAddr,
		connectedAt:  time.Now().UTC(),
		writeTimeout: cm.cfg.WriteTimeout,
	}
	defer peerConn.close()

	// Step 1: Send our node_hello immediately.
	helloOut := ClusterMessage{
		Type:       "node_hello",
		Node:       cm.selfInfo(),
		KnownPeers: cm.knownPeerAddrs(),
		SentAt:     time.Now().UnixNano(),
	}
	if err := peerConn.writeJSON(helloOut); err != nil {
		return fmt.Errorf("sending node_hello: %w", err)
	}

	// Step 2: Read peer's node_hello.
	handshakeDeadline := clusterHandshakeTimeout
	if cm.cfg.PeerTimeout > 0 && cm.cfg.PeerTimeout < handshakeDeadline {
		handshakeDeadline = cm.cfg.PeerTimeout
	}
	_ = conn.SetReadDeadline(time.Now().Add(handshakeDeadline))
	msgType, data, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("reading node_hello: %w", err)
	}
	if msgType != websocket.TextMessage {
		return errors.New("expected text message for node_hello")
	}

	var helloIn ClusterMessage
	if err := json.Unmarshal(data, &helloIn); err != nil {
		return fmt.Errorf("parsing node_hello: %w", err)
	}
	if helloIn.Type != "node_hello" || strings.TrimSpace(helloIn.Node.NodeID) == "" {
		return errors.New("invalid node_hello payload")
	}

	remoteID := strings.TrimSpace(helloIn.Node.NodeID)
	if remoteID == cm.NodeID() {
		return errClusterSelfConnection
	}

	// Resolve remote advertise address if unspecified.
	remoteIP := ""
	if host, _, splitErr := net.SplitHostPort(remoteAddr); splitErr == nil {
		remoteIP = host
	}
	resolvedAdvertise := resolvePeerAdvertiseAddr(helloIn.Node.AdvertiseAddr, remoteIP)
	if resolvedAdvertise != "" {
		helloIn.Node.AdvertiseAddr = resolvedAdvertise
	}
	peerConn.remoteID = remoteID

	// Step 3: Register active connection with deterministic duplicate tie-breaking.
	accepted, replaced := cm.registerConnection(peerConn, helloIn.Node, source, target)
	if !accepted {
		return errClusterSuperseded
	}
	if replaced != nil {
		replaced.close()
	}

	// Reconcile coordinator election and dispatching group assignments after peer join.
	cm.reconcileDispatchGroups(false)

	// Trigger optional message callback for node_hello.
	cm.emitMessageCallback(remoteID, helloIn)

	// Step 4: Learn gossiped peers from handshake.
	cm.processGossipPeers(helloIn.KnownPeers)

	// Step 5: Ensure cleanup when read loop exits.
	connDone := make(chan struct{})
	var hbWG sync.WaitGroup

	defer func() {
		close(connDone)
		hbWG.Wait()
		peerConn.close()
		cm.unregisterConnection(peerConn, target)
	}()

	// Step 6: Start periodic heartbeat + WebSocket Ping goroutine.
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		ticker := time.NewTicker(cm.cfg.HeartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-cm.ctx.Done():
				return
			case <-connDone:
				return
			case <-ticker.C:
				hb := ClusterMessage{
					Type:       "node_heartbeat",
					Node:       cm.selfInfo(),
					KnownPeers: cm.knownPeerAddrs(),
					SentAt:     time.Now().UnixNano(),
				}
				if err := peerConn.writeJSON(hb); err != nil {
					peerConn.close()
					return
				}
				if err := peerConn.writePing(); err != nil {
					peerConn.close()
					return
				}
			}
		}
	}()

	// Step 7: Configure read deadline & Pong handler, then run read loop.
	_ = conn.SetReadDeadline(time.Now().Add(cm.cfg.PeerTimeout))
	conn.SetPongHandler(func(string) error {
		cm.updatePeerLastSeen(remoteID, time.Now().UTC())
		return conn.SetReadDeadline(time.Now().Add(cm.cfg.PeerTimeout))
	})

	var awaitingBin *ClusterMessage

	for {
		msgType, msgBytes, err := conn.ReadMessage()
		if err != nil {
			if peerConn.superseded.Load() {
				return errClusterSuperseded
			}
			if peerConn.gotBye.Load() {
				return nil
			}
			return err
		}

		now := time.Now().UTC()
		_ = conn.SetReadDeadline(time.Now().Add(cm.cfg.PeerTimeout))

		if msgType == websocket.BinaryMessage {
			if awaitingBin != nil {
				pending := awaitingBin
				awaitingBin = nil
				bodyCopy := make([]byte, len(msgBytes))
				copy(bodyCopy, msgBytes)
				cm.handlePeerBinaryPayload(peerConn, *pending, bodyCopy)
			}
			continue
		}

		if msgType != websocket.TextMessage {
			continue
		}

		// Reset any stale unpaired binary expectation when a new JSON frame arrives.
		awaitingBin = nil

		var msg ClusterMessage
		if err := json.Unmarshal(msgBytes, &msg); err != nil {
			continue
		}

		switch msg.Type {
		case "node_heartbeat":
			cm.updatePeerFromNodeInfo(remoteID, msg.Node, now)
			cm.processGossipPeers(msg.KnownPeers)
			ack := ClusterMessage{
				Type:    "node_heartbeat_ack",
				Node:    cm.selfInfo(),
				SentAt:  time.Now().UnixNano(),
				ReplyTo: msg.SentAt,
			}
			if err := peerConn.writeJSON(ack); err != nil {
				return err
			}

		case "node_heartbeat_ack":
			cm.updatePeerFromNodeInfo(remoteID, msg.Node, now)
			if msg.ReplyTo > 0 {
				rttMs := (time.Now().UnixNano() - msg.ReplyTo) / int64(time.Millisecond)
				if rttMs < 0 {
					rttMs = 0
				}
				cm.updatePeerRTT(remoteID, rttMs)
			}

		case "node_status":
			cm.updatePeerFromNodeInfo(remoteID, msg.Node, now)

		case "node_hello":
			cm.updatePeerFromNodeInfo(remoteID, msg.Node, now)
			cm.processGossipPeers(msg.KnownPeers)

		case "node_bye":
			peerConn.gotBye.Store(true)
			cm.updatePeerFromNodeInfo(remoteID, msg.Node, now)
			cm.emitMessageCallback(remoteID, msg)
			return nil

		case "dispatch_assignment":
			cm.applyDispatchAssignment(msg)

		case "cluster_proxy_request":
			if msg.ProxyReq != nil {
				reqCopy := *msg.ProxyReq
				if reqCopy.ID == "" {
					reqCopy.ID = msg.ProxyID
				}
				if reqCopy.HasBody {
					msgCopy := msg
					msgCopy.ProxyReq = &reqCopy
					awaitingBin = &msgCopy
				} else {
					cm.dispatchClusterProxyRequest(peerConn, reqCopy, nil)
				}
			}

		case "cluster_proxy_response_start":
			if msg.ProxyFrame != nil {
				proxyID := firstNonEmpty(msg.ProxyID, msg.ProxyFrame.ID)
				cm.deliverProxyEvent(proxyID, *msg.ProxyFrame, nil)
			}

		case "cluster_proxy_response_chunk":
			if msg.ProxyFrame != nil {
				if msg.ProxyFrame.HasBody {
					msgCopy := msg
					awaitingBin = &msgCopy
				} else {
					proxyID := firstNonEmpty(msg.ProxyID, msg.ProxyFrame.ID)
					cm.deliverProxyEvent(proxyID, *msg.ProxyFrame, nil)
				}
			}

		case "cluster_proxy_response_end":
			if msg.ProxyFrame != nil {
				proxyID := firstNonEmpty(msg.ProxyID, msg.ProxyFrame.ID)
				cm.deliverProxyEvent(proxyID, *msg.ProxyFrame, nil)
			}

		case "cluster_proxy_cancel":
			cm.cancelInboundProxy(msg.ProxyID)
		}

		cm.emitMessageCallback(remoteID, msg)
	}
}

// -------------------------------------------------------------------
// Function: registerConnection
// -------------------------------------------------------------------
func (cm *ClusterManager) registerConnection(peerConn *clusterPeerConn, node ClusterNodeInfo, source string, target *clusterPeerTarget) (bool, *clusterPeerConn) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.shuttingDown {
		return false, nil
	}

	remoteID := node.NodeID
	var replaced *clusterPeerConn

	if existing, exists := cm.activeConns[remoteID]; exists && existing != peerConn {
		if existing.direction == peerConn.direction {
			// For duplicate inbound connections (e.g., peer reconnected before stale TCP closed),
			// replace the older connection. For duplicate outbound connections, keep the existing one.
			if peerConn.direction != "inbound" {
				return false, nil
			}
		} else {
			// Deterministic tie-breaking:
			// If selfNodeID < remoteNodeID, keep "outbound"; if selfNodeID > remoteNodeID, keep "inbound".
			preferOutbound := cm.self.NodeID < remoteID
			newWins := (preferOutbound && peerConn.direction == "outbound") || (!preferOutbound && peerConn.direction == "inbound")
			if !newWins {
				return false, nil
			}
		}
		existing.superseded.Store(true)
		replaced = existing
	}

	now := time.Now().UTC()
	cm.activeConns[remoteID] = peerConn

	effectiveSource := source
	if existingPeer, ok := cm.peers[remoteID]; ok {
		if peerSourcePriority(existingPeer.source) > peerSourcePriority(effectiveSource) {
			effectiveSource = existingPeer.source
		}
		existingPeer.advertiseAddr = firstNonEmpty(node.AdvertiseAddr, existingPeer.advertiseAddr)
		existingPeer.remoteAddr = peerConn.remoteAddr
		existingPeer.direction = peerConn.direction
		existingPeer.source = effectiveSource
		existingPeer.status = "connected"
		existingPeer.httpActive = node.HTTPActive
		existingPeer.httpPort = node.HTTPPort
		existingPeer.httpsActive = node.HTTPSActive
		existingPeer.httpsPort = node.HTTPSPort
		if !node.StartedAt.IsZero() {
			existingPeer.startedAt = node.StartedAt
		}
		existingPeer.connectedAt = now
		existingPeer.lastSeen = now
	} else {
		// Check if any known target matches this advertise address for source attribution.
		if node.AdvertiseAddr != "" {
			if t, ok := cm.knownTargets[node.AdvertiseAddr]; ok && peerSourcePriority(t.source) > peerSourcePriority(effectiveSource) {
				effectiveSource = t.source
			}
		}
		cm.peers[remoteID] = &clusterPeerState{
			nodeID:        remoteID,
			advertiseAddr: node.AdvertiseAddr,
			remoteAddr:    peerConn.remoteAddr,
			direction:     peerConn.direction,
			source:        effectiveSource,
			status:        "connected",
			httpActive:    node.HTTPActive,
			httpPort:      node.HTTPPort,
			httpsActive:   node.HTTPSActive,
			httpsPort:     node.HTTPSPort,
			startedAt:     node.StartedAt,
			connectedAt:   now,
			lastSeen:      now,
		}
	}

	if target != nil {
		target.nodeID = remoteID
		target.status = "connected"
	}
	if node.AdvertiseAddr != "" {
		if t, ok := cm.knownTargets[node.AdvertiseAddr]; ok {
			t.nodeID = remoteID
			t.status = "connected"
		}
	}

	cm.broadcastDispatchStateLocked()

	log.Printf("cluster peer connected: node_id=%s addr=%s direction=%s source=%s",
		remoteID, node.AdvertiseAddr, peerConn.direction, effectiveSource)
	return true, replaced
}

// -------------------------------------------------------------------
// Function: unregisterConnection
// -------------------------------------------------------------------
func (cm *ClusterManager) unregisterConnection(peerConn *clusterPeerConn, target *clusterPeerTarget) {
	if peerConn.superseded.Load() {
		return
	}

	remoteID := peerConn.remoteID
	gotBye := peerConn.gotBye.Load()

	removed := false
	cm.mu.Lock()
	cur, ok := cm.activeConns[remoteID]
	if ok && cur == peerConn {
		removed = true
		delete(cm.activeConns, remoteID)

		// Find any associated target for this peer.
		assocTarget := target
		if assocTarget == nil {
			for _, t := range cm.knownTargets {
				if t.nodeID == remoteID {
					assocTarget = t
					break
				}
			}
		}
		if assocTarget == nil {
			if p, exists := cm.peers[remoteID]; exists && p.advertiseAddr != "" {
				assocTarget = cm.knownTargets[p.advertiseAddr]
			}
		}

		nextStatus := "disconnected"
		if !gotBye && !cm.shuttingDown && assocTarget != nil {
			nextStatus = "reconnecting"
		}

		if p, exists := cm.peers[remoteID]; exists {
			p.status = nextStatus
			p.dispatchGroups = nil
		}
		if assocTarget != nil {
			assocTarget.status = nextStatus
			if gotBye && assocTarget.source != "static" {
				assocTarget.stopped = true
			}
		}
		cm.broadcastDispatchStateLocked()
	}
	cm.mu.Unlock()

	if removed {
		cm.failProxiesForPeer(remoteID, fmt.Sprintf("cluster peer %s disconnected", remoteID))
		if !cm.isShuttingDown() {
			cm.reconcileDispatchGroups(false)
		}
	}

	cm.notifyReconnect()
}

// -------------------------------------------------------------------
// Function: updatePeerFromNodeInfo
// -------------------------------------------------------------------
func (cm *ClusterManager) updatePeerFromNodeInfo(remoteID string, node ClusterNodeInfo, now time.Time) {
	cm.mu.Lock()
	if p, ok := cm.peers[remoteID]; ok {
		if node.AdvertiseAddr != "" {
			p.advertiseAddr = node.AdvertiseAddr
		}
		p.httpActive = node.HTTPActive
		p.httpPort = node.HTTPPort
		p.httpsActive = node.HTTPSActive
		p.httpsPort = node.HTTPSPort
		if !node.StartedAt.IsZero() {
			p.startedAt = node.StartedAt
		}
		p.lastSeen = now
	}
	cm.mu.Unlock()
}

// -------------------------------------------------------------------
// Function: updatePeerLastSeen
// -------------------------------------------------------------------
func (cm *ClusterManager) updatePeerLastSeen(remoteID string, now time.Time) {
	cm.mu.Lock()
	if p, ok := cm.peers[remoteID]; ok {
		p.lastSeen = now
	}
	cm.mu.Unlock()
}

// -------------------------------------------------------------------
// Function: updatePeerRTT
// -------------------------------------------------------------------
func (cm *ClusterManager) updatePeerRTT(remoteID string, rttMs int64) {
	cm.mu.Lock()
	if p, ok := cm.peers[remoteID]; ok {
		p.lastRTTMs = rttMs
	}
	cm.mu.Unlock()
}

// -------------------------------------------------------------------
// Function: processGossipPeers
// -------------------------------------------------------------------
func (cm *ClusterManager) processGossipPeers(peers []string) {
	for _, raw := range peers {
		normAddr, _, ok := normalizeClusterPeerTarget(raw, cm.cfg.WSPath)
		if !ok || cm.isSelfAddr(normAddr) {
			continue
		}
		cm.addPeerTarget(raw, "", "", "gossip")
	}
}

// -------------------------------------------------------------------
// Function: knownPeerAddrs
// -------------------------------------------------------------------
func (cm *ClusterManager) knownPeerAddrs() []string {
	cm.mu.RLock()
	seen := make(map[string]struct{})
	for _, p := range cm.peers {
		if p.advertiseAddr != "" && p.status == "connected" && !cm.isSelfAddrLocked(p.advertiseAddr) {
			seen[p.advertiseAddr] = struct{}{}
		}
	}
	for addr, t := range cm.knownTargets {
		if addr != "" && !t.stopped && !cm.isSelfAddrLocked(addr) {
			seen[addr] = struct{}{}
		}
	}
	cm.mu.RUnlock()

	if len(seen) == 0 {
		return nil
	}
	result := make([]string, 0, len(seen))
	for addr := range seen {
		result = append(result, addr)
	}
	sort.Strings(result)
	return result
}

// -------------------------------------------------------------------
// Function: hasActiveConnForTargetLocked
// -------------------------------------------------------------------
func (cm *ClusterManager) hasActiveConnForTargetLocked(target *clusterPeerTarget) bool {
	if target.nodeID != "" {
		if _, ok := cm.activeConns[target.nodeID]; ok {
			return true
		}
	}
	for nodeID := range cm.activeConns {
		if p, ok := cm.peers[nodeID]; ok && p.advertiseAddr == target.addr {
			target.nodeID = nodeID
			return true
		}
	}
	return false
}

// -------------------------------------------------------------------
// Function: emitMessageCallback
// -------------------------------------------------------------------
func (cm *ClusterManager) emitMessageCallback(remoteID string, msg ClusterMessage) {
	cm.mu.RLock()
	cb := cm.onMessage
	cm.mu.RUnlock()
	if cb != nil {
		cb(remoteID, msg)
	}
}

// -------------------------------------------------------------------
// Function: selfInfo
// -------------------------------------------------------------------
func (cm *ClusterManager) selfInfo() ClusterNodeInfo {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	info := cm.self
	info.DispatchGroups = cloneStrings(cm.self.DispatchGroups)
	return info
}

// -------------------------------------------------------------------
// Function: isShuttingDown
// -------------------------------------------------------------------
func (cm *ClusterManager) isShuttingDown() bool {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.shuttingDown
}

// -------------------------------------------------------------------
// Function: notifyReconnect
// -------------------------------------------------------------------
func (cm *ClusterManager) notifyReconnect() {
	cm.mu.Lock()
	close(cm.wakeCh)
	cm.wakeCh = make(chan struct{})
	cm.mu.Unlock()
}

// -------------------------------------------------------------------
// Function: reportError
// -------------------------------------------------------------------
func (cm *ClusterManager) reportError(err error) {
	cm.mu.RLock()
	errCh := cm.errCh
	shuttingDown := cm.shuttingDown
	cm.mu.RUnlock()

	if errCh == nil || shuttingDown {
		return
	}
	select {
	case errCh <- err:
	default:
	}
}

// -------------------------------------------------------------------
// Function: isSelfAddr
// -------------------------------------------------------------------
func (cm *ClusterManager) isSelfAddr(addr string) bool {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.isSelfAddrLocked(addr)
}

// -------------------------------------------------------------------
// Function: isSelfAddrLocked
// -------------------------------------------------------------------
func (cm *ClusterManager) isSelfAddrLocked(addr string) bool {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return false
	}
	if cm.self.AdvertiseAddr != "" && strings.EqualFold(addr, cm.self.AdvertiseAddr) {
		return true
	}
	if cm.boundAddr != "" && strings.EqualFold(addr, cm.boundAddr) {
		return true
	}
	return false
}

// -------------------------------------------------------------------
// Function: clusterStatusHandler
// -------------------------------------------------------------------
func clusterStatusHandler(cm *ClusterManager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			http.Error(w, "websockets are not supported on primary http/https ports", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(cm.Snapshot())
	}
}

// -------------------------------------------------------------------
// Function: normalizeClusterPath
// -------------------------------------------------------------------
func normalizeClusterPath(rawPath, fallback string) string {
	trimmed := strings.TrimPrefix(strings.TrimSpace(rawPath), "/")
	if trimmed == "" {
		trimmed = strings.TrimPrefix(fallback, "/")
	}
	return trimmed
}

// -------------------------------------------------------------------
// Function: normalizeClusterStatusPath
// -------------------------------------------------------------------
func normalizeClusterStatusPath(asStatusPath string) string {
	return normalizeClusterPath(asStatusPath, defaultClusterStatusPath)
}

// -------------------------------------------------------------------
// Function: generateClusterNodeID
// -------------------------------------------------------------------
func generateClusterNodeID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	suffix := hex.EncodeToString(b[:])

	host, err := os.Hostname()
	host = strings.TrimSpace(host)
	if err != nil || host == "" {
		return "gara-" + suffix
	}
	return host + "-" + suffix
}

// -------------------------------------------------------------------
// Function: resolveClusterAdvertiseAddr
// -------------------------------------------------------------------
func resolveClusterAdvertiseAddr(configured string, listenAddr string, boundPort int) string {
	portStr := strconv.Itoa(boundPort)

	if configured != "" {
		if host, port, err := net.SplitHostPort(configured); err == nil {
			if port == "" || port == "0" {
				port = portStr
			}
			if host == "" {
				host = detectLocalIP()
			}
			return net.JoinHostPort(host, port)
		}
		return net.JoinHostPort(configured, portStr)
	}

	if host, _, err := net.SplitHostPort(listenAddr); err == nil && host != "" {
		if ip := net.ParseIP(host); ip == nil || !ip.IsUnspecified() {
			return net.JoinHostPort(host, portStr)
		}
	}

	return net.JoinHostPort(detectLocalIP(), portStr)
}

// -------------------------------------------------------------------
// Function: resolvePeerAdvertiseAddr
// -------------------------------------------------------------------
func resolvePeerAdvertiseAddr(advertiseAddr string, senderIP string) string {
	advertiseAddr = strings.TrimSpace(advertiseAddr)
	if advertiseAddr == "" {
		return ""
	}
	host, port, err := net.SplitHostPort(advertiseAddr)
	if err != nil || port == "" {
		return ""
	}
	if host == "" {
		if senderIP == "" {
			return ""
		}
		return net.JoinHostPort(senderIP, port)
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		if senderIP == "" {
			return ""
		}
		return net.JoinHostPort(senderIP, port)
	}
	return net.JoinHostPort(host, port)
}

// -------------------------------------------------------------------
// Function: normalizeClusterPeerTarget
// -------------------------------------------------------------------
func normalizeClusterPeerTarget(raw string, defaultWSPath string) (string, string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", false
	}
	normDefaultPath := "/" + normalizeClusterPath(defaultWSPath, defaultClusterWSPath)

	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			return "", "", false
		}
		switch strings.ToLower(u.Scheme) {
		case "ws", "wss":
		case "http":
			u.Scheme = "ws"
		case "https":
			u.Scheme = "wss"
		default:
			return "", "", false
		}
		if _, _, err := net.SplitHostPort(u.Host); err != nil {
			return "", "", false
		}
		if u.Path == "" || u.Path == "/" {
			u.Path = normDefaultPath
		}
		return u.Host, u.String(), true
	}

	host, port, err := net.SplitHostPort(raw)
	if err != nil || host == "" || port == "" {
		return "", "", false
	}
	addr := net.JoinHostPort(host, port)
	u := &url.URL{
		Scheme: "ws",
		Host:   addr,
		Path:   normDefaultPath,
	}
	return addr, u.String(), true
}

// -------------------------------------------------------------------
// Function: computeDiscoveryMAC
// -------------------------------------------------------------------
func computeDiscoveryMAC(pkt ClusterDiscoveryPacket, token string) string {
	mac := hmac.New(sha256.New, []byte(token))
	payload := fmt.Sprintf("%s|%s|%s|%s|%t|%d|%t|%d|%s|%d",
		pkt.Magic,
		pkt.Node.NodeID,
		pkt.Node.AdvertiseAddr,
		pkt.Node.WSPath,
		pkt.Node.HTTPActive,
		pkt.Node.HTTPPort,
		pkt.Node.HTTPSActive,
		pkt.Node.HTTPSPort,
		pkt.Node.Status,
		pkt.Node.StartedAt.UTC().UnixNano(),
	)
	_, _ = mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// -------------------------------------------------------------------
// Function: verifyDiscoveryMAC
// -------------------------------------------------------------------
func verifyDiscoveryMAC(pkt ClusterDiscoveryPacket, token string) bool {
	if pkt.AuthMAC == "" {
		return false
	}
	got, err := hex.DecodeString(pkt.AuthMAC)
	if err != nil {
		return false
	}
	expectedHex := computeDiscoveryMAC(pkt, token)
	expected, err := hex.DecodeString(expectedHex)
	if err != nil {
		return false
	}
	return hmac.Equal(got, expected)
}

// -------------------------------------------------------------------
// Function: detectLocalIP
// -------------------------------------------------------------------
func detectLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err == nil {
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok || ipNet.IP == nil || ipNet.IP.IsLoopback() {
				continue
			}
			if ip4 := ipNet.IP.To4(); ip4 != nil {
				return ip4.String()
			}
		}
	}
	return "127.0.0.1"
}

// -------------------------------------------------------------------
// Function: peerSourcePriority
// -------------------------------------------------------------------
func peerSourcePriority(source string) int {
	switch source {
	case "static":
		return 4
	case "udp":
		return 3
	case "gossip":
		return 2
	case "inbound":
		return 1
	default:
		return 0
	}
}

// -------------------------------------------------------------------
// Function: firstNonEmpty
// -------------------------------------------------------------------
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// -------------------------------------------------------------------
// Function: reconcileDispatchGroups
// -------------------------------------------------------------------
func (cm *ClusterManager) reconcileDispatchGroups(forceNotify bool) {
	cm.mu.RLock()
	provider := cm.dispatchProvider
	shuttingDown := cm.shuttingDown
	cm.mu.RUnlock()

	if shuttingDown {
		return
	}

	var groups []DispatchGroupConfig
	if provider != nil {
		groups = provider.Groups()
	}
	if len(groups) == 0 {
		groups = defaultDispatchConfig().Groups
	}

	var broadcastMsg *ClusterMessage

	cm.mu.Lock()
	if cm.shuttingDown {
		cm.mu.Unlock()
		return
	}

	activeIDs := make([]string, 0, len(cm.activeConns)+1)
	activeIDs = append(activeIDs, cm.self.NodeID)
	for id := range cm.activeConns {
		activeIDs = append(activeIDs, id)
	}
	sort.Strings(activeIDs)

	electedCoordinator := activeIDs[0]
	assignments := AssignDispatchGroups(activeIDs, groups)
	oldGroups := cloneStrings(cm.self.DispatchGroups)
	cm.applyAssignmentsLocked(assignments)
	changed := !stringSlicesEqual(oldGroups, cm.self.DispatchGroups)

	if electedCoordinator == cm.self.NodeID {
		cm.coordinatorID = cm.self.NodeID
		cm.dispatchEpoch++
		cm.assignedNodeCount = len(activeIDs)
		if len(cm.activeConns) > 0 {
			selfCopy := cm.self
			selfCopy.DispatchGroups = cloneStrings(cm.self.DispatchGroups)
			msg := ClusterMessage{
				Type:          "dispatch_assignment",
				Node:          selfCopy,
				CoordinatorID: cm.self.NodeID,
				Epoch:         cm.dispatchEpoch,
				Assignments:   cloneAssignmentsMap(assignments),
				SentAt:        time.Now().UnixNano(),
			}
			broadcastMsg = &msg
		}
	} else {
		if cm.coordinatorID != electedCoordinator {
			cm.coordinatorID = electedCoordinator
			cm.dispatchEpoch = 0
			cm.assignedNodeCount = 0
		}
	}
	cm.broadcastDispatchStateLocked()
	cm.mu.Unlock()

	if broadcastMsg != nil {
		cm.BroadcastMessage(*broadcastMsg)
	}
	if changed || forceNotify {
		cm.notifyDispatchGroupsChanged()
	}
}

// -------------------------------------------------------------------
// Function: applyDispatchAssignment
// -------------------------------------------------------------------
func (cm *ClusterManager) applyDispatchAssignment(msg ClusterMessage) {
	coordID := strings.TrimSpace(msg.CoordinatorID)
	if coordID == "" || len(msg.Assignments) == 0 {
		return
	}

	cm.mu.Lock()
	if cm.shuttingDown {
		cm.mu.Unlock()
		return
	}

	expectedCoord := cm.self.NodeID
	for id := range cm.activeConns {
		if id < expectedCoord {
			expectedCoord = id
		}
	}

	if coordID > expectedCoord {
		cm.mu.Unlock()
		return
	}
	if coordID != expectedCoord && (cm.coordinatorID == "" || coordID > cm.coordinatorID) {
		cm.mu.Unlock()
		return
	}
	if cm.coordinatorID == coordID && msg.Epoch > 0 && msg.Epoch < cm.dispatchEpoch {
		cm.mu.Unlock()
		return
	}

	oldGroups := cloneStrings(cm.self.DispatchGroups)
	cm.coordinatorID = coordID
	if msg.Epoch > 0 {
		cm.dispatchEpoch = msg.Epoch
	}
	cm.assignedNodeCount = len(msg.Assignments)
	cm.applyAssignmentsLocked(msg.Assignments)
	changed := !stringSlicesEqual(oldGroups, cm.self.DispatchGroups)
	cm.broadcastDispatchStateLocked()
	cm.mu.Unlock()

	if changed {
		cm.notifyDispatchGroupsChanged()
	}
}

// -------------------------------------------------------------------
// Function: broadcastDispatchStateLocked
// -------------------------------------------------------------------
func (cm *ClusterManager) broadcastDispatchStateLocked() {
	if cm.dispatchStateCh != nil {
		close(cm.dispatchStateCh)
	}
	cm.dispatchStateCh = make(chan struct{})
}

// -------------------------------------------------------------------
// Function: notifyDispatchGroupsChanged
// -------------------------------------------------------------------
func (cm *ClusterManager) notifyDispatchGroupsChanged() {
	cm.mu.RLock()
	shuttingDown := cm.shuttingDown
	hasCB := cm.onDispatchGroupsChanged != nil
	cm.mu.RUnlock()

	if shuttingDown || !hasCB {
		return
	}

	select {
	case cm.dispatchNotifyCh <- struct{}{}:
	default:
	}
}

// -------------------------------------------------------------------
// Function: runDispatchNotifier
// -------------------------------------------------------------------
func (cm *ClusterManager) runDispatchNotifier() {
	defer cm.wg.Done()
	for {
		select {
		case <-cm.ctx.Done():
			return
		case <-cm.dispatchNotifyCh:
			if cm.isShuttingDown() || cm.ctx.Err() != nil {
				return
			}
			cm.mu.RLock()
			cb := cm.onDispatchGroupsChanged
			groups := cloneStrings(cm.self.DispatchGroups)
			cm.mu.RUnlock()
			if cb != nil {
				cb(groups)
			}
		}
	}
}

// -------------------------------------------------------------------
// Function: applyAssignmentsLocked
// -------------------------------------------------------------------
func (cm *ClusterManager) applyAssignmentsLocked(assignments map[string][]string) {
	if selfGroups, ok := assignments[cm.self.NodeID]; ok && len(selfGroups) > 0 {
		cm.self.DispatchGroups = cloneAndSortStrings(selfGroups)
	} else {
		cm.self.DispatchGroups = []string{defaultDispatchGroup}
	}

	for id, p := range cm.peers {
		if peerGroups, ok := assignments[id]; ok && len(peerGroups) > 0 {
			p.dispatchGroups = cloneAndSortStrings(peerGroups)
		} else if _, connected := cm.activeConns[id]; !connected {
			p.dispatchGroups = nil
		}
	}
}

// -------------------------------------------------------------------
// Function: OpenProxyStream
// -------------------------------------------------------------------
func (cm *ClusterManager) OpenProxyStream(ctx context.Context, group string, meta TunnelRequestMeta, body []byte) (*PendingStream, func(bool), error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}

	group = strings.TrimSpace(group)
	if group == "" {
		group = defaultDispatchGroup
	}

	cm.mu.Lock()
	if cm.shuttingDown {
		cm.mu.Unlock()
		return nil, nil, errors.New("cluster manager shutting down")
	}

	candidates := make([]string, 0)
	for id := range cm.activeConns {
		if p, ok := cm.peers[id]; ok {
			for _, g := range p.dispatchGroups {
				if g == group {
					candidates = append(candidates, id)
					break
				}
			}
		}
	}
	if len(candidates) == 0 {
		cm.mu.Unlock()
		return nil, nil, fmt.Errorf("no connected cluster node assigned to dispatch group %q", group)
	}

	sort.Strings(candidates)
	idx := cm.groupRR[group] % len(candidates)
	cm.groupRR[group] = (idx + 1) % len(candidates)
	peerID := candidates[idx]
	peerConn := cm.activeConns[peerID]
	selfCopy := cm.self
	selfCopy.DispatchGroups = cloneStrings(cm.self.DispatchGroups)
	cm.mu.Unlock()

	if peerConn == nil {
		return nil, nil, fmt.Errorf("no connected cluster node assigned to dispatch group %q", group)
	}

	if meta.ID == "" {
		meta.ID = newRequestID()
	}
	meta.HasBody = len(body) > 0

	startedAt := time.Now().UTC()
	if meta.StartTS > 0 {
		startedAt = time.Unix(0, meta.StartTS).UTC()
	}

	stream := &PendingStream{
		eventsCh:   make(chan StreamEvent, 256),
		reqID:      meta.ID,
		appKey:     buildAppKey(meta.AppName, meta.AppID),
		appName:    meta.AppName,
		appID:      meta.AppID,
		method:     meta.Method,
		path:       meta.Path,
		workerAddr: "cluster:" + peerID,
		startedAt:  startedAt,
	}
	entry := &clusterProxyEntry{
		stream:     stream,
		peerNodeID: peerID,
		doneCh:     make(chan struct{}),
	}

	cm.proxyMu.Lock()
	cm.pendingProxies[meta.ID] = entry
	cm.proxyMu.Unlock()

	reqMsg := ClusterMessage{
		Type:     "cluster_proxy_request",
		Node:     selfCopy,
		ProxyID:  meta.ID,
		ProxyReq: &meta,
		SentAt:   time.Now().UnixNano(),
	}
	if err := peerConn.writeJSONAndBinary(reqMsg, body); err != nil {
		cm.proxyMu.Lock()
		delete(cm.pendingProxies, meta.ID)
		cm.proxyMu.Unlock()
		close(entry.doneCh)
		return nil, nil, fmt.Errorf("failed forwarding request to cluster peer %s: %w", peerID, err)
	}

	var once sync.Once
	cleanup := func(success bool) {
		once.Do(func() {
			cm.proxyMu.Lock()
			delete(cm.pendingProxies, meta.ID)
			cm.proxyMu.Unlock()
			close(entry.doneCh)

			if !success {
				_ = peerConn.writeJSON(ClusterMessage{
					Type:    "cluster_proxy_cancel",
					Node:    cm.selfInfo(),
					ProxyID: meta.ID,
					SentAt:  time.Now().UnixNano(),
				})
			}
		})
	}

	return stream, cleanup, nil
}

// -------------------------------------------------------------------
// Function: handlePeerBinaryPayload
// -------------------------------------------------------------------
func (cm *ClusterManager) handlePeerBinaryPayload(peerConn *clusterPeerConn, msg ClusterMessage, body []byte) {
	switch msg.Type {
	case "cluster_proxy_request":
		if msg.ProxyReq != nil {
			reqCopy := *msg.ProxyReq
			if reqCopy.ID == "" {
				reqCopy.ID = msg.ProxyID
			}
			cm.dispatchClusterProxyRequest(peerConn, reqCopy, body)
		}

	case "cluster_proxy_response_chunk":
		if msg.ProxyFrame != nil {
			proxyID := firstNonEmpty(msg.ProxyID, msg.ProxyFrame.ID)
			cm.deliverProxyEvent(proxyID, *msg.ProxyFrame, body)
		}
	}
}

// -------------------------------------------------------------------
// Function: dispatchClusterProxyRequest
// -------------------------------------------------------------------
func (cm *ClusterManager) dispatchClusterProxyRequest(peerConn *clusterPeerConn, meta TunnelRequestMeta, body []byte) {
	if cm.isShuttingDown() || meta.ID == "" {
		return
	}

	proxyCtx, cancel := context.WithCancel(cm.ctx)
	cm.proxyMu.Lock()
	cm.inboundCancels[meta.ID] = &inboundProxyEntry{
		peerNodeID: peerConn.remoteID,
		cancel:     cancel,
	}
	cm.proxyMu.Unlock()

	cm.wg.Add(1)
	go cm.handleClusterProxyRequest(proxyCtx, cancel, peerConn, meta, body)
}

// -------------------------------------------------------------------
// Function: handleClusterProxyRequest
// -------------------------------------------------------------------
func (cm *ClusterManager) handleClusterProxyRequest(proxyCtx context.Context, cancel context.CancelFunc, peerConn *clusterPeerConn, meta TunnelRequestMeta, body []byte) {
	defer cm.wg.Done()
	defer func() {
		cm.proxyMu.Lock()
		delete(cm.inboundCancels, meta.ID)
		cm.proxyMu.Unlock()
		cancel()
	}()

	sendEnd := func(errMsg string) {
		endFrame := TunnelStreamFrame{
			Type:  "http_response_end",
			ID:    meta.ID,
			Error: errMsg,
		}
		_ = peerConn.writeJSON(ClusterMessage{
			Type:       "cluster_proxy_response_end",
			Node:       cm.selfInfo(),
			ProxyID:    meta.ID,
			ProxyFrame: &endFrame,
			SentAt:     time.Now().UnixNano(),
		})
	}

	cm.mu.RLock()
	tunnelReg := cm.tunnelReg
	cm.mu.RUnlock()

	if tunnelReg == nil {
		sendEnd("target cluster node has no tunnel registry")
		return
	}

	appKey := buildAppKey(meta.AppName, meta.AppID)
	stream, cleanup, err := tunnelReg.openStream(appKey, meta, body)
	if err != nil {
		if errors.Is(err, ErrTooManyInFlight) {
			startFrame := TunnelStreamFrame{
				Type:   "http_response_start",
				ID:     meta.ID,
				Status: http.StatusTooManyRequests,
				Headers: map[string][]string{
					"Retry-After":  {"1"},
					"Content-Type": {"text/plain; charset=utf-8"},
				},
			}
			_ = peerConn.writeJSON(ClusterMessage{
				Type:       "cluster_proxy_response_start",
				Node:       cm.selfInfo(),
				ProxyID:    meta.ID,
				ProxyFrame: &startFrame,
				SentAt:     time.Now().UnixNano(),
			})
			chunkBody := []byte(err.Error() + "\n")
			chunkFrame := TunnelStreamFrame{
				Type:    "http_response_chunk",
				ID:      meta.ID,
				HasBody: true,
			}
			_ = peerConn.writeJSONAndBinary(ClusterMessage{
				Type:       "cluster_proxy_response_chunk",
				Node:       cm.selfInfo(),
				ProxyID:    meta.ID,
				ProxyFrame: &chunkFrame,
				SentAt:     time.Now().UnixNano(),
			}, chunkBody)
			sendEnd("")
			return
		}
		sendEnd(err.Error())
		return
	}

	reqSucceeded := false
	defer func() {
		cleanup(reqSucceeded)
	}()

	for {
		select {
		case ev, ok := <-stream.eventsCh:
			if !ok {
				return
			}

			frameCopy := ev.frame
			frameCopy.ID = meta.ID

			switch frameCopy.Type {
			case "http_response_start":
				if err := peerConn.writeJSON(ClusterMessage{
					Type:       "cluster_proxy_response_start",
					Node:       cm.selfInfo(),
					ProxyID:    meta.ID,
					ProxyFrame: &frameCopy,
					SentAt:     time.Now().UnixNano(),
				}); err != nil {
					return
				}

			case "http_response_chunk":
				frameCopy.HasBody = len(ev.body) > 0
				if err := peerConn.writeJSONAndBinary(ClusterMessage{
					Type:       "cluster_proxy_response_chunk",
					Node:       cm.selfInfo(),
					ProxyID:    meta.ID,
					ProxyFrame: &frameCopy,
					SentAt:     time.Now().UnixNano(),
				}, ev.body); err != nil {
					return
				}

			case "http_response_end":
				if frameCopy.Error == "" {
					reqSucceeded = true
				}
				_ = peerConn.writeJSON(ClusterMessage{
					Type:       "cluster_proxy_response_end",
					Node:       cm.selfInfo(),
					ProxyID:    meta.ID,
					ProxyFrame: &frameCopy,
					SentAt:     time.Now().UnixNano(),
				})
				return
			}

		case <-proxyCtx.Done():
			return
		}
	}
}

// -------------------------------------------------------------------
// Function: deliverProxyEvent
// -------------------------------------------------------------------
func (cm *ClusterManager) deliverProxyEvent(proxyID string, frame TunnelStreamFrame, body []byte) {
	if proxyID == "" {
		return
	}

	cm.proxyMu.Lock()
	entry, ok := cm.pendingProxies[proxyID]
	cm.proxyMu.Unlock()
	if !ok || entry == nil {
		return
	}

	if frame.ID == "" {
		frame.ID = proxyID
	}

	select {
	case entry.stream.eventsCh <- StreamEvent{frame: frame, body: body}:
	case <-entry.doneCh:
	case <-cm.ctx.Done():
	}
}

// -------------------------------------------------------------------
// Function: cancelInboundProxy
// -------------------------------------------------------------------
func (cm *ClusterManager) cancelInboundProxy(proxyID string) {
	if proxyID == "" {
		return
	}
	cm.proxyMu.Lock()
	entry, ok := cm.inboundCancels[proxyID]
	cm.proxyMu.Unlock()
	if ok && entry != nil && entry.cancel != nil {
		entry.cancel()
	}
}

// -------------------------------------------------------------------
// Function: failProxiesForPeer
// -------------------------------------------------------------------
func (cm *ClusterManager) failProxiesForPeer(peerNodeID string, reason string) {
	if peerNodeID == "" {
		return
	}

	var failedOutbound []*clusterProxyEntry
	var failedIDs []string
	var cancels []context.CancelFunc

	cm.proxyMu.Lock()
	for id, entry := range cm.pendingProxies {
		if entry.peerNodeID == peerNodeID {
			failedOutbound = append(failedOutbound, entry)
			failedIDs = append(failedIDs, id)
		}
	}
	for _, entry := range cm.inboundCancels {
		if entry.peerNodeID == peerNodeID && entry.cancel != nil {
			cancels = append(cancels, entry.cancel)
		}
	}
	cm.proxyMu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}

	for i, entry := range failedOutbound {
		select {
		case entry.stream.eventsCh <- StreamEvent{
			frame: TunnelStreamFrame{
				Type:  "http_response_end",
				ID:    failedIDs[i],
				Error: reason,
			},
		}:
		default:
		}
	}
}

// -------------------------------------------------------------------
// Function: failAllProxies
// -------------------------------------------------------------------
func (cm *ClusterManager) failAllProxies(reason string) {
	var failedOutbound []*clusterProxyEntry
	var failedIDs []string
	var cancels []context.CancelFunc

	cm.proxyMu.Lock()
	for id, entry := range cm.pendingProxies {
		failedOutbound = append(failedOutbound, entry)
		failedIDs = append(failedIDs, id)
	}
	for _, entry := range cm.inboundCancels {
		if entry.cancel != nil {
			cancels = append(cancels, entry.cancel)
		}
	}
	cm.proxyMu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}

	for i, entry := range failedOutbound {
		select {
		case entry.stream.eventsCh <- StreamEvent{
			frame: TunnelStreamFrame{
				Type:  "http_response_end",
				ID:    failedIDs[i],
				Error: reason,
			},
		}:
		default:
		}
	}
}

// -------------------------------------------------------------------
// Function: cloneStrings
// -------------------------------------------------------------------
func cloneStrings(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	dst := make([]string, len(src))
	copy(dst, src)
	return dst
}

// -------------------------------------------------------------------
// Function: cloneAndSortStrings
// -------------------------------------------------------------------
func cloneAndSortStrings(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	dst := make([]string, len(src))
	copy(dst, src)
	sort.Strings(dst)
	return dst
}

// -------------------------------------------------------------------
// Function: stringSlicesEqual
// -------------------------------------------------------------------
func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// -------------------------------------------------------------------
// Function: cloneAssignmentsMap
// -------------------------------------------------------------------
func cloneAssignmentsMap(src map[string][]string) map[string][]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string][]string, len(src))
	for k, v := range src {
		dst[k] = cloneStrings(v)
	}
	return dst
}
