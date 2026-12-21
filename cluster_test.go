package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func newTestClusterNode(t *testing.T, nodeID string, modify func(*ClusterConfig), customize func(*ClusterManager)) *ClusterManager {
	t.Helper()

	cfg := ClusterConfig{
		Enabled:           true,
		NodeID:            nodeID,
		Port:              defaultClusterPort,
		WSPath:            defaultClusterWSPath,
		StatusPath:        defaultClusterStatusPath,
		DiscoveryEnabled:  false,
		DiscoveryPort:     defaultClusterDiscoveryPort,
		DiscoveryAddr:     defaultClusterDiscoveryAddr,
		DiscoveryInterval: 50 * time.Millisecond,
		HeartbeatInterval: 75 * time.Millisecond,
		PeerTimeout:       450 * time.Millisecond,
		ReconnectInterval: 50 * time.Millisecond,
		ReadTimeout:       2 * time.Second,
		WriteTimeout:      2 * time.Second,
		IdleTimeout:       5 * time.Second,
	}
	if modify != nil {
		modify(&cfg)
	}

	cm := NewClusterManager(cfg)
	cm.listenAddr = "127.0.0.1:0"
	if customize != nil {
		customize(cm)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = cm.Shutdown(ctx)
	})

	return cm
}

func findFreeLoopbackAddr(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed reserving free loopback addr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func findClusterPeer(snap ClusterSnapshot, nodeID string) (ClusterPeerMetrics, bool) {
	for _, p := range snap.Peers {
		if p.NodeID == nodeID {
			return p, true
		}
	}
	return ClusterPeerMetrics{}, false
}

func TestClusterStaticTwoNodeMesh(t *testing.T) {
	nodeB := newTestClusterNode(t, "node-b", nil, nil)
	if err := nodeB.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}
	// Verify Start is idempotent.
	if err := nodeB.Start(); err != nil {
		t.Fatalf("second nodeB.Start failed: %v", err)
	}

	nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.ListenAddr()}
	}, nil)
	if err := nodeA.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "nodeA and nodeB to connect", func() bool {
		return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
	})

	snapA := nodeA.Snapshot()
	if !snapA.Enabled || snapA.Self.NodeID != "node-a" || snapA.KnownPeers != 1 || snapA.ConnectedPeers != 1 {
		t.Fatalf("unexpected nodeA snapshot: %+v", snapA)
	}
	peerBOnA, ok := findClusterPeer(snapA, "node-b")
	if !ok {
		t.Fatalf("expected node-b in nodeA peers, got %+v", snapA.Peers)
	}
	if peerBOnA.Status != "connected" || peerBOnA.Direction != "outbound" || peerBOnA.Source != "static" {
		t.Fatalf("unexpected node-b peer metadata on nodeA: %+v", peerBOnA)
	}
	if peerBOnA.AdvertiseAddr != nodeB.AdvertiseAddr() {
		t.Fatalf("expected peerB AdvertiseAddr=%q, got %q", nodeB.AdvertiseAddr(), peerBOnA.AdvertiseAddr)
	}
	if peerBOnA.ConnectedAt.IsZero() || peerBOnA.LastSeen.IsZero() {
		t.Fatalf("expected non-zero ConnectedAt and LastSeen on nodeA, got %+v", peerBOnA)
	}

	snapB := nodeB.Snapshot()
	if !snapB.Enabled || snapB.Self.NodeID != "node-b" || snapB.KnownPeers != 1 || snapB.ConnectedPeers != 1 {
		t.Fatalf("unexpected nodeB snapshot: %+v", snapB)
	}
	peerAOnB, ok := findClusterPeer(snapB, "node-a")
	if !ok {
		t.Fatalf("expected node-a in nodeB peers, got %+v", snapB.Peers)
	}
	if peerAOnB.Status != "connected" || peerAOnB.Direction != "inbound" || peerAOnB.Source != "inbound" {
		t.Fatalf("unexpected node-a peer metadata on nodeB: %+v", peerAOnB)
	}
	if peerAOnB.AdvertiseAddr != nodeA.AdvertiseAddr() {
		t.Fatalf("expected peerA AdvertiseAddr=%q, got %q", nodeA.AdvertiseAddr(), peerAOnB.AdvertiseAddr)
	}

	// Verify persistent WebSocket remains open across multiple heartbeat cycles.
	time.Sleep(220 * time.Millisecond)
	if nodeA.Snapshot().ConnectedPeers != 1 || nodeB.Snapshot().ConnectedPeers != 1 {
		t.Fatalf("expected persistent mesh to remain connected, got A=%d B=%d",
			nodeA.Snapshot().ConnectedPeers, nodeB.Snapshot().ConnectedPeers)
	}
}

func TestClusterThreeNodeGossipMesh(t *testing.T) {
	nodeB := newTestClusterNode(t, "node-b", nil, nil)
	if err := nodeB.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.ListenAddr()}
	}, nil)
	if err := nodeA.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "nodeA and nodeB initial link", func() bool {
		return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
	})

	nodeC := newTestClusterNode(t, "node-c", func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.ListenAddr()}
	}, nil)
	if err := nodeC.Start(); err != nil {
		t.Fatalf("nodeC.Start failed: %v", err)
	}

	waitForCondition(t, 4*time.Second, "3-node full mesh convergence via gossip", func() bool {
		return nodeA.Snapshot().ConnectedPeers == 2 &&
			nodeB.Snapshot().ConnectedPeers == 2 &&
			nodeC.Snapshot().ConnectedPeers == 2
	})

	// Verify deterministic sorting and full peer visibility on all 3 nodes.
	for _, tc := range []struct {
		name     string
		node     *ClusterManager
		expected []string
	}{
		{"node-a", nodeA, []string{"node-b", "node-c"}},
		{"node-b", nodeB, []string{"node-a", "node-c"}},
		{"node-c", nodeC, []string{"node-a", "node-b"}},
	} {
		snap := tc.node.Snapshot()
		if snap.KnownPeers != 2 || len(snap.Peers) != 2 {
			t.Fatalf("%s expected 2 known peers, got %+v", tc.name, snap)
		}
		for i, wantID := range tc.expected {
			if snap.Peers[i].NodeID != wantID {
				t.Fatalf("%s peer[%d] expected sorted NodeID %q, got %q", tc.name, i, wantID, snap.Peers[i].NodeID)
			}
			if snap.Peers[i].Status != "connected" {
				t.Fatalf("%s peer %q expected connected, got %q", tc.name, wantID, snap.Peers[i].Status)
			}
		}
	}

	// Between nodeA and nodeC, at least one side must have learned the other via gossip.
	peerCOnA, _ := findClusterPeer(nodeA.Snapshot(), "node-c")
	peerAOnC, _ := findClusterPeer(nodeC.Snapshot(), "node-a")
	if peerCOnA.Source != "gossip" && peerAOnC.Source != "gossip" {
		t.Fatalf("expected gossip source attribution between node-a and node-c, got A->C=%q C->A=%q",
			peerCOnA.Source, peerAOnC.Source)
	}
}

func TestClusterMutualDialTieBreakingAndSelfRejection(t *testing.T) {
	t.Run("simultaneous_mutual_dial_tie_breaking", func(t *testing.T) {
		addrA := findFreeLoopbackAddr(t)
		addrB := findFreeLoopbackAddr(t)

		nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
			cfg.Peers = []string{addrB}
		}, func(cm *ClusterManager) {
			cm.listenAddr = addrA
		})
		nodeB := newTestClusterNode(t, "node-b", func(cfg *ClusterConfig) {
			cfg.Peers = []string{addrA}
		}, func(cm *ClusterManager) {
			cm.listenAddr = addrB
		})

		startGate := make(chan struct{})
		var wg sync.WaitGroup
		errCh := make(chan error, 2)

		wg.Add(2)
		go func() {
			defer wg.Done()
			<-startGate
			if err := nodeA.Start(); err != nil {
				errCh <- err
			}
		}()
		go func() {
			defer wg.Done()
			<-startGate
			if err := nodeB.Start(); err != nil {
				errCh <- err
			}
		}()

		close(startGate)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent Start failed: %v", err)
		}

		// Deterministic tie-breaker: "node-a" < "node-b" => node-a keeps "outbound", node-b keeps "inbound".
		waitForCondition(t, 4*time.Second, "tie-broken mutual connection convergence", func() bool {
			snapA := nodeA.Snapshot()
			snapB := nodeB.Snapshot()
			if snapA.ConnectedPeers != 1 || snapB.ConnectedPeers != 1 {
				return false
			}
			pB, okB := findClusterPeer(snapA, "node-b")
			pA, okA := findClusterPeer(snapB, "node-a")
			return okB && okA && pB.Direction == "outbound" && pA.Direction == "inbound"
		})

		initialPeerB, _ := findClusterPeer(nodeA.Snapshot(), "node-b")
		initialPeerA, _ := findClusterPeer(nodeB.Snapshot(), "node-a")

		// Ensure no flapping across multiple reconnect/heartbeat intervals.
		time.Sleep(250 * time.Millisecond)

		afterSnapA := nodeA.Snapshot()
		afterSnapB := nodeB.Snapshot()
		if afterSnapA.ConnectedPeers != 1 || afterSnapB.ConnectedPeers != 1 {
			t.Fatalf("expected stable 1 connection after tie-break, got A=%d B=%d",
				afterSnapA.ConnectedPeers, afterSnapB.ConnectedPeers)
		}
		afterPeerB, _ := findClusterPeer(afterSnapA, "node-b")
		afterPeerA, _ := findClusterPeer(afterSnapB, "node-a")
		if afterPeerB.Direction != "outbound" || afterPeerA.Direction != "inbound" {
			t.Fatalf("unexpected directions after settle: A->B=%q B->A=%q", afterPeerB.Direction, afterPeerA.Direction)
		}
		if !afterPeerB.ConnectedAt.Equal(initialPeerB.ConnectedAt) || !afterPeerA.ConnectedAt.Equal(initialPeerA.ConnectedAt) {
			t.Fatalf("connection flapped after tie-break: A ConnectedAt %v->%v, B ConnectedAt %v->%v",
				initialPeerB.ConnectedAt, afterPeerB.ConnectedAt, initialPeerA.ConnectedAt, afterPeerA.ConnectedAt)
		}
	})

	t.Run("self_connection_and_self_peer_ignored", func(t *testing.T) {
		selfAddr := findFreeLoopbackAddr(t)
		nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
			// Listing own address in static peers should be ignored.
			cfg.Peers = []string{selfAddr}
		}, func(cm *ClusterManager) {
			cm.listenAddr = selfAddr
		})
		if err := nodeA.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		// Explicitly adding self address should also be ignored.
		nodeA.addPeerTarget(nodeA.ListenAddr(), "", "", "static")

		// Direct WS connection sending nodeA's own NodeID in node_hello must be rejected.
		wsURL := "ws://" + nodeA.ListenAddr() + defaultClusterWSPath
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("dialing nodeA ws failed: %v", err)
		}
		defer conn.Close()

		// Read nodeA's initial node_hello.
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, _, err := conn.ReadMessage(); err != nil {
			t.Fatalf("reading nodeA hello failed: %v", err)
		}

		// Send spoofed self node_hello.
		if err := conn.WriteJSON(ClusterMessage{
			Type: "node_hello",
			Node: ClusterNodeInfo{
				NodeID:        "node-a",
				AdvertiseAddr: nodeA.AdvertiseAddr(),
				WSPath:        defaultClusterWSPath,
			},
			SentAt: time.Now().UnixNano(),
		}); err != nil {
			t.Fatalf("writing self node_hello failed: %v", err)
		}

		// Expect nodeA to close the self connection.
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, _, err := conn.ReadMessage(); err == nil {
			t.Fatalf("expected nodeA to close self-connection, but read succeeded")
		}

		time.Sleep(100 * time.Millisecond)
		snap := nodeA.Snapshot()
		if snap.ConnectedPeers != 0 || snap.KnownPeers != 0 {
			t.Fatalf("expected 0 connected/known peers after self-dial attempts, got %+v", snap)
		}
	})
}

func TestClusterAuthenticationAndDiscoveryMAC(t *testing.T) {
	const secretToken = "super-secret-cluster-token-123"

	t.Run("matching_auth_token_succeeds", func(t *testing.T) {
		nodeB := newTestClusterNode(t, "node-b", func(cfg *ClusterConfig) {
			cfg.AuthToken = secretToken
		}, nil)
		if err := nodeB.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}

		nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
			cfg.AuthToken = secretToken
			cfg.Peers = []string{nodeB.ListenAddr()}
		}, nil)
		if err := nodeA.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		waitForCondition(t, 3*time.Second, "authenticated nodes to connect", func() bool {
			return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
		})
	})

	t.Run("missing_and_wrong_ws_token_rejected_with_401", func(t *testing.T) {
		nodeB := newTestClusterNode(t, "node-b", func(cfg *ClusterConfig) {
			cfg.AuthToken = secretToken
		}, nil)
		if err := nodeB.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}

		wsURL := "ws://" + nodeB.ListenAddr() + defaultClusterWSPath

		// Missing token.
		_, respMissing, errMissing := websocket.DefaultDialer.Dial(wsURL, nil)
		if errMissing == nil {
			t.Fatal("expected WS dial with missing token to fail")
		}
		if respMissing == nil || respMissing.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 Unauthorized for missing token, got %v", respMissing)
		}

		// Wrong token.
		wrongHdr := http.Header{}
		wrongHdr.Set(clusterAuthHeader, "wrong-token")
		_, respWrong, errWrong := websocket.DefaultDialer.Dial(wsURL, wrongHdr)
		if errWrong == nil {
			t.Fatal("expected WS dial with wrong token to fail")
		}
		if respWrong == nil || respWrong.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 Unauthorized for wrong token, got %v", respWrong)
		}

		// Peer node with wrong token must never register as connected.
		nodeBad := newTestClusterNode(t, "node-bad", func(cfg *ClusterConfig) {
			cfg.AuthToken = "wrong-token"
			cfg.Peers = []string{nodeB.ListenAddr()}
		}, nil)
		if err := nodeBad.Start(); err != nil {
			t.Fatalf("nodeBad.Start failed: %v", err)
		}

		time.Sleep(200 * time.Millisecond)
		if nodeB.Snapshot().ConnectedPeers != 0 || nodeBad.Snapshot().ConnectedPeers != 0 {
			t.Fatalf("expected 0 connected peers with mismatched token, got B=%d bad=%d",
				nodeB.Snapshot().ConnectedPeers, nodeBad.Snapshot().ConnectedPeers)
		}
	})

	t.Run("discovery_packet_hmac_and_validation", func(t *testing.T) {
		nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
			cfg.AuthToken = secretToken
		}, nil)
		if err := nodeA.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		nodeB := newTestClusterNode(t, "node-b", func(cfg *ClusterConfig) {
			cfg.AuthToken = secretToken
		}, nil)
		if err := nodeB.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}

		pktBytes, err := nodeA.BuildDiscoveryPacket()
		if err != nil {
			t.Fatalf("BuildDiscoveryPacket failed: %v", err)
		}

		// Plaintext token must NEVER appear in UDP packet bytes.
		if bytes.Contains(pktBytes, []byte(secretToken)) {
			t.Fatalf("discovery packet leaked plaintext auth token: %s", string(pktBytes))
		}

		var validPkt ClusterDiscoveryPacket
		if err := json.Unmarshal(pktBytes, &validPkt); err != nil {
			t.Fatalf("failed unmarshaling discovery packet: %v", err)
		}
		if validPkt.Magic != clusterDiscoveryMagic {
			t.Fatalf("expected Magic=%q, got %q", clusterDiscoveryMagic, validPkt.Magic)
		}
		if validPkt.AuthMAC == "" {
			t.Fatal("expected non-empty AuthMAC when AuthToken is set")
		}

		// Negative validation cases on nodeB (all must return false).
		invalidCases := []struct {
			name   string
			mutate func(p ClusterDiscoveryPacket) []byte
			target *ClusterManager
		}{
			{
				name: "empty_bytes",
				mutate: func(ClusterDiscoveryPacket) []byte {
					return nil
				},
				target: nodeB,
			},
			{
				name: "malformed_json",
				mutate: func(ClusterDiscoveryPacket) []byte {
					return []byte("{not-json")
				},
				target: nodeB,
			},
			{
				name: "tampered_auth_mac",
				mutate: func(p ClusterDiscoveryPacket) []byte {
					p.AuthMAC = strings.Repeat("0", len(p.AuthMAC))
					b, _ := json.Marshal(p)
					return b
				},
				target: nodeB,
			},
			{
				name: "missing_auth_mac",
				mutate: func(p ClusterDiscoveryPacket) []byte {
					p.AuthMAC = ""
					b, _ := json.Marshal(p)
					return b
				},
				target: nodeB,
			},
			{
				name: "tampered_payload_with_original_mac",
				mutate: func(p ClusterDiscoveryPacket) []byte {
					p.Node.HTTPPort = 9999
					b, _ := json.Marshal(p)
					return b
				},
				target: nodeB,
			},
			{
				name: "wrong_magic",
				mutate: func(p ClusterDiscoveryPacket) []byte {
					p.Magic = "other-cluster-v1"
					p.AuthMAC = computeDiscoveryMAC(p, secretToken)
					b, _ := json.Marshal(p)
					return b
				},
				target: nodeB,
			},
			{
				name: "empty_node_id",
				mutate: func(p ClusterDiscoveryPacket) []byte {
					p.Node.NodeID = "   "
					p.AuthMAC = computeDiscoveryMAC(p, secretToken)
					b, _ := json.Marshal(p)
					return b
				},
				target: nodeB,
			},
			{
				name: "own_node_id_ignored",
				mutate: func(p ClusterDiscoveryPacket) []byte {
					b, _ := json.Marshal(p)
					return b
				},
				target: nodeA,
			},
		}

		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				if accepted := tc.target.HandleDiscoveryPacket(tc.mutate(validPkt), "127.0.0.1"); accepted {
					t.Fatalf("expected HandleDiscoveryPacket to reject case %q", tc.name)
				}
			})
		}

		// Valid signed packet must be accepted and establish a UDP-sourced connection.
		if !nodeB.HandleDiscoveryPacket(pktBytes, "127.0.0.1") {
			t.Fatal("expected valid signed discovery packet to be accepted by nodeB")
		}
		waitForCondition(t, 3*time.Second, "nodeB to connect to nodeA after valid discovery packet", func() bool {
			return nodeB.Snapshot().ConnectedPeers == 1 && nodeA.Snapshot().ConnectedPeers == 1
		})
	})
}

func TestClusterUDPDiscovery(t *testing.T) {
	t.Run("resolve_unspecified_advertise_addr_from_sender_ip", func(t *testing.T) {
		unitCases := []struct {
			advertise string
			senderIP  string
			want      string
		}{
			{"0.0.0.0:11807", "192.168.1.42", "192.168.1.42:11807"},
			{"[::]:11807", "10.0.0.5", "10.0.0.5:11807"},
			{":11807", "10.0.0.6", "10.0.0.6:11807"},
			{"0.0.0.0:11807", "", ""},
			{"10.20.30.40:11807", "192.168.1.42", "10.20.30.40:11807"},
		}
		for _, tc := range unitCases {
			got := resolvePeerAdvertiseAddr(tc.advertise, tc.senderIP)
			if got != tc.want {
				t.Fatalf("resolvePeerAdvertiseAddr(%q, %q) = %q, want %q", tc.advertise, tc.senderIP, got, tc.want)
			}
		}

		// Verify HandleDiscoveryPacket resolves 0.0.0.0:<port> and [::]:<port> via senderIP and connects.
		for _, unspecHost := range []string{"0.0.0.0", "::"} {
			t.Run("handle_packet_"+unspecHost, func(t *testing.T) {
				nodeB := newTestClusterNode(t, "node-b", nil, nil)
				if err := nodeB.Start(); err != nil {
					t.Fatalf("nodeB.Start failed: %v", err)
				}
				_, portB, err := net.SplitHostPort(nodeB.ListenAddr())
				if err != nil {
					t.Fatalf("SplitHostPort failed: %v", err)
				}

				nodeA := newTestClusterNode(t, "node-a", nil, nil)
				if err := nodeA.Start(); err != nil {
					t.Fatalf("nodeA.Start failed: %v", err)
				}

				pkt := ClusterDiscoveryPacket{
					Magic: clusterDiscoveryMagic,
					Node: ClusterNodeInfo{
						NodeID:        "node-b",
						AdvertiseAddr: net.JoinHostPort(unspecHost, portB),
						WSPath:        defaultClusterWSPath,
						Status:        "available",
					},
				}
				raw, err := json.Marshal(pkt)
				if err != nil {
					t.Fatalf("marshal packet failed: %v", err)
				}

				if !nodeA.HandleDiscoveryPacket(raw, "127.0.0.1") {
					t.Fatalf("expected HandleDiscoveryPacket to accept unspecified addr %s", pkt.Node.AdvertiseAddr)
				}

				waitForCondition(t, 3*time.Second, "nodeA to connect via resolved senderIP", func() bool {
					return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
				})

				peerB, ok := findClusterPeer(nodeA.Snapshot(), "node-b")
				if !ok || peerB.Source != "udp" || peerB.Status != "connected" {
					t.Fatalf("unexpected peerB state after HandleDiscoveryPacket: ok=%v peer=%+v", ok, peerB)
				}
			})
		}
	})

	t.Run("end_to_end_loopback_udp_discovery", func(t *testing.T) {
		// Create a local UDP sink so nodeA's own announcer never sends to LAN broadcast.
		udpSink, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed creating local UDP sink: %v", err)
		}
		defer udpSink.Close()

		const udpToken = "loopback-udp-token"

		nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
			cfg.DiscoveryEnabled = true
			cfg.DiscoveryInterval = 50 * time.Millisecond
			cfg.AuthToken = udpToken
			cfg.Peers = nil
		}, func(cm *ClusterManager) {
			cm.discoveryListenAddr = "127.0.0.1:0"
			cm.discoveryTargetAddr = udpSink.LocalAddr().String()
		})
		if err := nodeA.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}
		if nodeA.DiscoveryListenAddr() == "" {
			t.Fatal("expected nodeA.DiscoveryListenAddr to be populated")
		}

		nodeB := newTestClusterNode(t, "node-b", func(cfg *ClusterConfig) {
			cfg.DiscoveryEnabled = true
			cfg.DiscoveryInterval = 50 * time.Millisecond
			cfg.AuthToken = udpToken
			cfg.Peers = nil
		}, func(cm *ClusterManager) {
			cm.discoveryListenAddr = "127.0.0.1:0"
			cm.discoveryTargetAddr = nodeA.DiscoveryListenAddr()
		})
		if err := nodeB.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}

		waitForCondition(t, 4*time.Second, "nodeA to discover nodeB over loopback UDP and connect", func() bool {
			return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
		})

		peerBOnA, ok := findClusterPeer(nodeA.Snapshot(), "node-b")
		if !ok {
			t.Fatalf("expected node-b in nodeA peers, got %+v", nodeA.Snapshot().Peers)
		}
		if peerBOnA.Source != "udp" || peerBOnA.Status != "connected" {
			t.Fatalf("expected node-b discovered with source=udp status=connected, got %+v", peerBOnA)
		}
	})
}

func TestClusterSetAvailabilityBroadcast(t *testing.T) {
	var statusMsgCount atomic.Int32

	nodeB := newTestClusterNode(t, "node-b", nil, func(cm *ClusterManager) {
		cm.onMessage = func(remoteNodeID string, msg ClusterMessage) {
			if remoteNodeID == "node-a" && msg.Type == "node_status" {
				statusMsgCount.Add(1)
			}
		}
	})
	if err := nodeB.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.ListenAddr()}
	}, nil)
	if err := nodeA.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "nodeA and nodeB connection", func() bool {
		return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
	})

	nodeA.SetAvailability(true, 8080, true, 8443, "available")

	waitForCondition(t, 3*time.Second, "nodeB to receive node_status availability update", func() bool {
		if statusMsgCount.Load() < 1 {
			return false
		}
		peerA, ok := findClusterPeer(nodeB.Snapshot(), "node-a")
		return ok && peerA.HTTPActive && peerA.HTTPPort == 8080 && peerA.HTTPSActive && peerA.HTTPSPort == 8443
	})

	selfA := nodeA.Snapshot().Self
	if !selfA.HTTPActive || selfA.HTTPPort != 8080 || !selfA.HTTPSActive || selfA.HTTPSPort != 8443 || selfA.Status != "available" {
		t.Fatalf("unexpected nodeA self availability: %+v", selfA)
	}

	// Update availability again (disable HTTP, change HTTPS port) and verify propagation.
	nodeA.SetAvailability(false, 8080, true, 9443, "degraded")

	waitForCondition(t, 3*time.Second, "nodeB to receive second availability update", func() bool {
		peerA, ok := findClusterPeer(nodeB.Snapshot(), "node-a")
		return ok && !peerA.HTTPActive && peerA.HTTPPort == 0 && peerA.HTTPSActive && peerA.HTTPSPort == 9443
	})
}

func TestClusterHeartbeatsAndRTT(t *testing.T) {
	var acksOnA atomic.Int32
	var acksOnB atomic.Int32

	nodeB := newTestClusterNode(t, "node-b", func(cfg *ClusterConfig) {
		cfg.HeartbeatInterval = 50 * time.Millisecond
		cfg.PeerTimeout = 300 * time.Millisecond
	}, func(cm *ClusterManager) {
		cm.onMessage = func(remoteNodeID string, msg ClusterMessage) {
			if msg.Type == "node_heartbeat_ack" {
				acksOnB.Add(1)
			}
		}
	})
	if err := nodeB.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.ListenAddr()}
		cfg.HeartbeatInterval = 50 * time.Millisecond
		cfg.PeerTimeout = 300 * time.Millisecond
	}, func(cm *ClusterManager) {
		cm.onMessage = func(remoteNodeID string, msg ClusterMessage) {
			if msg.Type == "node_heartbeat_ack" {
				acksOnA.Add(1)
			}
		}
	})
	if err := nodeA.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "initial connection", func() bool {
		return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
	})

	initialPeerB, _ := findClusterPeer(nodeA.Snapshot(), "node-b")
	initialLastSeen := initialPeerB.LastSeen

	// Wait beyond PeerTimeout (300ms) while heartbeats (50ms) keep the connection alive.
	time.Sleep(420 * time.Millisecond)

	waitForCondition(t, 2*time.Second, "heartbeat acks on both nodes", func() bool {
		return acksOnA.Load() >= 3 && acksOnB.Load() >= 3
	})

	snapA := nodeA.Snapshot()
	snapB := nodeB.Snapshot()
	if snapA.ConnectedPeers != 1 || snapB.ConnectedPeers != 1 {
		t.Fatalf("expected nodes to stay connected beyond PeerTimeout, got A=%d B=%d",
			snapA.ConnectedPeers, snapB.ConnectedPeers)
	}

	peerB, ok := findClusterPeer(snapA, "node-b")
	if !ok {
		t.Fatalf("expected node-b in nodeA peers")
	}
	if !peerB.LastSeen.After(initialLastSeen) {
		t.Fatalf("expected LastSeen to advance after heartbeats: initial=%v after=%v", initialLastSeen, peerB.LastSeen)
	}
	if peerB.LastRTTMs < 0 || peerB.LastRTTMs >= 1000 {
		t.Fatalf("expected reasonable LastRTTMs in [0, 1000), got %d", peerB.LastRTTMs)
	}
}

func TestClusterUnexpectedDisconnectAndAutoReconnect(t *testing.T) {
	addrB := findFreeLoopbackAddr(t)

	nodeB1 := newTestClusterNode(t, "node-b", nil, func(cm *ClusterManager) {
		cm.listenAddr = addrB
	})
	if err := nodeB1.Start(); err != nil {
		t.Fatalf("nodeB1.Start failed: %v", err)
	}

	nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
		cfg.Peers = []string{addrB}
		cfg.ReconnectInterval = 50 * time.Millisecond
		cfg.HeartbeatInterval = 60 * time.Millisecond
		cfg.PeerTimeout = 300 * time.Millisecond
	}, nil)
	if err := nodeA.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "nodeA connected to nodeB1", func() bool {
		return nodeA.Snapshot().ConnectedPeers == 1 && nodeB1.Snapshot().ConnectedPeers == 1
	})

	// Simulate an abrupt drop (without sending node_bye) by closing sockets directly first.
	nodeB1.mu.RLock()
	wsSrv := nodeB1.wsServer
	conns := make([]*clusterPeerConn, 0, len(nodeB1.activeConns))
	for _, c := range nodeB1.activeConns {
		conns = append(conns, c)
	}
	nodeB1.mu.RUnlock()

	if wsSrv != nil {
		_ = wsSrv.Close()
	}
	for _, c := range conns {
		c.close()
	}

	// Wait for nodeA to observe the abrupt drop and transition to "reconnecting".
	waitForCondition(t, 3*time.Second, "nodeA to transition peer to reconnecting", func() bool {
		snap := nodeA.Snapshot()
		if snap.ConnectedPeers != 0 {
			return false
		}
		peerB, ok := findClusterPeer(snap, "node-b")
		return ok && peerB.Status == "reconnecting"
	})

	// Finish cleaning up nodeB1's goroutines before rebinding the same address.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = nodeB1.Shutdown(ctx)

	// Restart node-b on the same address; nodeA should automatically reconnect.
	nodeB2 := newTestClusterNode(t, "node-b", nil, func(cm *ClusterManager) {
		cm.listenAddr = addrB
	})
	if err := nodeB2.Start(); err != nil {
		t.Fatalf("nodeB2.Start failed: %v", err)
	}

	waitForCondition(t, 4*time.Second, "nodeA to auto-reconnect to nodeB2", func() bool {
		snapA := nodeA.Snapshot()
		snapB2 := nodeB2.Snapshot()
		if snapA.ConnectedPeers != 1 || snapB2.ConnectedPeers != 1 {
			return false
		}
		peerB, ok := findClusterPeer(snapA, "node-b")
		return ok && peerB.Status == "connected"
	})
}

func TestClusterGracefulShutdownAndIdempotency(t *testing.T) {
	var receivedBye atomic.Bool

	nodeB := newTestClusterNode(t, "node-b", nil, nil)
	if err := nodeB.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.ListenAddr()}
	}, func(cm *ClusterManager) {
		cm.onMessage = func(remoteNodeID string, msg ClusterMessage) {
			if remoteNodeID == "node-b" && msg.Type == "node_bye" {
				receivedBye.Store(true)
			}
		}
	})
	if err := nodeA.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "nodeA and nodeB connection", func() bool {
		return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := nodeB.Shutdown(ctx); err != nil {
		t.Fatalf("first nodeB.Shutdown failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "nodeA to receive node_bye and mark node-b disconnected", func() bool {
		if !receivedBye.Load() {
			return false
		}
		snap := nodeA.Snapshot()
		if snap.ConnectedPeers != 0 {
			return false
		}
		peerB, ok := findClusterPeer(snap, "node-b")
		return ok && peerB.Status == "disconnected"
	})

	// Second Shutdown call must be safe and idempotent.
	if err := nodeB.Shutdown(ctx); err != nil {
		t.Fatalf("second nodeB.Shutdown failed: %v", err)
	}

	// Start after Shutdown must return an error.
	if err := nodeB.Start(); err == nil {
		t.Fatal("expected nodeB.Start after Shutdown to return an error")
	}
}

func TestClusterHTTPStatusAndMetricsEndpoints(t *testing.T) {
	nodeB := newTestClusterNode(t, "node-b", nil, nil)
	if err := nodeB.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.ListenAddr()}
	}, nil)
	if err := nodeA.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, "nodeA and nodeB connection", func() bool {
		return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
	})
	nodeA.SetAvailability(true, 8080, false, 0, "available")

	reg := NewTunnelStart(512, nil)

	httpServer := httptest.NewServer(newPrimaryMuxWithCluster(reg, "/gara_health", true, defaultMetricsPath, nil, "", nodeA, "/__cluster"))
	defer httpServer.Close()

	httpsCustomServer := httptest.NewTLSServer(newPrimaryMuxWithCluster(reg, "/gara_health", true, defaultMetricsPath, nil, "", nodeA, "/__custom_cluster"))
	defer httpsCustomServer.Close()

	plainServer := httptest.NewServer(newPrimaryMux(reg, "/gara_health", true, defaultMetricsPath, nil, ""))
	defer plainServer.Close()

	// 1. GET /__cluster returns 200 OK, JSON, Cache-Control: no-store, accurate snapshot.
	resp, err := http.Get(httpServer.URL + "/__cluster")
	if err != nil {
		t.Fatalf("GET /__cluster failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /__cluster, got %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type, got %q", ct)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control: no-store, got %q", cc)
	}

	var statusSnap ClusterSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&statusSnap); err != nil {
		t.Fatalf("decoding /__cluster snapshot failed: %v", err)
	}
	if !statusSnap.Enabled || statusSnap.Self.NodeID != "node-a" || statusSnap.ConnectedPeers != 1 || len(statusSnap.Peers) != 1 || statusSnap.Peers[0].NodeID != "node-b" {
		t.Fatalf("unexpected /__cluster snapshot: %+v", statusSnap)
	}

	// 2. Custom status-path on HTTPS server works and default path is 404.
	customResp, err := httpsCustomServer.Client().Get(httpsCustomServer.URL + "/__custom_cluster")
	if err != nil {
		t.Fatalf("GET /__custom_cluster failed: %v", err)
	}
	defer customResp.Body.Close()
	if customResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /__custom_cluster, got %d", customResp.StatusCode)
	}
	if cc := customResp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("expected Cache-Control: no-store on custom path, got %q", cc)
	}

	defaultOnCustomResp, err := httpsCustomServer.Client().Get(httpsCustomServer.URL + "/__cluster")
	if err != nil {
		t.Fatalf("GET /__cluster on custom-path server failed: %v", err)
	}
	defaultOnCustomResp.Body.Close()
	if defaultOnCustomResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on default /__cluster when custom status-path is configured, got %d", defaultOnCustomResp.StatusCode)
	}

	// 3. Plain newPrimaryMux without cluster returns 404 on /__cluster.
	plainResp, err := http.Get(plainServer.URL + "/__cluster")
	if err != nil {
		t.Fatalf("GET /__cluster on plain server failed: %v", err)
	}
	plainResp.Body.Close()
	if plainResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on /__cluster when cluster is not attached, got %d", plainResp.StatusCode)
	}

	// 4. WebSocket upgrade attempt on /__cluster on primary HTTP server must return 400 Bad Request.
	wsClusterURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/__cluster"
	_, wsResp, wsErr := websocket.DefaultDialer.Dial(wsClusterURL, nil)
	if wsErr == nil {
		t.Fatal("expected WebSocket upgrade on primary /__cluster endpoint to be rejected")
	}
	if wsResp == nil || wsResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for WS upgrade on /__cluster, got %v", wsResp)
	}

	// 5. /__metrics omits "cluster" when SetClusterManager is not called.
	metricsWithoutResp, err := http.Get(httpServer.URL + "/__metrics")
	if err != nil {
		t.Fatalf("GET /__metrics (without cluster) failed: %v", err)
	}
	rawWithout, _ := io.ReadAll(metricsWithoutResp.Body)
	metricsWithoutResp.Body.Close()
	if metricsWithoutResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /__metrics, got %d", metricsWithoutResp.StatusCode)
	}
	var rawMapWithout map[string]json.RawMessage
	if err := json.Unmarshal(rawWithout, &rawMapWithout); err != nil {
		t.Fatalf("failed unmarshaling raw metrics JSON: %v", err)
	}
	if _, hasCluster := rawMapWithout["cluster"]; hasCluster {
		t.Fatalf("expected cluster key to be omitted from /__metrics when ClusterManager is nil, got: %s", string(rawWithout))
	}

	// 6. After SetClusterManager(nodeA), /__metrics includes accurate "cluster" snapshot.
	reg.SetClusterManager(nodeA)
	metricsSnap := fetchMetricsSnapshot(t, http.DefaultClient, httpServer.URL)
	if metricsSnap.Cluster == nil {
		t.Fatal("expected non-nil Cluster in MetricsSnapshot after SetClusterManager")
	}
	if !metricsSnap.Cluster.Enabled || metricsSnap.Cluster.Self.NodeID != "node-a" || metricsSnap.Cluster.ConnectedPeers != 1 {
		t.Fatalf("unexpected Cluster in MetricsSnapshot: %+v", *metricsSnap.Cluster)
	}
	if len(metricsSnap.Cluster.Peers) != 1 || metricsSnap.Cluster.Peers[0].NodeID != "node-b" {
		t.Fatalf("unexpected Cluster peers in MetricsSnapshot: %+v", metricsSnap.Cluster.Peers)
	}
}

type testFullClusterNode struct {
	nodeID     string
	cluster    *ClusterManager
	tunnel     *TunnelStart
	wsServer   *httptest.Server
	httpServer *httptest.Server
}

type mockTunnelResponder struct {
	conn    *websocket.Conn
	writeMu *sync.Mutex
	reqID   string
}

func (r *mockTunnelResponder) SendStart(status int, headers map[string][]string) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	return r.conn.WriteJSON(TunnelStreamFrame{
		Type:    "http_response_start",
		ID:      r.reqID,
		Status:  status,
		Headers: headers,
	})
}

func (r *mockTunnelResponder) SendChunk(data []byte) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	if err := r.conn.WriteJSON(TunnelStreamFrame{
		Type:    "http_response_chunk",
		ID:      r.reqID,
		HasBody: len(data) > 0,
	}); err != nil {
		return err
	}
	if len(data) > 0 {
		return r.conn.WriteMessage(websocket.BinaryMessage, data)
	}
	return nil
}

func (r *mockTunnelResponder) SendEnd(errMsg string) error {
	r.writeMu.Lock()
	defer r.writeMu.Unlock()
	return r.conn.WriteJSON(TunnelStreamFrame{
		Type:  "http_response_end",
		ID:    r.reqID,
		Error: errMsg,
	})
}

func newTestFullClusterNode(
	t *testing.T,
	nodeID string,
	provider DispatchConfigProvider,
	perAppLimits map[string]int,
	modifyCfg func(*ClusterConfig),
	customizeCM func(*ClusterManager),
) *testFullClusterNode {
	t.Helper()

	tunnel := NewTunnelStart(512, perAppLimits)
	if provider != nil {
		tunnel.SetDispatchProvider(provider)
	}

	cm := newTestClusterNode(t, nodeID, modifyCfg, func(c *ClusterManager) {
		if provider != nil {
			c.SetDispatchProvider(provider)
		}
		c.SetTunnelStart(tunnel)
		if customizeCM != nil {
			customizeCM(c)
		}
	})
	tunnel.SetClusterManager(cm)

	wsMux := http.NewServeMux()
	wsMux.HandleFunc("GET /__start/{application_name}", startHandler(tunnel))
	wsServer := httptest.NewServer(wsMux)
	t.Cleanup(wsServer.Close)

	httpServer := httptest.NewServer(newPrimaryMuxWithCluster(
		tunnel,
		"/gara_health",
		true,
		defaultMetricsPath,
		nil,
		"",
		cm,
		defaultClusterStatusPath,
	))
	t.Cleanup(httpServer.Close)

	return &testFullClusterNode{
		nodeID:     nodeID,
		cluster:    cm,
		tunnel:     tunnel,
		wsServer:   wsServer,
		httpServer: httpServer,
	}
}

func connectMockTunnelWorker(
	t *testing.T,
	node *testFullClusterNode,
	appName string,
	appID string,
	handler func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder),
) *websocket.Conn {
	t.Helper()

	appKey := buildAppKey(appName, appID)
	node.tunnel.mu.RLock()
	beforeCount := 0
	if st, ok := node.tunnel.apps[appKey]; ok {
		beforeCount = len(st.workers)
	}
	node.tunnel.mu.RUnlock()

	wsURL := "ws" + strings.TrimPrefix(node.wsServer.URL, "http") + "/__start/" + appName
	hdr := http.Header{}
	if appID != "" {
		hdr.Set("app_id", appID)
	}

	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("mock worker dial failed for %s on %s (status=%d): %v", appKey, node.nodeID, status, err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})

	var writeMu sync.Mutex
	go func() {
		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if msgType != websocket.TextMessage {
				continue
			}
			var meta TunnelRequestMeta
			if err := json.Unmarshal(data, &meta); err != nil {
				continue
			}

			var bodyCopy []byte
			if meta.HasBody {
				bType, bData, bErr := conn.ReadMessage()
				if bErr != nil {
					return
				}
				if bType == websocket.BinaryMessage {
					bodyCopy = make([]byte, len(bData))
					copy(bodyCopy, bData)
				}
			}

			responder := &mockTunnelResponder{
				conn:    conn,
				writeMu: &writeMu,
				reqID:   meta.ID,
			}
			go handler(meta, bodyCopy, responder)
		}
	}()

	waitForCondition(t, 2*time.Second, fmt.Sprintf("worker %s to register on %s", appKey, node.nodeID), func() bool {
		node.tunnel.mu.RLock()
		defer node.tunnel.mu.RUnlock()
		st, ok := node.tunnel.apps[appKey]
		return ok && len(st.workers) > beforeCount
	})

	return conn
}

func snapshotMatchesAssignments(snap ClusterSnapshot, wantCoord string, wantAssignments map[string][]string) bool {
	if snap.CoordinatorID != wantCoord || snap.DispatchEpoch < 1 {
		return false
	}
	if !reflect.DeepEqual(snap.Self.DispatchGroups, wantAssignments[snap.Self.NodeID]) {
		return false
	}
	for nodeID, wantGroups := range wantAssignments {
		if nodeID == snap.Self.NodeID {
			continue
		}
		peer, ok := findClusterPeer(snap, nodeID)
		if !ok || peer.Status != "connected" || !reflect.DeepEqual(peer.DispatchGroups, wantGroups) {
			return false
		}
	}
	return true
}

func TestClusterDispatchCoordinatorElectionRebalanceAndObservability(t *testing.T) {
	dispatchCfg := DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Count: 1},
			{Name: "high-cpu", Count: 1},
			{Name: "long-running", Count: 1},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
			"reports":   "long-running",
		},
	}
	provider, err := NewStaticDispatchProvider(dispatchCfg)
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	nodeB := newTestFullClusterNode(t, "node-b", provider, nil, nil, nil)
	if err := nodeB.cluster.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestFullClusterNode(t, "node-a", provider, nil, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeA.cluster.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	nodeC := newTestFullClusterNode(t, "node-c", provider, nil, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeC.cluster.Start(); err != nil {
		t.Fatalf("nodeC.Start failed: %v", err)
	}

	wantThreeNode := AssignDispatchGroups([]string{"node-a", "node-b", "node-c"}, provider.Groups())
	waitForCondition(t, 5*time.Second, "3-node dispatch election and agreement", func() bool {
		snapA := nodeA.cluster.Snapshot()
		snapB := nodeB.cluster.Snapshot()
		snapC := nodeC.cluster.Snapshot()
		return snapA.ConnectedPeers == 2 &&
			snapB.ConnectedPeers == 2 &&
			snapC.ConnectedPeers == 2 &&
			snapshotMatchesAssignments(snapA, "node-a", wantThreeNode) &&
			snapshotMatchesAssignments(snapB, "node-a", wantThreeNode) &&
			snapshotMatchesAssignments(snapC, "node-a", wantThreeNode)
	})

	// Connect workers on node-a so /__metrics exposes applications[].dispatch_group.
	connectMockTunnelWorker(t, nodeA, "analytics", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		_ = resp.SendStart(http.StatusOK, nil)
		_ = resp.SendEnd("")
	})
	connectMockTunnelWorker(t, nodeA, "billing", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		_ = resp.SendStart(http.StatusOK, nil)
		_ = resp.SendEnd("")
	})

	// Verify /__cluster observability payload.
	clusterResp, err := http.Get(nodeA.httpServer.URL + "/__cluster")
	if err != nil {
		t.Fatalf("GET /__cluster failed: %v", err)
	}
	var clusterSnap ClusterSnapshot
	if err := json.NewDecoder(clusterResp.Body).Decode(&clusterSnap); err != nil {
		clusterResp.Body.Close()
		t.Fatalf("decode /__cluster failed: %v", err)
	}
	clusterResp.Body.Close()

	if clusterSnap.CoordinatorID != "node-a" || clusterSnap.DispatchEpoch < 1 {
		t.Fatalf("unexpected coordinator/epoch on /__cluster: coord=%q epoch=%d", clusterSnap.CoordinatorID, clusterSnap.DispatchEpoch)
	}
	if !reflect.DeepEqual(clusterSnap.DispatchGroups, provider.Groups()) {
		t.Fatalf("/__cluster dispatch_groups = %+v, want %+v", clusterSnap.DispatchGroups, provider.Groups())
	}
	if !reflect.DeepEqual(clusterSnap.AppDispatchGroups, provider.AppMappings()) {
		t.Fatalf("/__cluster app_dispatch_groups = %+v, want %+v", clusterSnap.AppDispatchGroups, provider.AppMappings())
	}
	if !snapshotMatchesAssignments(clusterSnap, "node-a", wantThreeNode) {
		t.Fatalf("/__cluster assignments mismatch: %+v", clusterSnap)
	}

	// Verify /__metrics includes dispatch_group per application and cluster dispatch state.
	metricsSnap := fetchMetricsSnapshot(t, http.DefaultClient, nodeA.httpServer.URL)
	if metricsSnap.Cluster == nil {
		t.Fatal("expected non-nil cluster in /__metrics")
	}
	if metricsSnap.Cluster.CoordinatorID != "node-a" || metricsSnap.Cluster.DispatchEpoch < 1 {
		t.Fatalf("unexpected cluster dispatch info in /__metrics: %+v", metricsSnap.Cluster)
	}
	appGroups := make(map[string]string, len(metricsSnap.Applications))
	for _, app := range metricsSnap.Applications {
		appGroups[app.AppName] = app.DispatchGroup
	}
	if appGroups["analytics"] != "high-cpu" || appGroups["billing"] != defaultDispatchGroup {
		t.Fatalf("unexpected applications[].dispatch_group in /__metrics: %+v", appGroups)
	}

	// Dynamic failover: shut down node-a -> node-b takes over as coordinator and rebalances.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer shutdownCancel()
	if err := nodeA.cluster.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("nodeA.Shutdown failed: %v", err)
	}

	wantTwoNode := AssignDispatchGroups([]string{"node-b", "node-c"}, provider.Groups())
	waitForCondition(t, 5*time.Second, "failover to node-b coordinator and 2-node rebalance", func() bool {
		snapB := nodeB.cluster.Snapshot()
		snapC := nodeC.cluster.Snapshot()
		return snapB.ConnectedPeers == 1 &&
			snapC.ConnectedPeers == 1 &&
			snapshotMatchesAssignments(snapB, "node-b", wantTwoNode) &&
			snapshotMatchesAssignments(snapC, "node-b", wantTwoNode)
	})

	// Dynamic rejoin: start a new node-a -> reclaims coordinator and rebalances all 3 nodes.
	nodeA2 := newTestFullClusterNode(t, "node-a", provider, nil, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeA2.cluster.Start(); err != nil {
		t.Fatalf("nodeA2.Start failed: %v", err)
	}

	waitForCondition(t, 5*time.Second, "rejoined node-a to reclaim coordinator and rebalance 3 nodes", func() bool {
		snapA2 := nodeA2.cluster.Snapshot()
		snapB := nodeB.cluster.Snapshot()
		snapC := nodeC.cluster.Snapshot()
		return snapA2.ConnectedPeers == 2 &&
			snapB.ConnectedPeers == 2 &&
			snapC.ConnectedPeers == 2 &&
			snapshotMatchesAssignments(snapA2, "node-a", wantThreeNode) &&
			snapshotMatchesAssignments(snapB, "node-a", wantThreeNode) &&
			snapshotMatchesAssignments(snapC, "node-a", wantThreeNode)
	})
}

func TestClusterApplyDispatchAssignmentIgnoresStaleAndNonCoordinator(t *testing.T) {
	provider, err := NewStaticDispatchProvider(DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Count: 1},
			{Name: "high-cpu", Count: 1},
		},
	})
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	nodeB := newTestClusterNode(t, "node-b", nil, func(cm *ClusterManager) {
		cm.SetDispatchProvider(provider)
	})
	if err := nodeB.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.ListenAddr()}
	}, func(cm *ClusterManager) {
		cm.SetDispatchProvider(provider)
	})
	if err := nodeA.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	wantAssignments := AssignDispatchGroups([]string{"node-a", "node-b"}, provider.Groups())
	waitForCondition(t, 4*time.Second, "node-a and node-b dispatch convergence", func() bool {
		return nodeB.Snapshot().ConnectedPeers == 1 &&
			snapshotMatchesAssignments(nodeB.Snapshot(), "node-a", wantAssignments)
	})

	// Bump nodeB to an explicit known epoch from coordinator node-a.
	baseEpoch := nodeB.Snapshot().DispatchEpoch + 5
	nodeB.applyDispatchAssignment(ClusterMessage{
		Type:          "dispatch_assignment",
		CoordinatorID: "node-a",
		Epoch:         baseEpoch,
		Assignments:   wantAssignments,
	})
	if got := nodeB.Snapshot().DispatchEpoch; got != baseEpoch {
		t.Fatalf("expected baseEpoch %d to be applied, got %d", baseEpoch, got)
	}

	// Non-coordinator (higher NodeID than expected coordinator "node-a") must be ignored.
	nodeB.applyDispatchAssignment(ClusterMessage{
		Type:          "dispatch_assignment",
		CoordinatorID: "node-c",
		Epoch:         baseEpoch + 100,
		Assignments: map[string][]string{
			"node-a": {"high-cpu"},
			"node-b": {"bogus-group"},
		},
	})
	snapAfterNonCoord := nodeB.Snapshot()
	if snapAfterNonCoord.CoordinatorID != "node-a" ||
		snapAfterNonCoord.DispatchEpoch != baseEpoch ||
		!reflect.DeepEqual(snapAfterNonCoord.Self.DispatchGroups, wantAssignments["node-b"]) {
		t.Fatalf("non-coordinator assignment was not ignored: %+v", snapAfterNonCoord)
	}

	// Stale epoch from valid coordinator "node-a" must be ignored.
	nodeB.applyDispatchAssignment(ClusterMessage{
		Type:          "dispatch_assignment",
		CoordinatorID: "node-a",
		Epoch:         baseEpoch - 1,
		Assignments: map[string][]string{
			"node-a": {"high-cpu"},
			"node-b": {"stale-group"},
		},
	})
	snapAfterStale := nodeB.Snapshot()
	if snapAfterStale.DispatchEpoch != baseEpoch ||
		!reflect.DeepEqual(snapAfterStale.Self.DispatchGroups, wantAssignments["node-b"]) {
		t.Fatalf("stale epoch assignment was not ignored: %+v", snapAfterStale)
	}

	// Empty coordinator or empty assignments must be ignored.
	nodeB.applyDispatchAssignment(ClusterMessage{
		Type:          "dispatch_assignment",
		CoordinatorID: "",
		Epoch:         baseEpoch + 1,
		Assignments: map[string][]string{
			"node-b": {"invalid"},
		},
	})
	nodeB.applyDispatchAssignment(ClusterMessage{
		Type:          "dispatch_assignment",
		CoordinatorID: "node-a",
		Epoch:         baseEpoch + 1,
		Assignments:   nil,
	})
	if nodeB.Snapshot().DispatchEpoch != baseEpoch {
		t.Fatalf("empty coordinator/assignments altered epoch: got %d, want %d", nodeB.Snapshot().DispatchEpoch, baseEpoch)
	}

	// Newer epoch from valid coordinator "node-a" must be accepted.
	nodeB.applyDispatchAssignment(ClusterMessage{
		Type:          "dispatch_assignment",
		CoordinatorID: "node-a",
		Epoch:         baseEpoch + 1,
		Assignments: map[string][]string{
			"node-a": {"high-cpu"},
			"node-b": {"normal", "high-cpu"},
		},
	})
	snapAfterNew := nodeB.Snapshot()
	if snapAfterNew.DispatchEpoch != baseEpoch+1 ||
		!reflect.DeepEqual(snapAfterNew.Self.DispatchGroups, []string{"high-cpu", "normal"}) {
		t.Fatalf("newer valid assignment was not applied: %+v", snapAfterNew)
	}
}

func TestClusterGroupAwareCrossNodeTunnelRouting(t *testing.T) {
	// high-cpu: count 1 -> node-a, normal: count 1 -> node-b
	provider, err := NewStaticDispatchProvider(DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 1},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
		},
	})
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	nodeB := newTestFullClusterNode(t, "node-b", provider, nil, nil, nil)
	if err := nodeB.cluster.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestFullClusterNode(t, "node-a", provider, nil, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeA.cluster.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	wantAssign := map[string][]string{
		"node-a": {"high-cpu"},
		"node-b": {"normal"},
	}
	waitForCondition(t, 4*time.Second, "2-node group assignment convergence", func() bool {
		return nodeA.cluster.Snapshot().ConnectedPeers == 1 &&
			nodeB.cluster.Snapshot().ConnectedPeers == 1 &&
			snapshotMatchesAssignments(nodeA.cluster.Snapshot(), "node-a", wantAssign) &&
			snapshotMatchesAssignments(nodeB.cluster.Snapshot(), "node-a", wantAssign)
	})

	var analyticsCountA, analyticsCountB atomic.Int32
	var billingCountA, billingCountB atomic.Int32

	// Connect BOTH apps to BOTH nodes (matching multi-node worker mesh architecture).
	connectMockTunnelWorker(t, nodeA, "analytics", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		analyticsCountA.Add(1)
		_ = resp.SendStart(http.StatusCreated, map[string][]string{
			"X-Handled-By":   {"node-a"},
			"X-Echo-Path":    {meta.Path},
			"X-Echo-Query":   {meta.Query},
			"X-Multi-Header": {"val-1", "val-2"},
		})
		_ = resp.SendChunk([]byte("chunk1:"))
		_ = resp.SendChunk(body)
		_ = resp.SendChunk([]byte(":chunk3"))
		_ = resp.SendEnd("")
	})
	connectMockTunnelWorker(t, nodeB, "analytics", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		analyticsCountB.Add(1)
		_ = resp.SendStart(http.StatusOK, map[string][]string{"X-Handled-By": {"node-b"}})
		_ = resp.SendChunk([]byte("unexpected-node-b"))
		_ = resp.SendEnd("")
	})

	connectMockTunnelWorker(t, nodeA, "billing", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		billingCountA.Add(1)
		_ = resp.SendStart(http.StatusOK, map[string][]string{"X-Handled-By": {"node-a"}})
		_ = resp.SendChunk([]byte("unexpected-node-a"))
		_ = resp.SendEnd("")
	})
	connectMockTunnelWorker(t, nodeB, "billing", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		billingCountB.Add(1)
		_ = resp.SendStart(http.StatusOK, map[string][]string{
			"X-Handled-By": {"node-b"},
			"X-Echo-Path":  {meta.Path},
		})
		_ = resp.SendChunk([]byte("billing-from-node-b"))
		_ = resp.SendEnd("")
	})

	t.Run("forward_high_cpu_from_normal_node_to_high_cpu_node", func(t *testing.T) {
		reqBody := []byte{0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff, 'a', 'b', 'c'}
		resp, err := http.Post(nodeB.httpServer.URL+"/analytics/run?mode=fast", "application/octet-stream", bytes.NewReader(reqBody))
		if err != nil {
			t.Fatalf("POST /analytics/run to node-b failed: %v", err)
		}
		gotBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("expected status 201, got %d (body=%q)", resp.StatusCode, string(gotBody))
		}
		if got := resp.Header.Get("X-Handled-By"); got != "node-a" {
			t.Fatalf("expected X-Handled-By=node-a, got %q", got)
		}
		if got := resp.Header.Get("X-Echo-Path"); got != "/run" {
			t.Fatalf("expected X-Echo-Path=/run, got %q", got)
		}
		if got := resp.Header.Get("X-Echo-Query"); got != "mode=fast" {
			t.Fatalf("expected X-Echo-Query=mode=fast, got %q", got)
		}
		if vals := resp.Header.Values("X-Multi-Header"); !reflect.DeepEqual(vals, []string{"val-1", "val-2"}) {
			t.Fatalf("expected multi-value header [val-1 val-2], got %v", vals)
		}

		wantBody := append(append([]byte("chunk1:"), reqBody...), []byte(":chunk3")...)
		if !bytes.Equal(gotBody, wantBody) {
			t.Fatalf("response body mismatch: got %x, want %x", gotBody, wantBody)
		}
		if analyticsCountB.Load() != 0 {
			t.Fatalf("node-b local analytics worker should NOT have been called, count=%d", analyticsCountB.Load())
		}
		if analyticsCountA.Load() != 1 {
			t.Fatalf("node-a analytics worker expected 1 call, got %d", analyticsCountA.Load())
		}
	})

	t.Run("forward_normal_from_high_cpu_node_to_normal_node", func(t *testing.T) {
		resp, err := http.Get(nodeA.httpServer.URL + "/billing/invoices")
		if err != nil {
			t.Fatalf("GET /billing/invoices to node-a failed: %v", err)
		}
		gotBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK || string(gotBody) != "billing-from-node-b" {
			t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, string(gotBody))
		}
		if got := resp.Header.Get("X-Handled-By"); got != "node-b" {
			t.Fatalf("expected X-Handled-By=node-b, got %q", got)
		}
		if billingCountA.Load() != 0 {
			t.Fatalf("node-a local billing worker should NOT have been called, count=%d", billingCountA.Load())
		}
		if billingCountB.Load() != 1 {
			t.Fatalf("node-b billing worker expected 1 call, got %d", billingCountB.Load())
		}
	})

	t.Run("execute_locally_when_node_is_in_target_group", func(t *testing.T) {
		beforeA := analyticsCountA.Load()
		resp, err := http.Get(nodeA.httpServer.URL + "/analytics/run")
		if err != nil {
			t.Fatalf("GET /analytics/run to node-a failed: %v", err)
		}
		gotBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusCreated || resp.Header.Get("X-Handled-By") != "node-a" {
			t.Fatalf("unexpected local execution response: status=%d handledBy=%q body=%q",
				resp.StatusCode, resp.Header.Get("X-Handled-By"), string(gotBody))
		}
		if analyticsCountA.Load() != beforeA+1 {
			t.Fatalf("expected node-a analytics count to increment by 1, got %d -> %d", beforeA, analyticsCountA.Load())
		}
		if analyticsCountB.Load() != 0 {
			t.Fatalf("node-b analytics worker should still have 0 calls, got %d", analyticsCountB.Load())
		}
	})

	t.Run("post_binary_payload_and_app_id_uuid_preserved_across_nodes", func(t *testing.T) {
		const targetUUID = "11111111-2222-3333-4444-555555555555"
		var uuidCountA, uuidCountB atomic.Int32

		connectMockTunnelWorker(t, nodeA, "analytics", targetUUID, func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
			uuidCountA.Add(1)
			_ = resp.SendStart(http.StatusOK, map[string][]string{
				"X-Handled-By":  {"node-a-uuid"},
				"X-Echo-App-ID": {meta.AppID},
			})
			_ = resp.SendChunk(body)
			_ = resp.SendEnd("")
		})
		connectMockTunnelWorker(t, nodeB, "analytics", targetUUID, func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
			uuidCountB.Add(1)
			_ = resp.SendStart(http.StatusOK, map[string][]string{"X-Handled-By": {"node-b-uuid"}})
			_ = resp.SendEnd("")
		})

		binPayload := make([]byte, 512)
		for i := range binPayload {
			binPayload[i] = byte(i % 256)
		}

		req, err := http.NewRequest(http.MethodPost, nodeB.httpServer.URL+"/analytics/upload", bytes.NewReader(binPayload))
		if err != nil {
			t.Fatalf("creating POST request failed: %v", err)
		}
		req.Header.Set("app_id", strings.ToUpper(targetUUID))

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST with app_id failed: %v", err)
		}
		gotBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d (%q)", resp.StatusCode, string(gotBody))
		}
		if resp.Header.Get("X-Handled-By") != "node-a-uuid" {
			t.Fatalf("expected X-Handled-By=node-a-uuid, got %q", resp.Header.Get("X-Handled-By"))
		}
		if !strings.EqualFold(resp.Header.Get("X-Echo-App-ID"), targetUUID) {
			t.Fatalf("expected X-Echo-App-ID=%q, got %q", targetUUID, resp.Header.Get("X-Echo-App-ID"))
		}
		if !bytes.Equal(gotBody, binPayload) {
			t.Fatalf("binary payload corrupted across cluster proxy: got len=%d want len=%d", len(gotBody), len(binPayload))
		}
		if uuidCountA.Load() != 1 || uuidCountB.Load() != 0 {
			t.Fatalf("expected node-a UUID worker=1 and node-b UUID worker=0, got A=%d B=%d", uuidCountA.Load(), uuidCountB.Load())
		}
	})
}

func TestClusterConcurrentMultiStreamBinaryProxying(t *testing.T) {
	provider, err := NewStaticDispatchProvider(DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 1},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
		},
	})
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	nodeB := newTestFullClusterNode(t, "node-b", provider, nil, nil, nil)
	if err := nodeB.cluster.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}

	nodeA := newTestFullClusterNode(t, "node-a", provider, nil, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeA.cluster.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	wantAssign := map[string][]string{
		"node-a": {"high-cpu"},
		"node-b": {"normal"},
	}
	waitForCondition(t, 4*time.Second, "2-node assignment convergence", func() bool {
		return nodeA.cluster.Snapshot().ConnectedPeers == 1 &&
			nodeB.cluster.Snapshot().ConnectedPeers == 1 &&
			snapshotMatchesAssignments(nodeA.cluster.Snapshot(), "node-a", wantAssign) &&
			snapshotMatchesAssignments(nodeB.cluster.Snapshot(), "node-a", wantAssign)
	})

	// Worker on node-a splits each binary request body into 4 distinct streamed chunks and echoes it back.
	connectMockTunnelWorker(t, nodeA, "analytics", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		reqTag := ""
		if vals := meta.Headers["X-Req-Tag"]; len(vals) > 0 {
			reqTag = vals[0]
		}
		_ = resp.SendStart(http.StatusOK, map[string][]string{
			"X-Resp-Tag": {reqTag},
		})
		const numChunks = 4
		chunkSize := len(body) / numChunks
		for i := 0; i < numChunks; i++ {
			start := i * chunkSize
			end := start + chunkSize
			if i == numChunks-1 {
				end = len(body)
			}
			_ = resp.SendChunk(body[start:end])
		}
		_ = resp.SendEnd("")
	})

	const concurrency = 16
	const payloadSize = 4096

	var wg sync.WaitGroup
	errCh := make(chan error, concurrency)
	startGate := make(chan struct{})

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := make([]byte, payloadSize)
			for b := range payload {
				payload[b] = byte((idx*37 + b*13 + 7) % 256)
			}
			tag := fmt.Sprintf("stream-%02d", idx)

			<-startGate

			req, err := http.NewRequest(http.MethodPost, nodeB.httpServer.URL+"/analytics/binary", bytes.NewReader(payload))
			if err != nil {
				errCh <- fmt.Errorf("req %d build: %w", idx, err)
				return
			}
			req.Header.Set("X-Req-Tag", tag)

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errCh <- fmt.Errorf("req %d do: %w", idx, err)
				return
			}
			gotBody, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr != nil {
				errCh <- fmt.Errorf("req %d read: %w", idx, readErr)
				return
			}
			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("req %d status=%d body=%q", idx, resp.StatusCode, string(gotBody))
				return
			}
			if gotTag := resp.Header.Get("X-Resp-Tag"); gotTag != tag {
				errCh <- fmt.Errorf("req %d X-Resp-Tag=%q want %q", idx, gotTag, tag)
				return
			}
			if !bytes.Equal(gotBody, payload) {
				errCh <- fmt.Errorf("req %d binary payload mismatch (got %d bytes, want %d bytes)", idx, len(gotBody), len(payload))
				return
			}
		}(i)
	}

	close(startGate)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}
}

func TestClusterGroupRoundRobinAcrossMultiplePeers(t *testing.T) {
	// high-cpu: count 1 -> node-a; normal: count 2 -> node-b, node-c
	provider, err := NewStaticDispatchProvider(DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 2},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
		},
	})
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	nodeB := newTestFullClusterNode(t, "node-b", provider, nil, nil, nil)
	if err := nodeB.cluster.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}
	nodeA := newTestFullClusterNode(t, "node-a", provider, nil, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeA.cluster.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}
	nodeC := newTestFullClusterNode(t, "node-c", provider, nil, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeC.cluster.Start(); err != nil {
		t.Fatalf("nodeC.Start failed: %v", err)
	}

	wantAssign := map[string][]string{
		"node-a": {"high-cpu"},
		"node-b": {"normal"},
		"node-c": {"normal"},
	}
	waitForCondition(t, 5*time.Second, "3-node convergence for round-robin test", func() bool {
		return nodeA.cluster.Snapshot().ConnectedPeers == 2 &&
			nodeB.cluster.Snapshot().ConnectedPeers == 2 &&
			nodeC.cluster.Snapshot().ConnectedPeers == 2 &&
			snapshotMatchesAssignments(nodeA.cluster.Snapshot(), "node-a", wantAssign) &&
			snapshotMatchesAssignments(nodeB.cluster.Snapshot(), "node-a", wantAssign) &&
			snapshotMatchesAssignments(nodeC.cluster.Snapshot(), "node-a", wantAssign)
	})

	connectMockTunnelWorker(t, nodeB, "billing", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		_ = resp.SendStart(http.StatusOK, map[string][]string{"X-Handled-By": {"node-b"}})
		_ = resp.SendChunk([]byte("from-node-b"))
		_ = resp.SendEnd("")
	})
	connectMockTunnelWorker(t, nodeC, "billing", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		_ = resp.SendStart(http.StatusOK, map[string][]string{"X-Handled-By": {"node-c"}})
		_ = resp.SendChunk([]byte("from-node-c"))
		_ = resp.SendEnd("")
	})

	const totalReqs = 6
	seenOrder := make([]string, 0, totalReqs)
	counts := make(map[string]int)

	for i := 0; i < totalReqs; i++ {
		resp, err := http.Get(nodeA.httpServer.URL + "/billing/ping")
		if err != nil {
			t.Fatalf("req %d GET /billing/ping failed: %v", i, err)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("req %d expected 200 OK, got %d", i, resp.StatusCode)
		}
		handlerNode := resp.Header.Get("X-Handled-By")
		seenOrder = append(seenOrder, handlerNode)
		counts[handlerNode]++
	}

	wantOrder := []string{"node-b", "node-c", "node-b", "node-c", "node-b", "node-c"}
	if !reflect.DeepEqual(seenOrder, wantOrder) {
		t.Fatalf("round-robin order = %v, want %v (counts=%v)", seenOrder, wantOrder, counts)
	}
}

func TestClusterLocalGroupFallbackToPeer(t *testing.T) {
	// Both nodes are in "normal"; only node-b has a local worker for "billing".
	provider, err := NewStaticDispatchProvider(DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Percent: 100},
		},
	})
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	nodeB := newTestFullClusterNode(t, "node-b", provider, nil, nil, nil)
	if err := nodeB.cluster.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}
	nodeA := newTestFullClusterNode(t, "node-a", provider, nil, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeA.cluster.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	wantAssign := map[string][]string{
		"node-a": {"normal"},
		"node-b": {"normal"},
	}
	waitForCondition(t, 4*time.Second, "2-node normal group convergence", func() bool {
		return nodeA.cluster.Snapshot().ConnectedPeers == 1 &&
			nodeB.cluster.Snapshot().ConnectedPeers == 1 &&
			snapshotMatchesAssignments(nodeA.cluster.Snapshot(), "node-a", wantAssign) &&
			snapshotMatchesAssignments(nodeB.cluster.Snapshot(), "node-a", wantAssign)
	})

	connectMockTunnelWorker(t, nodeB, "billing", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
		_ = resp.SendStart(http.StatusOK, map[string][]string{"X-Handled-By": {"node-b-fallback"}})
		_ = resp.SendChunk([]byte("fallback-ok"))
		_ = resp.SendEnd("")
	})

	resp, err := http.Get(nodeA.httpServer.URL + "/billing/fallback")
	if err != nil {
		t.Fatalf("GET /billing/fallback on node-a failed: %v", err)
	}
	gotBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK || string(gotBody) != "fallback-ok" || resp.Header.Get("X-Handled-By") != "node-b-fallback" {
		t.Fatalf("unexpected fallback response: status=%d handledBy=%q body=%q",
			resp.StatusCode, resp.Header.Get("X-Handled-By"), string(gotBody))
	}
}

func TestClusterProxyErrorAndCancellationPaths(t *testing.T) {
	newTwoNodeSplit := func(t *testing.T, nodeALimits map[string]int, customizeA func(*ClusterManager)) (*testFullClusterNode, *testFullClusterNode) {
		t.Helper()
		provider, err := NewStaticDispatchProvider(DispatchConfig{
			Groups: []DispatchGroupConfig{
				{Name: "high-cpu", Count: 1},
				{Name: "normal", Count: 1},
			},
			Apps: map[string]string{
				"analytics": "high-cpu",
			},
		})
		if err != nil {
			t.Fatalf("NewStaticDispatchProvider failed: %v", err)
		}

		nodeB := newTestFullClusterNode(t, "node-b", provider, nil, nil, nil)
		if err := nodeB.cluster.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}
		nodeA := newTestFullClusterNode(t, "node-a", provider, nodeALimits, func(cfg *ClusterConfig) {
			cfg.Peers = []string{nodeB.cluster.ListenAddr()}
		}, customizeA)
		if err := nodeA.cluster.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		wantAssign := map[string][]string{
			"node-a": {"high-cpu"},
			"node-b": {"normal"},
		}
		waitForCondition(t, 4*time.Second, "2-node split convergence", func() bool {
			return nodeA.cluster.Snapshot().ConnectedPeers == 1 &&
				nodeB.cluster.Snapshot().ConnectedPeers == 1 &&
				snapshotMatchesAssignments(nodeA.cluster.Snapshot(), "node-a", wantAssign) &&
				snapshotMatchesAssignments(nodeB.cluster.Snapshot(), "node-a", wantAssign)
		})
		return nodeA, nodeB
	}

	t.Run("remote_peer_saturated_returns_429_with_retry_after", func(t *testing.T) {
		nodeA, nodeB := newTwoNodeSplit(t, map[string]int{"analytics": 1}, nil)

		workerStarted := make(chan struct{}, 1)
		releaseWorker := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-releaseWorker:
			default:
				close(releaseWorker)
			}
		})

		connectMockTunnelWorker(t, nodeA, "analytics", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
			select {
			case workerStarted <- struct{}{}:
			default:
			}
			<-releaseWorker
			_ = resp.SendStart(http.StatusOK, nil)
			_ = resp.SendChunk([]byte("done"))
			_ = resp.SendEnd("")
		})

		req1Done := make(chan int, 1)
		go func() {
			resp, err := http.Get(nodeB.httpServer.URL + "/analytics/slow")
			if err != nil {
				req1Done <- 0
				return
			}
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
			req1Done <- resp.StatusCode
		}()

		select {
		case <-workerStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for first proxied request to reach node-a worker")
		}

		resp2, err := http.Get(nodeB.httpServer.URL + "/analytics/second")
		if err != nil {
			t.Fatalf("second request failed: %v", err)
		}
		_, _ = io.ReadAll(resp2.Body)
		resp2.Body.Close()

		if resp2.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("expected 429 Too Many Requests when remote peer saturated, got %d", resp2.StatusCode)
		}
		if ra := resp2.Header.Get("Retry-After"); ra != "1" {
			t.Fatalf("expected Retry-After: 1, got %q", ra)
		}

		close(releaseWorker)
		select {
		case code := <-req1Done:
			if code != http.StatusOK {
				t.Fatalf("expected first request to finish 200 OK, got %d", code)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for first request to finish")
		}
	})

	t.Run("no_connected_peer_or_no_remote_worker_returns_502", func(t *testing.T) {
		// Case 1: Remote peer in target group is connected, but has no worker for "analytics".
		_, nodeB := newTwoNodeSplit(t, nil, nil)
		resp, err := http.Get(nodeB.httpServer.URL + "/analytics/missing-worker")
		if err != nil {
			t.Fatalf("GET /analytics/missing-worker failed: %v", err)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("expected 502 Bad Gateway when remote peer has no worker, got %d", resp.StatusCode)
		}

		// Case 2: No connected peer assigned to target group "high-cpu".
		provider, err := NewStaticDispatchProvider(DispatchConfig{
			Groups: []DispatchGroupConfig{
				{Name: "high-cpu", Count: 1},
				{Name: "normal", Count: 1},
			},
			Apps: map[string]string{
				"analytics": "high-cpu",
			},
		})
		if err != nil {
			t.Fatalf("NewStaticDispatchProvider failed: %v", err)
		}
		soloNode := newTestFullClusterNode(t, "solo-b", provider, nil, nil, nil)
		if err := soloNode.cluster.Start(); err != nil {
			t.Fatalf("soloNode.Start failed: %v", err)
		}
		// Force soloNode to belong only to "normal" with zero connected peers.
		soloNode.cluster.mu.Lock()
		soloNode.cluster.self.DispatchGroups = []string{"normal"}
		soloNode.cluster.mu.Unlock()

		respSolo, err := http.Get(soloNode.httpServer.URL + "/analytics/no-peer")
		if err != nil {
			t.Fatalf("GET /analytics/no-peer failed: %v", err)
		}
		_, _ = io.ReadAll(respSolo.Body)
		respSolo.Body.Close()
		if respSolo.StatusCode != http.StatusBadGateway {
			t.Fatalf("expected 502 Bad Gateway when no connected peer in target group, got %d", respSolo.StatusCode)
		}
	})

	t.Run("remote_peer_disconnects_mid_request_returns_502_promptly", func(t *testing.T) {
		nodeA, nodeB := newTwoNodeSplit(t, nil, nil)

		workerGotReq := make(chan struct{}, 1)
		releaseWorker := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-releaseWorker:
			default:
				close(releaseWorker)
			}
		})

		connectMockTunnelWorker(t, nodeA, "analytics", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
			select {
			case workerGotReq <- struct{}{}:
			default:
			}
			<-releaseWorker
		})

		type httpResult struct {
			status int
			err    error
		}
		resCh := make(chan httpResult, 1)
		go func() {
			resp, err := http.Get(nodeB.httpServer.URL + "/analytics/hang")
			if err != nil {
				resCh <- httpResult{err: err}
				return
			}
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
			resCh <- httpResult{status: resp.StatusCode}
		}()

		select {
		case <-workerGotReq:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for request to reach node-a worker")
		}

		// Abruptly sever node-a's cluster connection mid-request before headers are sent.
		nodeA.cluster.mu.RLock()
		wsSrv := nodeA.cluster.wsServer
		conns := make([]*clusterPeerConn, 0, len(nodeA.cluster.activeConns))
		for _, c := range nodeA.cluster.activeConns {
			conns = append(conns, c)
		}
		nodeA.cluster.mu.RUnlock()
		if wsSrv != nil {
			_ = wsSrv.Close()
		}
		for _, c := range conns {
			c.close()
		}

		select {
		case res := <-resCh:
			if res.err != nil {
				t.Fatalf("expected clean 502 HTTP response on peer disconnect, got error: %v", res.err)
			}
			if res.status != http.StatusBadGateway {
				t.Fatalf("expected 502 Bad Gateway after abrupt peer disconnect, got %d", res.status)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("HTTP request hung instead of returning 502 after remote peer disconnect")
		}
	})

	t.Run("client_cancels_mid_stream_sends_cancel_and_releases_remote_slot", func(t *testing.T) {
		var cancelReceived atomic.Int32
		nodeA, nodeB := newTwoNodeSplit(t, map[string]int{"analytics": 1}, func(cm *ClusterManager) {
			cm.onMessage = func(remoteNodeID string, msg ClusterMessage) {
				if msg.Type == "cluster_proxy_cancel" {
					cancelReceived.Add(1)
				}
			}
		})

		workerGotSlow := make(chan struct{}, 1)
		releaseSlow := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-releaseSlow:
			default:
				close(releaseSlow)
			}
		})

		connectMockTunnelWorker(t, nodeA, "analytics", "", func(meta TunnelRequestMeta, body []byte, resp *mockTunnelResponder) {
			if meta.Path == "/slow-stream" {
				select {
				case workerGotSlow <- struct{}{}:
				default:
				}
				_ = resp.SendStart(http.StatusOK, nil)
				_ = resp.SendChunk([]byte("partial-"))
				<-releaseSlow
				return
			}
			_ = resp.SendStart(http.StatusOK, nil)
			_ = resp.SendChunk([]byte("recovered"))
			_ = resp.SendEnd("")
		})

		reqCtx, cancelReq := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, nodeB.httpServer.URL+"/analytics/slow-stream", nil)
		if err != nil {
			t.Fatalf("creating cancellable request failed: %v", err)
		}

		clientDone := make(chan struct{})
		go func() {
			defer close(clientDone)
			resp, err := http.DefaultClient.Do(req)
			if err == nil && resp != nil {
				_, _ = io.ReadAll(resp.Body)
				resp.Body.Close()
			}
		}()

		select {
		case <-workerGotSlow:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for slow stream request to reach node-a worker")
		}

		waitForCondition(t, 2*time.Second, "node-a to hold 1 in-flight slot for analytics", func() bool {
			return nodeA.tunnel.metricsSnapshot().Summary.InFlightTransactions == 1
		})

		// Cancel the HTTP caller mid-stream.
		cancelReq()
		select {
		case <-clientDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for cancelled client request goroutine to exit")
		}

		waitForCondition(t, 3*time.Second, "cluster_proxy_cancel delivery and remote in-flight slot release", func() bool {
			return cancelReceived.Load() >= 1 &&
				nodeA.tunnel.metricsSnapshot().Summary.InFlightTransactions == 0
		})

		// Confirm a new request immediately succeeds (slot is no longer occupied).
		respAfter, err := http.Get(nodeB.httpServer.URL + "/analytics/recovered")
		if err != nil {
			t.Fatalf("post-cancel request failed: %v", err)
		}
		gotBody, _ := io.ReadAll(respAfter.Body)
		respAfter.Body.Close()
		if respAfter.StatusCode != http.StatusOK || string(gotBody) != "recovered" {
			t.Fatalf("expected 200 'recovered' after cancel, got status=%d body=%q", respAfter.StatusCode, string(gotBody))
		}
	})
}

func TestDispatchSingleNodeBackwardsCompatibility(t *testing.T) {
	provider, err := NewStaticDispatchProvider(DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Percent: 50},
			{Name: "high-cpu", Percent: 50},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
		},
	})
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	reg := NewTunnelStart(512, nil)
	reg.SetDispatchProvider(provider)
	// Explicitly keep clusterMgr == nil (single-node mode).

	wsMux := http.NewServeMux()
	wsMux.HandleFunc("GET /__start/{application_name}", startHandler(reg))
	wsServer := httptest.NewServer(wsMux)
	defer wsServer.Close()

	httpServer := httptest.NewServer(newPrimaryMux(reg, "/gara_health", true, defaultMetricsPath, nil, ""))
	defer httpServer.Close()

	conn, recv := startTestWSWorker(t, wsServer.URL, "analytics", "", "local-high-cpu-ok")
	defer conn.Close()

	waitForCondition(t, 2*time.Second, "analytics worker registered in single-node TunnelStart", func() bool {
		reg.mu.RLock()
		defer reg.mu.RUnlock()
		st, ok := reg.apps["analytics"]
		return ok && len(st.workers) == 1
	})

	resp, err := http.Get(httpServer.URL + "/analytics/local")
	if err != nil {
		t.Fatalf("GET /analytics/local failed: %v", err)
	}
	gotBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK || string(gotBody) != "local-high-cpu-ok" {
		t.Fatalf("expected 200 'local-high-cpu-ok', got status=%d body=%q", resp.StatusCode, string(gotBody))
	}

	select {
	case meta := <-recv:
		if meta.AppName != "analytics" || meta.Path != "/local" {
			t.Fatalf("unexpected worker metadata: %+v", meta)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for local worker to receive request")
	}

	metricsSnap := fetchMetricsSnapshot(t, http.DefaultClient, httpServer.URL)
	if len(metricsSnap.Applications) != 1 || metricsSnap.Applications[0].DispatchGroup != "high-cpu" {
		t.Fatalf("expected analytics DispatchGroup='high-cpu' in /__metrics, got %+v", metricsSnap.Applications)
	}
}

func TestClusterWaitForInitialAssignment(t *testing.T) {
	newSplitProvider := func(t *testing.T, groups []DispatchGroupConfig) *StaticDispatchProvider {
		t.Helper()
		p, err := NewStaticDispatchProvider(DispatchConfig{Groups: groups})
		if err != nil {
			t.Fatalf("NewStaticDispatchProvider failed: %v", err)
		}
		return p
	}

	t.Run("standalone_returns_immediately", func(t *testing.T) {
		provider := newSplitProvider(t, []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 1},
		})
		solo := newTestClusterNode(t, "node-solo", func(cfg *ClusterConfig) {
			cfg.DiscoveryEnabled = false
			cfg.Peers = nil
		}, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := solo.Start(); err != nil {
			t.Fatalf("solo.Start failed: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		start := time.Now()
		groups := solo.WaitForInitialAssignment(ctx)
		elapsed := time.Since(start)

		if elapsed > 500*time.Millisecond {
			t.Fatalf("standalone WaitForInitialAssignment took %v, expected immediate return", elapsed)
		}
		want := []string{"high-cpu", "normal"}
		if !reflect.DeepEqual(groups, want) {
			t.Fatalf("standalone groups = %v, want %v", groups, want)
		}
	})

	t.Run("two_node_follower_waits_for_coordinator_assignment", func(t *testing.T) {
		provider := newSplitProvider(t, []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 1},
		})

		nodeA := newTestClusterNode(t, "node-a", nil, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := nodeA.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		nodeB := newTestClusterNode(t, "node-b", func(cfg *ClusterConfig) {
			cfg.Peers = []string{nodeA.ListenAddr()}
		}, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := nodeB.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		groups := nodeB.WaitForInitialAssignment(ctx)

		if !reflect.DeepEqual(groups, []string{"normal"}) {
			t.Fatalf("node-b WaitForInitialAssignment = %v, want [normal]", groups)
		}
		if nodeB.CoordinatorID() != "node-a" {
			t.Fatalf("node-b CoordinatorID = %q, want node-a", nodeB.CoordinatorID())
		}
		if nodeB.Snapshot().ConnectedPeers != 1 {
			t.Fatalf("node-b ConnectedPeers = %d, want 1", nodeB.Snapshot().ConnectedPeers)
		}
	})

	t.Run("two_node_coordinator_joins_existing_peer", func(t *testing.T) {
		provider := newSplitProvider(t, []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 1},
		})

		nodeB := newTestClusterNode(t, "node-b", nil, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := nodeB.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}

		nodeA := newTestClusterNode(t, "node-a", func(cfg *ClusterConfig) {
			cfg.Peers = []string{nodeB.ListenAddr()}
		}, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := nodeA.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		groups := nodeA.WaitForInitialAssignment(ctx)

		if !reflect.DeepEqual(groups, []string{"high-cpu"}) {
			t.Fatalf("node-a WaitForInitialAssignment = %v, want [high-cpu]", groups)
		}
		if nodeA.CoordinatorID() != "node-a" {
			t.Fatalf("node-a CoordinatorID = %q, want node-a", nodeA.CoordinatorID())
		}
		if nodeA.Snapshot().ConnectedPeers != 1 {
			t.Fatalf("node-a ConnectedPeers = %d, want 1", nodeA.Snapshot().ConnectedPeers)
		}
	})

	t.Run("three_node_cluster_waits_for_all_static_peers", func(t *testing.T) {
		provider := newSplitProvider(t, []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 1},
			{Name: "long-running", Count: 1},
		})

		nodeA := newTestClusterNode(t, "node-a", nil, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := nodeA.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		nodeB := newTestClusterNode(t, "node-b", func(cfg *ClusterConfig) {
			cfg.Peers = []string{nodeA.ListenAddr()}
		}, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := nodeB.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}
		waitForCondition(t, 3*time.Second, "node-a and node-b linked", func() bool {
			return nodeA.Snapshot().ConnectedPeers == 1 && nodeB.Snapshot().ConnectedPeers == 1
		})

		nodeC := newTestClusterNode(t, "node-c", func(cfg *ClusterConfig) {
			cfg.Peers = []string{nodeA.ListenAddr(), nodeB.ListenAddr()}
		}, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := nodeC.Start(); err != nil {
			t.Fatalf("nodeC.Start failed: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		groups := nodeC.WaitForInitialAssignment(ctx)

		if !reflect.DeepEqual(groups, []string{"long-running"}) {
			t.Fatalf("node-c WaitForInitialAssignment = %v, want [long-running]", groups)
		}
		if nodeC.CoordinatorID() != "node-a" || nodeC.Snapshot().ConnectedPeers != 2 {
			t.Fatalf("unexpected node-c state after WaitForInitialAssignment: coord=%q connected=%d",
				nodeC.CoordinatorID(), nodeC.Snapshot().ConnectedPeers)
		}
	})

	t.Run("unreachable_peer_timeout_fallback", func(t *testing.T) {
		provider := newSplitProvider(t, []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 1},
		})
		deadAddr := findFreeLoopbackAddr(t)

		node := newTestClusterNode(t, "node-lone", func(cfg *ClusterConfig) {
			cfg.Peers = []string{deadAddr}
			cfg.ReconnectInterval = 200 * time.Millisecond
		}, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := node.Start(); err != nil {
			t.Fatalf("node.Start failed: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()

		start := time.Now()
		groups := node.WaitForInitialAssignment(ctx)
		elapsed := time.Since(start)

		if elapsed < 100*time.Millisecond || elapsed > 2*time.Second {
			t.Fatalf("expected timeout fallback around 150ms, elapsed=%v", elapsed)
		}
		want := []string{"high-cpu", "normal"}
		if !reflect.DeepEqual(groups, want) {
			t.Fatalf("timeout fallback groups = %v, want %v", groups, want)
		}
	})

	t.Run("returns_promptly_on_shutdown", func(t *testing.T) {
		provider := newSplitProvider(t, []DispatchGroupConfig{
			{Name: "normal", Percent: 100},
		})
		deadAddr := findFreeLoopbackAddr(t)

		node := newTestClusterNode(t, "node-shut", func(cfg *ClusterConfig) {
			cfg.Peers = []string{deadAddr}
			cfg.ReconnectInterval = 500 * time.Millisecond
		}, func(cm *ClusterManager) {
			cm.SetDispatchProvider(provider)
		})
		if err := node.Start(); err != nil {
			t.Fatalf("node.Start failed: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		doneCh := make(chan []string, 1)
		start := time.Now()
		go func() {
			doneCh <- node.WaitForInitialAssignment(ctx)
		}()

		time.Sleep(50 * time.Millisecond)
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutCancel()
		if err := node.Shutdown(shutCtx); err != nil {
			t.Fatalf("node.Shutdown failed: %v", err)
		}

		select {
		case groups := <-doneCh:
			if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
				t.Fatalf("WaitForInitialAssignment took %v after Shutdown, expected prompt return", elapsed)
			}
			if !reflect.DeepEqual(groups, []string{"normal"}) {
				t.Fatalf("shutdown fallback groups = %v, want [normal]", groups)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("WaitForInitialAssignment did not unblock promptly after Shutdown")
		}
	})
}

type testClusterDeployNode struct {
	cluster   *ClusterManager
	deployMgr *DeployManager
	tunnel    *TunnelStart

	mu         sync.Mutex
	startCount map[string]int
	stopCount  map[string]int
	events     []string
}

func (n *testClusterDeployNode) getStartCount(appName string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.startCount[appName]
}

func (n *testClusterDeployNode) getStopCount(appName string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stopCount[appName]
}

func (n *testClusterDeployNode) getEvents() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]string, len(n.events))
	copy(out, n.events)
	return out
}

func newTestClusterDeployNode(
	t *testing.T,
	nodeID string,
	provider DispatchConfigProvider,
	appNames []string,
	modify func(*ClusterConfig),
	customize func(*ClusterManager),
) *testClusterDeployNode {
	t.Helper()

	appsDir := t.TempDir()
	for _, appName := range appNames {
		seedTestDeployedApp(t, appsDir, "linux", appName, "#!/bin/sh\necho "+appName+"\n")
	}

	reg := NewTunnelStart(512, nil)
	reg.SetDispatchProvider(provider)

	cfg := defaultGARAConfig()
	cfg.Deploy.AppsPath = appsDir

	node := &testClusterDeployNode{
		tunnel:     reg,
		startCount: make(map[string]int),
		stopCount:  make(map[string]int),
	}

	deployMgr := NewDeployManager(cfg)
	deployMgr.targetOS = "linux"
	deployMgr.SetDispatchProvider(provider)
	deployMgr.SetTunnelStart(reg)
	deployMgr.scriptRunner = func(app DeployedAppInfo, scriptPath string) error {
		node.mu.Lock()
		node.startCount[app.AppName]++
		node.events = append(node.events, "start:"+app.AppName)
		node.mu.Unlock()
		return nil
	}
	deployMgr.scriptStopper = func(ctx context.Context, app DeployedAppInfo) error {
		node.mu.Lock()
		node.stopCount[app.AppName]++
		node.events = append(node.events, "stop:"+app.AppName)
		node.mu.Unlock()
		return nil
	}
	node.deployMgr = deployMgr

	cm := newTestClusterNode(t, nodeID, modify, func(cm *ClusterManager) {
		cm.SetDispatchProvider(provider)
		cm.SetTunnelStart(reg)
		if customize != nil {
			customize(cm)
		}
	})
	reg.SetClusterManager(cm)
	node.cluster = cm

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = cm.Shutdown(ctx)
		_ = deployMgr.Shutdown(ctx)
	})

	return node
}

func TestBootstrapClusterAppsStartupRegistrationBeforeLaunch(t *testing.T) {
	t.Run("two_nodes_start_only_group_matching_apps", func(t *testing.T) {
		provider, err := NewStaticDispatchProvider(DispatchConfig{
			Groups: []DispatchGroupConfig{
				{Name: "high-cpu", Count: 1},
				{Name: "normal", Count: 1},
				{Name: "long-running", Count: 1},
			},
			Apps: map[string]string{
				"analytics": "high-cpu",
				"reports":   "long-running",
				// "billing" unmapped -> defaults to "normal".
			},
		})
		if err != nil {
			t.Fatalf("NewStaticDispatchProvider failed: %v", err)
		}

		apps := []string{"analytics", "billing", "reports"}
		addrA := findFreeLoopbackAddr(t)
		addrB := findFreeLoopbackAddr(t)

		nodeA := newTestClusterDeployNode(t, "node-a", provider, apps, func(cfg *ClusterConfig) {
			cfg.Peers = []string{addrB}
		}, func(cm *ClusterManager) {
			cm.listenAddr = addrA
		})
		nodeB := newTestClusterDeployNode(t, "node-b", provider, apps, func(cfg *ClusterConfig) {
			cfg.Peers = []string{addrA}
		}, func(cm *ClusterManager) {
			cm.listenAddr = addrB
		})

		if err := nodeA.cluster.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}
		if err := nodeB.cluster.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}

		// Bootstrap both nodes concurrently so each waits for registration and group assignment
		// BEFORE launching any applications.
		var wg sync.WaitGroup
		var groupsA, groupsB []string
		wg.Add(2)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			groupsA = bootstrapClusterApps(ctx, nodeA.cluster, nodeA.deployMgr)
		}()
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			groupsB = bootstrapClusterApps(ctx, nodeB.cluster, nodeB.deployMgr)
		}()
		wg.Wait()

		if !reflect.DeepEqual(groupsA, []string{"high-cpu", "long-running"}) {
			t.Fatalf("node-a assigned groups = %v, want [high-cpu long-running]", groupsA)
		}
		if !reflect.DeepEqual(groupsB, []string{"normal"}) {
			t.Fatalf("node-b assigned groups = %v, want [normal]", groupsB)
		}

		// Verify node-a ONLY started analytics & reports and NEVER started billing.
		if !reflect.DeepEqual(nodeA.deployMgr.RunningApps(), []string{"analytics", "reports"}) {
			t.Fatalf("node-a RunningApps = %v, want [analytics reports]", nodeA.deployMgr.RunningApps())
		}
		if nodeA.getStartCount("billing") != 0 {
			t.Fatalf("node-a should NEVER have started out-of-group app billing, startCount=%d", nodeA.getStartCount("billing"))
		}

		// Verify node-b ONLY started billing and NEVER started analytics or reports.
		if !reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"billing"}) {
			t.Fatalf("node-b RunningApps = %v, want [billing]", nodeB.deployMgr.RunningApps())
		}
		if nodeB.getStartCount("analytics") != 0 || nodeB.getStartCount("reports") != 0 {
			t.Fatalf("node-b should NEVER have started out-of-group apps, analytics=%d reports=%d",
				nodeB.getStartCount("analytics"), nodeB.getStartCount("reports"))
		}
	})

	t.Run("nil_cluster_or_nil_deploy_manager", func(t *testing.T) {
		appsDir := t.TempDir()
		seedTestDeployedApp(t, appsDir, "linux", "billing", "#!/bin/sh\necho billing\n")
		cfg := defaultGARAConfig()
		cfg.Deploy.AppsPath = appsDir
		mgr := NewDeployManager(cfg)
		mgr.targetOS = "linux"
		mgr.scriptRunner = func(app DeployedAppInfo, scriptPath string) error { return nil }

		if got := bootstrapClusterApps(context.Background(), nil, mgr); got != nil {
			t.Fatalf("expected nil groups when clusterMgr is nil, got %v", got)
		}
		if !reflect.DeepEqual(mgr.RunningApps(), []string{"billing"}) {
			t.Fatalf("expected single-node fallback to start billing, got %v", mgr.RunningApps())
		}

		solo := newTestClusterNode(t, "solo", nil, nil)
		if err := solo.Start(); err != nil {
			t.Fatalf("solo.Start failed: %v", err)
		}
		groups := bootstrapClusterApps(context.Background(), solo, nil)
		if !reflect.DeepEqual(groups, []string{"normal"}) {
			t.Fatalf("expected [normal] when deployMgr is nil, got %v", groups)
		}
	})
}

func TestBootstrapClusterAppsDynamicPeerJoinAndLeave(t *testing.T) {
	provider, err := NewStaticDispatchProvider(DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "high-cpu", Count: 1},
			{Name: "normal", Count: 1},
			{Name: "long-running", Count: 1},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
			"reports":   "long-running",
			"billing":   "normal",
		},
	})
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	apps := []string{"analytics", "billing", "reports"}

	// 1. Start node-b alone: acquires all 3 groups and starts all 3 apps.
	nodeB := newTestClusterDeployNode(t, "node-b", provider, apps, nil, nil)
	if err := nodeB.cluster.Start(); err != nil {
		t.Fatalf("nodeB.Start failed: %v", err)
	}
	ctxB, cancelB := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelB()
	groupsB := bootstrapClusterApps(ctxB, nodeB.cluster, nodeB.deployMgr)
	if !reflect.DeepEqual(groupsB, []string{"high-cpu", "long-running", "normal"}) {
		t.Fatalf("solo node-b groups = %v, want all 3 groups", groupsB)
	}
	if !reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"analytics", "billing", "reports"}) {
		t.Fatalf("solo node-b RunningApps = %v, want [analytics billing reports]", nodeB.deployMgr.RunningApps())
	}

	// 2. Dynamic peer join: node-a starts with static peer node-b.
	// node-a registers first, becomes coordinator, takes [high-cpu, long-running],
	// and ONLY starts analytics & reports (never billing).
	// node-b dynamically sheds analytics & reports while keeping billing untouched!
	nodeA := newTestClusterDeployNode(t, "node-a", provider, apps, func(cfg *ClusterConfig) {
		cfg.Peers = []string{nodeB.cluster.ListenAddr()}
	}, nil)
	if err := nodeA.cluster.Start(); err != nil {
		t.Fatalf("nodeA.Start failed: %v", err)
	}

	ctxA, cancelA := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancelA()
	groupsA := bootstrapClusterApps(ctxA, nodeA.cluster, nodeA.deployMgr)
	if !reflect.DeepEqual(groupsA, []string{"high-cpu", "long-running"}) {
		t.Fatalf("joined node-a groups = %v, want [high-cpu long-running]", groupsA)
	}
	if !reflect.DeepEqual(nodeA.deployMgr.RunningApps(), []string{"analytics", "reports"}) {
		t.Fatalf("joined node-a RunningApps = %v, want [analytics reports]", nodeA.deployMgr.RunningApps())
	}
	if nodeA.getStartCount("billing") != 0 {
		t.Fatalf("node-a should never have started billing on join, startCount=%d", nodeA.getStartCount("billing"))
	}

	waitForCondition(t, 4*time.Second, "node-b to stop analytics & reports and keep only billing", func() bool {
		return reflect.DeepEqual(nodeB.cluster.SelfDispatchGroups(), []string{"normal"}) &&
			reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"billing"})
	})
	if nodeB.getStartCount("billing") != 1 || nodeB.getStopCount("billing") != 0 {
		t.Fatalf("expected node-b billing kept without restart (starts=1 stops=0), got starts=%d stops=%d",
			nodeB.getStartCount("billing"), nodeB.getStopCount("billing"))
	}
	if nodeB.getStopCount("analytics") != 1 || nodeB.getStopCount("reports") != 1 {
		t.Fatalf("expected node-b to stop analytics and reports once each, got analytics=%d reports=%d",
			nodeB.getStopCount("analytics"), nodeB.getStopCount("reports"))
	}

	// 3. Dynamic peer leave / failover: shut down node-a.
	// node-b becomes coordinator, reclaims all 3 groups, and dynamically restarts analytics & reports
	// while still keeping billing running untouched!
	shutCtxA, shutCancelA := context.WithTimeout(context.Background(), 3*time.Second)
	defer shutCancelA()
	if err := nodeA.cluster.Shutdown(shutCtxA); err != nil {
		t.Fatalf("nodeA.cluster.Shutdown failed: %v", err)
	}
	if err := nodeA.deployMgr.Shutdown(shutCtxA); err != nil {
		t.Fatalf("nodeA.deployMgr.Shutdown failed: %v", err)
	}
	if len(nodeA.deployMgr.RunningApps()) != 0 {
		t.Fatalf("expected node-a RunningApps empty after Shutdown, got %v", nodeA.deployMgr.RunningApps())
	}

	waitForCondition(t, 4*time.Second, "node-b failover to reclaim all groups and start analytics & reports", func() bool {
		return nodeB.cluster.CoordinatorID() == "node-b" &&
			reflect.DeepEqual(nodeB.cluster.SelfDispatchGroups(), []string{"high-cpu", "long-running", "normal"}) &&
			reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"analytics", "billing", "reports"})
	})
	if nodeB.getStartCount("billing") != 1 || nodeB.getStopCount("billing") != 0 {
		t.Fatalf("expected node-b billing still never restarted across failover (starts=1 stops=0), got starts=%d stops=%d",
			nodeB.getStartCount("billing"), nodeB.getStopCount("billing"))
	}

	// 4. Clean shutdown of node-b leaves zero running apps.
	shutCtxB, shutCancelB := context.WithTimeout(context.Background(), 3*time.Second)
	defer shutCancelB()
	if err := nodeB.cluster.Shutdown(shutCtxB); err != nil {
		t.Fatalf("nodeB.cluster.Shutdown failed: %v", err)
	}
	if err := nodeB.deployMgr.Shutdown(shutCtxB); err != nil {
		t.Fatalf("nodeB.deployMgr.Shutdown failed: %v", err)
	}
	if len(nodeB.deployMgr.RunningApps()) != 0 {
		t.Fatalf("expected node-b RunningApps empty after Shutdown, got %v", nodeB.deployMgr.RunningApps())
	}
}

func TestBootstrapClusterAppsDynamicDispatchConfigUpdate(t *testing.T) {
	t.Run("shared_provider_app_mapping_and_group_rebalance", func(t *testing.T) {
		provider, err := NewStaticDispatchProvider(DispatchConfig{
			Groups: []DispatchGroupConfig{
				{Name: "high-cpu", Count: 1},
				{Name: "normal", Count: 1},
			},
			Apps: map[string]string{
				"analytics": "high-cpu",
				"billing":   "normal",
				"reports":   "normal",
			},
		})
		if err != nil {
			t.Fatalf("NewStaticDispatchProvider failed: %v", err)
		}

		apps := []string{"analytics", "billing", "reports"}
		nodeB := newTestClusterDeployNode(t, "node-b", provider, apps, nil, nil)
		if err := nodeB.cluster.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}
		nodeA := newTestClusterDeployNode(t, "node-a", provider, apps, func(cfg *ClusterConfig) {
			cfg.Peers = []string{nodeB.cluster.ListenAddr()}
		}, nil)
		if err := nodeA.cluster.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		ctxA, cancelA := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancelA()
		bootstrapClusterApps(ctxA, nodeA.cluster, nodeA.deployMgr)

		ctxB, cancelB := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancelB()
		bootstrapClusterApps(ctxB, nodeB.cluster, nodeB.deployMgr)

		waitForCondition(t, 4*time.Second, "initial 2-node app placement", func() bool {
			return reflect.DeepEqual(nodeA.deployMgr.RunningApps(), []string{"analytics"}) &&
				reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"billing", "reports"})
		})

		// Dynamic Update 1: Move "reports" from "normal" to "high-cpu" without changing group assignments.
		if err := provider.Update(DispatchConfig{
			Groups: []DispatchGroupConfig{
				{Name: "high-cpu", Count: 1},
				{Name: "normal", Count: 1},
			},
			Apps: map[string]string{
				"analytics": "high-cpu",
				"reports":   "high-cpu",
				"billing":   "normal",
			},
		}); err != nil {
			t.Fatalf("provider.Update (app mapping change) failed: %v", err)
		}

		waitForCondition(t, 4*time.Second, "reports moved from node-b to node-a", func() bool {
			return reflect.DeepEqual(nodeA.deployMgr.RunningApps(), []string{"analytics", "reports"}) &&
				reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"billing"})
		})

		// Existing apps remaining in their groups must not have been restarted.
		if nodeA.getStartCount("analytics") != 1 || nodeA.getStopCount("analytics") != 0 {
			t.Fatalf("expected node-a analytics untouched, starts=%d stops=%d",
				nodeA.getStartCount("analytics"), nodeA.getStopCount("analytics"))
		}
		if nodeB.getStartCount("billing") != 1 || nodeB.getStopCount("billing") != 0 {
			t.Fatalf("expected node-b billing untouched, starts=%d stops=%d",
				nodeB.getStartCount("billing"), nodeB.getStopCount("billing"))
		}

		// Dynamic Update 2: Reorder groups so node-a shifts to [normal] and node-b shifts to [high-cpu].
		if err := provider.Update(DispatchConfig{
			Groups: []DispatchGroupConfig{
				{Name: "normal", Count: 1},
				{Name: "high-cpu", Count: 1},
			},
			Apps: map[string]string{
				"analytics": "high-cpu",
				"reports":   "high-cpu",
				"billing":   "normal",
			},
		}); err != nil {
			t.Fatalf("provider.Update (group swap) failed: %v", err)
		}

		waitForCondition(t, 4*time.Second, "nodes swap groups and reconcile apps", func() bool {
			return reflect.DeepEqual(nodeA.cluster.SelfDispatchGroups(), []string{"normal"}) &&
				reflect.DeepEqual(nodeB.cluster.SelfDispatchGroups(), []string{"high-cpu"}) &&
				reflect.DeepEqual(nodeA.deployMgr.RunningApps(), []string{"billing"}) &&
				reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"analytics", "reports"})
		})
	})

	t.Run("coordinator_group_update_propagates_to_follower_apps", func(t *testing.T) {
		initialCfg := DispatchConfig{
			Groups: []DispatchGroupConfig{
				{Name: "high-cpu", Count: 1},
				{Name: "normal", Count: 1},
			},
			Apps: map[string]string{
				"analytics": "high-cpu",
				"billing":   "normal",
			},
		}
		providerA, err := NewStaticDispatchProvider(initialCfg)
		if err != nil {
			t.Fatalf("NewStaticDispatchProvider A failed: %v", err)
		}
		providerB, err := NewStaticDispatchProvider(initialCfg)
		if err != nil {
			t.Fatalf("NewStaticDispatchProvider B failed: %v", err)
		}

		apps := []string{"analytics", "billing"}
		nodeB := newTestClusterDeployNode(t, "node-b", providerB, apps, nil, nil)
		if err := nodeB.cluster.Start(); err != nil {
			t.Fatalf("nodeB.Start failed: %v", err)
		}
		nodeA := newTestClusterDeployNode(t, "node-a", providerA, apps, func(cfg *ClusterConfig) {
			cfg.Peers = []string{nodeB.cluster.ListenAddr()}
		}, nil)
		if err := nodeA.cluster.Start(); err != nil {
			t.Fatalf("nodeA.Start failed: %v", err)
		}

		ctxA, cancelA := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancelA()
		bootstrapClusterApps(ctxA, nodeA.cluster, nodeA.deployMgr)

		ctxB, cancelB := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancelB()
		bootstrapClusterApps(ctxB, nodeB.cluster, nodeB.deployMgr)

		waitForCondition(t, 4*time.Second, "initial split before coordinator update", func() bool {
			return reflect.DeepEqual(nodeA.deployMgr.RunningApps(), []string{"analytics"}) &&
				reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"billing"})
		})

		// Update ONLY coordinator's provider so high-cpu covers 100% of nodes and normal has count 1 (node-a):
		// node-a -> [high-cpu, normal], node-b -> [high-cpu].
		if err := providerA.Update(DispatchConfig{
			Groups: []DispatchGroupConfig{
				{Name: "high-cpu", Percent: 100},
				{Name: "normal", Count: 1},
			},
			Apps: map[string]string{
				"analytics": "high-cpu",
				"billing":   "normal",
			},
		}); err != nil {
			t.Fatalf("providerA.Update failed: %v", err)
		}

		waitForCondition(t, 4*time.Second, "coordinator assignment broadcast reconciles follower apps", func() bool {
			return reflect.DeepEqual(nodeA.cluster.SelfDispatchGroups(), []string{"high-cpu", "normal"}) &&
				reflect.DeepEqual(nodeB.cluster.SelfDispatchGroups(), []string{"high-cpu"}) &&
				reflect.DeepEqual(nodeA.deployMgr.RunningApps(), []string{"analytics", "billing"}) &&
				reflect.DeepEqual(nodeB.deployMgr.RunningApps(), []string{"analytics"})
		})
	})
}
