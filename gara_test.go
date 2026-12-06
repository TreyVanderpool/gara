package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func startTestWSWorker(t *testing.T, regServerURL, appName, appID, replyBody string) (*websocket.Conn, chan TunnelRequestMeta) {
	t.Helper()

	wsURL := "ws" + strings.TrimPrefix(regServerURL, "http") + "/__start/" + appName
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
		t.Fatalf("ws dial failed (status=%d): %v", status, err)
	}

	received := make(chan TunnelRequestMeta, 4)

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
			received <- meta

			if meta.HasBody {
				_, _, _ = conn.ReadMessage()
			}

			_ = conn.WriteJSON(TunnelStreamFrame{
				Type:   "http_response_start",
				ID:     meta.ID,
				Status: http.StatusOK,
				Headers: map[string][]string{
					"Content-Type": {"text/plain"},
				},
			})
			_ = conn.WriteJSON(TunnelStreamFrame{
				Type:    "http_response_chunk",
				ID:      meta.ID,
				HasBody: true,
			})
			_ = conn.WriteMessage(websocket.BinaryMessage, []byte(replyBody))
			_ = conn.WriteJSON(TunnelStreamFrame{
				Type: "http_response_end",
				ID:   meta.ID,
			})
		}
	}()

	return conn, received
}

func TestDuplicateAppNamesUniqueByAppIDAndStartTS(t *testing.T) {
	reg := NewTunnelStart(512, map[string]int{
		"billing": 16,
	})

	wsMux := http.NewServeMux()
	wsMux.HandleFunc("GET /__start/{application_name}", startHandler(reg))
	wsServer := httptest.NewServer(wsMux)
	defer wsServer.Close()

	httpMux := http.NewServeMux()
	httpMux.HandleFunc("/", primaryPassThroughHandler(reg))
	httpServer := httptest.NewServer(httpMux)
	defer httpServer.Close()

	uuid1 := "11111111-1111-1111-1111-111111111111"
	uuid2 := "22222222-2222-2222-2222-222222222222"

	conn1, recv1 := startTestWSWorker(t, wsServer.URL, "billing", uuid1, "worker-1")
	defer conn1.Close()

	conn2, recv2 := startTestWSWorker(t, wsServer.URL, "billing", uuid2, "worker-2")
	defer conn2.Close()

	// Wait briefly until both start are visible in the registry.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		reg.mu.RLock()
		_, ok1 := reg.apps["billing:"+uuid1]
		_, ok2 := reg.apps["billing:"+uuid2]
		reg.mu.RUnlock()
		if ok1 && ok2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Verify per-app limit inherited from base app name "billing".
	reg.mu.RLock()
	st1 := reg.apps["billing:"+uuid1]
	reg.mu.RUnlock()
	if st1 == nil || cap(st1.sem) != 16 {
		t.Fatalf("expected billing:%s to inherit per-app limit 16, got %v", uuid1, st1)
	}

	// Request targeting worker 1.
	before1 := time.Now().UnixNano()
	req1, err := http.NewRequest(http.MethodGet, httpServer.URL+"/billing/invoices?page=1", nil)
	if err != nil {
		t.Fatalf("new request 1: %v", err)
	}
	req1.Header.Set("app_id", uuid1)

	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("do request 1: %v", err)
	}
	body1, _ := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	after1 := time.Now().UnixNano()

	if resp1.StatusCode != http.StatusOK || string(body1) != "worker-1" {
		t.Fatalf("unexpected resp1: status=%d body=%q", resp1.StatusCode, string(body1))
	}

	select {
	case meta1 := <-recv1:
		if meta1.AppName != "billing" {
			t.Fatalf("expected meta1.AppName=%q, got %q", "billing", meta1.AppName)
		}
		if meta1.AppID != uuid1 {
			t.Fatalf("expected meta1.AppID=%q, got %q", uuid1, meta1.AppID)
		}
		if meta1.StartTS < before1 || meta1.StartTS > after1 {
			t.Fatalf("expected meta1.StartTS in [%d, %d], got %d", before1, after1, meta1.StartTS)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for worker 1 metadata")
	}

	// Request targeting worker 2 (using uppercase UUID to test case-insensitive key lookup).
	upperUUID2 := strings.ToUpper(uuid2)
	before2 := time.Now().UnixNano()
	req2, err := http.NewRequest(http.MethodGet, httpServer.URL+"/billing/status", nil)
	if err != nil {
		t.Fatalf("new request 2: %v", err)
	}
	req2.Header.Set("app_id", upperUUID2)

	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("do request 2: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	after2 := time.Now().UnixNano()

	if resp2.StatusCode != http.StatusOK || string(body2) != "worker-2" {
		t.Fatalf("unexpected resp2: status=%d body=%q", resp2.StatusCode, string(body2))
	}

	select {
	case meta2 := <-recv2:
		if meta2.AppName != "billing" {
			t.Fatalf("expected meta2.AppName=%q, got %q", "billing", meta2.AppName)
		}
		if meta2.AppID != upperUUID2 {
			t.Fatalf("expected meta2.AppID=%q, got %q", upperUUID2, meta2.AppID)
		}
		if meta2.StartTS < before2 || meta2.StartTS > after2 {
			t.Fatalf("expected meta2.StartTS in [%d, %d], got %d", before2, after2, meta2.StartTS)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for worker 2 metadata")
	}
}

func TestAppIDValidation(t *testing.T) {
	reg := NewTunnelStart(512, nil)

	wsMux := http.NewServeMux()
	wsMux.HandleFunc("GET /__start/{application_name}", startHandler(reg))
	wsServer := httptest.NewServer(wsMux)
	defer wsServer.Close()

	httpMux := http.NewServeMux()
	httpMux.HandleFunc("/", primaryPassThroughHandler(reg))
	httpServer := httptest.NewServer(httpMux)
	defer httpServer.Close()

	// Invalid UUID on WS start should return 400.
	wsURL := "ws" + strings.TrimPrefix(wsServer.URL, "http") + "/__start/billing"
	hdr := http.Header{}
	hdr.Set("app_id", "not-a-uuid")
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err == nil {
		t.Fatal("expected WS dial to fail with invalid app_id")
	}
	if resp == nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid start app_id, got %v", resp)
	}

	// Missing app_id on HTTP request is allowed (optional) and routes by application_name.
	connDefault, recvDefault := startTestWSWorker(t, wsServer.URL, "billing", "", "worker-default")
	defer connDefault.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		reg.mu.RLock()
		_, ok := reg.apps["billing"]
		reg.mu.RUnlock()
		if ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	before := time.Now().UnixNano()
	respNoAppID, err := http.Get(httpServer.URL + "/billing/invoices")
	if err != nil {
		t.Fatalf("http get failed: %v", err)
	}
	body, _ := io.ReadAll(respNoAppID.Body)
	respNoAppID.Body.Close()
	after := time.Now().UnixNano()

	if respNoAppID.StatusCode != http.StatusOK || string(body) != "worker-default" {
		t.Fatalf("expected 200 worker-default without app_id header, got status=%d body=%q", respNoAppID.StatusCode, string(body))
	}

	select {
	case meta := <-recvDefault:
		if meta.AppName != "billing" || meta.AppID != "" {
			t.Fatalf("unexpected meta without app_id: AppName=%q AppID=%q", meta.AppName, meta.AppID)
		}
		if meta.StartTS < before || meta.StartTS > after {
			t.Fatalf("expected meta.StartTS in [%d, %d], got %d", before, after, meta.StartTS)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for default worker metadata")
	}

	// Invalid UUID on HTTP request should still return 400.
	reqBad, _ := http.NewRequest(http.MethodGet, httpServer.URL+"/billing/invoices", nil)
	reqBad.Header.Set("app_id", "12345")
	respBad, err := http.DefaultClient.Do(reqBad)
	if err != nil {
		t.Fatalf("http do failed: %v", err)
	}
	respBad.Body.Close()
	if respBad.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid app_id header, got %d", respBad.StatusCode)
	}
}

func startBlockingTestWSWorker(t *testing.T, regServerURL, appName, appID, replyBody string, releaseCh <-chan struct{}) (*websocket.Conn, chan TunnelRequestMeta) {
	t.Helper()

	wsURL := "ws" + strings.TrimPrefix(regServerURL, "http") + "/__start/" + appName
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
		t.Fatalf("ws dial failed (status=%d): %v", status, err)
	}

	received := make(chan TunnelRequestMeta, 4)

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
			received <- meta

			if meta.HasBody {
				_, _, _ = conn.ReadMessage()
			}

			<-releaseCh

			_ = conn.WriteJSON(TunnelStreamFrame{
				Type:   "http_response_start",
				ID:     meta.ID,
				Status: http.StatusOK,
				Headers: map[string][]string{
					"Content-Type": {"text/plain"},
				},
			})
			_ = conn.WriteJSON(TunnelStreamFrame{
				Type:    "http_response_chunk",
				ID:      meta.ID,
				HasBody: true,
			})
			_ = conn.WriteMessage(websocket.BinaryMessage, []byte(replyBody))
			_ = conn.WriteJSON(TunnelStreamFrame{
				Type: "http_response_end",
				ID:   meta.ID,
			})
		}
	}()

	return conn, received
}

func fetchMetricsSnapshotAt(t *testing.T, client *http.Client, baseURL, metricsPath string) MetricsSnapshot {
	t.Helper()

	resp, err := client.Get(baseURL + "/" + strings.TrimPrefix(metricsPath, "/"))
	if err != nil {
		t.Fatalf("GET %s failed: %v", metricsPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from %s, got %d", metricsPath, resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type, got %q", ct)
	}

	var snap MetricsSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("failed decoding metrics JSON: %v", err)
	}
	return snap
}

func fetchMetricsSnapshot(t *testing.T, client *http.Client, baseURL string) MetricsSnapshot {
	t.Helper()
	return fetchMetricsSnapshotAt(t, client, baseURL, defaultMetricsPath)
}

func TestMetricsHandlerDisabledByConfig(t *testing.T) {
	reg := NewTunnelStart(512, nil)

	httpServer := httptest.NewServer(newPrimaryMux(reg, "/gara_health", false, "/__custom_metrics", nil, ""))
	defer httpServer.Close()

	for _, path := range []string{"/__metrics", "/__custom_metrics"} {
		resp, err := http.Get(httpServer.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("expected 404 for %s when metrics are disabled, got %d", path, resp.StatusCode)
		}
	}
}

func TestMetricsHandlerCustomConfiguredPath(t *testing.T) {
	reg := NewTunnelStart(512, nil)

	httpServer := httptest.NewServer(newPrimaryMux(reg, "/gara_health", true, "/__runtime_metrics", nil, ""))
	defer httpServer.Close()

	httpsServer := httptest.NewTLSServer(newPrimaryMux(reg, "/gara_health", true, "gara_metrics", nil, ""))
	defer httpsServer.Close()

	// Configured custom paths return 200 with valid JSON snapshots.
	httpSnap := fetchMetricsSnapshotAt(t, http.DefaultClient, httpServer.URL, "/__runtime_metrics")
	if httpSnap.Runtime.Goroutines <= 0 {
		t.Fatalf("expected positive goroutine count from custom HTTP metrics path, got %d", httpSnap.Runtime.Goroutines)
	}

	httpsSnap := fetchMetricsSnapshotAt(t, httpsServer.Client(), httpsServer.URL, "/gara_metrics")
	if httpsSnap.Runtime.Goroutines <= 0 {
		t.Fatalf("expected positive goroutine count from custom HTTPS metrics path, got %d", httpsSnap.Runtime.Goroutines)
	}

	// Default /__metrics path is not registered when overridden by a custom metrics-path.
	resp, err := http.Get(httpServer.URL + "/__metrics")
	if err != nil {
		t.Fatalf("GET /__metrics failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on default /__metrics when custom path is configured, got %d", resp.StatusCode)
	}
}

func TestMetricsHandlerReportsRunningAppsAndInFlightTransactions(t *testing.T) {
	reg := NewTunnelStart(512, map[string]int{
		"billing": 1,
		"search":  16,
	})

	wsMux := http.NewServeMux()
	wsMux.HandleFunc("GET /__start/{application_name}", startHandler(reg))
	wsServer := httptest.NewServer(wsMux)
	defer wsServer.Close()

	httpServer := httptest.NewServer(newPrimaryMux(reg, "/gara_health", true, defaultMetricsPath, nil, ""))
	defer httpServer.Close()

	httpsServer := httptest.NewTLSServer(newPrimaryMux(reg, "/gara_health", true, defaultMetricsPath, nil, ""))
	defer httpsServer.Close()

	// Empty state snapshot over both HTTP and HTTPS.
	emptySnap := fetchMetricsSnapshot(t, http.DefaultClient, httpServer.URL)
	if emptySnap.Summary.ApplicationsRunning != 0 || emptySnap.Summary.ActiveWorkers != 0 || emptySnap.Summary.InFlightTransactions != 0 {
		t.Fatalf("expected empty summary initially, got %+v", emptySnap.Summary)
	}
	if len(emptySnap.Applications) != 0 || len(emptySnap.InFlightTransactions) != 0 {
		t.Fatalf("expected no apps or inflight transactions initially, got apps=%d inflight=%d", len(emptySnap.Applications), len(emptySnap.InFlightTransactions))
	}
	if emptySnap.Runtime.Goroutines <= 0 {
		t.Fatalf("expected positive goroutine count, got %d", emptySnap.Runtime.Goroutines)
	}

	httpsEmptySnap := fetchMetricsSnapshot(t, httpsServer.Client(), httpsServer.URL)
	if httpsEmptySnap.Summary.ApplicationsRunning != 0 {
		t.Fatalf("expected 0 running apps over HTTPS, got %d", httpsEmptySnap.Summary.ApplicationsRunning)
	}

	uuid1 := "11111111-1111-1111-1111-111111111111"
	releaseCh := make(chan struct{})

	billingConn, billingRecv := startBlockingTestWSWorker(t, wsServer.URL, "billing", uuid1, "billing-ok", releaseCh)
	defer billingConn.Close()

	searchConn, _ := startTestWSWorker(t, wsServer.URL, "search", "", "search-ok")

	// Wait until both applications are started.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		reg.mu.RLock()
		_, ok1 := reg.apps["billing:"+uuid1]
		_, ok2 := reg.apps["search"]
		reg.mu.RUnlock()
		if ok1 && ok2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Start one request to billing that will stay in-flight until releaseCh is closed.
	type reqResult struct {
		status int
		body   string
		err    error
	}
	doneCh := make(chan reqResult, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, httpServer.URL+"/billing/invoices", strings.NewReader("payload"))
		if err != nil {
			doneCh <- reqResult{err: err}
			return
		}
		req.Header.Set("app_id", uuid1)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			doneCh <- reqResult{err: err}
			return
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		doneCh <- reqResult{status: resp.StatusCode, body: string(b)}
	}()

	var inflightMeta TunnelRequestMeta
	select {
	case inflightMeta = <-billingRecv:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for billing worker to receive request")
	}

	// Send a second concurrent request to billing (limit is 1) so it gets rejected with 429.
	reqReject, _ := http.NewRequest(http.MethodGet, httpServer.URL+"/billing/invoices", nil)
	reqReject.Header.Set("app_id", uuid1)
	respReject, err := http.DefaultClient.Do(reqReject)
	if err != nil {
		t.Fatalf("second billing request failed: %v", err)
	}
	respReject.Body.Close()
	if respReject.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 TooManyRequests, got %d", respReject.StatusCode)
	}

	// Verify live metrics over HTTPS while transaction is in-flight.
	liveSnap := fetchMetricsSnapshot(t, httpsServer.Client(), httpsServer.URL)
	if liveSnap.Summary.ApplicationsRunning != 2 {
		t.Fatalf("expected 2 running applications, got %d", liveSnap.Summary.ApplicationsRunning)
	}
	if liveSnap.Summary.ActiveWorkers != 2 {
		t.Fatalf("expected 2 active workers, got %d", liveSnap.Summary.ActiveWorkers)
	}
	if liveSnap.Summary.InFlightTransactions != 1 {
		t.Fatalf("expected 1 inflight transaction, got %d", liveSnap.Summary.InFlightTransactions)
	}
	if liveSnap.Summary.RejectedRequests != 1 {
		t.Fatalf("expected 1 rejected request, got %d", liveSnap.Summary.RejectedRequests)
	}

	if len(liveSnap.InFlightTransactions) != 1 {
		t.Fatalf("expected 1 inflight transaction entry, got %d", len(liveSnap.InFlightTransactions))
	}
	tx := liveSnap.InFlightTransactions[0]
	if tx.ID != inflightMeta.ID || tx.AppKey != "billing:"+uuid1 || tx.AppName != "billing" || tx.AppID != uuid1 || tx.Method != http.MethodPost || tx.Path != "/invoices" {
		t.Fatalf("unexpected inflight transaction metrics: %+v", tx)
	}

	var billingApp, searchApp *AppMetrics
	for i := range liveSnap.Applications {
		switch liveSnap.Applications[i].AppKey {
		case "billing:" + uuid1:
			billingApp = &liveSnap.Applications[i]
		case "search":
			searchApp = &liveSnap.Applications[i]
		}
	}
	if billingApp == nil || searchApp == nil {
		t.Fatalf("expected both billing and search in applications list, got %+v", liveSnap.Applications)
	}
	if billingApp.Status != "running" || billingApp.ActiveWorkers != 1 || billingApp.InFlightTransactions != 1 || billingApp.MaxInFlight != 1 || billingApp.RejectedRequests != 1 || billingApp.TotalRequests != 2 {
		t.Fatalf("unexpected billing app metrics: %+v", *billingApp)
	}
	if searchApp.Status != "running" || searchApp.ActiveWorkers != 1 || searchApp.MaxInFlight != 16 {
		t.Fatalf("unexpected search app metrics: %+v", *searchApp)
	}

	// Release the in-flight request and wait for completion.
	close(releaseCh)
	res := <-doneCh
	if res.err != nil || res.status != http.StatusOK || res.body != "billing-ok" {
		t.Fatalf("unexpected completed billing response: %+v", res)
	}

	// Disconnect search worker and wait for it to be removed.
	_ = searchConn.Close()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		reg.mu.RLock()
		_, stillThere := reg.apps["search"]
		reg.mu.RUnlock()
		if !stillThere {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	afterSnap := fetchMetricsSnapshot(t, http.DefaultClient, httpServer.URL)
	if afterSnap.Summary.InFlightTransactions != 0 {
		t.Fatalf("expected 0 inflight transactions after completion, got %d", afterSnap.Summary.InFlightTransactions)
	}
	if afterSnap.Summary.CompletedRequests != 1 {
		t.Fatalf("expected 1 completed request, got %d", afterSnap.Summary.CompletedRequests)
	}
	if afterSnap.Summary.ApplicationsRunning != 1 || len(afterSnap.Applications) != 1 || afterSnap.Applications[0].AppKey != "billing:"+uuid1 {
		t.Fatalf("expected only billing running after search disconnect, got summary=%+v apps=%+v", afterSnap.Summary, afterSnap.Applications)
	}
}
