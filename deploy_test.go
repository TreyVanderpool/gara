package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func buildTestTarGz(t *testing.T, rootPrefix string, files map[string]string) []byte {
	t.Helper()

	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)

	for name, content := range files {
		fullName := name
		if rootPrefix != "" {
			fullName = strings.TrimRight(rootPrefix, "/") + "/" + strings.TrimLeft(name, "/")
		}
		mode := int64(0o644)
		if strings.HasSuffix(name, ".sh") {
			mode = 0o755
		}
		hdr := &tar.Header{
			Name:     fullName,
			Mode:     mode,
			Size:     int64(len(content)),
			Typeflag: tar.TypeReg,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("tar WriteHeader(%s): %v", fullName, err)
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			t.Fatalf("tar Write(%s): %v", fullName, err)
		}
	}

	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("gzip Close: %v", err)
	}
	return buf.Bytes()
}

type mockGitHubRepo struct {
	owner         string
	repo          string
	defaultBranch string
	latestRelease string // empty -> 404 on /releases/latest
	tags          []string
	archives      map[string][]byte // ref -> tar.gz bytes
}

type recordedCmd struct {
	dir  string
	name string
	args []string
}

func startMockGitHubServer(t *testing.T, expectedToken string, repos map[string]*mockGitHubRepo) *httptest.Server {
	t.Helper()

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if expectedToken != "" {
			if got := r.Header.Get("Authorization"); got != "Bearer "+expectedToken {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]string{"message": "Bad credentials"})
				return
			}
		}

		// Parse /repos/{owner}/{repo}/...
		trimmed := strings.TrimPrefix(r.URL.Path, "/repos/")
		if trimmed == r.URL.Path {
			http.NotFound(w, r)
			return
		}
		parts := strings.Split(trimmed, "/")
		if len(parts) < 2 {
			http.NotFound(w, r)
			return
		}
		key := parts[0] + "/" + parts[1]
		repoCfg, ok := repos[key]
		if !ok {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"message": "Not Found"})
			return
		}

		rest := strings.Join(parts[2:], "/")
		switch {
		case rest == "":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             101,
				"name":           repoCfg.repo,
				"full_name":      key,
				"private":        true,
				"html_url":       "https://github.com/" + key,
				"description":    "Test repository " + key,
				"default_branch": repoCfg.defaultBranch,
			})

		case rest == "releases/latest":
			if repoCfg.latestRelease == "" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]string{"message": "Not Found"})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"tag_name": repoCfg.latestRelease,
			})

		case rest == "tags":
			w.Header().Set("Content-Type", "application/json")
			tagList := make([]map[string]string, 0, len(repoCfg.tags))
			for _, tag := range repoCfg.tags {
				tagList = append(tagList, map[string]string{"name": tag})
			}
			_ = json.NewEncoder(w).Encode(tagList)

		case rest == "tarball" || strings.HasPrefix(rest, "tarball/"):
			ref := strings.TrimPrefix(rest, "tarball")
			ref = strings.TrimPrefix(ref, "/")
			if ref == "" {
				ref = repoCfg.defaultBranch
			}
			archive, exists := repoCfg.archives[ref]
			if !exists {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]string{"message": "Not Found"})
				return
			}
			w.Header().Set("Content-Type", "application/gzip")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(archive)

		default:
			http.NotFound(w, r)
		}
	}))
}

func TestDeployHandlerGoJavaJSAndDynamicStartScript(t *testing.T) {
	const token = "ghp_secret_deploy_token"

	// Go repo with a repo-supplied start.sh that MUST be ignored!
	billingV1 := buildTestTarGz(t, "acme-billing-v1.0.0", map[string]string{
		"start.sh": "#!/bin/sh\necho SHOULD_BE_IGNORED_REPO_SCRIPT\n",
		"go.mod": `module github.com/acme/billing

go 1.23.4

require (
	github.com/gorilla/websocket v1.5.3
	gopkg.in/yaml.v3 v3.0.1 // indirect
)
`,
		"cmd/billing/main.go": "package main\nfunc main() {}\n",
		"bin/old.conf":        "env=v1",
	})
	billingV2 := buildTestTarGz(t, "acme-billing-v2.0.0", map[string]string{
		"start.sh": "#!/bin/sh\necho SHOULD_BE_IGNORED_V2\n",
		"go.mod": `module github.com/acme/billing

go 1.24.1

require github.com/gorilla/websocket v1.5.3
`,
		"cmd/billing/main.go": "package main\nfunc main() {}\n",
	})

	// Java (Maven) repo
	searchMaven := buildTestTarGz(t, "acme-search-v0.9.0", map[string]string{
		"pom.xml": `<?xml version="1.0" encoding="UTF-8"?>
<project>
  <groupId>com.acme</groupId>
  <artifactId>search-service</artifactId>
  <version>0.9.0</version>
  <properties>
    <maven.compiler.release>21</maven.compiler.release>
    <jackson.version>2.17.0</jackson.version>
  </properties>
  <dependencies>
    <dependency>
      <groupId>com.fasterxml.jackson.core</groupId>
      <artifactId>jackson-databind</artifactId>
      <version>${jackson.version}</version>
    </dependency>
  </dependencies>
</project>
`,
		"src/main/java/com/acme/search/Main.java": "package com.acme.search; public class Main {}",
	})

	// JavaScript (Node/npm) repo
	workerJS := buildTestTarGz(t, "acme-worker-main", map[string]string{
		"package.json": `{
  "name": "acme-worker",
  "version": "1.0.0",
  "engines": { "node": ">=20" },
  "dependencies": { "express": "^4.19.0" }
}`,
		"src/server.js": "console.log('worker');\n",
	})

	// Python repo
	mlPy := buildTestTarGz(t, "acme-ml-v1.0.0", map[string]string{
		"requirements.txt": "# runtime deps\nfastapi==0.115.0\nuvicorn>=0.30.0\n",
		"app/main.py":      "print('ml')\n",
	})

	ghMock := startMockGitHubServer(t, token, map[string]*mockGitHubRepo{
		"acme/billing": {
			owner:         "acme",
			repo:          "billing",
			defaultBranch: "main",
			latestRelease: "v2.0.0",
			tags:          []string{"v2.0.0", "v1.0.0"},
			archives: map[string][]byte{
				"v1.0.0": billingV1,
				"v2.0.0": billingV2,
			},
		},
		"acme/search": {
			owner:         "acme",
			repo:          "search",
			defaultBranch: "main",
			latestRelease: "", // falls back to latest tag
			tags:          []string{"v0.9.0", "v0.8.0"},
			archives: map[string][]byte{
				"v0.9.0": searchMaven,
			},
		},
		"acme/worker": {
			owner:         "acme",
			repo:          "worker",
			defaultBranch: "main",
			latestRelease: "", // falls back to default branch
			tags:          nil,
			archives: map[string][]byte{
				"main": workerJS,
			},
		},
		"acme/ml": {
			owner:         "acme",
			repo:          "ml",
			defaultBranch: "main",
			archives: map[string][]byte{
				"v1.0.0": mlPy,
			},
		},
	})
	defer ghMock.Close()

	appsDir := t.TempDir()
	cfg := defaultGARAConfig()
	cfg.GitHub.Token = token
	cfg.GitHub.APIBaseURL = ghMock.URL
	cfg.Deploy.AppsPath = appsDir
	cfg.Deploy.Path = "/__deploy"

	var cmds []recordedCmd
	deployMgr := NewDeployManager(cfg)
	deployMgr.targetOS = "linux"
	deployMgr.cmdRunner = func(ctx context.Context, dir string, name string, args ...string) ([]byte, error) {
		copied := make([]string, len(args))
		copy(copied, args)
		cmds = append(cmds, recordedCmd{dir: dir, name: name, args: copied})
		return []byte("ok"), nil
	}

	reg := NewTunnelStart(512, nil)
	httpServer := httptest.NewServer(newPrimaryMux(reg, "/gara_health", false, defaultMetricsPath, deployMgr, cfg.Deploy.Path))
	defer httpServer.Close()

	postDeploy := func(payload string) *http.Response {
		resp, err := http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(payload))
		if err != nil {
			t.Fatalf("POST /__deploy failed: %v", err)
		}
		return resp
	}

	// 1. Deploy Go app (explicit version v1.0.0; no runtime_version needed — parsed from go.mod).
	cmds = nil
	resp := postDeploy(`{"repo":"acme/billing","version":"v1.0.0","entry_point":"./cmd/billing","args":["-port","9000"]}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 deploying billing v1.0.0, got %d", resp.StatusCode)
	}
	var deployResp DeployResponse
	if err := json.NewDecoder(resp.Body).Decode(&deployResp); err != nil {
		t.Fatalf("decode deploy response: %v", err)
	}
	resp.Body.Close()

	if deployResp.App.Project == nil || deployResp.App.Project.Type != "go" {
		t.Fatalf("expected Go project info, got %+v", deployResp.App.Project)
	}
	if deployResp.App.Project.Module != "github.com/acme/billing" || deployResp.App.Project.RuntimeVersion != "1.23.4" {
		t.Fatalf("unexpected go.mod info: %+v", deployResp.App.Project)
	}
	if len(deployResp.App.Project.Dependencies) != 2 {
		t.Fatalf("expected 2 go.mod dependencies, got %+v", deployResp.App.Project.Dependencies)
	}
	if len(cmds) != 2 || cmds[0].name != "go" || cmds[0].args[0] != "mod" || cmds[0].args[1] != "download" || cmds[1].name != "go" || cmds[1].args[0] != "build" {
		t.Fatalf("expected 'go mod download' and 'go build', got %+v", cmds)
	}

	expectedBillingScript := filepath.Join(appsDir, "billing", "start.sh")
	if deployResp.App.StartScriptPath != expectedBillingScript {
		t.Fatalf("expected generated start.sh at %q, got %q", expectedBillingScript, deployResp.App.StartScriptPath)
	}
	scriptBytes, err := os.ReadFile(expectedBillingScript)
	if err != nil {
		t.Fatalf("failed reading generated Go start.sh: %v", err)
	}
	scriptText := string(scriptBytes)
	if strings.Contains(scriptText, "SHOULD_BE_IGNORED") {
		t.Fatalf("generated start.sh unexpectedly contains repo script content")
	}
	if !strings.Contains(scriptText, `BIN_PATH="$SCRIPT_DIR/bin/billing`) || !strings.Contains(scriptText, `exec "$BIN_PATH" '-port' '9000'`) {
		t.Fatalf("unexpected generated Go start.sh:\n%s", scriptText)
	}

	// 2. Redeploy Go app with "latest" (resolves to GitHub Release v2.0.0) and verify stale files removed.
	cmds = nil
	resp = postDeploy(`{"repo":"https://github.com/acme/billing.git","version":"latest","entry_point":"./cmd/billing"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 redeploying billing latest, got %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&deployResp); err != nil {
		t.Fatalf("decode latest deploy response: %v", err)
	}
	resp.Body.Close()

	if deployResp.App.ResolvedVersion != "v2.0.0" || deployResp.App.VersionSource != "release" || deployResp.App.Project.RuntimeVersion != "1.24.1" {
		t.Fatalf("unexpected billing v2 metadata: %+v (project=%+v)", deployResp.App, deployResp.App.Project)
	}
	if _, err := os.Stat(filepath.Join(appsDir, "billing", "app", "bin", "old.conf")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected stale v1 file to be removed on redeploy, err=%v", err)
	}

	// 3. Deploy Java Maven app with "latest" (tag fallback v0.9.0) + required runtime_version.
	cmds = nil
	resp = postDeploy(`{"repo":"acme/search","version":"latest","entry_point":"com.acme.search.Main","runtime_version":"21"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 deploying Java app, got %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&deployResp); err != nil {
		t.Fatalf("decode java deploy response: %v", err)
	}
	resp.Body.Close()

	if deployResp.App.ResolvedVersion != "v0.9.0" || deployResp.App.VersionSource != "tag" {
		t.Fatalf("expected tag fallback v0.9.0, got %+v", deployResp.App)
	}
	if deployResp.App.Project == nil || deployResp.App.Project.Type != "java" || deployResp.App.Project.BuildTool != "maven" || deployResp.App.Project.RuntimeVersion != "21" {
		t.Fatalf("unexpected Java project info: %+v", deployResp.App.Project)
	}
	if len(deployResp.App.Project.Dependencies) != 1 || deployResp.App.Project.Dependencies[0].Name != "com.fasterxml.jackson.core:jackson-databind" || deployResp.App.Project.Dependencies[0].Version != "2.17.0" {
		t.Fatalf("expected resolved Maven dependency jackson-databind 2.17.0, got %+v", deployResp.App.Project.Dependencies)
	}
	if len(cmds) != 1 || cmds[0].name != "mvn" || !strings.Contains(strings.Join(cmds[0].args, " "), "dependency:copy-dependencies") {
		t.Fatalf("expected mvn dependency:copy-dependencies invocation, got %+v", cmds)
	}

	javaScriptBytes, err := os.ReadFile(deployResp.App.StartScriptPath)
	if err != nil {
		t.Fatalf("failed reading generated Java start.sh: %v", err)
	}
	javaScript := string(javaScriptBytes)
	if !strings.Contains(javaScript, `JAVA_HOME_21`) ||
		!strings.Contains(javaScript, `LIB_DIR="$SCRIPT_DIR/lib"`) ||
		!strings.Contains(javaScript, `CLASSPATH="$APP_DIR/target/classes:$APP_DIR/target/*:$LIB_DIR/*"`) ||
		!strings.Contains(javaScript, `exec "$JAVA_BIN" -cp "$CLASSPATH" 'com.acme.search.Main'`) {
		t.Fatalf("unexpected generated Java start.sh:\n%s", javaScript)
	}

	// 4. Deploy JavaScript app with "latest" (default branch fallback) + required runtime_version.
	cmds = nil
	resp = postDeploy(`{"repo":"acme/worker","version":"latest","app_name":"bg-worker","entry_point":"src/server.js","runtime_version":"20"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 deploying JS app, got %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&deployResp); err != nil {
		t.Fatalf("decode JS deploy response: %v", err)
	}
	resp.Body.Close()

	if deployResp.App.AppName != "bg-worker" || deployResp.App.ResolvedVersion != "main" || deployResp.App.VersionSource != "default_branch" {
		t.Fatalf("unexpected JS app metadata: %+v", deployResp.App)
	}
	if deployResp.App.Project == nil || deployResp.App.Project.Type != "javascript" || deployResp.App.Project.BuildTool != "npm" || deployResp.App.Project.RuntimeVersion != "20" {
		t.Fatalf("unexpected JS project info: %+v", deployResp.App.Project)
	}
	if len(cmds) != 1 || cmds[0].name != "npm" || cmds[0].args[0] != "install" {
		t.Fatalf("expected 'npm install', got %+v", cmds)
	}

	jsScriptBytes, err := os.ReadFile(deployResp.App.StartScriptPath)
	if err != nil {
		t.Fatalf("failed reading generated JS start.sh: %v", err)
	}
	jsScript := string(jsScriptBytes)
	if !strings.Contains(jsScript, `NODE_HOME_20`) || !strings.Contains(jsScript, `NODE_PATH="$APP_DIR/node_modules`) || !strings.Contains(jsScript, `exec node "$APP_DIR/src/server.js"`) {
		t.Fatalf("unexpected generated JS start.sh:\n%s", jsScript)
	}

	// 5. Deploy Python app + required runtime_version (via env_version alias).
	cmds = nil
	resp = postDeploy(`{"repo":"acme/ml","version":"v1.0.0","entry_point":"app/main.py","env_version":"3.12"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 deploying Python app, got %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&deployResp); err != nil {
		t.Fatalf("decode Python deploy response: %v", err)
	}
	resp.Body.Close()

	if deployResp.App.Project == nil || deployResp.App.Project.Type != "python" || deployResp.App.Project.RuntimeVersion != "3.12" || len(deployResp.App.Project.Dependencies) != 2 {
		t.Fatalf("unexpected Python project info: %+v", deployResp.App.Project)
	}
	if len(cmds) != 1 || cmds[0].name != "pip3" {
		t.Fatalf("expected pip3 install invocation on linux, got %+v", cmds)
	}
	pyScriptBytes, err := os.ReadFile(deployResp.App.StartScriptPath)
	if err != nil {
		t.Fatalf("failed reading generated Python start.sh: %v", err)
	}
	pyScript := string(pyScriptBytes)
	if !strings.Contains(pyScript, `PYTHON_HOME_3_12`) || !strings.Contains(pyScript, `python3.12`) || !strings.Contains(pyScript, `PYTHONPATH="$APP_DIR:$LIB_DIR`) {
		t.Fatalf("unexpected generated Python start.sh:\n%s", pyScript)
	}

	// 6. Verify startup runs ONLY GARA's generated start.sh (and ignores repo's app/start.sh).
	if err := os.Remove(filepath.Join(appsDir, "billing", "start.sh")); err != nil {
		t.Fatalf("remove billing generated start.sh: %v", err)
	}
	if !fileExists(filepath.Join(appsDir, "billing", "app", "start.sh")) {
		t.Fatalf("expected repo's billing/app/start.sh to still exist for test")
	}

	startupMgr := NewDeployManager(cfg)
	startupMgr.targetOS = "linux"
	startedScripts := make(map[string]string)
	startupMgr.scriptRunner = func(app DeployedAppInfo, scriptPath string) error {
		startedScripts[app.AppName] = scriptPath
		return nil
	}

	results := startupMgr.StartDeployedApps()
	if len(results) != 4 {
		t.Fatalf("expected 4 startup results, got %d", len(results))
	}
	if _, ranBilling := startedScripts["billing"]; ranBilling {
		t.Fatalf("expected billing (repo-only app/start.sh) to be ignored on startup")
	}
	for _, appName := range []string{"bg-worker", "ml", "search"} {
		expectedPath := filepath.Join(appsDir, appName, "start.sh")
		if got := startedScripts[appName]; got != expectedPath {
			t.Fatalf("expected %s to start via %q, got %q", appName, expectedPath, got)
		}
	}
}

func TestDeployWindowsGeneratesPowerShellStartScripts(t *testing.T) {
	const token = "ghp_win_token"

	goArchive := buildTestTarGz(t, "acme-goapp-v1", map[string]string{
		"start.ps1": "Write-Host SHOULD_BE_IGNORED\n",
		"go.mod":    "module github.com/acme/goapp\n\ngo 1.24.0\n",
		"main.go":   "package main\nfunc main() {}\n",
	})
	javaArchive := buildTestTarGz(t, "acme-javaapp-v1", map[string]string{
		"pom.xml": `<project><groupId>com.acme</groupId><artifactId>javaapp</artifactId></project>`,
	})
	jsArchive := buildTestTarGz(t, "acme-jsapp-v1", map[string]string{
		"package.json": `{"name":"jsapp","dependencies":{"express":"^4.19.0"}}`,
		"src/index.js": "console.log('hi');\n",
	})
	pyArchive := buildTestTarGz(t, "acme-pyapp-v1", map[string]string{
		"requirements.txt": "flask==3.0.0\n",
		"app/main.py":      "print('hi')\n",
	})

	ghMock := startMockGitHubServer(t, token, map[string]*mockGitHubRepo{
		"acme/goapp":   {owner: "acme", repo: "goapp", defaultBranch: "main", archives: map[string][]byte{"v1": goArchive}},
		"acme/javaapp": {owner: "acme", repo: "javaapp", defaultBranch: "main", archives: map[string][]byte{"v1": javaArchive}},
		"acme/jsapp":   {owner: "acme", repo: "jsapp", defaultBranch: "main", archives: map[string][]byte{"v1": jsArchive}},
		"acme/pyapp":   {owner: "acme", repo: "pyapp", defaultBranch: "main", archives: map[string][]byte{"v1": pyArchive}},
	})
	defer ghMock.Close()

	appsDir := t.TempDir()
	cfg := defaultGARAConfig()
	cfg.GitHub.Token = token
	cfg.GitHub.APIBaseURL = ghMock.URL
	cfg.Deploy.AppsPath = appsDir
	cfg.Deploy.Path = "/__deploy"

	deployMgr := NewDeployManager(cfg)
	deployMgr.targetOS = "windows"
	deployMgr.cmdRunner = func(ctx context.Context, dir string, name string, args ...string) ([]byte, error) {
		return []byte("ok"), nil
	}

	reg := NewTunnelStart(512, nil)
	httpServer := httptest.NewServer(newPrimaryMux(reg, "", false, defaultMetricsPath, deployMgr, cfg.Deploy.Path))
	defer httpServer.Close()

	deploy := func(payload string) DeployResponse {
		resp, err := http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(payload))
		if err != nil {
			t.Fatalf("POST /__deploy failed: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 for %s, got %d", payload, resp.StatusCode)
		}
		var out DeployResponse
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		return out
	}

	// Go -> start.ps1 with .exe binary, ignoring repo start.ps1.
	goResp := deploy(`{"repo":"acme/goapp","version":"v1","entry_point":".","args":["-flag","val"]}`)
	if filepath.Base(goResp.App.StartScriptPath) != "start.ps1" {
		t.Fatalf("expected start.ps1 on windows, got %q", goResp.App.StartScriptPath)
	}
	goPS, err := os.ReadFile(goResp.App.StartScriptPath)
	if err != nil {
		t.Fatalf("read go start.ps1: %v", err)
	}
	if strings.Contains(string(goPS), "SHOULD_BE_IGNORED") || !strings.Contains(string(goPS), "'goapp.exe'") || !strings.Contains(string(goPS), "& $BinPath '-flag' 'val'") {
		t.Fatalf("unexpected Go start.ps1:\n%s", string(goPS))
	}

	// Java -> start.ps1 with JAVA_HOME_21 and semicolon CLASSPATH.
	javaResp := deploy(`{"repo":"acme/javaapp","version":"v1","entry_point":"com.acme.Main","runtime_version":"21"}`)
	javaPS, err := os.ReadFile(javaResp.App.StartScriptPath)
	if err != nil {
		t.Fatalf("read java start.ps1: %v", err)
	}
	if !strings.Contains(string(javaPS), "$env:JAVA_HOME_21") ||
		!strings.Contains(string(javaPS), `$env:CLASSPATH = "$ClassesDir;$TargetWildcard;$LibDir\*"`) ||
		!strings.Contains(string(javaPS), `& $JavaBin -cp $env:CLASSPATH 'com.acme.Main'`) {
		t.Fatalf("unexpected Java start.ps1:\n%s", string(javaPS))
	}

	// JS -> start.ps1 with NODE_HOME_20_11_0 and NODE_PATH.
	jsResp := deploy(`{"repo":"acme/jsapp","version":"v1","entry_point":"src/index.js","runtime_version":"20.11.0"}`)
	jsPS, err := os.ReadFile(jsResp.App.StartScriptPath)
	if err != nil {
		t.Fatalf("read js start.ps1: %v", err)
	}
	if !strings.Contains(string(jsPS), "$env:NODE_HOME_20_11_0") ||
		!strings.Contains(string(jsPS), `Join-Path $AppDir 'src\index.js'`) {
		t.Fatalf("unexpected JS start.ps1:\n%s", string(jsPS))
	}

	// Python -> start.ps1 with PYTHON_HOME_3_12, py -3.12 launcher, and PYTHONPATH.
	pyResp := deploy(`{"repo":"acme/pyapp","version":"v1","entry_point":"app/main.py","runtime_version":"3.12"}`)
	pyPS, err := os.ReadFile(pyResp.App.StartScriptPath)
	if err != nil {
		t.Fatalf("read python start.ps1: %v", err)
	}
	if !strings.Contains(string(pyPS), "$env:PYTHON_HOME_3_12") ||
		!strings.Contains(string(pyPS), `& py '-3.12' (Join-Path $AppDir 'app\main.py')`) ||
		!strings.Contains(string(pyPS), "$env:PYTHONPATH") {
		t.Fatalf("unexpected Python start.ps1:\n%s", string(pyPS))
	}

	// Startup on Windows discovers and executes start.ps1 for all 4 apps.
	startupMgr := NewDeployManager(cfg)
	startupMgr.targetOS = "windows"
	started := make(map[string]string)
	startupMgr.scriptRunner = func(app DeployedAppInfo, scriptPath string) error {
		started[app.AppName] = scriptPath
		return nil
	}
	results := startupMgr.StartDeployedApps()
	if len(results) != 4 || len(started) != 4 {
		t.Fatalf("expected 4 windows start.ps1 scripts started, got results=%d started=%v", len(results), started)
	}
	for _, name := range []string{"goapp", "javaapp", "jsapp", "pyapp"} {
		want := filepath.Join(appsDir, name, "start.ps1")
		if started[name] != want {
			t.Fatalf("expected %s to run %q, got %q", name, want, started[name])
		}
	}
}

func TestDeployValidationAndErrorHandling(t *testing.T) {
	unknownRepo := buildTestTarGz(t, "acme-unknown-v1", map[string]string{
		"README.txt": "no recognized manifest or source files",
	})
	javaRepo := buildTestTarGz(t, "acme-java-v1", map[string]string{
		"pom.xml": `<project><groupId>com.acme</groupId><artifactId>demo</artifactId></project>`,
	})
	jsRepo := buildTestTarGz(t, "acme-js-v1", map[string]string{
		"package.json": `{"name":"demo"}`,
	})
	pyRepo := buildTestTarGz(t, "acme-py-v1", map[string]string{
		"requirements.txt": "flask==3.0.0\n",
	})

	ghMock := startMockGitHubServer(t, "expected-token", map[string]*mockGitHubRepo{
		"acme/unknown": {owner: "acme", repo: "unknown", defaultBranch: "main", archives: map[string][]byte{"v1": unknownRepo}},
		"acme/java":    {owner: "acme", repo: "java", defaultBranch: "main", archives: map[string][]byte{"v1": javaRepo}},
		"acme/js":      {owner: "acme", repo: "js", defaultBranch: "main", archives: map[string][]byte{"v1": jsRepo}},
		"acme/py":      {owner: "acme", repo: "py", defaultBranch: "main", archives: map[string][]byte{"v1": pyRepo}},
	})
	defer ghMock.Close()

	cfg := defaultGARAConfig()
	cfg.GitHub.Token = "expected-token"
	cfg.GitHub.APIBaseURL = ghMock.URL
	cfg.Deploy.AppsPath = t.TempDir()
	cfg.Deploy.Path = "/__deploy"

	deployMgr := NewDeployManager(cfg)
	reg := NewTunnelStart(512, nil)
	httpServer := httptest.NewServer(newPrimaryMux(reg, "", false, defaultMetricsPath, deployMgr, cfg.Deploy.Path))
	defer httpServer.Close()

	// Missing version -> 400.
	resp, err := http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(`{"repo":"acme/app","entry_point":"main.go"}`))
	if err != nil {
		t.Fatalf("post missing version: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing version, got %d", resp.StatusCode)
	}

	// Missing entry_point -> 400.
	resp, err = http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(`{"repo":"acme/app","version":"v1"}`))
	if err != nil {
		t.Fatalf("post missing entry_point: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing entry_point, got %d", resp.StatusCode)
	}

	// Unsafe entry_point -> 400.
	resp, err = http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(`{"repo":"acme/app","version":"v1","entry_point":"main.go; rm -rf /"}`))
	if err != nil {
		t.Fatalf("post unsafe entry_point: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsafe entry_point, got %d", resp.StatusCode)
	}

	// Invalid runtime_version -> 400.
	resp, err = http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(`{"repo":"acme/java","version":"v1","entry_point":"com.acme.Main","runtime_version":"21;calc"}`))
	if err != nil {
		t.Fatalf("post unsafe runtime_version: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsafe runtime_version, got %d", resp.StatusCode)
	}

	// Missing runtime_version for Java, JavaScript, and Python -> 400.
	for _, payload := range []string{
		`{"repo":"acme/java","version":"v1","entry_point":"com.acme.Main"}`,
		`{"repo":"acme/js","version":"v1","entry_point":"index.js"}`,
		`{"repo":"acme/py","version":"v1","entry_point":"main.py"}`,
	} {
		resp, err = http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(payload))
		if err != nil {
			t.Fatalf("post missing runtime_version (%s): %v", payload, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected 400 when runtime_version omitted for %s, got %d", payload, resp.StatusCode)
		}
	}

	// Reserved app_name prefix -> 400.
	resp, err = http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(`{"repo":"acme/app","version":"v1","app_name":"__evil","entry_point":"main.go"}`))
	if err != nil {
		t.Fatalf("post invalid app_name: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for reserved app_name, got %d", resp.StatusCode)
	}

	// Unsupported project type -> 422.
	resp, err = http.Post(httpServer.URL+"/__deploy", "application/json", strings.NewReader(`{"repo":"acme/unknown","version":"v1","entry_point":"runme"}`))
	if err != nil {
		t.Fatalf("post unsupported project: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for unsupported project type, got %d", resp.StatusCode)
	}

	// Unauthorized token -> 401.
	cfgBadToken := cfg
	cfgBadToken.GitHub.Token = "wrong-token"
	badAuthServer := httptest.NewServer(newPrimaryMux(reg, "", false, defaultMetricsPath, NewDeployManager(cfgBadToken), cfg.Deploy.Path))
	defer badAuthServer.Close()

	resp, err = http.Post(badAuthServer.URL+"/__deploy", "application/json", strings.NewReader(`{"repo":"acme/unknown","version":"v1","entry_point":"main.go"}`))
	if err != nil {
		t.Fatalf("post unauthorized: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad GitHub token, got %d", resp.StatusCode)
	}
}

func TestExtractTarGzRejectsPathTraversal(t *testing.T) {
	badTar := buildTestTarGz(t, "repo-sha", map[string]string{
		"../../escape.txt": "bad",
	})
	err := extractTarGz(bytes.NewReader(badTar), t.TempDir())
	if err == nil {
		t.Fatalf("expected extractTarGz to reject path traversal entry")
	}
}
