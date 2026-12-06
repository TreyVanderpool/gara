package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	github "github.com/TreyVanderpool/github_go_lib"
	"github.com/gorilla/websocket"
)

const (
	appInfoFileName       = "app_info.json"
	appSourceDirName      = "app"
	maxDeployRequestBody  = 1 << 20   // 1 MiB JSON body cap
	maxDeployExtractBytes = 256 << 20 // 256 MiB extracted archive cap
	maxDeployExtractFiles = 50000
)

var ErrInvalidDeployRequest = errors.New("invalid deploy request")

// AppStartResult captures the startup outcome for a deployed application.
type AppStartResult struct {
	AppName    string
	ScriptPath string
	Started    bool
	Skipped    bool
	Err        error
}

// DeployManager coordinates deploying GitHub repositories locally and starting
// installed applications on GARA startup.
type DeployManager struct {
	appsPath       string
	githubToken    string
	githubBaseURL  string
	httpClient     *http.Client
	internalWSPort int

	mu           sync.Mutex
	targetOS     string
	scriptRunner func(app DeployedAppInfo, scriptPath string) error
	cmdRunner    cmdRunnerFunc
}

//-------------------------------------------------------------------
// Function: NewDeployManager
//-------------------------------------------------------------------
func NewDeployManager(acConfig GARAConfig) *DeployManager {
	mgr := &DeployManager{
		appsPath:       strings.TrimSpace(acConfig.Deploy.AppsPath),
		githubToken:    strings.TrimSpace(acConfig.GitHub.Token),
		githubBaseURL:  strings.TrimRight(strings.TrimSpace(acConfig.GitHub.APIBaseURL), "/"),
		httpClient:     &http.Client{Timeout: 60 * time.Second},
		internalWSPort: acConfig.Tunnel.InternalWSPort,
		targetOS:       runtime.GOOS,
		cmdRunner:      defaultCmdRunner,
	}
	mgr.scriptRunner = mgr.defaultStartScriptRunner
	return mgr
}

func (m *DeployManager) effectiveOS() string {
	if m.targetOS != "" {
		return m.targetOS
	}
	return runtime.GOOS
}

//-------------------------------------------------------------------
// Function: normalizeDeployPath
//-------------------------------------------------------------------
func normalizeDeployPath(asDeployPath string) string {
	lsPath := strings.TrimPrefix(strings.TrimSpace(asDeployPath), "/")
	if lsPath == "" {
		lsPath = strings.TrimPrefix(defaultDeployPath, "/")
	}
	return lsPath
}

//-------------------------------------------------------------------
// Function: parseGitHubRepo
//-------------------------------------------------------------------
func parseGitHubRepo(asOwner, asRepo string) (string, string, error) {
	owner := strings.TrimSpace(asOwner)
	repo := strings.TrimSpace(asRepo)

	if repo == "" {
		return "", "", fmt.Errorf("%w: repo is required", ErrInvalidDeployRequest)
	}

	if owner == "" {
		cleaned := repo
		cleaned = strings.TrimPrefix(cleaned, "https://")
		cleaned = strings.TrimPrefix(cleaned, "http://")
		cleaned = strings.TrimPrefix(cleaned, "github.com/")
		cleaned = strings.TrimPrefix(cleaned, "www.github.com/")
		cleaned = strings.Trim(cleaned, "/")

		parts := strings.Split(cleaned, "/")
		if len(parts) < 2 {
			return "", "", fmt.Errorf("%w: repo must be in 'owner/repo' or GitHub URL format", ErrInvalidDeployRequest)
		}
		owner = strings.TrimSpace(parts[0])
		repo = strings.TrimSpace(parts[1])
	}

	repo = strings.TrimSuffix(repo, ".git")
	repo = strings.Trim(repo, "/")

	if !isSafeIdentifier(owner) || !isSafeIdentifier(repo) {
		return "", "", fmt.Errorf("%w: invalid GitHub owner or repository name", ErrInvalidDeployRequest)
	}

	return owner, repo, nil
}

//-------------------------------------------------------------------
// Function: isSafeIdentifier
//-------------------------------------------------------------------
func isSafeIdentifier(asVal string) bool {
	if asVal == "" || asVal == "." || asVal == ".." {
		return false
	}
	if strings.Contains(asVal, "..") || strings.ContainsAny(asVal, "/\\ \t\r\n\x00") {
		return false
	}
	return true
}

//-------------------------------------------------------------------
// Function: validateAppName
//-------------------------------------------------------------------
func validateAppName(asAppName string) error {
	trimmed := strings.TrimSpace(asAppName)
	if !isSafeIdentifier(trimmed) {
		return fmt.Errorf("%w: invalid app_name %q", ErrInvalidDeployRequest, asAppName)
	}
	if strings.HasPrefix(trimmed, "__") {
		return fmt.Errorf("%w: app_name %q cannot start with '__'", ErrInvalidDeployRequest, asAppName)
	}
	return nil
}

//-------------------------------------------------------------------
// Function: newGitHubClient
//-------------------------------------------------------------------
func (m *DeployManager) newGitHubClient(ctx context.Context) *github.Client {
	opts := []github.Option{
		github.WithContext(ctx),
	}
	if m.githubToken != "" {
		opts = append(opts, github.WithToken(m.githubToken))
	}
	if m.githubBaseURL != "" {
		opts = append(opts, github.WithBaseURL(m.githubBaseURL))
	}
	if m.httpClient != nil {
		opts = append(opts, github.WithHTTPClient(m.httpClient))
	}
	return github.NewClient(opts...)
}

//-------------------------------------------------------------------
// Function: apiBaseURL
//-------------------------------------------------------------------
func (m *DeployManager) apiBaseURL() string {
	if m.githubBaseURL != "" {
		return m.githubBaseURL
	}
	return github.DefaultBaseURL
}

//-------------------------------------------------------------------
// Function: doGitHubJSON
//-------------------------------------------------------------------
func (m *DeployManager) doGitHubJSON(ctx context.Context, endpoint string, out any) (int, error) {
	fullURL := m.apiBaseURL() + "/" + strings.TrimLeft(endpoint, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", github.DefaultUserAgent)
	req.Header.Set("X-GitHub-Api-Version", github.DefaultAPIVersion)
	if m.githubToken != "" {
		req.Header.Set("Authorization", "Bearer "+m.githubToken)
	}

	client := m.httpClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		apiErr := &github.APIError{
			StatusCode: resp.StatusCode,
			Message:    strings.TrimSpace(string(body)),
		}
		var parsed struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(body, &parsed) == nil && parsed.Message != "" {
			apiErr.Message = parsed.Message
		}
		return resp.StatusCode, apiErr
	}

	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return resp.StatusCode, fmt.Errorf("decoding github response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

//-------------------------------------------------------------------
// Function: resolveVersion
//-------------------------------------------------------------------
func (m *DeployManager) resolveVersion(ctx context.Context, owner, repo, requestedVersion, defaultBranch string) (string, string, error) {
	ver := strings.TrimSpace(requestedVersion)
	if !strings.EqualFold(ver, "latest") {
		return ver, "explicit", nil
	}

	// 1. Check latest GitHub release first.
	var release struct {
		TagName string `json:"tag_name"`
	}
	releaseEndpoint := fmt.Sprintf("/repos/%s/%s/releases/latest", url.PathEscape(owner), url.PathEscape(repo))
	status, err := m.doGitHubJSON(ctx, releaseEndpoint, &release)
	if err == nil && strings.TrimSpace(release.TagName) != "" {
		return strings.TrimSpace(release.TagName), "release", nil
	}
	if err != nil && status != http.StatusNotFound {
		return "", "", fmt.Errorf("resolving latest release: %w", err)
	}

	// 2. Fallback to the most recent Git tag if no releases exist.
	var tags []struct {
		Name string `json:"name"`
	}
	tagsEndpoint := fmt.Sprintf("/repos/%s/%s/tags?per_page=1", url.PathEscape(owner), url.PathEscape(repo))
	status, err = m.doGitHubJSON(ctx, tagsEndpoint, &tags)
	if err == nil && len(tags) > 0 && strings.TrimSpace(tags[0].Name) != "" {
		return strings.TrimSpace(tags[0].Name), "tag", nil
	}
	if err != nil && status != http.StatusNotFound {
		return "", "", fmt.Errorf("resolving latest tag: %w", err)
	}

	// 3. Fallback to repository default branch when neither releases nor tags exist.
	return strings.TrimSpace(defaultBranch), "default_branch", nil
}

//-------------------------------------------------------------------
// Function: Deploy
//-------------------------------------------------------------------
func (m *DeployManager) Deploy(ctx context.Context, req DeployRequest) (*DeployedAppInfo, error) {
	if m.appsPath == "" {
		return nil, fmt.Errorf("deploy apps-path is not configured")
	}

	owner, repo, err := parseGitHubRepo(req.Owner, req.Repo)
	if err != nil {
		return nil, err
	}

	requestedVersion := strings.TrimSpace(req.Version)
	if requestedVersion == "" {
		requestedVersion = strings.TrimSpace(req.Tag)
	}
	if requestedVersion == "" {
		return nil, fmt.Errorf("%w: version or tag is required (use 'latest' for the latest version)", ErrInvalidDeployRequest)
	}

	appName := strings.TrimSpace(req.AppName)
	if appName == "" {
		appName = repo
	}
	if err := validateAppName(appName); err != nil {
		return nil, err
	}

	if err := validateEntryPoint(req.EntryPoint); err != nil {
		return nil, err
	}

	requestedRuntimeVersion := strings.TrimSpace(req.RuntimeVersion)
	if requestedRuntimeVersion == "" {
		requestedRuntimeVersion = strings.TrimSpace(req.EnvVersion)
	}
	if err := validateRuntimeVersion(requestedRuntimeVersion); err != nil {
		return nil, err
	}

	ghClient := m.newGitHubClient(ctx)

	repoMeta, err := ghClient.GetRepository(owner, repo)
	if err != nil {
		return nil, fmt.Errorf("fetching repository %s/%s: %w", owner, repo, err)
	}

	resolvedRef, versionSource, err := m.resolveVersion(ctx, owner, repo, requestedVersion, repoMeta.DefaultBranch)
	if err != nil {
		return nil, err
	}

	archiveRC, err := ghClient.DownloadArchive(owner, repo, resolvedRef, github.ArchiveTarball)
	if err != nil {
		return nil, fmt.Errorf("downloading archive for %s/%s@%s: %w", owner, repo, resolvedRef, err)
	}
	defer archiveRC.Close()

	installDir := filepath.Join(m.appsPath, appName)
	if err := os.MkdirAll(installDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating install directory %q: %w", installDir, err)
	}

	stagingDir, err := os.MkdirTemp(installDir, ".staging-*")
	if err != nil {
		return nil, fmt.Errorf("creating staging directory: %w", err)
	}
	stagedCleaned := false
	defer func() {
		if !stagedCleaned {
			_ = os.RemoveAll(stagingDir)
		}
	}()

	if err := extractTarGz(archiveRC, stagingDir); err != nil {
		return nil, fmt.Errorf("extracting repository archive: %w", err)
	}

	projInfo, err := evaluateProject(stagingDir, req.EntryPoint, req.Args)
	if err != nil {
		return nil, fmt.Errorf("evaluating project %s/%s: %w", owner, repo, err)
	}
	if err := applyRequestedRuntimeVersion(projInfo, requestedRuntimeVersion); err != nil {
		return nil, err
	}

	sourceDir := filepath.Join(installDir, appSourceDirName)

	m.mu.Lock()
	defer m.mu.Unlock()

	if err := os.RemoveAll(sourceDir); err != nil {
		return nil, fmt.Errorf("removing previous application directory %q: %w", sourceDir, err)
	}
	if err := os.Rename(stagingDir, sourceDir); err != nil {
		return nil, fmt.Errorf("moving deployed application into %q: %w", sourceDir, err)
	}
	stagedCleaned = true

	// Always ignore any start.sh/start.ps1 shipped in the repository; instead prepare
	// language dependencies/build outputs and dynamically generate GARA's startup script.
	startScriptPath, err := prepareProject(ctx, m.cmdRunner, m.effectiveOS(), appName, installDir, sourceDir, projInfo)
	if err != nil {
		return nil, fmt.Errorf("preparing %s project %q: %w", projInfo.Type, appName, err)
	}
	hasStartScript := startScriptPath != ""

	resolvedLabel := resolvedRef
	if resolvedLabel == "" {
		resolvedLabel = repoMeta.DefaultBranch
	}

	info := DeployedAppInfo{
		AppName:          appName,
		Owner:            owner,
		Repo:             repo,
		FullName:         repoMeta.FullName,
		RepoURL:          repoMeta.HTMLURL,
		Description:      repoMeta.Description,
		DefaultBranch:    repoMeta.DefaultBranch,
		Private:          repoMeta.Private,
		RequestedVersion: requestedVersion,
		ResolvedVersion:  resolvedLabel,
		VersionSource:    versionSource,
		InstallDir:       installDir,
		SourceDir:        sourceDir,
		Project:          projInfo,
		HasStartScript:   hasStartScript,
		StartScriptPath:  startScriptPath,
		DeployedAt:       time.Now().UTC(),
	}

	if err := writeAppInfoAtomic(filepath.Join(installDir, appInfoFileName), info); err != nil {
		return nil, fmt.Errorf("saving application metadata: %w", err)
	}

	log.Printf("deployed app=%q type=%q entry_point=%q repo=%s/%s version=%q (resolved=%q via %s) start_script=%q",
		info.AppName, projInfo.Type, projInfo.EntryPoint, info.Owner, info.Repo, info.RequestedVersion, info.ResolvedVersion, info.VersionSource, info.StartScriptPath)

	return &info, nil
}

//-------------------------------------------------------------------
// Function: ListDeployedApps
//-------------------------------------------------------------------
func (m *DeployManager) ListDeployedApps() ([]DeployedAppInfo, error) {
	if m.appsPath == "" {
		return make([]DeployedAppInfo, 0), nil
	}

	entries, err := os.ReadDir(m.appsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make([]DeployedAppInfo, 0), nil
		}
		return nil, fmt.Errorf("reading deployed apps directory %q: %w", m.appsPath, err)
	}

	apps := make([]DeployedAppInfo, 0)
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		installDir := filepath.Join(m.appsPath, entry.Name())
		infoPath := filepath.Join(installDir, appInfoFileName)
		data, err := os.ReadFile(infoPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			log.Printf("warning: failed reading %q: %v", infoPath, err)
			continue
		}

		var info DeployedAppInfo
		if err := json.Unmarshal(data, &info); err != nil {
			log.Printf("warning: failed parsing %q: %v", infoPath, err)
			continue
		}
		if info.AppName == "" {
			info.AppName = entry.Name()
		}
		if info.InstallDir == "" {
			info.InstallDir = installDir
		}
		if info.SourceDir == "" {
			info.SourceDir = filepath.Join(installDir, appSourceDirName)
		}
		startScript := findGeneratedStartScript(info.InstallDir, m.effectiveOS())
		info.HasStartScript = startScript != ""
		info.StartScriptPath = startScript
		apps = append(apps, info)
	}

	sort.Slice(apps, func(i, j int) bool {
		return apps[i].AppName < apps[j].AppName
	})

	return apps, nil
}

//-------------------------------------------------------------------
// Function: StartDeployedApps
//-------------------------------------------------------------------
func (m *DeployManager) StartDeployedApps() []AppStartResult {
	apps, err := m.ListDeployedApps()
	if err != nil {
		log.Printf("failed listing deployed applications from %q: %v", m.appsPath, err)
		return nil
	}
	if len(apps) == 0 {
		log.Printf("no deployed applications found in %q", m.appsPath)
		return nil
	}

	results := make([]AppStartResult, 0, len(apps))
	for _, app := range apps {
		res := AppStartResult{
			AppName:    app.AppName,
			ScriptPath: app.StartScriptPath,
		}
		if !app.HasStartScript || app.StartScriptPath == "" {
			log.Printf("deployed app=%q has no %s, skipping startup", app.AppName, startScriptNameForOS(m.effectiveOS()))
			res.Skipped = true
			results = append(results, res)
			continue
		}

		if err := m.startApp(app); err != nil {
			log.Printf("failed starting deployed app=%q (%s): %v", app.AppName, app.StartScriptPath, err)
			res.Err = err
		} else {
			res.Started = true
		}
		results = append(results, res)
	}
	return results
}

//-------------------------------------------------------------------
// Function: startApp
//-------------------------------------------------------------------
func (m *DeployManager) startApp(app DeployedAppInfo) error {
	if !app.HasStartScript || app.StartScriptPath == "" {
		return nil
	}
	runner := m.scriptRunner
	if runner == nil {
		runner = m.defaultStartScriptRunner
	}
	return runner(app, app.StartScriptPath)
}

//-------------------------------------------------------------------
// Function: defaultStartScriptRunner
//-------------------------------------------------------------------
func (m *DeployManager) defaultStartScriptRunner(app DeployedAppInfo, scriptPath string) error {
	var cmd *exec.Cmd

	if m.effectiveOS() == "windows" || strings.HasSuffix(strings.ToLower(scriptPath), ".ps1") {
		psShell, err := findWindowsPowerShell()
		if err != nil {
			return err
		}
		cmd = exec.Command(psShell, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", scriptPath)
	} else {
		_ = os.Chmod(scriptPath, 0o755)
		if hasShebang(scriptPath) {
			cmd = exec.Command(scriptPath)
		} else {
			cmd = exec.Command("sh", scriptPath)
		}
	}

	cmd.Dir = app.SourceDir
	if cmd.Dir == "" {
		cmd.Dir = filepath.Dir(scriptPath)
	}
	cmd.Env = append(os.Environ(),
		"GARA_APP_NAME="+app.AppName,
		"GARA_APP_DIR="+app.SourceDir,
		fmt.Sprintf("GARA_INTERNAL_WS_PORT=%d", m.internalWSPort),
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("executing %q: %w", scriptPath, err)
	}

	log.Printf("started deployed app=%q via %q (pid=%d)", app.AppName, scriptPath, cmd.Process.Pid)

	go func(appName string, pid int) {
		if err := cmd.Wait(); err != nil {
			log.Printf("deployed app=%q (pid=%d) exited with error: %v", appName, pid, err)
		} else {
			log.Printf("deployed app=%q (pid=%d) exited cleanly", appName, pid)
		}
	}(app.AppName, cmd.Process.Pid)

	return nil
}

//-------------------------------------------------------------------
// Function: findWindowsPowerShell
//-------------------------------------------------------------------
func findWindowsPowerShell() (string, error) {
	for _, candidate := range []string{"pwsh", "powershell"} {
		if p, err := exec.LookPath(candidate); err == nil {
			return p, nil
		}
	}
	return "", errors.New("no PowerShell executable (pwsh or powershell) found in PATH to run start.ps1")
}

//-------------------------------------------------------------------
// Function: hasShebang
//-------------------------------------------------------------------
func hasShebang(scriptPath string) bool {
	f, err := os.Open(scriptPath)
	if err != nil {
		return false
	}
	defer f.Close()
	var buf [2]byte
	n, err := f.Read(buf[:])
	return err == nil && n == 2 && bytes.Equal(buf[:], []byte("#!"))
}

//-------------------------------------------------------------------
// Function: findGeneratedStartScript
//-------------------------------------------------------------------
// findGeneratedStartScript returns GARA's dynamically generated startup script
// (start.ps1 on Windows, start.sh on Unix) in installDir, intentionally ignoring
// any startup script shipped inside the repository.
func findGeneratedStartScript(installDir, targetOS string) string {
	if installDir == "" {
		return ""
	}
	p := filepath.Join(installDir, startScriptNameForOS(targetOS))
	if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
		return p
	}
	return ""
}

//-------------------------------------------------------------------
// Function: writeAppInfoAtomic
//-------------------------------------------------------------------
func writeAppInfoAtomic(destPath string, info DeployedAppInfo) error {
	data, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')

	dir := filepath.Dir(destPath)
	tmpFile, err := os.CreateTemp(dir, ".app_info-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return err
	}
	cleanupTmp = false
	return nil
}

//-------------------------------------------------------------------
// Function: extractTarGz
//-------------------------------------------------------------------
func extractTarGz(r io.Reader, destDir string) error {
	gzr, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("opening gzip stream: %w", err)
	}
	defer gzr.Close()

	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}

	tr := tar.NewReader(gzr)
	var totalBytes int64
	fileCount := 0

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("reading tar entry: %w", err)
		}

		// Strip GitHub's single top-level root folder (e.g. "owner-repo-sha/...").
		relPath := stripFirstPathSegment(hdr.Name)
		if relPath == "" {
			continue
		}

		cleanRel := filepath.Clean(filepath.FromSlash(relPath))
		if filepath.IsAbs(cleanRel) || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("unsafe path in archive: %q", hdr.Name)
		}

		targetPath := filepath.Join(absDest, cleanRel)
		if !isWithinDir(absDest, targetPath) {
			return fmt.Errorf("archive entry escapes destination: %q", hdr.Name)
		}

		fileCount++
		if fileCount > maxDeployExtractFiles {
			return fmt.Errorf("archive exceeds maximum file count (%d)", maxDeployExtractFiles)
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(targetPath, 0o755); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
				return err
			}
			mode := os.FileMode(hdr.Mode) & 0o777
			if mode == 0 {
				mode = 0o644
			}
			f, err := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return err
			}
			remaining := maxDeployExtractBytes - totalBytes
			n, copyErr := io.Copy(f, io.LimitReader(tr, remaining+1))
			closeErr := f.Close()
			totalBytes += n
			if totalBytes > maxDeployExtractBytes {
				return fmt.Errorf("archive exceeds maximum extracted size (%d bytes)", maxDeployExtractBytes)
			}
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
		case tar.TypeXHeader, tar.TypeXGlobalHeader:
			// PAX metadata headers; safely ignored.
			continue
		}
	}

	return nil
}

//-------------------------------------------------------------------
// Function: stripFirstPathSegment
//-------------------------------------------------------------------
func stripFirstPathSegment(name string) string {
	trimmed := strings.TrimLeft(strings.ReplaceAll(name, "\\", "/"), "/")
	if trimmed == "" {
		return ""
	}
	idx := strings.IndexByte(trimmed, '/')
	if idx < 0 {
		return ""
	}
	return strings.TrimLeft(trimmed[idx+1:], "/")
}

//-------------------------------------------------------------------
// Function: isWithinDir
//-------------------------------------------------------------------
func isWithinDir(baseDir, targetPath string) bool {
	rel, err := filepath.Rel(baseDir, targetPath)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

//-------------------------------------------------------------------
// Function: deployHandler
//-------------------------------------------------------------------
func deployHandler(mgr *DeployManager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			http.Error(w, "websockets are not supported on primary http/https ports", http.StatusBadRequest)
			return
		}

		switch r.Method {
		case http.MethodGet:
			apps, err := mgr.ListDeployedApps()
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"applications": apps,
			})

		case http.MethodPost:
			var req DeployRequest
			dec := json.NewDecoder(io.LimitReader(r.Body, maxDeployRequestBody))
			if err := dec.Decode(&req); err != nil {
				http.Error(w, "invalid JSON request body: "+err.Error(), http.StatusBadRequest)
				return
			}

			info, err := mgr.Deploy(r.Context(), req)
			if err != nil {
				statusCode := httpStatusForDeployError(err)
				http.Error(w, err.Error(), statusCode)
				return
			}

			started := false
			if req.Start && info.HasStartScript {
				if err := mgr.startApp(*info); err != nil {
					http.Error(w, fmt.Sprintf("deployed %q but failed to run %s: %v", info.AppName, filepath.Base(info.StartScriptPath), err), http.StatusInternalServerError)
					return
				}
				started = true
			}

			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(DeployResponse{
				Status:  "deployed",
				Started: started,
				App:     *info,
			})

		default:
			w.Header().Set("Allow", "GET, POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}
}

//-------------------------------------------------------------------
// Function: httpStatusForDeployError
//-------------------------------------------------------------------
func httpStatusForDeployError(err error) int {
	switch {
	case errors.Is(err, ErrInvalidDeployRequest), errors.Is(err, github.ErrInvalidInput):
		return http.StatusBadRequest
	case errors.Is(err, ErrUnsupportedProjectType):
		return http.StatusUnprocessableEntity
	case errors.Is(err, github.ErrUnauthorized):
		return http.StatusUnauthorized
	case errors.Is(err, github.ErrForbidden):
		return http.StatusForbidden
	case errors.Is(err, github.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, github.ErrRateLimited):
		return http.StatusTooManyRequests
	default:
		return http.StatusBadGateway
	}
}
