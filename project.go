package main

import (
	"bufio"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

const (
	projectTypeGo         = "go"
	projectTypeJava       = "java"
	projectTypeJavaScript = "javascript"
	projectTypeTypeScript = "typescript"
	projectTypePython     = "python"

	appBinDirName         = "bin"
	appLibDirName         = "lib"
	appStartScriptUnix    = "start.sh"
	appStartScriptWindows = "start.ps1"
)

var ErrUnsupportedProjectType = errors.New("unsupported project type")

type cmdRunnerFunc func(ctx context.Context, dir string, name string, args ...string) ([]byte, error)

//-------------------------------------------------------------------
// Function: defaultCmdRunner
//-------------------------------------------------------------------
func defaultCmdRunner(ctx context.Context, dir string, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	return cmd.CombinedOutput()
}

//-------------------------------------------------------------------
// Function: startScriptNameForOS
//-------------------------------------------------------------------
func startScriptNameForOS(goos string) string {
	if goos == "windows" {
		return appStartScriptWindows
	}
	return appStartScriptUnix
}

//-------------------------------------------------------------------
// Function: requiresRuntimeVersion
//-------------------------------------------------------------------
func requiresRuntimeVersion(projectType string) bool {
	switch projectType {
	case projectTypeJava, projectTypeJavaScript, projectTypeTypeScript, projectTypePython:
		return true
	default:
		return false
	}
}

//-------------------------------------------------------------------
// Function: validateRuntimeVersion
//-------------------------------------------------------------------
func validateRuntimeVersion(asVersion string) error {
	v := strings.TrimSpace(asVersion)
	if v == "" {
		return nil
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		valid := (c >= '0' && c <= '9') ||
			(c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			c == '.' || c == '_' || c == '-' || c == '+'
		if !valid {
			return fmt.Errorf("%w: invalid runtime_version %q", ErrInvalidDeployRequest, asVersion)
		}
	}
	if strings.HasPrefix(v, "-") {
		return fmt.Errorf("%w: runtime_version %q cannot start with '-'", ErrInvalidDeployRequest, asVersion)
	}
	return nil
}

//-------------------------------------------------------------------
// Function: applyRequestedRuntimeVersion
//-------------------------------------------------------------------
func applyRequestedRuntimeVersion(proj *ProjectInfo, requestedVersion string) error {
	v := strings.TrimSpace(requestedVersion)
	if err := validateRuntimeVersion(v); err != nil {
		return err
	}
	if requiresRuntimeVersion(proj.Type) {
		if v == "" {
			return fmt.Errorf("%w: runtime_version is required for %s projects", ErrInvalidDeployRequest, proj.Type)
		}
		proj.RuntimeVersion = v
		return nil
	}
	if v != "" && proj.RuntimeVersion == "" {
		proj.RuntimeVersion = v
	}
	return nil
}

//-------------------------------------------------------------------
// Function: envVarSuffix
//-------------------------------------------------------------------
func envVarSuffix(ver string) string {
	var sb strings.Builder
	for i := 0; i < len(ver); i++ {
		c := ver[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			if c >= 'a' && c <= 'z' {
				c -= 'a' - 'A'
			}
			sb.WriteByte(c)
		} else {
			sb.WriteByte('_')
		}
	}
	return sb.String()
}

//-------------------------------------------------------------------
// Function: validateEntryPoint
//-------------------------------------------------------------------
func validateEntryPoint(asEntryPoint string) error {
	ep := strings.TrimSpace(asEntryPoint)
	if ep == "" {
		return fmt.Errorf("%w: entry_point is required", ErrInvalidDeployRequest)
	}
	if strings.ContainsAny(ep, "\x00\r\n;|&`$><()") {
		return fmt.Errorf("%w: entry_point %q contains disallowed characters", ErrInvalidDeployRequest, asEntryPoint)
	}
	if strings.HasPrefix(ep, "-") {
		return fmt.Errorf("%w: entry_point %q cannot start with '-'", ErrInvalidDeployRequest, asEntryPoint)
	}
	cleanSlash := strings.ReplaceAll(ep, "\\", "/")
	if strings.HasPrefix(cleanSlash, "/") || strings.Contains(cleanSlash, "..") {
		return fmt.Errorf("%w: entry_point %q must be a relative path or class/script identifier", ErrInvalidDeployRequest, asEntryPoint)
	}
	return nil
}

//-------------------------------------------------------------------
// Function: fileExists
//-------------------------------------------------------------------
func fileExists(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir()
}

//-------------------------------------------------------------------
// Function: hasFilesWithExt
//-------------------------------------------------------------------
func hasFilesWithExt(dir, ext string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() && strings.EqualFold(filepath.Ext(e.Name()), ext) {
			return true
		}
	}
	return false
}

//-------------------------------------------------------------------
// Function: evaluateProject
//-------------------------------------------------------------------
func evaluateProject(sourceDir, entryPoint string, args []string) (*ProjectInfo, error) {
	ep := strings.TrimSpace(entryPoint)
	var copiedArgs []string
	if len(args) > 0 {
		copiedArgs = make([]string, len(args))
		copy(copiedArgs, args)
	}

	// 1. Go project (go.mod present or .go files/entry point)
	goModPath := filepath.Join(sourceDir, "go.mod")
	if fileExists(goModPath) {
		info, err := parseGoMod(goModPath)
		if err != nil {
			return nil, fmt.Errorf("parsing go.mod: %w", err)
		}
		info.EntryPoint = ep
		info.Args = copiedArgs
		return info, nil
	}

	// 2. Java project (Maven pom.xml or Gradle build file)
	pomPath := filepath.Join(sourceDir, "pom.xml")
	if fileExists(pomPath) {
		info, err := parsePomXML(pomPath)
		if err != nil {
			return nil, fmt.Errorf("parsing pom.xml: %w", err)
		}
		info.EntryPoint = ep
		info.Args = copiedArgs
		return info, nil
	}
	if fileExists(filepath.Join(sourceDir, "build.gradle")) || fileExists(filepath.Join(sourceDir, "build.gradle.kts")) {
		return &ProjectInfo{
			Type:       projectTypeJava,
			BuildTool:  "gradle",
			EntryPoint: ep,
			Args:       copiedArgs,
		}, nil
	}

	// 3. JavaScript / TypeScript project (package.json present)
	pkgJSONPath := filepath.Join(sourceDir, "package.json")
	if fileExists(pkgJSONPath) {
		info, err := parsePackageJSON(pkgJSONPath, sourceDir, ep)
		if err != nil {
			return nil, fmt.Errorf("parsing package.json: %w", err)
		}
		info.EntryPoint = ep
		info.Args = copiedArgs
		return info, nil
	}

	// 4. Python project (requirements.txt, pyproject.toml, or setup.py)
	reqPath := filepath.Join(sourceDir, "requirements.txt")
	if fileExists(reqPath) || fileExists(filepath.Join(sourceDir, "pyproject.toml")) || fileExists(filepath.Join(sourceDir, "setup.py")) {
		info := &ProjectInfo{
			Type:       projectTypePython,
			BuildTool:  "pip",
			EntryPoint: ep,
			Args:       copiedArgs,
		}
		if fileExists(reqPath) {
			deps, err := parseRequirementsTxt(reqPath)
			if err != nil {
				return nil, fmt.Errorf("parsing requirements.txt: %w", err)
			}
			info.Dependencies = deps
		}
		return info, nil
	}

	// 5. Infer from entry point extension or root source files if no manifest exists.
	lowerEP := strings.ToLower(ep)
	switch {
	case strings.HasSuffix(lowerEP, ".go") || hasFilesWithExt(sourceDir, ".go"):
		return &ProjectInfo{
			Type:       projectTypeGo,
			BuildTool:  "go",
			EntryPoint: ep,
			Args:       copiedArgs,
		}, nil
	case strings.HasSuffix(lowerEP, ".jar") || strings.HasSuffix(lowerEP, ".java"):
		return &ProjectInfo{
			Type:       projectTypeJava,
			BuildTool:  "java",
			EntryPoint: ep,
			Args:       copiedArgs,
		}, nil
	case strings.HasSuffix(lowerEP, ".ts"):
		return &ProjectInfo{
			Type:       projectTypeTypeScript,
			BuildTool:  "npm",
			EntryPoint: ep,
			Args:       copiedArgs,
		}, nil
	case strings.HasSuffix(lowerEP, ".js") || strings.HasSuffix(lowerEP, ".mjs") || strings.HasSuffix(lowerEP, ".cjs"):
		return &ProjectInfo{
			Type:       projectTypeJavaScript,
			BuildTool:  "node",
			EntryPoint: ep,
			Args:       copiedArgs,
		}, nil
	case strings.HasSuffix(lowerEP, ".py") || hasFilesWithExt(sourceDir, ".py"):
		return &ProjectInfo{
			Type:       projectTypePython,
			BuildTool:  "python",
			EntryPoint: ep,
			Args:       copiedArgs,
		}, nil
	}

	return nil, fmt.Errorf("%w: could not detect project type (supported: go, java, javascript, typescript, python)", ErrUnsupportedProjectType)
}

//-------------------------------------------------------------------
// Function: parseGoMod
//-------------------------------------------------------------------
func parseGoMod(path string) (*ProjectInfo, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	info := &ProjectInfo{
		Type:      projectTypeGo,
		BuildTool: "go",
	}

	inRequireBlock := false
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		rawLine := scanner.Text()
		comment := ""
		line := rawLine
		if idx := strings.Index(line, "//"); idx >= 0 {
			comment = strings.TrimSpace(line[idx+2:])
			line = line[:idx]
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		if inRequireBlock {
			if line == ")" {
				inRequireBlock = false
				continue
			}
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				info.Dependencies = append(info.Dependencies, ProjectDependency{
					Name:     strings.Trim(fields[0], `"`),
					Version:  fields[1],
					Indirect: strings.Contains(strings.ToLower(comment), "indirect"),
				})
			}
			continue
		}

		switch {
		case strings.HasPrefix(line, "module "):
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				info.Module = strings.Trim(fields[1], `"`)
			}
		case strings.HasPrefix(line, "go "):
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				info.RuntimeVersion = fields[1]
			}
		case strings.HasPrefix(line, "toolchain "):
			fields := strings.Fields(line)
			if len(fields) >= 2 && info.RuntimeVersion == "" {
				info.RuntimeVersion = fields[1]
			}
		case line == "require (" || strings.HasPrefix(line, "require ("):
			inRequireBlock = true
		case strings.HasPrefix(line, "require "):
			rest := strings.TrimSpace(strings.TrimPrefix(line, "require"))
			if rest == "(" {
				inRequireBlock = true
				continue
			}
			fields := strings.Fields(rest)
			if len(fields) >= 2 {
				info.Dependencies = append(info.Dependencies, ProjectDependency{
					Name:     strings.Trim(fields[0], `"`),
					Version:  fields[1],
					Indirect: strings.Contains(strings.ToLower(comment), "indirect"),
				})
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return info, nil
}

//-------------------------------------------------------------------
// XML helpers for pom.xml parsing
//-------------------------------------------------------------------
type pomProperties map[string]string

func (p *pomProperties) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	if *p == nil {
		*p = make(map[string]string)
	}
	for {
		tok, err := d.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			var val string
			if err := d.DecodeElement(&val, &t); err != nil {
				return err
			}
			(*p)[t.Name.Local] = strings.TrimSpace(val)
		case xml.EndElement:
			if t.Name.Local == start.Name.Local {
				return nil
			}
		}
	}
}

type mavenPom struct {
	GroupID      string        `xml:"groupId"`
	ArtifactID   string        `xml:"artifactId"`
	Version      string        `xml:"version"`
	Properties   pomProperties `xml:"properties"`
	Dependencies []struct {
		GroupID    string `xml:"groupId"`
		ArtifactID string `xml:"artifactId"`
		Version    string `xml:"version"`
		Scope      string `xml:"scope"`
	} `xml:"dependencies>dependency"`
}

func resolveMavenProp(val string, props map[string]string) string {
	trimmed := strings.TrimSpace(val)
	if strings.HasPrefix(trimmed, "${") && strings.HasSuffix(trimmed, "}") {
		key := trimmed[2 : len(trimmed)-1]
		if resolved, ok := props[key]; ok && resolved != "" {
			return resolved
		}
	}
	return trimmed
}

//-------------------------------------------------------------------
// Function: parsePomXML
//-------------------------------------------------------------------
func parsePomXML(path string) (*ProjectInfo, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var pom mavenPom
	if err := xml.Unmarshal(data, &pom); err != nil {
		return nil, err
	}

	moduleName := strings.TrimSpace(pom.ArtifactID)
	if g := strings.TrimSpace(pom.GroupID); g != "" && moduleName != "" {
		moduleName = g + ":" + moduleName
	}

	javaVersion := ""
	for _, key := range []string{"maven.compiler.release", "java.version", "maven.compiler.source", "maven.compiler.target"} {
		if v := strings.TrimSpace(pom.Properties[key]); v != "" {
			javaVersion = v
			break
		}
	}

	deps := make([]ProjectDependency, 0, len(pom.Dependencies))
	for _, d := range pom.Dependencies {
		g := strings.TrimSpace(d.GroupID)
		a := strings.TrimSpace(d.ArtifactID)
		if g == "" && a == "" {
			continue
		}
		name := a
		if g != "" {
			name = g + ":" + a
		}
		deps = append(deps, ProjectDependency{
			Name:    name,
			Version: resolveMavenProp(d.Version, pom.Properties),
			Scope:   strings.TrimSpace(d.Scope),
		})
	}

	return &ProjectInfo{
		Type:           projectTypeJava,
		BuildTool:      "maven",
		Module:         moduleName,
		RuntimeVersion: javaVersion,
		Dependencies:   deps,
	}, nil
}

//-------------------------------------------------------------------
// Function: parsePackageJSON
//-------------------------------------------------------------------
func parsePackageJSON(path, sourceDir, entryPoint string) (*ProjectInfo, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var pkg struct {
		Name            string            `json:"name"`
		Version         string            `json:"version"`
		Engines         map[string]string `json:"engines"`
		Scripts         map[string]string `json:"scripts"`
		Dependencies    map[string]string `json:"dependencies"`
		DevDependencies map[string]string `json:"devDependencies"`
	}
	if err := json.Unmarshal(data, &pkg); err != nil {
		return nil, err
	}

	isTS := fileExists(filepath.Join(sourceDir, "tsconfig.json")) ||
		strings.HasSuffix(strings.ToLower(entryPoint), ".ts")
	if !isTS {
		if _, ok := pkg.Dependencies["typescript"]; ok {
			isTS = true
		} else if _, ok := pkg.DevDependencies["typescript"]; ok {
			isTS = true
		}
	}

	projType := projectTypeJavaScript
	if isTS {
		projType = projectTypeTypeScript
	}

	deps := make([]ProjectDependency, 0, len(pkg.Dependencies)+len(pkg.DevDependencies))
	for name, ver := range pkg.Dependencies {
		deps = append(deps, ProjectDependency{Name: name, Version: ver, Scope: "runtime"})
	}
	for name, ver := range pkg.DevDependencies {
		deps = append(deps, ProjectDependency{Name: name, Version: ver, Scope: "dev"})
	}
	sort.Slice(deps, func(i, j int) bool {
		if deps[i].Name == deps[j].Name {
			return deps[i].Scope < deps[j].Scope
		}
		return deps[i].Name < deps[j].Name
	})

	return &ProjectInfo{
		Type:           projType,
		BuildTool:      "npm",
		Module:         strings.TrimSpace(pkg.Name),
		RuntimeVersion: strings.TrimSpace(pkg.Engines["node"]),
		Dependencies:   deps,
	}, nil
}

//-------------------------------------------------------------------
// Function: parseRequirementsTxt
//-------------------------------------------------------------------
func parseRequirementsTxt(path string) ([]ProjectDependency, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var deps []ProjectDependency
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if idx := strings.Index(line, "#"); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		}
		if line == "" || strings.HasPrefix(line, "-") {
			continue
		}

		name := line
		version := ""
		for _, op := range []string{"==", ">=", "<=", "~=", "!=", ">", "<"} {
			if idx := strings.Index(line, op); idx >= 0 {
				name = strings.TrimSpace(line[:idx])
				version = strings.TrimSpace(line[idx:])
				break
			}
		}
		if name != "" {
			deps = append(deps, ProjectDependency{
				Name:    name,
				Version: version,
			})
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return deps, nil
}

//-------------------------------------------------------------------
// Function: prepareProject
//-------------------------------------------------------------------
func prepareProject(ctx context.Context, runCmd cmdRunnerFunc, targetOS, appName, installDir, sourceDir string, proj *ProjectInfo) (string, error) {
	if runCmd == nil {
		runCmd = defaultCmdRunner
	}
	if targetOS == "" {
		targetOS = runtime.GOOS
	}

	switch proj.Type {
	case projectTypeGo:
		if err := prepareGoProject(ctx, runCmd, targetOS, appName, installDir, sourceDir, proj); err != nil {
			return "", err
		}
	case projectTypeJava:
		if err := prepareJavaProject(ctx, runCmd, targetOS, installDir, sourceDir, proj); err != nil {
			return "", err
		}
	case projectTypeJavaScript, projectTypeTypeScript:
		if err := prepareNodeProject(ctx, runCmd, sourceDir, proj); err != nil {
			return "", err
		}
	case projectTypePython:
		if err := preparePythonProject(ctx, runCmd, targetOS, installDir, sourceDir, proj); err != nil {
			return "", err
		}
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedProjectType, proj.Type)
	}

	scriptContent, err := generateStartScriptForOS(targetOS, appName, sourceDir, proj)
	if err != nil {
		return "", fmt.Errorf("generating startup script: %w", err)
	}

	startScriptPath := filepath.Join(installDir, startScriptNameForOS(targetOS))
	if err := writeFileAtomic(startScriptPath, []byte(scriptContent), 0o755); err != nil {
		return "", fmt.Errorf("writing generated startup script %q: %w", startScriptPath, err)
	}
	if targetOS != "windows" && runtime.GOOS != "windows" {
		_ = os.Chmod(startScriptPath, 0o755)
	}
	return startScriptPath, nil
}

//-------------------------------------------------------------------
// Function: prepareGoProject
//-------------------------------------------------------------------
func prepareGoProject(ctx context.Context, runCmd cmdRunnerFunc, targetOS, appName, installDir, sourceDir string, proj *ProjectInfo) error {
	if fileExists(filepath.Join(sourceDir, "go.mod")) {
		if out, err := runCmd(ctx, sourceDir, "go", "mod", "download"); err != nil {
			return fmt.Errorf("go mod download failed: %w (%s)", err, strings.TrimSpace(string(out)))
		}
	}

	binDir := filepath.Join(installDir, appBinDirName)
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return fmt.Errorf("creating bin directory %q: %w", binDir, err)
	}

	binName := appName
	if targetOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(binDir, binName)

	if out, err := runCmd(ctx, sourceDir, "go", "build", "-o", binPath, proj.EntryPoint); err != nil {
		return fmt.Errorf("go build failed for entry_point %q: %w (%s)", proj.EntryPoint, err, strings.TrimSpace(string(out)))
	}

	proj.BinaryPath = binPath
	return nil
}

//-------------------------------------------------------------------
// Function: prepareJavaProject
//-------------------------------------------------------------------
func prepareJavaProject(ctx context.Context, runCmd cmdRunnerFunc, targetOS, installDir, sourceDir string, proj *ProjectInfo) error {
	libDir := filepath.Join(installDir, appLibDirName)
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		return fmt.Errorf("creating lib directory %q: %w", libDir, err)
	}
	proj.LibraryDir = libDir

	switch proj.BuildTool {
	case "maven":
		outArg := "-DoutputDirectory=" + libDir
		if out, err := runCmd(ctx, sourceDir, "mvn", "-B", "package", "-DskipTests", "dependency:copy-dependencies", outArg); err != nil {
			return fmt.Errorf("mvn build and dependency download failed: %w (%s)", err, strings.TrimSpace(string(out)))
		}
	case "gradle":
		gradleCmd := "gradle"
		if targetOS == "windows" && fileExists(filepath.Join(sourceDir, "gradlew.bat")) {
			gradleCmd = filepath.Join(sourceDir, "gradlew.bat")
		} else if targetOS != "windows" && fileExists(filepath.Join(sourceDir, "gradlew")) {
			gradleCmd = filepath.Join(sourceDir, "gradlew")
			if runtime.GOOS != "windows" {
				_ = os.Chmod(gradleCmd, 0o755)
			}
		}
		if out, err := runCmd(ctx, sourceDir, gradleCmd, "build", "-x", "test"); err != nil {
			return fmt.Errorf("gradle build failed: %w (%s)", err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

//-------------------------------------------------------------------
// Function: prepareNodeProject
//-------------------------------------------------------------------
func prepareNodeProject(ctx context.Context, runCmd cmdRunnerFunc, sourceDir string, proj *ProjectInfo) error {
	pkgPath := filepath.Join(sourceDir, "package.json")
	if !fileExists(pkgPath) {
		return nil
	}

	proj.LibraryDir = filepath.Join(sourceDir, "node_modules")

	installCmd := "install"
	if fileExists(filepath.Join(sourceDir, "package-lock.json")) {
		installCmd = "ci"
	}
	if out, err := runCmd(ctx, sourceDir, "npm", installCmd); err != nil {
		return fmt.Errorf("npm %s failed: %w (%s)", installCmd, err, strings.TrimSpace(string(out)))
	}

	if proj.Type == projectTypeTypeScript && packageHasScript(pkgPath, "build") {
		if out, err := runCmd(ctx, sourceDir, "npm", "run", "build"); err != nil {
			return fmt.Errorf("npm run build failed: %w (%s)", err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

//-------------------------------------------------------------------
// Function: packageHasScript
//-------------------------------------------------------------------
func packageHasScript(pkgPath, scriptName string) bool {
	data, err := os.ReadFile(pkgPath)
	if err != nil {
		return false
	}
	var pkg struct {
		Scripts map[string]string `json:"scripts"`
	}
	if err := json.Unmarshal(data, &pkg); err != nil {
		return false
	}
	_, ok := pkg.Scripts[scriptName]
	return ok
}

//-------------------------------------------------------------------
// Function: preparePythonProject
//-------------------------------------------------------------------
func preparePythonProject(ctx context.Context, runCmd cmdRunnerFunc, targetOS, installDir, sourceDir string, proj *ProjectInfo) error {
	reqPath := filepath.Join(sourceDir, "requirements.txt")
	if !fileExists(reqPath) {
		return nil
	}

	libDir := filepath.Join(installDir, appLibDirName)
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		return fmt.Errorf("creating python lib directory %q: %w", libDir, err)
	}
	proj.LibraryDir = libDir

	pipBin := "pip3"
	if targetOS == "windows" {
		pipBin = "pip"
	}
	if out, err := runCmd(ctx, sourceDir, pipBin, "install", "--target", libDir, "-r", reqPath); err != nil {
		return fmt.Errorf("%s install failed: %w (%s)", pipBin, err, strings.TrimSpace(string(out)))
	}
	return nil
}

//-------------------------------------------------------------------
// Function: shellQuote
//-------------------------------------------------------------------
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

//-------------------------------------------------------------------
// Function: formatShellArgs
//-------------------------------------------------------------------
func formatShellArgs(args []string) string {
	if len(args) == 0 {
		return ""
	}
	var sb strings.Builder
	for _, a := range args {
		sb.WriteByte(' ')
		sb.WriteString(shellQuote(a))
	}
	return sb.String()
}

//-------------------------------------------------------------------
// Function: psQuote
//-------------------------------------------------------------------
func psQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

//-------------------------------------------------------------------
// Function: formatPSArgs
//-------------------------------------------------------------------
func formatPSArgs(args []string) string {
	if len(args) == 0 {
		return ""
	}
	var sb strings.Builder
	for _, a := range args {
		sb.WriteByte(' ')
		sb.WriteString(psQuote(a))
	}
	return sb.String()
}

//-------------------------------------------------------------------
// Function: generateStartScriptForOS
//-------------------------------------------------------------------
func generateStartScriptForOS(targetOS, appName, sourceDir string, proj *ProjectInfo) (string, error) {
	if targetOS == "windows" {
		return generatePowerShellStartScript(appName, sourceDir, proj)
	}
	return generateShellStartScript(appName, sourceDir, proj)
}

//-------------------------------------------------------------------
// Function: generateShellStartScript
//-------------------------------------------------------------------
func generateShellStartScript(appName, sourceDir string, proj *ProjectInfo) (string, error) {
	if proj == nil {
		return "", errors.New("project info is nil")
	}

	argsSuffix := formatShellArgs(proj.Args)

	var sb strings.Builder
	sb.WriteString("#!/bin/sh\n")
	sb.WriteString("# Dynamically generated by GARA - do not edit manually\n")
	sb.WriteString(fmt.Sprintf("# App: %s\n", appName))
	sb.WriteString(fmt.Sprintf("# Project Type: %s\n", proj.Type))
	if proj.BuildTool != "" {
		sb.WriteString(fmt.Sprintf("# Build Tool: %s\n", proj.BuildTool))
	}
	if proj.Module != "" {
		sb.WriteString(fmt.Sprintf("# Module: %s\n", proj.Module))
	}
	if proj.RuntimeVersion != "" {
		sb.WriteString(fmt.Sprintf("# Runtime Version: %s\n", proj.RuntimeVersion))
	}
	sb.WriteString(fmt.Sprintf("# Entry Point: %s\n", proj.EntryPoint))
	sb.WriteString("set -eu\n\n")
	sb.WriteString("SCRIPT_DIR=\"$(cd \"$(dirname \"$0\")\" && pwd)\"\n")
	sb.WriteString("APP_DIR=\"$SCRIPT_DIR/app\"\n")
	if proj.RuntimeVersion != "" {
		sb.WriteString(fmt.Sprintf("export GARA_RUNTIME_VERSION=%s\n", shellQuote(proj.RuntimeVersion)))
	}

	switch proj.Type {
	case projectTypeGo:
		binBase := filepath.Base(proj.BinaryPath)
		if binBase == "" || binBase == "." {
			binBase = appName
		}
		sb.WriteString(fmt.Sprintf("BIN_PATH=\"$SCRIPT_DIR/bin/%s\"\n\n", binBase))
		sb.WriteString("cd \"$APP_DIR\"\n")
		sb.WriteString(fmt.Sprintf("exec \"$BIN_PATH\"%s\n", argsSuffix))

	case projectTypeJava:
		verSuffix := envVarSuffix(proj.RuntimeVersion)
		sb.WriteString("LIB_DIR=\"$SCRIPT_DIR/lib\"\n\n")
		sb.WriteString("JAVA_BIN=\"java\"\n")
		if verSuffix != "" {
			sb.WriteString(fmt.Sprintf("if [ -n \"${JAVA_HOME_%s:-}\" ]; then\n", verSuffix))
			sb.WriteString(fmt.Sprintf("  JAVA_BIN=\"$JAVA_HOME_%s/bin/java\"\n", verSuffix))
			sb.WriteString("elif [ -n \"${JAVA_HOME:-}\" ]; then\n")
			sb.WriteString("  JAVA_BIN=\"$JAVA_HOME/bin/java\"\n")
			sb.WriteString("fi\n\n")
		} else {
			sb.WriteString("if [ -n \"${JAVA_HOME:-}\" ]; then\n")
			sb.WriteString("  JAVA_BIN=\"$JAVA_HOME/bin/java\"\n")
			sb.WriteString("fi\n\n")
		}

		if strings.HasSuffix(strings.ToLower(proj.EntryPoint), ".jar") {
			epSlash := strings.TrimLeft(filepath.ToSlash(proj.EntryPoint), "/")
			sb.WriteString(fmt.Sprintf("JAR_PATH=\"$APP_DIR/%s\"\n", epSlash))
			sb.WriteString("CLASSPATH=\"$JAR_PATH:$LIB_DIR/*\"\n")
			sb.WriteString("export CLASSPATH\n\n")
			sb.WriteString("cd \"$APP_DIR\"\n")
			sb.WriteString(fmt.Sprintf("exec \"$JAVA_BIN\" -jar \"$JAR_PATH\"%s\n", argsSuffix))
		} else {
			if proj.BuildTool == "gradle" {
				sb.WriteString("CLASSPATH=\"$APP_DIR/build/classes/java/main:$APP_DIR/build/libs/*:$LIB_DIR/*\"\n")
			} else {
				sb.WriteString("CLASSPATH=\"$APP_DIR/target/classes:$APP_DIR/target/*:$LIB_DIR/*\"\n")
			}
			sb.WriteString("export CLASSPATH\n\n")
			sb.WriteString("cd \"$APP_DIR\"\n")
			sb.WriteString(fmt.Sprintf("exec \"$JAVA_BIN\" -cp \"$CLASSPATH\" %s%s\n", shellQuote(proj.EntryPoint), argsSuffix))
		}

	case projectTypeJavaScript, projectTypeTypeScript:
		verSuffix := envVarSuffix(proj.RuntimeVersion)
		if verSuffix != "" {
			sb.WriteString(fmt.Sprintf("\nif [ -n \"${NODE_HOME_%s:-}\" ]; then\n", verSuffix))
			sb.WriteString(fmt.Sprintf("  export PATH=\"$NODE_HOME_%s/bin:$PATH\"\n", verSuffix))
			sb.WriteString("elif [ -s \"${NVM_DIR:-$HOME/.nvm}/nvm.sh\" ]; then\n")
			sb.WriteString("  . \"${NVM_DIR:-$HOME/.nvm}/nvm.sh\"\n")
			sb.WriteString(fmt.Sprintf("  nvm use %s >/dev/null\n", shellQuote(proj.RuntimeVersion)))
			sb.WriteString("fi\n\n")
		}
		sb.WriteString("export NODE_PATH=\"$APP_DIR/node_modules${NODE_PATH:+:$NODE_PATH}\"\n")
		sb.WriteString("export PATH=\"$APP_DIR/node_modules/.bin:$PATH\"\n\n")
		sb.WriteString("cd \"$APP_DIR\"\n")

		pkgPath := filepath.Join(sourceDir, "package.json")
		epSlash := strings.TrimLeft(filepath.ToSlash(proj.EntryPoint), "/")
		if !strings.Contains(epSlash, "/") && !strings.Contains(epSlash, ".") && packageHasScript(pkgPath, proj.EntryPoint) {
			sb.WriteString(fmt.Sprintf("exec npm run %s%s\n", shellQuote(proj.EntryPoint), argsSuffix))
		} else if strings.HasSuffix(strings.ToLower(epSlash), ".ts") {
			sb.WriteString(fmt.Sprintf("exec npx tsx \"$APP_DIR/%s\"%s\n", epSlash, argsSuffix))
		} else {
			sb.WriteString(fmt.Sprintf("exec node \"$APP_DIR/%s\"%s\n", epSlash, argsSuffix))
		}

	case projectTypePython:
		verSuffix := envVarSuffix(proj.RuntimeVersion)
		sb.WriteString("LIB_DIR=\"$SCRIPT_DIR/lib\"\n")
		sb.WriteString("export PYTHONPATH=\"$APP_DIR:$LIB_DIR${PYTHONPATH:+:$PYTHONPATH}\"\n\n")
		sb.WriteString("PYTHON_BIN=\"python3\"\n")
		if verSuffix != "" {
			sb.WriteString(fmt.Sprintf("if [ -n \"${PYTHON_HOME_%s:-}\" ]; then\n", verSuffix))
			sb.WriteString(fmt.Sprintf("  PYTHON_BIN=\"$PYTHON_HOME_%s/bin/python3\"\n", verSuffix))
			sb.WriteString(fmt.Sprintf("elif command -v %s >/dev/null 2>&1; then\n", shellQuote("python"+proj.RuntimeVersion)))
			sb.WriteString(fmt.Sprintf("  PYTHON_BIN=%s\n", shellQuote("python"+proj.RuntimeVersion)))
			sb.WriteString("fi\n\n")
		}
		sb.WriteString("cd \"$APP_DIR\"\n")
		epSlash := strings.TrimLeft(filepath.ToSlash(proj.EntryPoint), "/")
		sb.WriteString(fmt.Sprintf("exec \"$PYTHON_BIN\" \"$APP_DIR/%s\"%s\n", epSlash, argsSuffix))

	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedProjectType, proj.Type)
	}

	return sb.String(), nil
}

//-------------------------------------------------------------------
// Function: generatePowerShellStartScript
//-------------------------------------------------------------------
func generatePowerShellStartScript(appName, sourceDir string, proj *ProjectInfo) (string, error) {
	if proj == nil {
		return "", errors.New("project info is nil")
	}

	argsSuffix := formatPSArgs(proj.Args)

	var sb strings.Builder
	sb.WriteString("# Dynamically generated by GARA - do not edit manually\n")
	sb.WriteString(fmt.Sprintf("# App: %s\n", appName))
	sb.WriteString(fmt.Sprintf("# Project Type: %s\n", proj.Type))
	if proj.BuildTool != "" {
		sb.WriteString(fmt.Sprintf("# Build Tool: %s\n", proj.BuildTool))
	}
	if proj.Module != "" {
		sb.WriteString(fmt.Sprintf("# Module: %s\n", proj.Module))
	}
	if proj.RuntimeVersion != "" {
		sb.WriteString(fmt.Sprintf("# Runtime Version: %s\n", proj.RuntimeVersion))
	}
	sb.WriteString(fmt.Sprintf("# Entry Point: %s\n", proj.EntryPoint))
	sb.WriteString("$ErrorActionPreference = 'Stop'\n\n")
	sb.WriteString("$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path\n")
	sb.WriteString("$AppDir = Join-Path $ScriptDir 'app'\n")
	if proj.RuntimeVersion != "" {
		sb.WriteString(fmt.Sprintf("$env:GARA_RUNTIME_VERSION = %s\n", psQuote(proj.RuntimeVersion)))
	}

	switch proj.Type {
	case projectTypeGo:
		binBase := filepath.Base(proj.BinaryPath)
		if binBase == "" || binBase == "." {
			binBase = appName + ".exe"
		}
		sb.WriteString(fmt.Sprintf("$BinPath = Join-Path (Join-Path $ScriptDir 'bin') %s\n\n", psQuote(binBase)))
		sb.WriteString("Set-Location $AppDir\n")
		sb.WriteString(fmt.Sprintf("& $BinPath%s\n", argsSuffix))
		sb.WriteString("exit $LASTEXITCODE\n")

	case projectTypeJava:
		verSuffix := envVarSuffix(proj.RuntimeVersion)
		sb.WriteString("$LibDir = Join-Path $ScriptDir 'lib'\n\n")
		sb.WriteString("$JavaBin = 'java'\n")
		if verSuffix != "" {
			sb.WriteString(fmt.Sprintf("if ($env:JAVA_HOME_%s) {\n", verSuffix))
			sb.WriteString(fmt.Sprintf("    $JavaBin = Join-Path $env:JAVA_HOME_%s 'bin\\java.exe'\n", verSuffix))
			sb.WriteString("} elseif ($env:JAVA_HOME) {\n")
			sb.WriteString("    $JavaBin = Join-Path $env:JAVA_HOME 'bin\\java.exe'\n")
			sb.WriteString("}\n\n")
		} else {
			sb.WriteString("if ($env:JAVA_HOME) {\n")
			sb.WriteString("    $JavaBin = Join-Path $env:JAVA_HOME 'bin\\java.exe'\n")
			sb.WriteString("}\n\n")
		}

		if strings.HasSuffix(strings.ToLower(proj.EntryPoint), ".jar") {
			epWin := strings.ReplaceAll(strings.TrimLeft(filepath.ToSlash(proj.EntryPoint), "/"), "/", `\`)
			sb.WriteString(fmt.Sprintf("$JarPath = Join-Path $AppDir %s\n", psQuote(epWin)))
			sb.WriteString("$env:CLASSPATH = \"$JarPath;$LibDir\\*\"\n\n")
			sb.WriteString("Set-Location $AppDir\n")
			sb.WriteString(fmt.Sprintf("& $JavaBin -jar $JarPath%s\n", argsSuffix))
			sb.WriteString("exit $LASTEXITCODE\n")
		} else {
			if proj.BuildTool == "gradle" {
				sb.WriteString("$ClassesDir = Join-Path $AppDir 'build\\classes\\java\\main'\n")
				sb.WriteString("$TargetWildcard = Join-Path $AppDir 'build\\libs\\*'\n")
			} else {
				sb.WriteString("$ClassesDir = Join-Path $AppDir 'target\\classes'\n")
				sb.WriteString("$TargetWildcard = Join-Path $AppDir 'target\\*'\n")
			}
			sb.WriteString("$env:CLASSPATH = \"$ClassesDir;$TargetWildcard;$LibDir\\*\"\n\n")
			sb.WriteString("Set-Location $AppDir\n")
			sb.WriteString(fmt.Sprintf("& $JavaBin -cp $env:CLASSPATH %s%s\n", psQuote(proj.EntryPoint), argsSuffix))
			sb.WriteString("exit $LASTEXITCODE\n")
		}

	case projectTypeJavaScript, projectTypeTypeScript:
		verSuffix := envVarSuffix(proj.RuntimeVersion)
		sb.WriteString("\n$NodeBin = 'node'\n")
		if verSuffix != "" {
			sb.WriteString(fmt.Sprintf("if ($env:NODE_HOME_%s) {\n", verSuffix))
			sb.WriteString(fmt.Sprintf("    $NodeBin = Join-Path $env:NODE_HOME_%s 'node.exe'\n", verSuffix))
			sb.WriteString(fmt.Sprintf("    $env:PATH = \"$env:NODE_HOME_%s;$env:PATH\"\n", verSuffix))
			sb.WriteString("}\n")
		}
		sb.WriteString("$NodeModules = Join-Path $AppDir 'node_modules'\n")
		sb.WriteString("$NodeBinDir = Join-Path $NodeModules '.bin'\n")
		sb.WriteString("if ($env:NODE_PATH) {\n")
		sb.WriteString("    $env:NODE_PATH = \"$NodeModules;$env:NODE_PATH\"\n")
		sb.WriteString("} else {\n")
		sb.WriteString("    $env:NODE_PATH = $NodeModules\n")
		sb.WriteString("}\n")
		sb.WriteString("$env:PATH = \"$NodeBinDir;$env:PATH\"\n\n")
		sb.WriteString("Set-Location $AppDir\n")

		pkgPath := filepath.Join(sourceDir, "package.json")
		epSlash := strings.TrimLeft(filepath.ToSlash(proj.EntryPoint), "/")
		epWin := strings.ReplaceAll(epSlash, "/", `\`)
		if !strings.Contains(epSlash, "/") && !strings.Contains(epSlash, ".") && packageHasScript(pkgPath, proj.EntryPoint) {
			sb.WriteString(fmt.Sprintf("& npm run %s%s\n", psQuote(proj.EntryPoint), argsSuffix))
		} else if strings.HasSuffix(strings.ToLower(epSlash), ".ts") {
			sb.WriteString(fmt.Sprintf("& npx tsx (Join-Path $AppDir %s)%s\n", psQuote(epWin), argsSuffix))
		} else {
			sb.WriteString(fmt.Sprintf("& $NodeBin (Join-Path $AppDir %s)%s\n", psQuote(epWin), argsSuffix))
		}
		sb.WriteString("exit $LASTEXITCODE\n")

	case projectTypePython:
		verSuffix := envVarSuffix(proj.RuntimeVersion)
		sb.WriteString("$LibDir = Join-Path $ScriptDir 'lib'\n")
		sb.WriteString("if ($env:PYTHONPATH) {\n")
		sb.WriteString("    $env:PYTHONPATH = \"$AppDir;$LibDir;$env:PYTHONPATH\"\n")
		sb.WriteString("} else {\n")
		sb.WriteString("    $env:PYTHONPATH = \"$AppDir;$LibDir\"\n")
		sb.WriteString("}\n\n")
		sb.WriteString("Set-Location $AppDir\n")
		epWin := strings.ReplaceAll(strings.TrimLeft(filepath.ToSlash(proj.EntryPoint), "/"), "/", `\`)
		entryExpr := fmt.Sprintf("(Join-Path $AppDir %s)", psQuote(epWin))
		if verSuffix != "" {
			sb.WriteString(fmt.Sprintf("if ($env:PYTHON_HOME_%s) {\n", verSuffix))
			sb.WriteString(fmt.Sprintf("    & (Join-Path $env:PYTHON_HOME_%s 'python.exe') %s%s\n", verSuffix, entryExpr, argsSuffix))
			sb.WriteString("} elseif (Get-Command py -ErrorAction SilentlyContinue) {\n")
			sb.WriteString(fmt.Sprintf("    & py %s %s%s\n", psQuote("-"+proj.RuntimeVersion), entryExpr, argsSuffix))
			sb.WriteString("} else {\n")
			sb.WriteString(fmt.Sprintf("    & python %s%s\n", entryExpr, argsSuffix))
			sb.WriteString("}\n")
		} else {
			sb.WriteString(fmt.Sprintf("& python %s%s\n", entryExpr, argsSuffix))
		}
		sb.WriteString("exit $LASTEXITCODE\n")

	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedProjectType, proj.Type)
	}

	return sb.String(), nil
}

//-------------------------------------------------------------------
// Function: writeFileAtomic
//-------------------------------------------------------------------
func writeFileAtomic(destPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(destPath)
	tmpFile, err := os.CreateTemp(dir, ".gara-tmp-*")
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
	if runtime.GOOS != "windows" {
		_ = os.Chmod(tmpPath, perm)
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return err
	}
	cleanupTmp = false
	return nil
}
