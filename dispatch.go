package main

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
)

const (
	defaultDispatchGroup = "normal"
)

// DispatchConfigProvider supplies dispatching group definitions and application-to-group
// mappings. Implementations may back this with static YAML config, an HTTP API, or a database.
type DispatchConfigProvider interface {
	Groups() []DispatchGroupConfig
	AppGroup(appName string) string
	AppMappings() map[string]string
}

type dispatchUpdateListener struct {
	id uint64
	fn func()
}

// StaticDispatchProvider is an in-memory, thread-safe DispatchConfigProvider backed by DispatchConfig.
type StaticDispatchProvider struct {
	mu             sync.RWMutex
	cfg            DispatchConfig
	nextListenerID uint64
	listeners      []dispatchUpdateListener
}

// -------------------------------------------------------------------
// Function: defaultDispatchConfig
// -------------------------------------------------------------------
func defaultDispatchConfig() DispatchConfig {
	return DispatchConfig{
		Groups: []DispatchGroupConfig{
			{
				Name:    defaultDispatchGroup,
				Percent: 100,
			},
		},
	}
}

// -------------------------------------------------------------------
// Function: ValidateAndNormalizeDispatchConfig
// -------------------------------------------------------------------
func ValidateAndNormalizeDispatchConfig(cfg DispatchConfig) (DispatchConfig, error) {
	rawGroups := cfg.Groups
	if len(rawGroups) == 0 {
		rawGroups = defaultDispatchConfig().Groups
	}

	normGroups := make([]DispatchGroupConfig, 0, len(rawGroups))
	seenGroups := make(map[string]bool, len(rawGroups))
	hasNormal := false

	for _, g := range rawGroups {
		name := strings.TrimSpace(g.Name)
		if name == "" {
			return DispatchConfig{}, fmt.Errorf("dispatch group name must not be empty")
		}
		if seenGroups[name] {
			return DispatchConfig{}, fmt.Errorf("duplicate dispatch group name %q", name)
		}
		if g.Percent < 0 {
			return DispatchConfig{}, fmt.Errorf("dispatch group %q percent must be between 1 and 100", name)
		}
		if g.Count < 0 {
			return DispatchConfig{}, fmt.Errorf("dispatch group %q count must be >= 1", name)
		}
		if g.Percent > 0 && g.Count > 0 {
			return DispatchConfig{}, fmt.Errorf("dispatch group %q must specify either percent or count, not both", name)
		}
		if g.Percent == 0 && g.Count == 0 {
			return DispatchConfig{}, fmt.Errorf("dispatch group %q must specify either percent (1-100) or count (>= 1)", name)
		}
		if g.Percent > 100 {
			return DispatchConfig{}, fmt.Errorf("dispatch group %q percent must be between 1 and 100", name)
		}

		seenGroups[name] = true
		if name == defaultDispatchGroup {
			hasNormal = true
		}
		normGroups = append(normGroups, DispatchGroupConfig{
			Name:    name,
			Percent: g.Percent,
			Count:   g.Count,
		})
	}

	if !hasNormal {
		return DispatchConfig{}, fmt.Errorf("dispatch.groups must include a %q group", defaultDispatchGroup)
	}

	var normApps map[string]string
	if len(cfg.Apps) > 0 {
		normApps = make(map[string]string, len(cfg.Apps))
		rawKeys := make([]string, 0, len(cfg.Apps))
		for k := range cfg.Apps {
			rawKeys = append(rawKeys, k)
		}
		sort.Strings(rawKeys)

		for _, rawApp := range rawKeys {
			appName := strings.TrimSpace(rawApp)
			groupName := strings.TrimSpace(cfg.Apps[rawApp])
			if appName == "" {
				return DispatchConfig{}, fmt.Errorf("dispatch.apps contains an empty application name")
			}
			if groupName == "" {
				return DispatchConfig{}, fmt.Errorf("dispatch.apps[%q] group name must not be empty", appName)
			}
			if !seenGroups[groupName] {
				return DispatchConfig{}, fmt.Errorf("dispatch.apps[%q] references unknown dispatch group %q", appName, groupName)
			}
			if _, dup := normApps[appName]; dup {
				return DispatchConfig{}, fmt.Errorf("duplicate dispatch app mapping for %q", appName)
			}
			normApps[appName] = groupName
		}
	}

	return DispatchConfig{
		Groups: normGroups,
		Apps:   normApps,
	}, nil
}

// -------------------------------------------------------------------
// Function: NewStaticDispatchProvider
// -------------------------------------------------------------------
func NewStaticDispatchProvider(cfg DispatchConfig) (*StaticDispatchProvider, error) {
	norm, err := ValidateAndNormalizeDispatchConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &StaticDispatchProvider{
		cfg: norm,
	}, nil
}

// -------------------------------------------------------------------
// Function: AddOnUpdate
// -------------------------------------------------------------------
func (p *StaticDispatchProvider) AddOnUpdate(fn func()) func() {
	if fn == nil {
		return func() {}
	}

	p.mu.Lock()
	p.nextListenerID++
	id := p.nextListenerID
	p.listeners = append(p.listeners, dispatchUpdateListener{
		id: id,
		fn: fn,
	})
	p.mu.Unlock()

	var unsubOnce sync.Once
	return func() {
		unsubOnce.Do(func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			for i, l := range p.listeners {
				if l.id == id {
					p.listeners = append(p.listeners[:i], p.listeners[i+1:]...)
					break
				}
			}
		})
	}
}

// -------------------------------------------------------------------
// Function: Update
// -------------------------------------------------------------------
func (p *StaticDispatchProvider) Update(cfg DispatchConfig) error {
	norm, err := ValidateAndNormalizeDispatchConfig(cfg)
	if err != nil {
		return err
	}

	p.mu.Lock()
	p.cfg = norm
	var callbacks []func()
	if len(p.listeners) > 0 {
		callbacks = make([]func(), 0, len(p.listeners))
		for _, l := range p.listeners {
			if l.fn != nil {
				callbacks = append(callbacks, l.fn)
			}
		}
	}
	p.mu.Unlock()

	for _, fn := range callbacks {
		fn()
	}
	return nil
}

// -------------------------------------------------------------------
// Function: Groups
// -------------------------------------------------------------------
func (p *StaticDispatchProvider) Groups() []DispatchGroupConfig {
	p.mu.RLock()
	defer p.mu.RUnlock()

	copied := make([]DispatchGroupConfig, len(p.cfg.Groups))
	copy(copied, p.cfg.Groups)
	return copied
}

// -------------------------------------------------------------------
// Function: AppGroup
// -------------------------------------------------------------------
func (p *StaticDispatchProvider) AppGroup(appName string) string {
	appName = strings.TrimSpace(appName)
	p.mu.RLock()
	defer p.mu.RUnlock()

	if group, ok := p.cfg.Apps[appName]; ok && group != "" {
		return group
	}
	return defaultDispatchGroup
}

// -------------------------------------------------------------------
// Function: AppMappings
// -------------------------------------------------------------------
func (p *StaticDispatchProvider) AppMappings() map[string]string {
	p.mu.RLock()
	defer p.mu.RUnlock()

	copied := make(map[string]string, len(p.cfg.Apps))
	for k, v := range p.cfg.Apps {
		copied[k] = v
	}
	return copied
}

// -------------------------------------------------------------------
// Function: AssignDispatchGroups
// -------------------------------------------------------------------
func AssignDispatchGroups(nodeIDs []string, groups []DispatchGroupConfig) map[string][]string {
	seenNodes := make(map[string]struct{}, len(nodeIDs))
	uniqueNodes := make([]string, 0, len(nodeIDs))
	for _, rawID := range nodeIDs {
		id := strings.TrimSpace(rawID)
		if id == "" {
			continue
		}
		if _, exists := seenNodes[id]; exists {
			continue
		}
		seenNodes[id] = struct{}{}
		uniqueNodes = append(uniqueNodes, id)
	}
	sort.Strings(uniqueNodes)

	if len(uniqueNodes) == 0 {
		return map[string][]string{}
	}

	if len(groups) == 0 {
		groups = defaultDispatchConfig().Groups
	}

	nodeCount := len(uniqueNodes)
	load := make(map[string]int, nodeCount)
	assigned := make(map[string]map[string]bool, nodeCount)
	for _, id := range uniqueNodes {
		assigned[id] = make(map[string]bool)
	}

	for _, g := range groups {
		groupName := strings.TrimSpace(g.Name)
		if groupName == "" {
			continue
		}

		var targetCount int
		if g.Count > 0 {
			targetCount = g.Count
		} else if g.Percent > 0 {
			targetCount = int(math.Ceil(float64(nodeCount) * float64(g.Percent) / 100.0))
		} else {
			continue
		}
		if targetCount < 1 {
			targetCount = 1
		}
		if targetCount > nodeCount {
			targetCount = nodeCount
		}

		candidates := make([]string, 0, nodeCount)
		for _, id := range uniqueNodes {
			if !assigned[id][groupName] {
				candidates = append(candidates, id)
			}
		}

		sort.Slice(candidates, func(i, j int) bool {
			li, lj := load[candidates[i]], load[candidates[j]]
			if li != lj {
				return li < lj
			}
			return candidates[i] < candidates[j]
		})

		if targetCount > len(candidates) {
			targetCount = len(candidates)
		}
		for i := 0; i < targetCount; i++ {
			id := candidates[i]
			assigned[id][groupName] = true
			load[id]++
		}
	}

	result := make(map[string][]string, nodeCount)
	for _, id := range uniqueNodes {
		if len(assigned[id]) == 0 {
			assigned[id][defaultDispatchGroup] = true
		}
		list := make([]string, 0, len(assigned[id]))
		for g := range assigned[id] {
			list = append(list, g)
		}
		sort.Strings(list)
		result[id] = list
	}

	return result
}
