package main

import (
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDispatchValidateAndNormalizeConfig(t *testing.T) {
	t.Run("valid_cases", func(t *testing.T) {
		tests := []struct {
			name       string
			input      DispatchConfig
			wantGroups []DispatchGroupConfig
			wantApps   map[string]string
		}{
			{
				name:  "empty_groups_defaults_to_normal_100_percent",
				input: DispatchConfig{},
				wantGroups: []DispatchGroupConfig{
					{Name: defaultDispatchGroup, Percent: 100},
				},
				wantApps: nil,
			},
			{
				name: "trims_whitespace_and_normalizes_percent_and_count",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "  normal  ", Percent: 50},
						{Name: "\thigh-cpu\t", Percent: 25},
						{Name: " long-running ", Count: 2},
					},
					Apps: map[string]string{
						" analytics ": " high-cpu ",
						"  reports":   "long-running  ",
					},
				},
				wantGroups: []DispatchGroupConfig{
					{Name: "normal", Percent: 50},
					{Name: "high-cpu", Percent: 25},
					{Name: "long-running", Count: 2},
				},
				wantApps: map[string]string{
					"analytics": "high-cpu",
					"reports":   "long-running",
				},
			},
			{
				name: "normal_with_count_only",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Count: 1},
					},
				},
				wantGroups: []DispatchGroupConfig{
					{Name: "normal", Count: 1},
				},
				wantApps: nil,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				got, err := ValidateAndNormalizeDispatchConfig(tc.input)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if !reflect.DeepEqual(got.Groups, tc.wantGroups) {
					t.Fatalf("Groups = %+v, want %+v", got.Groups, tc.wantGroups)
				}
				if !reflect.DeepEqual(got.Apps, tc.wantApps) {
					t.Fatalf("Apps = %+v, want %+v", got.Apps, tc.wantApps)
				}
			})
		}
	})

	t.Run("invalid_cases", func(t *testing.T) {
		tests := []struct {
			name  string
			input DispatchConfig
		}{
			{
				name: "missing_normal_group",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "high-cpu", Percent: 50},
					},
				},
			},
			{
				name: "empty_group_name",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 100},
						{Name: "   ", Percent: 25},
					},
				},
			},
			{
				name: "duplicate_group_name",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 50},
						{Name: "normal", Percent: 50},
					},
				},
			},
			{
				name: "duplicate_group_name_after_trim",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 50},
						{Name: "high-cpu", Percent: 25},
						{Name: " high-cpu ", Count: 1},
					},
				},
			},
			{
				name: "both_percent_and_count_set",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 50, Count: 1},
					},
				},
			},
			{
				name: "neither_percent_nor_count_set",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal"},
					},
				},
			},
			{
				name: "negative_percent",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: -10},
					},
				},
			},
			{
				name: "percent_over_100",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 101},
					},
				},
			},
			{
				name: "negative_count",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Count: -1},
					},
				},
			},
			{
				name: "empty_app_name",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 100},
					},
					Apps: map[string]string{
						"   ": "normal",
					},
				},
			},
			{
				name: "empty_app_group_name",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 100},
					},
					Apps: map[string]string{
						"billing": "   ",
					},
				},
			},
			{
				name: "app_mapped_to_unknown_group",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 100},
					},
					Apps: map[string]string{
						"analytics": "gpu-pool",
					},
				},
			},
			{
				name: "duplicate_app_name_after_trim",
				input: DispatchConfig{
					Groups: []DispatchGroupConfig{
						{Name: "normal", Percent: 100},
					},
					Apps: map[string]string{
						"billing":   "normal",
						" billing ": "normal",
					},
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := ValidateAndNormalizeDispatchConfig(tc.input); err == nil {
					t.Fatalf("expected error for case %q, got nil", tc.name)
				}
			})
		}
	})
}

func TestDispatchStaticProvider(t *testing.T) {
	if _, err := NewStaticDispatchProvider(DispatchConfig{
		Groups: []DispatchGroupConfig{{Name: "high-cpu", Percent: 50}},
	}); err == nil {
		t.Fatal("expected NewStaticDispatchProvider to reject config missing normal group")
	}

	initialCfg := DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Percent: 50},
			{Name: "high-cpu", Count: 1},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
		},
	}

	provider, err := NewStaticDispatchProvider(initialCfg)
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	// Mapped app resolves to configured group; unmapped and blank apps default to "normal".
	if got := provider.AppGroup("analytics"); got != "high-cpu" {
		t.Fatalf("AppGroup(analytics) = %q, want %q", got, "high-cpu")
	}
	if got := provider.AppGroup("  analytics  "); got != "high-cpu" {
		t.Fatalf("AppGroup(trimmed analytics) = %q, want %q", got, "high-cpu")
	}
	if got := provider.AppGroup("billing"); got != defaultDispatchGroup {
		t.Fatalf("AppGroup(billing) = %q, want %q", got, defaultDispatchGroup)
	}
	if got := provider.AppGroup(""); got != defaultDispatchGroup {
		t.Fatalf("AppGroup('') = %q, want %q", got, defaultDispatchGroup)
	}

	// Defensive copy checks: mutating returned slices/maps must not alter provider internals.
	groupsCopy := provider.Groups()
	groupsCopy[0].Name = "mutated"
	groupsCopy[0].Percent = 1
	if provider.Groups()[0].Name != "normal" || provider.Groups()[0].Percent != 50 {
		t.Fatalf("Groups() did not return a defensive copy: got %+v", provider.Groups())
	}

	mappingsCopy := provider.AppMappings()
	mappingsCopy["analytics"] = "mutated"
	mappingsCopy["injected"] = "high-cpu"
	if got := provider.AppGroup("analytics"); got != "high-cpu" {
		t.Fatalf("AppMappings() mutation leaked to AppGroup: got %q", got)
	}
	if _, leaked := provider.AppMappings()["injected"]; leaked {
		t.Fatalf("AppMappings() mutation leaked injected key: %+v", provider.AppMappings())
	}

	// Invalid Update must return error and leave existing state unchanged.
	err = provider.Update(DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Percent: 100},
		},
		Apps: map[string]string{
			"analytics": "nonexistent",
		},
	})
	if err == nil {
		t.Fatal("expected invalid Update to fail")
	}
	if len(provider.Groups()) != 2 || provider.AppGroup("analytics") != "high-cpu" {
		t.Fatalf("invalid Update modified provider state: groups=%+v apps=%+v", provider.Groups(), provider.AppMappings())
	}

	// Valid Update replaces state cleanly.
	updatedCfg := DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Percent: 75},
			{Name: "high-cpu", Percent: 25},
			{Name: "long-running", Count: 1},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
			"etl":       "long-running",
		},
	}
	if err := provider.Update(updatedCfg); err != nil {
		t.Fatalf("valid Update failed: %v", err)
	}
	if len(provider.Groups()) != 3 || provider.AppGroup("etl") != "long-running" {
		t.Fatalf("unexpected state after valid Update: groups=%+v apps=%+v", provider.Groups(), provider.AppMappings())
	}

	// Concurrent reads and updates must be thread-safe.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = provider.Groups()
				_ = provider.AppGroup("analytics")
				_ = provider.AppGroup(fmt.Sprintf("app-%d", id))
				_ = provider.AppMappings()
				if j%10 == 0 {
					_ = provider.Update(DispatchConfig{
						Groups: []DispatchGroupConfig{
							{Name: "normal", Percent: 50},
							{Name: "high-cpu", Count: 1},
						},
						Apps: map[string]string{
							"analytics": "high-cpu",
						},
					})
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestDispatchAssignGroups(t *testing.T) {
	tests := []struct {
		name   string
		nodes  []string
		groups []DispatchGroupConfig
		want   map[string][]string
	}{
		{
			name:   "empty_node_list",
			nodes:  nil,
			groups: []DispatchGroupConfig{{Name: "normal", Percent: 100}},
			want:   map[string][]string{},
		},
		{
			name:   "whitespace_only_node_ids_yield_empty_map",
			nodes:  []string{"", "   ", "\t"},
			groups: []DispatchGroupConfig{{Name: "normal", Percent: 100}},
			want:   map[string][]string{},
		},
		{
			name:  "single_node_receives_all_configured_groups",
			nodes: []string{"node-a"},
			groups: []DispatchGroupConfig{
				{Name: "normal", Percent: 50},
				{Name: "high-cpu", Percent: 25},
				{Name: "long-running", Count: 2},
			},
			want: map[string][]string{
				"node-a": {"high-cpu", "long-running", "normal"},
			},
		},
		{
			name:  "four_nodes_disjoint_50_25_25_spread",
			nodes: []string{"node-a", "node-b", "node-c", "node-d"},
			groups: []DispatchGroupConfig{
				{Name: "normal", Percent: 50},
				{Name: "high-cpu", Percent: 25},
				{Name: "long-running", Percent: 25},
			},
			want: map[string][]string{
				"node-a": {"normal"},
				"node-b": {"normal"},
				"node-c": {"high-cpu"},
				"node-d": {"long-running"},
			},
		},
		{
			name:  "four_nodes_100_percent_normal_and_25_percent_high_cpu_overlap",
			nodes: []string{"node-a", "node-b", "node-c", "node-d"},
			groups: []DispatchGroupConfig{
				{Name: "normal", Percent: 100},
				{Name: "high-cpu", Percent: 25},
			},
			want: map[string][]string{
				"node-a": {"high-cpu", "normal"},
				"node-b": {"normal"},
				"node-c": {"normal"},
				"node-d": {"normal"},
			},
		},
		{
			name:  "three_nodes_count_2_each_spread_first_then_overlap_evenly",
			nodes: []string{"node-a", "node-b", "node-c"},
			groups: []DispatchGroupConfig{
				{Name: "normal", Count: 2},
				{Name: "high-cpu", Count: 2},
			},
			want: map[string][]string{
				"node-a": {"high-cpu", "normal"},
				"node-b": {"normal"},
				"node-c": {"high-cpu"},
			},
		},
		{
			name:  "four_nodes_count_1_high_cpu_count_1_normal_unassigned_fallback_to_normal",
			nodes: []string{"node-a", "node-b", "node-c", "node-d"},
			groups: []DispatchGroupConfig{
				{Name: "high-cpu", Count: 1},
				{Name: "normal", Count: 1},
			},
			want: map[string][]string{
				"node-a": {"high-cpu"},
				"node-b": {"normal"},
				"node-c": {"normal"},
				"node-d": {"normal"},
			},
		},
		{
			name:  "count_greater_than_node_count_clamps_to_len_nodes",
			nodes: []string{"node-a", "node-b"},
			groups: []DispatchGroupConfig{
				{Name: "normal", Count: 5},
				{Name: "high-cpu", Count: 10},
			},
			want: map[string][]string{
				"node-a": {"high-cpu", "normal"},
				"node-b": {"high-cpu", "normal"},
			},
		},
		{
			name:  "percent_uses_ceiling_clamped_to_1_through_N",
			nodes: []string{"node-a", "node-b", "node-c", "node-d", "node-e"},
			groups: []DispatchGroupConfig{
				{Name: "high-cpu", Percent: 50},     // ceil(2.5) = 3
				{Name: "long-running", Percent: 1},  // ceil(0.05) = 1
				{Name: "normal", Percent: 20},       // ceil(1.0) = 1
			},
			want: map[string][]string{
				"node-a": {"high-cpu"},
				"node-b": {"high-cpu"},
				"node-c": {"high-cpu"},
				"node-d": {"long-running"},
				"node-e": {"normal"},
			},
		},
		{
			name:   "empty_groups_defaults_all_nodes_to_normal",
			nodes:  []string{"node-a", "node-b"},
			groups: nil,
			want: map[string][]string{
				"node-a": {"normal"},
				"node-b": {"normal"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := AssignDispatchGroups(tc.nodes, tc.groups)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("AssignDispatchGroups(%v, %+v) = %+v, want %+v", tc.nodes, tc.groups, got, tc.want)
			}
		})
	}

	t.Run("determinism_and_deduplication_across_orderings", func(t *testing.T) {
		groups := []DispatchGroupConfig{
			{Name: "normal", Percent: 50},
			{Name: "high-cpu", Percent: 25},
			{Name: "long-running", Percent: 25},
		}
		baseline := AssignDispatchGroups([]string{"node-a", "node-b", "node-c", "node-d"}, groups)

		variants := [][]string{
			{"node-d", "node-c", "node-b", "node-a"},
			{"node-c", "node-a", "node-d", "node-b"},
			{" node-b ", "node-a", "node-b", "node-d", "node-c", "node-a", "", "   "},
		}
		for i, input := range variants {
			got := AssignDispatchGroups(input, groups)
			if !reflect.DeepEqual(got, baseline) {
				t.Fatalf("variant %d (%v) produced %+v, want %+v", i, input, got, baseline)
			}
		}
	})
}

func TestDispatchStaticProviderAddOnUpdate(t *testing.T) {
	initialCfg := DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Percent: 50},
			{Name: "high-cpu", Count: 1},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
		},
	}

	provider, err := NewStaticDispatchProvider(initialCfg)
	if err != nil {
		t.Fatalf("NewStaticDispatchProvider failed: %v", err)
	}

	// Nil listener returns a safe no-op unsubscribe closure.
	nilUnsub := provider.AddOnUpdate(nil)
	nilUnsub()
	nilUnsub()

	var callsA, callsB atomic.Int32
	unsubA := provider.AddOnUpdate(func() {
		callsA.Add(1)
	})
	unsubB := provider.AddOnUpdate(func() {
		callsB.Add(1)
	})

	// Invalid Update must NOT notify any listener.
	if err := provider.Update(DispatchConfig{
		Groups: []DispatchGroupConfig{{Name: "high-cpu", Percent: 50}}, // missing normal
	}); err == nil {
		t.Fatal("expected invalid Update to return error")
	}
	if callsA.Load() != 0 || callsB.Load() != 0 {
		t.Fatalf("expected 0 listener calls on invalid Update, got A=%d B=%d", callsA.Load(), callsB.Load())
	}

	// Valid Update fires all registered listeners.
	validCfg := DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Percent: 75},
			{Name: "high-cpu", Percent: 25},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
		},
	}
	if err := provider.Update(validCfg); err != nil {
		t.Fatalf("valid Update failed: %v", err)
	}
	if callsA.Load() != 1 || callsB.Load() != 1 {
		t.Fatalf("expected both listeners to fire once, got A=%d B=%d", callsA.Load(), callsB.Load())
	}

	// Unsubscribing A stops future notifications for A while B continues firing;
	// calling unsubA multiple times is idempotent.
	unsubA()
	unsubA()
	unsubA()

	if err := provider.Update(validCfg); err != nil {
		t.Fatalf("second valid Update failed: %v", err)
	}
	if callsA.Load() != 1 || callsB.Load() != 2 {
		t.Fatalf("expected A=1 B=2 after unsubscribing A, got A=%d B=%d", callsA.Load(), callsB.Load())
	}
	unsubB()

	// Re-entrant callback safety: calling Groups(), AppGroup(), AppMappings(),
	// and its own unsubscribe() inside the listener must not deadlock.
	var selfCalls atomic.Int32
	var observedGroup string
	var observedGroupCount int
	var unsubSelf func()
	unsubSelf = provider.AddOnUpdate(func() {
		selfCalls.Add(1)
		observedGroupCount = len(provider.Groups())
		observedGroup = provider.AppGroup("reports")
		_ = provider.AppMappings()
		unsubSelf()
	})

	reentrantCfg := DispatchConfig{
		Groups: []DispatchGroupConfig{
			{Name: "normal", Percent: 50},
			{Name: "high-cpu", Count: 1},
			{Name: "long-running", Count: 1},
		},
		Apps: map[string]string{
			"analytics": "high-cpu",
			"reports":   "long-running",
		},
	}
	if err := provider.Update(reentrantCfg); err != nil {
		t.Fatalf("re-entrant Update failed: %v", err)
	}
	if selfCalls.Load() != 1 {
		t.Fatalf("expected self-unsubscribing listener to fire once, got %d", selfCalls.Load())
	}
	if observedGroupCount != 3 || observedGroup != "long-running" {
		t.Fatalf("expected callback to observe updated state (3 groups, reports->long-running), got groups=%d reports=%q",
			observedGroupCount, observedGroup)
	}

	// Because the listener unsubscribed itself inside the callback, a subsequent Update must not fire it again.
	if err := provider.Update(reentrantCfg); err != nil {
		t.Fatalf("post-self-unsub Update failed: %v", err)
	}
	if selfCalls.Load() != 1 {
		t.Fatalf("expected self-unsubscribed listener to remain at 1 call, got %d", selfCalls.Load())
	}

	// Concurrent AddOnUpdate, unsubscribe, and Update must be race-free.
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				unsub := provider.AddOnUpdate(func() {
					_ = provider.Groups()
					_ = provider.AppGroup("analytics")
				})
				_ = provider.Update(validCfg)
				unsub()
				unsub()
			}
		}()
	}
	wg.Wait()
}
