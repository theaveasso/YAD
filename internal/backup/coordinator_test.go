package backup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

type fakeConfigs struct {
	history []shardctrl.Config
}

func (configs fakeConfigs) Latest(ctx context.Context) (shardctrl.Config, error) {
	return configs.history[len(configs.history)-1], nil
}

func (configs fakeConfigs) History(ctx context.Context) ([]shardctrl.Config, error) {
	return configs.history, nil
}

type fakeGroups struct {
	mu         sync.Mutex
	steps      []string
	failFreeze int
	data       map[int]string
}

func (groups *fakeGroups) record(step string) {
	groups.mu.Lock()
	defer groups.mu.Unlock()
	groups.steps = append(groups.steps, step)
}

func groupOf(servers []string) int {
	var gid int
	fmt.Sscanf(servers[0], "g%d", &gid)
	return gid
}

func (groups *fakeGroups) Freeze(ctx context.Context, servers []string, id string) error {
	if groupOf(servers) == groups.failFreeze {
		return errors.New("leader unreachable")
	}
	groups.record("freeze")
	return nil
}

func (groups *fakeGroups) Thaw(ctx context.Context, servers []string, id string) error {
	groups.record(fmt.Sprintf("thaw-%d", groupOf(servers)))
	return nil
}

func (groups *fakeGroups) Capture(ctx context.Context, servers []string, id string) (Capture, error) {
	groups.record("capture")
	gid := groupOf(servers)
	return Capture{Data: []byte(groups.data[gid]), RaftIndex: 5, RaftTerm: 1, ConfigNum: 3}, nil
}

func historyWithServers() []shardctrl.Config {
	history := twoGroupHistory()
	for _, config := range history {
		for gid := range config.Groups {
			config.Groups[gid] = []string{fmt.Sprintf("g%d-0", gid)}
		}
	}
	return history
}

func newTestCoordinator(store *memoryStore, groups *fakeGroups, history []shardctrl.Config) Coordinator {
	return Coordinator{Configs: fakeConfigs{history: history}, Groups: groups, Store: store, Inspect: inspectByName, StorageFormat: 9}
}

func inspectByName(data []byte) (GroupCut, error) {
	history := twoGroupHistory()
	switch string(data) {
	case "group-1":
		return settledCut(history, 1, 3), nil
	case "group-1-deleted-shard-5":
		cut := settledCut(history, 1, 3)
		return cut, nil
	case "group-2-pulling-shard-5":
		cut := settledCut(history, 2, 3)
		cut.Status[5] = StatusPulling
		return cut, nil
	}
	return settledCut(history, 2, 3), nil
}

func TestCoordinatorWritesAConsistentBackup(t *testing.T) {
	store := newMemoryStore()
	groups := &fakeGroups{data: map[int]string{1: "group-1", 2: "group-2"}}
	manifest, err := newTestCoordinator(store, groups, historyWithServers()).Run(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(manifest.ID, "test-") || len(manifest.Groups) != 2 || manifest.Controller.LatestConfig != 3 {
		t.Fatalf("manifest %+v", manifest)
	}
	steps := strings.Join(groups.steps, " ")
	if !strings.HasPrefix(steps, "freeze freeze capture capture thaw-") {
		t.Fatalf("steps %q: every freeze must come before any capture, and the thaws after", steps)
	}
	if _, err := Load(context.Background(), store, manifest.ID, inspectByName); err != nil {
		t.Fatalf("the written backup does not load: %v", err)
	}
}

func TestCoordinatorThawsEveryoneWhenAFreezeFails(t *testing.T) {
	store := newMemoryStore()
	groups := &fakeGroups{failFreeze: 2, data: map[int]string{1: "group-1", 2: "group-2"}}
	if _, err := newTestCoordinator(store, groups, historyWithServers()).Run(context.Background(), "test"); err == nil || !strings.Contains(err.Error(), "group 2") {
		t.Fatalf("Run = %v, want a freeze error naming group 2", err)
	}
	steps := strings.Join(groups.steps, " ")
	if strings.Contains(steps, "capture") || !strings.Contains(steps, "thaw-1") || !strings.Contains(steps, "thaw-2") {
		t.Fatalf("steps %q: want no capture and both groups thawed", steps)
	}
	if len(store.objects) != 0 {
		t.Fatalf("a failed backup stored %d objects", len(store.objects))
	}
}

func TestCoordinatorAbortsWhenTheGroupsChange(t *testing.T) {
	store := newMemoryStore()
	history := historyWithServers()
	grown := history[3].Clone()
	grown.Num = 4
	grown.Groups[3] = []string{"g3-0"}
	coordinator := newTestCoordinator(store, &fakeGroups{data: map[int]string{1: "group-1", 2: "group-2"}}, history)
	coordinator.Configs = changingConfigs{before: history, after: append(history, grown)}
	if _, err := coordinator.Run(context.Background(), "test"); err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("Run = %v, want an abort because the groups changed", err)
	}
	if len(store.objects) != 0 {
		t.Fatalf("an aborted backup stored %d objects", len(store.objects))
	}
}

type changingConfigs struct {
	before, after []shardctrl.Config
}

func (configs changingConfigs) Latest(ctx context.Context) (shardctrl.Config, error) {
	return configs.before[len(configs.before)-1], nil
}

func (configs changingConfigs) History(ctx context.Context) ([]shardctrl.Config, error) {
	return configs.after, nil
}

func TestCoordinatorRefusesANonSimultaneousCut(t *testing.T) {
	store := newMemoryStore()
	groups := &fakeGroups{data: map[int]string{1: "group-1-deleted-shard-5", 2: "group-2-pulling-shard-5"}}
	if _, err := newTestCoordinator(store, groups, historyWithServers()).Run(context.Background(), "test"); err == nil || !strings.Contains(err.Error(), "shard 5") {
		t.Fatalf("Run = %v, want a refusal naming shard 5", err)
	}
	if len(store.objects) != 0 {
		t.Fatalf("a refused backup stored %d objects", len(store.objects))
	}
}
