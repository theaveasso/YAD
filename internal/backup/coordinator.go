package backup

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/shardctrl"
)

// Capture is one group's frozen state machine.
type Capture struct {
	Data      []byte
	RaftIndex int
	RaftTerm  int
	ConfigNum int
}

// GroupClient freezes, captures and thaws one replica group, given its servers.
type GroupClient interface {
	Freeze(ctx context.Context, servers []string, id string) error
	Thaw(ctx context.Context, servers []string, id string) error
	Capture(ctx context.Context, servers []string, id string) (Capture, error)
}

// ConfigSource reads the shard controller.
type ConfigSource interface {
	Latest(ctx context.Context) (shardctrl.Config, error)
	History(ctx context.Context) ([]shardctrl.Config, error)
}

// Coordinator takes a consistent backup of every group and the controller.
type Coordinator struct {
	Configs       ConfigSource
	Groups        GroupClient
	Store         ObjectStore
	Inspect       Inspector
	StorageFormat int
	StepTimeout   time.Duration
}

const (
	defaultStepTimeout = 5 * time.Second
	controllerRetries  = 20
	controllerPause    = 100 * time.Millisecond
)

func (coordinator Coordinator) stepTimeout() time.Duration {
	if coordinator.StepTimeout > 0 {
		return coordinator.StepTimeout
	}
	return defaultStepTimeout
}

func retryController[Result any](ctx context.Context, read func(context.Context) (Result, error)) (Result, error) {
	var result Result
	var err error
	for attempt := 0; attempt < controllerRetries; attempt++ {
		if result, err = read(ctx); err == nil {
			return result, nil
		}
		select {
		case <-ctx.Done():
			return result, err
		case <-time.After(controllerPause):
		}
	}
	return result, err
}

func (coordinator Coordinator) eachGroup(ctx context.Context, config shardctrl.Config, step func(context.Context, int, []string) error) error {
	var wait sync.WaitGroup
	errs := make([]error, len(config.GroupIDs()))
	for position, gid := range config.GroupIDs() {
		wait.Add(1)
		go func() {
			defer wait.Done()
			stepCtx, cancel := context.WithTimeout(ctx, coordinator.stepTimeout())
			defer cancel()
			if err := step(stepCtx, gid, config.Groups[gid]); err != nil {
				errs[position] = fmt.Errorf("group %d: %w", gid, err)
			}
		}()
	}
	wait.Wait()
	return errors.Join(errs...)
}

func (coordinator Coordinator) thawAll(config shardctrl.Config, id string) {
	err := coordinator.eachGroup(context.Background(), config, func(ctx context.Context, gid int, servers []string) error {
		return coordinator.Groups.Thaw(ctx, servers, id)
	})
	if err != nil {
		log.Printf("backup %s: thaw failed (the freeze expires on its own within 30 s): %v", id, err)
	}
}

// Run freezes every group, captures each one and the controller's history, thaws, checks the cut, and writes the backup with its manifest last.
func (coordinator Coordinator) Run(ctx context.Context, label string) (Manifest, error) {
	id := NewID(label)
	before, err := retryController(ctx, coordinator.Configs.Latest)
	if err != nil {
		return Manifest{}, fmt.Errorf("backup: cannot read the controller: %w", err)
	}
	if len(before.Groups) == 0 {
		return Manifest{}, errors.New("backup: the controller has no groups yet")
	}
	frozenAt := time.Now()
	captures, history, err := coordinator.freezeAndCapture(ctx, before, id)
	coordinator.thawAll(before, id)
	freezeMillis := time.Since(frozenAt).Milliseconds()
	if err != nil {
		return Manifest{}, fmt.Errorf("backup %s: %w", id, err)
	}
	contents := Contents{ID: id, StorageFormat: coordinator.StorageFormat, FreezeMillis: freezeMillis, LatestConfig: history[len(history)-1].Num}
	var cuts []GroupCut
	for _, gid := range before.GroupIDs() {
		captured := captures[gid]
		cut, err := coordinator.Inspect(captured.Data)
		if err != nil {
			return Manifest{}, fmt.Errorf("backup %s: group %d: %w", id, gid, err)
		}
		cut.Group = gid
		cuts = append(cuts, cut)
		contents.Groups = append(contents.Groups, GroupContents{Group: gid, Data: captured.Data, RaftIndex: captured.RaftIndex, RaftTerm: captured.RaftTerm, ConfigNum: cut.Config.Num})
	}
	if err := CheckCut(history, cuts); err != nil {
		return Manifest{}, fmt.Errorf("backup %s: refusing an inconsistent cut: %w", id, err)
	}
	if contents.Controller, err = shardctrl.EncodeHistory(history); err != nil {
		return Manifest{}, err
	}
	return Write(ctx, coordinator.Store, contents)
}

func (coordinator Coordinator) freezeAndCapture(ctx context.Context, config shardctrl.Config, id string) (map[int]Capture, []shardctrl.Config, error) {
	err := coordinator.eachGroup(ctx, config, func(ctx context.Context, gid int, servers []string) error {
		return coordinator.Groups.Freeze(ctx, servers, id)
	})
	if err != nil {
		return nil, nil, fmt.Errorf("freeze: %w", err)
	}
	history, err := retryController(ctx, coordinator.Configs.History)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read the controller's history: %w", err)
	}
	if after := history[len(history)-1].GroupIDs(); !slices.Equal(after, config.GroupIDs()) {
		return nil, nil, fmt.Errorf("the groups changed during the backup (%v, now %v); try again", config.GroupIDs(), after)
	}
	var mu sync.Mutex
	captures := map[int]Capture{}
	err = coordinator.eachGroup(ctx, config, func(ctx context.Context, gid int, servers []string) error {
		captured, err := coordinator.Groups.Capture(ctx, servers, id)
		if err != nil {
			return err
		}
		mu.Lock()
		captures[gid] = captured
		mu.Unlock()
		return nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("capture: %w", err)
	}
	return captures, history, nil
}
