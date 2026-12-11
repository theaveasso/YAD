package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const (
	configCopyQueue   = 64
	configCopyTimeout = 30 * time.Second
)

type configCopier struct {
	store  backup.ObjectStore
	prefix string
	queue  chan shardctrl.Config
}

func newConfigCopier(store backup.ObjectStore, prefix string) *configCopier {
	return &configCopier{store: store, prefix: prefix, queue: make(chan shardctrl.Config, configCopyQueue)}
}

func configCopyKey(prefix string, num int) string {
	return fmt.Sprintf("%sconfigs/%010d.json", prefix, num)
}

func (copier *configCopier) offer(config shardctrl.Config) {
	select {
	case copier.queue <- config:
	default:
		log.Printf("controller: config %d not copied to S3, the copy queue is full", config.Num)
	}
}

func (copier *configCopier) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case config := <-copier.queue:
			encoded, err := json.Marshal(config)
			if err != nil {
				log.Printf("controller: config %d: %v", config.Num, err)
				continue
			}
			putCtx, cancel := context.WithTimeout(ctx, configCopyTimeout)
			if err := copier.store.Put(putCtx, configCopyKey(copier.prefix, config.Num), encoded); err != nil {
				log.Printf("controller: copying config %d to S3 failed: %v", config.Num, err)
			}
			cancel()
		}
	}
}
