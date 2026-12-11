package kvraft

import (
	"io"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/theaveasso/YAD/internal/metrics"
)

const consumerForgottenAfter = time.Minute

type consumerShard struct {
	consumer string
	shard    int
}

type consumerLag struct {
	lag  uint64
	seen time.Time
}

type consumerLags struct {
	mu   sync.Mutex
	lags map[consumerShard]consumerLag
}

func (lags *consumerLags) record(consumer string, shard int, lag uint64) {
	if consumer == "" {
		return
	}
	lags.mu.Lock()
	defer lags.mu.Unlock()
	if lags.lags == nil {
		lags.lags = map[consumerShard]consumerLag{}
	}
	lags.lags[consumerShard{consumer, shard}] = consumerLag{lag: lag, seen: time.Now()}
}

func (lags *consumerLags) writePrometheus(writer io.Writer, groupLabel string) {
	lags.mu.Lock()
	defer lags.mu.Unlock()
	metrics.WriteGaugeHeader(writer, "yad_cdc_consumer_lag", "Events a named change-feed consumer is behind its shard's clock, as of its last read on this node.")
	keys := make([]consumerShard, 0, len(lags.lags))
	for key, sample := range lags.lags {
		if time.Since(sample.seen) > consumerForgottenAfter {
			delete(lags.lags, key)
			continue
		}
		keys = append(keys, key)
	}
	sort.Slice(keys, func(left, right int) bool {
		if keys[left].consumer != keys[right].consumer {
			return keys[left].consumer < keys[right].consumer
		}
		return keys[left].shard < keys[right].shard
	})
	for _, key := range keys {
		labels := groupLabel + `,consumer="` + key.consumer + `",shard="` + strconv.Itoa(key.shard) + `"`
		metrics.WriteSample(writer, "yad_cdc_consumer_lag", labels, float64(lags.lags[key].lag))
	}
}
