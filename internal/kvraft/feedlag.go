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

func (server *Server) writeFeedMetrics(writer io.Writer, groupLabel string) {
	metrics.WriteCounterHeader(writer, "yad_cdc_events_sent_total", "Change events this node read from its feed and sent to consumers.")
	metrics.WriteSample(writer, "yad_cdc_events_sent_total", groupLabel, float64(server.eventsSent.Load()))
	metrics.WriteCounterHeader(writer, "yad_cdc_feed_trimmed_total", "Change-feed reads refused because the position was already trimmed (the consumer must resync).")
	metrics.WriteSample(writer, "yad_cdc_feed_trimmed_total", groupLabel, float64(server.feedTrimmedAnswers.Load()))
	server.consumers.writePrometheus(writer, groupLabel)
}

func (lags *consumerLags) writePrometheus(writer io.Writer, groupLabel string) {
	lags.mu.Lock()
	defer lags.mu.Unlock()
	metrics.WriteGaugeHeader(writer, "yad_cdc_consumer_lag", "Events a named change-feed consumer was behind its shard's clock when it last asked this node for more.")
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
