package raft

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

type Faults struct {
	DropRate      float64
	MaxDelay      time.Duration
	LongDelayRate float64
	LongDelay     time.Duration
}

var Unreliable = Faults{
	DropRate:      0.1,
	MaxDelay:      27 * time.Millisecond,
	LongDelayRate: 0.05,
	LongDelay:     2 * time.Second,
}

const lateDeliveryLimit = 5 * time.Second

type FaultyTransport struct {
	inner Transport

	mu     sync.Mutex
	faults Faults
	random *rand.Rand
}

func NewFaultyTransport(inner Transport, faults Faults, seed uint64) *FaultyTransport {
	return &FaultyTransport{inner: inner, faults: faults, random: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

func (transport *FaultyTransport) SetFaults(faults Faults) {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	transport.faults = faults
}

type faultPlan struct {
	delay       time.Duration
	dropRequest bool
	dropReply   bool
}

func (transport *FaultyTransport) plan() faultPlan {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	var plan faultPlan
	if transport.faults.MaxDelay > 0 {
		plan.delay = time.Duration(transport.random.Int64N(int64(transport.faults.MaxDelay)))
	}
	if transport.faults.LongDelay > 0 && transport.random.Float64() < transport.faults.LongDelayRate {
		plan.delay += time.Duration(transport.random.Int64N(int64(transport.faults.LongDelay)))
	}
	if transport.random.Float64() < transport.faults.DropRate {
		if transport.random.IntN(2) == 0 {
			plan.dropRequest = true
		} else {
			plan.dropReply = true
		}
	}
	return plan
}

func sendWithFaults[Reply any](ctx context.Context, plan faultPlan, invoke func(context.Context) (Reply, error)) (Reply, error) {
	type outcome struct {
		reply Reply
		err   error
	}
	outcomes := make(chan outcome, 1)
	go func() {
		time.Sleep(plan.delay)
		if plan.dropRequest {
			outcomes <- outcome{err: errUnreachable}
			return
		}
		deliveryCtx, cancel := context.WithTimeout(context.Background(), lateDeliveryLimit)
		defer cancel()
		reply, err := invoke(deliveryCtx)
		if plan.dropReply {
			err = errUnreachable
		}
		outcomes <- outcome{reply: reply, err: err}
	}()
	select {
	case <-ctx.Done():
		var zero Reply
		return zero, ctx.Err()
	case result := <-outcomes:
		return result.reply, result.err
	}
}

func (transport *FaultyTransport) RequestVote(ctx context.Context, peerID int, args RequestVoteArgs) (RequestVoteReply, error) {
	return sendWithFaults(ctx, transport.plan(), func(deliveryCtx context.Context) (RequestVoteReply, error) {
		return transport.inner.RequestVote(deliveryCtx, peerID, args)
	})
}

func (transport *FaultyTransport) AppendEntries(ctx context.Context, peerID int, args AppendEntriesArgs) (AppendEntriesReply, error) {
	return sendWithFaults(ctx, transport.plan(), func(deliveryCtx context.Context) (AppendEntriesReply, error) {
		return transport.inner.AppendEntries(deliveryCtx, peerID, args)
	})
}

func (transport *FaultyTransport) InstallSnapshot(ctx context.Context, peerID int, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	return sendWithFaults(ctx, transport.plan(), func(deliveryCtx context.Context) (InstallSnapshotReply, error) {
		return transport.inner.InstallSnapshot(deliveryCtx, peerID, args)
	})
}

func (transport *FaultyTransport) ReadIndex(ctx context.Context, peerID int, args ReadIndexArgs) (ReadIndexReply, error) {
	return sendWithFaults(ctx, transport.plan(), func(deliveryCtx context.Context) (ReadIndexReply, error) {
		return transport.inner.ReadIndex(deliveryCtx, peerID, args)
	})
}
