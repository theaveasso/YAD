package kvraft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

const clerkRetryFor = 20 * time.Second

type Clerk struct {
	// ReadMode is the read path of every Get: log, readindex, lease or follower (empty: the server's default, readindex).
	ReadMode string

	servers   func() []*Server
	clientID  uint64
	sequence  uint64
	preferred int
}

func NewClerk(servers func() []*Server) *Clerk {
	return &Clerk{servers: servers, clientID: rand.Uint64() | 1}
}

func (clerk *Clerk) Put(key, value []byte) error {
	_, err := clerk.execute(Command{Operation: OperationPut, Key: key, Value: value})
	return err
}

func (clerk *Clerk) Get(key []byte) ([]byte, error) {
	return clerk.execute(Command{Operation: OperationGet, Key: key, Read: clerk.ReadMode})
}

func (clerk *Clerk) Delete(key []byte) error {
	_, err := clerk.execute(Command{Operation: OperationDelete, Key: key})
	return err
}

func (clerk *Clerk) execute(command Command) ([]byte, error) {
	clerk.sequence++
	command.ClientID = clerk.clientID
	command.Sequence = clerk.sequence
	deadline := time.Now().Add(clerkRetryFor)
	var lastErr error
	for time.Now().Before(deadline) {
		servers := clerk.servers()
		server := servers[clerk.preferred%len(servers)]
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		value, err := server.Execute(ctx, command)
		cancel()
		if err == nil || (!errors.Is(err, ErrNotLeader) && !errors.Is(err, ErrTimeout) && !errors.Is(err, context.DeadlineExceeded)) {
			return value, err
		}
		lastErr = err
		clerk.preferred++
		time.Sleep(10 * time.Millisecond)
	}
	return nil, fmt.Errorf("kvraft: clerk gave up after %v: %w", clerkRetryFor, lastErr)
}
