package shardctrl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var ErrNoConfig = errors.New("shardctrl: no replica has that config")

// Client talks to the controller replicas over HTTP.
type Client struct {
	addresses  []string
	httpClient *http.Client

	mu     sync.Mutex
	leader string
}

func NewClient(addresses []string) *Client {
	return &Client{addresses: addresses, httpClient: &http.Client{Timeout: 3 * time.Second}}
}

func (client *Client) Join(ctx context.Context, gid int, servers []string) error {
	return client.change(ctx, "/ctrl/join", joinRequest{Group: gid, Servers: servers})
}

func (client *Client) Leave(ctx context.Context, gids []int) error {
	return client.change(ctx, "/ctrl/leave", leaveRequest{Groups: gids})
}

func (client *Client) Move(ctx context.Context, shard, gid int) error {
	return client.change(ctx, "/ctrl/move", moveRequest{Shard: shard, Group: gid})
}

// Query returns config num from the first replica that has applied it.
func (client *Client) Query(ctx context.Context, num int) (Config, error) {
	for _, address := range client.addresses {
		replicaCtx, cancel := context.WithTimeout(ctx, latestReplicaTimeout)
		config, err := client.queryOne(replicaCtx, address, num)
		cancel()
		if err == nil {
			return config, nil
		}
	}
	return Config{}, fmt.Errorf("%w: %d", ErrNoConfig, num)
}

// History returns every config from 0 to the newest, read after Latest so it includes every config a group could have reached by then.
func (client *Client) History(ctx context.Context) ([]Config, error) {
	latest, err := client.Latest(ctx)
	if err != nil {
		return nil, err
	}
	history := make([]Config, 0, latest.Num+1)
	for num := range latest.Num {
		config, err := client.Query(ctx, num)
		if err != nil {
			return nil, err
		}
		history = append(history, config)
	}
	return append(history, latest), nil
}

const latestReplicaTimeout = 500 * time.Millisecond

// Latest returns the highest config among a majority of replicas that includes the last known leader.
func (client *Client) Latest(ctx context.Context) (Config, error) {
	ctx, cancel := context.WithTimeout(ctx, latestReplicaTimeout)
	defer cancel()
	client.mu.Lock()
	knownLeader := client.leader
	client.mu.Unlock()
	type answer struct {
		address string
		config  Config
	}
	answers := make(chan answer, len(client.addresses))
	for _, address := range client.addresses {
		go func() {
			config, err := client.queryOne(ctx, address, -1)
			if err != nil {
				config.Num = -1
			}
			answers <- answer{address: address, config: config}
		}()
	}
	majority := len(client.addresses)/2 + 1
	newest := Config{Num: -1}
	answered := 0
	leaderHeard := knownLeader == ""
	for range client.addresses {
		reply := <-answers
		if reply.address == knownLeader {
			leaderHeard = true
		}
		if reply.config.Num < 0 {
			continue
		}
		answered++
		if reply.config.Num > newest.Num {
			newest = reply.config
		}
		if answered >= majority && leaderHeard {
			break
		}
	}
	if newest.Num < 0 {
		return Config{}, fmt.Errorf("%w: no replica answered", ErrNoConfig)
	}
	return newest, nil
}

func (client *Client) queryOne(ctx context.Context, address string, num int) (Config, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/ctrl/query?num="+strconv.Itoa(num), nil)
	if err != nil {
		return Config{}, err
	}
	response, err := client.httpClient.Do(request)
	if err != nil {
		return Config{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return Config{}, fmt.Errorf("shardctrl: query %d on %s: status %d", num, address, response.StatusCode)
	}
	var config Config
	err = json.NewDecoder(response.Body).Decode(&config)
	return config, err
}

func (client *Client) target(attempt int) string {
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.leader != "" {
		return client.leader
	}
	return client.addresses[attempt%len(client.addresses)]
}

func (client *Client) rememberLeader(address string) {
	client.mu.Lock()
	defer client.mu.Unlock()
	client.leader = address
}

func (client *Client) change(ctx context.Context, path string, body any) error {
	encoded, err := json.Marshal(body)
	if err != nil {
		return err
	}
	var lastErr error
	for attempt := 0; ctx.Err() == nil; attempt++ {
		address := client.target(attempt)
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+path, bytes.NewReader(encoded))
		if err != nil {
			return err
		}
		response, err := client.httpClient.Do(request)
		if err != nil {
			lastErr = err
			client.rememberLeader("")
			time.Sleep(50 * time.Millisecond)
			continue
		}
		answer, _ := io.ReadAll(response.Body)
		response.Body.Close()
		switch response.StatusCode {
		case http.StatusNoContent:
			client.rememberLeader(address)
			return nil
		case http.StatusBadRequest:
			return fmt.Errorf("shardctrl: %s", strings.TrimSpace(string(answer)))
		case http.StatusMisdirectedRequest:
			lastErr = ErrNotLeader
			client.rememberLeader(response.Header.Get(leaderHeader))
		default:
			lastErr = fmt.Errorf("shardctrl: %s: status %d", address, response.StatusCode)
			client.rememberLeader("")
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("shardctrl: %s gave up: %w (last error: %v)", path, ctx.Err(), lastErr)
}
