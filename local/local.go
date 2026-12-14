// Package local runs a real YAD cluster inside the calling process: every replica on loopback ports, data in a directory.
// It is for examples, tests and trying YAD out; a deployment runs yad-server processes instead.
package local

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/theaveasso/YAD/internal/datanode"
	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/kvraft"
)

// Options says what to start; the zero value is a group of 3 replicas in a temporary directory.
type Options struct {
	Replicas int
	DataDir  string
}

// Cluster is a running in-process cluster.
type Cluster struct {
	nodes         []*datanode.Node
	httpServers   []*http.Server
	addresses     []string
	dataDir       string
	removeDataDir bool
}

// Start runs the cluster and returns once a leader has been elected and answers reads.
func Start(ctx context.Context, options Options) (*Cluster, error) {
	if options.Replicas <= 0 {
		options.Replicas = 3
	}
	cluster := &Cluster{dataDir: options.DataDir}
	if cluster.dataDir == "" {
		directory, err := os.MkdirTemp("", "yad-local-")
		if err != nil {
			return nil, err
		}
		cluster.dataDir, cluster.removeDataDir = directory, true
	}
	if err := cluster.start(options.Replicas); err != nil {
		cluster.Close()
		return nil, err
	}
	if err := cluster.waitForLeader(ctx); err != nil {
		cluster.Close()
		return nil, err
	}
	return cluster, nil
}

func (cluster *Cluster) start(replicas int) error {
	raftListeners, raftAddresses, err := listenOnLoopback(replicas)
	if err != nil {
		return err
	}
	httpListeners, httpAddresses, err := listenOnLoopback(replicas)
	if err != nil {
		closeAll(raftListeners)
		return err
	}
	for id := range replicas {
		cluster.addresses = append(cluster.addresses, httpAddresses[id])
		node, err := datanode.Start(datanode.Config{
			ID:                id,
			Group:             1,
			RaftAddresses:     raftAddresses,
			HTTPAddresses:     httpAddresses,
			RaftListener:      raftListeners[id],
			DataDir:           filepath.Join(cluster.dataDir, fmt.Sprintf("node%d", id)),
			DefaultRead:       kvraft.ReadIndexed,
			MinIsolation:      kvraft.IsolationSnapshot,
			MaxClockDrift:     50 * time.Millisecond,
			MaxRaftStateBytes: 1 << 20,
		})
		if err != nil {
			closeAll(raftListeners[id:])
			closeAll(httpListeners[id:])
			return err
		}
		httpServer := &http.Server{Handler: node.Handler()}
		go httpServer.Serve(httpListeners[id])
		cluster.nodes = append(cluster.nodes, node)
		cluster.httpServers = append(cluster.httpServers, httpServer)
	}
	return nil
}

func listenOnLoopback(count int) ([]net.Listener, map[int]string, error) {
	listeners := make([]net.Listener, 0, count)
	addresses := map[int]string{}
	for id := range count {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			closeAll(listeners)
			return nil, nil, err
		}
		listeners = append(listeners, listener)
		addresses[id] = listener.Addr().String()
	}
	return listeners, addresses, nil
}

func closeAll(listeners []net.Listener) {
	for _, listener := range listeners {
		listener.Close()
	}
}

func (cluster *Cluster) waitForLeader(ctx context.Context) error {
	store := kvclient.NewRemoteStore(cluster.addresses)
	defer store.Close()
	for {
		_, err := store.GetContext(ctx, []byte("{local}ready"))
		switch {
		case err == nil || errors.Is(err, kv.ErrNotFound):
			return nil
		case ctx.Err() != nil:
			return fmt.Errorf("local: no leader before the context ended: %w", err)
		case !errors.Is(err, kvclient.ErrNoLeader):
			return fmt.Errorf("local: the cluster did not start: %w", err)
		}
	}
}

// Addresses is the HTTP address of every replica, comma-separated, as client.Dial takes them.
func (cluster *Cluster) Addresses() string { return strings.Join(cluster.addresses, ",") }

// DataDir is where the replicas keep their data.
func (cluster *Cluster) DataDir() string { return cluster.dataDir }

// Close stops every replica and removes the data directory when Start created it.
func (cluster *Cluster) Close() error {
	var errs []error
	for _, httpServer := range cluster.httpServers {
		errs = append(errs, httpServer.Close())
	}
	for _, node := range cluster.nodes {
		errs = append(errs, node.Close())
	}
	if cluster.removeDataDir {
		errs = append(errs, os.RemoveAll(cluster.dataDir))
	}
	return errors.Join(errs...)
}
