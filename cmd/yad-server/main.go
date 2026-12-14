package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvhttp"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/lsm"
	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/snapshotarchive"
)

const restoreTimeout = time.Minute

type nodeSettings struct {
	id           int
	group        int
	role         string
	peers        string
	peerHTTP     string
	httpListen   string
	dataDir      string
	controller   string
	maxRaftState int
	leaseReads   bool
	clockDrift   time.Duration
	defaultRead  string
	minIsolation string
	archive      archiveSettings
	tool         toolSettings
}

func main() {
	var settings nodeSettings
	id := flag.Int("id", 0, "this node's ID")
	idFromHostname := flag.Bool("id-from-hostname", false, "take the node ID from the number at the end of the hostname (yad-2 is node 2); overrides --id")
	peersFlag := flag.String("peers", "0=127.0.0.1:7000,1=127.0.0.1:7001,2=127.0.0.1:7002", "Raft address of every node: id=host:port,...")
	peerHTTPFlag := flag.String("peer-http", "0=127.0.0.1:8000,1=127.0.0.1:8001,2=127.0.0.1:8002", "client-facing HTTP address of every node, used for leader redirects")
	httpListen := flag.String("http", "", "HTTP listen address (default: this node's entry in --peer-http)")
	dataDir := flag.String("dir", "", "data directory (default: ./data/node<id>)")
	maxRaftState := flag.Int("max-raft-state", 1<<20, "snapshot once the Raft state grows past this many bytes (0 = never)")
	flag.StringVar(&settings.role, "role", "data", "data: serve keys as one replica of --group; controller: be one replica of the shard controller")
	flag.IntVar(&settings.group, "group", 1, "replica group ID of this data node (1, 2, ...)")
	flag.StringVar(&settings.controller, "controller", "", "HTTP addresses of the shard controller replicas, comma separated; empty = one group owns every shard")
	flag.BoolVar(&settings.leaseReads, "lease-reads", true, "allow read=lease: the leader answers alone while it holds a lease from its heartbeats (false: lease reads use ReadIndex)")
	flag.DurationVar(&settings.clockDrift, "max-clock-drift", 50*time.Millisecond, "how much longer the leader's lease may last in real time than a follower's 150ms election timeout: the danger is a leader clock that runs SLOWER than a follower's, or stops (VM suspend); the lease is 150ms minus this")
	flag.StringVar(&settings.minIsolation, "min-isolation", "snapshot", "weakest transaction isolation a commit may ask for: snapshot (both levels) | serializable (snapshot-isolation commits are refused, so every committed history is serializable)")
	flag.StringVar(&settings.defaultRead, "default-read", "readindex", "read path of a GET without read=: log | readindex | lease | follower")
	archive := &settings.archive
	flag.StringVar(&archive.endpoint, "s3-endpoint", "", "S3 endpoint for snapshots, e.g. http://floci:4566 (default: AWS for --s3-region)")
	flag.StringVar(&archive.bucket, "s3-bucket", "", "S3 bucket for snapshots; empty disables upload and restore. Login from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY")
	flag.StringVar(&archive.region, "s3-region", "us-east-1", "S3 region")
	flag.StringVar(&settings.tool.restoreFrom, "restore-from-s3", "", "tool: verify backup <id> and make it the cluster's next incarnation, then exit (every pod must be stopped and its disk deleted)")
	flag.StringVar(&settings.tool.verify, "verify-backup", "", "tool: download and check every object of backup <id>, then exit")
	flag.BoolVar(&settings.tool.list, "list-backups", false, "tool: list the finished backups in --s3-bucket, then exit")
	flag.BoolVar(&settings.tool.force, "force", false, "with --restore-from-s3: go ahead even if some nodes of the backup cannot be reached to check that they are stopped")
	flag.Parse()

	if settings.tool.active() {
		if err := runTool(settings.tool, settings.archive, settings.controller); err != nil {
			log.Fatalf("yad-server: %v", err)
		}
		return
	}

	if *idFromHostname {
		hostname, err := os.Hostname()
		if err != nil {
			log.Fatalf("yad-server: %v", err)
		}
		if *id, err = nodeIDFromHostname(hostname); err != nil {
			log.Fatalf("yad-server: %v", err)
		}
	}

	settings.id, settings.peers, settings.peerHTTP, settings.httpListen, settings.dataDir, settings.maxRaftState = *id, *peersFlag, *peerHTTPFlag, *httpListen, *dataDir, *maxRaftState
	if err := run(settings); err != nil {
		log.Fatalf("yad-server: %v", err)
	}
}

func parseAddresses(flagValue string) (map[int]string, error) {
	addresses := map[int]string{}
	for _, pair := range strings.Split(flagValue, ",") {
		idText, address, found := strings.Cut(strings.TrimSpace(pair), "=")
		if !found {
			return nil, fmt.Errorf("bad address %q, want id=host:port", pair)
		}
		id, err := strconv.Atoi(idText)
		if err != nil {
			return nil, fmt.Errorf("bad node ID in %q: %w", pair, err)
		}
		addresses[id] = address
	}
	return addresses, nil
}

func listenAddressFor(advertised string) (string, error) {
	host, port, err := net.SplitHostPort(advertised)
	if err != nil {
		return "", err
	}
	if net.ParseIP(host) != nil {
		return advertised, nil
	}
	return ":" + port, nil
}

type resolvedNode struct {
	raftAddresses map[int]string
	httpAddresses map[int]string
	peerIDs       []int
	httpListen    string
	raftListener  net.Listener
	raftListen    string
}

func resolve(settings nodeSettings) (resolvedNode, error) {
	var node resolvedNode
	var err error
	if node.raftAddresses, err = parseAddresses(settings.peers); err != nil {
		return node, err
	}
	if node.httpAddresses, err = parseAddresses(settings.peerHTTP); err != nil {
		return node, err
	}
	if _, known := node.raftAddresses[settings.id]; !known {
		return node, fmt.Errorf("--id %d is not in --peers", settings.id)
	}
	node.httpListen = settings.httpListen
	if node.httpListen == "" {
		if node.httpListen, err = listenAddressFor(node.httpAddresses[settings.id]); err != nil {
			return node, err
		}
	}
	for peerID := range node.raftAddresses {
		node.peerIDs = append(node.peerIDs, peerID)
	}
	slices.Sort(node.peerIDs)
	if node.raftListen, err = listenAddressFor(node.raftAddresses[settings.id]); err != nil {
		return node, err
	}
	node.raftListener, err = net.Listen("tcp", node.raftListen)
	return node, err
}

func run(settings nodeSettings) error {
	if settings.role == "controller" {
		return runController(settings)
	}
	if settings.role != "data" {
		return fmt.Errorf("--role %q: want data or controller", settings.role)
	}
	if !slices.Contains([]string{kvraft.ReadLog, kvraft.ReadIndexed, kvraft.ReadLease, kvraft.ReadFollower}, settings.defaultRead) {
		return fmt.Errorf("--default-read %q: want log, readindex, lease or follower", settings.defaultRead)
	}
	if settings.minIsolation != string(kvraft.IsolationSnapshot) && settings.minIsolation != string(kvraft.IsolationSerializable) {
		return fmt.Errorf("--min-isolation %q: want snapshot or serializable", settings.minIsolation)
	}
	id, dataDir, maxRaftState := settings.id, settings.dataDir, settings.maxRaftState
	objects, err := newObjectClient(settings.archive, os.Getenv)
	if err != nil {
		return err
	}
	resolved, err := resolve(settings)
	if err != nil {
		return err
	}
	if dataDir == "" {
		dataDir = fmt.Sprintf("./data/node%d", id)
	}

	store, err := lsm.Open(dataDir, lsm.DefaultOptions())
	if err != nil {
		return err
	}
	defer store.Close()

	applyCh := make(chan raft.ApplyMsg)
	persister, err := raft.NewFilePersister(filepath.Join(dataDir, "raft"))
	if err != nil {
		return err
	}
	if snapshot, err := persister.ReadSnapshot(); err == nil && len(snapshot) > 0 {
		if err := kvraft.CheckSnapshot(snapshot); err != nil {
			return fmt.Errorf("the Raft snapshot in %s can't be used: %w", dataDir, err)
		}
	}
	var controllerClient *shardctrl.Client
	options := kvraft.ServerOptions{MaxRaftStateBytes: maxRaftState, Group: settings.group, DefaultRead: settings.defaultRead, MinIsolation: kvraft.Isolation(settings.minIsolation)}
	if settings.controller != "" {
		options.InternalToken = os.Getenv("YAD_INTERNAL_TOKEN")
		if options.InternalToken == "" {
			return errors.New("--controller is set but YAD_INTERNAL_TOKEN is empty: groups need it to move shards between them")
		}
		controllerClient = shardctrl.NewClient(strings.Split(settings.controller, ","))
		options.Controller = controllerClient
		options.ShardTransport = kvhttp.NewShardTransport(options.InternalToken)
		for _, peerID := range resolved.peerIDs {
			options.GroupServers = append(options.GroupServers, resolved.httpAddresses[peerID])
		}
	}
	var archive *snapshotarchive.Archive
	if objects != nil {
		restoreCtx, cancelRestore := context.WithTimeout(context.Background(), restoreTimeout)
		started, err := prepareStart(restoreCtx, objects, dataDir, persister, dataMember(settings.group, id, prepareGroupSeed, kvraft.CheckSnapshot))
		cancelRestore()
		if err != nil {
			return err
		}
		archive, options.Incarnation = started.archive, started.incarnation
		uploader := snapshotarchive.NewUploader(archive, id)
		uploader.SetRestoredIndex(started.restoredIndex)
		uploadCtx, stopUploads := context.WithCancel(context.Background())
		defer stopUploads()
		go uploader.Run(uploadCtx)
		options.OnSnapshot = uploader.Offer
		options.ExtraMetrics = uploader.WritePrometheus
	}
	raftConfig := raft.DefaultConfig(id, resolved.peerIDs)
	raftConfig.LeaseReads, raftConfig.MaxClockDrift = settings.leaseReads, settings.clockDrift
	node, err := raft.NewNode(raftConfig, raft.NewRPCTransport(resolved.raftAddresses), persister, applyCh)
	if err != nil {
		return err
	}
	go raft.ServeRPC(resolved.raftListener, node)
	if archive != nil {
		markCtx, stopMarking := context.WithCancel(context.Background())
		defer stopMarking()
		go markInitialisedWhenCommitted(markCtx, archive, func() int {
			_, lastApplied := node.Progress()
			return lastApplied
		}, time.Second)
	}
	server := kvraft.NewServer(node, store, applyCh, persister, options)
	defer server.Close()
	node.Start()
	defer node.Stop()

	log.Printf("node %d of group %d: raft on %s, http on %s, data in %s", id, settings.group, resolved.raftListen, resolved.httpListen, dataDir)
	handler := kvhttp.NewHandler(server, id, resolved.httpAddresses)
	if objects != nil && controllerClient != nil {
		handler = withBackupAdmin(handler, newCoordinator(controllerClient, objects, options.InternalToken), options.InternalToken)
	}
	return serveUntilSignal(&http.Server{Addr: resolved.httpListen, Handler: handler}, id)
}

func serveUntilSignal(httpServer *http.Server, id int) error {
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- httpServer.ListenAndServe() }()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	select {
	case err := <-serveErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case received := <-signals:
		log.Printf("node %d: %v, shutting down", id, received)
		httpServer.Close()
	}
	return nil
}
