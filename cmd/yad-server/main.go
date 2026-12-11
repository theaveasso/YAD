package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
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
	"github.com/theaveasso/YAD/internal/snapshotarchive"
)

const restoreTimeout = time.Minute

func main() {
	id := flag.Int("id", 0, "this node's ID")
	idFromHostname := flag.Bool("id-from-hostname", false, "take the node ID from the number at the end of the hostname (yad-2 is node 2); overrides --id")
	peersFlag := flag.String("peers", "0=127.0.0.1:7000,1=127.0.0.1:7001,2=127.0.0.1:7002", "Raft address of every node: id=host:port,...")
	peerHTTPFlag := flag.String("peer-http", "0=127.0.0.1:8000,1=127.0.0.1:8001,2=127.0.0.1:8002", "client-facing HTTP address of every node, used for leader redirects")
	httpListen := flag.String("http", "", "HTTP listen address (default: this node's entry in --peer-http)")
	dataDir := flag.String("dir", "", "data directory (default: ./data/node<id>)")
	maxRaftState := flag.Int("max-raft-state", 1<<20, "snapshot once the Raft state grows past this many bytes (0 = never)")
	var archive archiveSettings
	flag.StringVar(&archive.endpoint, "s3-endpoint", "", "S3 endpoint for snapshots, e.g. http://floci:4566 (default: AWS for --s3-region)")
	flag.StringVar(&archive.bucket, "s3-bucket", "", "S3 bucket for snapshots; empty disables upload and restore. Login from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY")
	flag.StringVar(&archive.region, "s3-region", "us-east-1", "S3 region")
	flag.Parse()

	if *idFromHostname {
		hostname, err := os.Hostname()
		if err != nil {
			log.Fatalf("yad-server: %v", err)
		}
		if *id, err = nodeIDFromHostname(hostname); err != nil {
			log.Fatalf("yad-server: %v", err)
		}
	}

	if err := run(*id, *peersFlag, *peerHTTPFlag, *httpListen, *dataDir, *maxRaftState, archive); err != nil {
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

func run(id int, peersFlag, peerHTTPFlag, httpListen, dataDir string, maxRaftState int, archiveFlags archiveSettings) error {
	archive, err := newArchive(archiveFlags, os.Getenv)
	if err != nil {
		return err
	}

	raftAddresses, err := parseAddresses(peersFlag)
	if err != nil {
		return err
	}
	httpAddresses, err := parseAddresses(peerHTTPFlag)
	if err != nil {
		return err
	}
	if _, known := raftAddresses[id]; !known {
		return fmt.Errorf("--id %d is not in --peers", id)
	}
	if httpListen == "" {
		if httpListen, err = listenAddressFor(httpAddresses[id]); err != nil {
			return err
		}
	}
	if dataDir == "" {
		dataDir = fmt.Sprintf("./data/node%d", id)
	}

	var peerIDs []int
	for peerID := range raftAddresses {
		peerIDs = append(peerIDs, peerID)
	}
	slices.Sort(peerIDs)

	store, err := lsm.Open(dataDir, lsm.DefaultOptions())
	if err != nil {
		return err
	}
	defer store.Close()

	raftListen, err := listenAddressFor(raftAddresses[id])
	if err != nil {
		return err
	}
	raftListener, err := net.Listen("tcp", raftListen)
	if err != nil {
		return err
	}

	applyCh := make(chan raft.ApplyMsg)
	persister, err := raft.NewFilePersister(filepath.Join(dataDir, "raft"))
	if err != nil {
		return err
	}
	options := kvraft.ServerOptions{MaxRaftStateBytes: maxRaftState}
	if archive != nil {
		uploader := snapshotarchive.NewUploader(archive, id)
		restoreCtx, cancelRestore := context.WithTimeout(context.Background(), restoreTimeout)
		restoredIndex, err := prepareEmptyDisk(restoreCtx, persister, archive, kvraft.CheckSnapshot)
		cancelRestore()
		if err != nil {
			return err
		}
		uploader.SetRestoredIndex(restoredIndex)
		uploadCtx, stopUploads := context.WithCancel(context.Background())
		defer stopUploads()
		go uploader.Run(uploadCtx)
		options.OnSnapshot = uploader.Offer
		options.ExtraMetrics = uploader.WritePrometheus
	}
	node, err := raft.NewNode(raft.DefaultConfig(id, peerIDs), raft.NewRPCTransport(raftAddresses), persister, applyCh)
	if err != nil {
		return err
	}
	go raft.ServeRPC(raftListener, node)
	if archive != nil {
		markCtx, stopMarking := context.WithCancel(context.Background())
		defer stopMarking()
		go markInitialisedWhenCommitted(markCtx, archive, func() int {
			_, lastApplied := node.Progress()
			return lastApplied
		}, time.Second)
	}
	server := kvraft.NewServer(node, store, applyCh, persister, options)
	node.Start()
	defer node.Stop()

	httpServer := &http.Server{Addr: httpListen, Handler: kvraft.NewHTTPHandler(server, id, httpAddresses)}
	serveErrors := make(chan error, 1)
	go func() { serveErrors <- httpServer.ListenAndServe() }()
	log.Printf("node %d: raft on %s, http on %s, data in %s", id, raftListen, httpListen, dataDir)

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
