package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/theaveasso/YAD/internal/raft"
	"github.com/theaveasso/YAD/internal/shardctrl"
	"github.com/theaveasso/YAD/internal/snapshotarchive"
)

func runController(settings nodeSettings) error {
	resolved, err := resolve(settings)
	if err != nil {
		return err
	}
	dataDir := settings.dataDir
	if dataDir == "" {
		dataDir = fmt.Sprintf("./data/controller%d", settings.id)
	}
	persister, err := raft.NewFilePersister(filepath.Join(dataDir, "raft"))
	if err != nil {
		return err
	}
	objects, err := newObjectClient(settings.archive, os.Getenv)
	if err != nil {
		return err
	}
	var archive *snapshotarchive.Archive
	var options shardctrl.ServerOptions
	if objects != nil {
		restoreCtx, cancelRestore := context.WithTimeout(context.Background(), restoreTimeout)
		started, err := prepareStart(restoreCtx, objects, dataDir, persister, controllerMember(settings.id))
		cancelRestore()
		if err != nil {
			return err
		}
		archive = started.archive
		copier := newConfigCopier(objects, started.prefix)
		copyCtx, stopCopies := context.WithCancel(context.Background())
		defer stopCopies()
		go copier.run(copyCtx)
		options.OnConfig = copier.offer
	}
	applyCh := make(chan raft.ApplyMsg)
	node, err := raft.NewNode(raft.DefaultConfig(settings.id, resolved.peerIDs), raft.NewRPCTransport(resolved.raftAddresses), persister, applyCh)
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
	server := shardctrl.NewServerWith(node, applyCh, options)
	node.Start()
	defer node.Stop()

	log.Printf("controller %d: raft on %s, http on %s, data in %s", settings.id, resolved.raftListen, resolved.httpListen, dataDir)
	return serveUntilSignal(&http.Server{Addr: resolved.httpListen, Handler: shardctrl.NewHTTPHandler(server, settings.id, resolved.httpAddresses)}, settings.id)
}
