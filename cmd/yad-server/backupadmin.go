package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"github.com/theaveasso/YAD/internal/kvhttp"
	"log"
	"net/http"
	"regexp"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/shardctrl"
)

const backupTimeout = 2 * time.Minute

var backupLabel = regexp.MustCompile(`^[a-z0-9]{1,20}$`)

func newCoordinator(controller *shardctrl.Client, objects backup.ObjectStore, token string) backup.Coordinator {
	return backup.Coordinator{
		Configs:       controller,
		Groups:        kvhttp.NewBackupGroupClient(token),
		Store:         objects,
		Inspect:       kvraft.InspectSnapshot,
		StorageFormat: kvraft.SnapshotFormat,
	}
}

func withBackupAdmin(handler http.Handler, coordinator backup.Coordinator, token string) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", handler)
	mux.HandleFunc("POST /admin/backup", func(response http.ResponseWriter, request *http.Request) {
		given := request.Header.Get(kvhttp.InternalTokenHeader)
		if token == "" || subtle.ConstantTimeCompare([]byte(given), []byte(token)) != 1 {
			http.Error(response, "missing or wrong internal token", http.StatusForbidden)
			return
		}
		label := request.URL.Query().Get("label")
		if label == "" {
			label = "backup"
		}
		if !backupLabel.MatchString(label) {
			http.Error(response, "label: 1 to 20 lowercase letters or digits", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(request.Context(), backupTimeout)
		defer cancel()
		started := time.Now()
		manifest, err := coordinator.Run(ctx, label)
		if err != nil {
			log.Printf("backup failed after %v: %v", time.Since(started).Round(time.Millisecond), err)
			http.Error(response, err.Error(), http.StatusServiceUnavailable)
			return
		}
		log.Printf("backup %s written in %v (writes paused %d ms)", manifest.ID, time.Since(started).Round(time.Millisecond), manifest.FreezeMillis)
		response.Header().Set("Content-Type", "application/json")
		json.NewEncoder(response).Encode(manifest)
	})
	return mux
}
