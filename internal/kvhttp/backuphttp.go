package kvhttp

import (
	"context"
	"errors"
	"fmt"
	"github.com/theaveasso/YAD/internal/kvraft"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/theaveasso/YAD/internal/backup"
)

const (
	freezePath  = "/internal/backup/freeze"
	thawPath    = "/internal/backup/thaw"
	capturePath = "/internal/backup/capture"

	FrozenHeader    = "X-YAD-Frozen"
	raftIndexHeader = "X-YAD-Raft-Index"
	raftTermHeader  = "X-YAD-Raft-Term"
)

func registerBackupHandlers(mux *http.ServeMux, server *kvraft.Server, selfID int, peerHTTP map[int]string) {
	proposed := func(step func(context.Context, string) error) http.HandlerFunc {
		return func(response http.ResponseWriter, request *http.Request) {
			if !internalTokenValid(server, request) {
				http.Error(response, "missing or wrong internal token", http.StatusForbidden)
				return
			}
			err := step(request.Context(), request.URL.Query().Get("id"))
			switch {
			case err == nil:
				response.WriteHeader(http.StatusNoContent)
			case errors.Is(err, kvraft.ErrNotLeader):
				if leaderID := server.LeaderID(); leaderID != selfID {
					response.Header().Set(LeaderHeader, peerHTTP[leaderID])
				}
				http.Error(response, err.Error(), http.StatusMisdirectedRequest)
			case errors.Is(err, kvraft.ErrBackupNotEnabled):
				http.Error(response, err.Error(), http.StatusPreconditionFailed)
			default:
				http.Error(response, err.Error(), http.StatusServiceUnavailable)
			}
		}
	}
	mux.HandleFunc("POST "+freezePath, proposed(server.FreezeForBackup))
	mux.HandleFunc("POST "+thawPath, proposed(server.ThawAfterBackup))
	mux.HandleFunc("GET "+capturePath, func(response http.ResponseWriter, request *http.Request) {
		if !internalTokenValid(server, request) {
			http.Error(response, "missing or wrong internal token", http.StatusForbidden)
			return
		}
		captured, err := server.CaptureBackup(request.URL.Query().Get("id"))
		if err != nil {
			http.Error(response, err.Error(), http.StatusConflict)
			return
		}
		response.Header().Set(raftIndexHeader, strconv.Itoa(captured.RaftIndex))
		response.Header().Set(raftTermHeader, strconv.Itoa(captured.RaftTerm))
		response.Header().Set(ConfigHeader, strconv.Itoa(captured.ConfigNum))
		response.Header().Set("Content-Type", "application/octet-stream")
		response.Write(captured.Data)
	})
}

const backupRetryPause = 50 * time.Millisecond

// BackupGroupClient freezes, captures and thaws replica groups over HTTP for a backup coordinator.
type BackupGroupClient struct {
	token      string
	httpClient *http.Client
}

// NewBackupGroupClient returns a client that sends token with every request.
func NewBackupGroupClient(token string) *BackupGroupClient {
	return &BackupGroupClient{token: token, httpClient: &http.Client{Timeout: 10 * time.Second}}
}

func (client *BackupGroupClient) send(ctx context.Context, method, server, path, id string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, "http://"+server+path+"?id="+url.QueryEscape(id), nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set(InternalTokenHeader, client.token)
	return client.httpClient.Do(request)
}

func (client *BackupGroupClient) proposeOnLeader(ctx context.Context, servers []string, path, id string) error {
	if len(servers) == 0 {
		return errors.New("kvraft: a group with no servers")
	}
	lastErr := errors.New("kvraft: no server answered")
	target := servers[0]
	for attempt := 0; ; attempt++ {
		response, err := client.send(ctx, http.MethodPost, target, path, id)
		next := servers[(attempt+1)%len(servers)]
		if err == nil {
			body, _ := io.ReadAll(response.Body)
			response.Body.Close()
			switch response.StatusCode {
			case http.StatusNoContent:
				return nil
			case http.StatusPreconditionFailed, http.StatusForbidden:
				return fmt.Errorf("kvraft: %s on %s: %s", path, target, body)
			case http.StatusMisdirectedRequest:
				if hint := response.Header.Get(LeaderHeader); hint != "" {
					next = hint
				}
			}
			lastErr = fmt.Errorf("kvraft: %s on %s: status %d: %s", path, target, response.StatusCode, body)
		} else {
			lastErr = err
		}
		target = next
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last: %v)", ctx.Err(), lastErr)
		case <-time.After(backupRetryPause):
		}
	}
}

// Freeze returns once the group's leader has applied backup id's freeze.
func (client *BackupGroupClient) Freeze(ctx context.Context, servers []string, id string) error {
	return client.proposeOnLeader(ctx, servers, freezePath, id)
}

// Thaw returns once the group's leader has applied the end of backup id's freeze.
func (client *BackupGroupClient) Thaw(ctx context.Context, servers []string, id string) error {
	return client.proposeOnLeader(ctx, servers, thawPath, id)
}

// Capture downloads the frozen state machine from any replica that holds backup id's freeze.
func (client *BackupGroupClient) Capture(ctx context.Context, servers []string, id string) (backup.Capture, error) {
	lastErr := errors.New("kvraft: no server answered")
	for attempt := 0; ; attempt++ {
		server := servers[attempt%len(servers)]
		response, err := client.send(ctx, http.MethodGet, server, capturePath, id)
		if err == nil {
			body, readErr := io.ReadAll(response.Body)
			response.Body.Close()
			if response.StatusCode == http.StatusOK && readErr == nil {
				return parseCapture(response.Header, body)
			}
			lastErr = fmt.Errorf("kvraft: capture on %s: status %d: %s", server, response.StatusCode, body)
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return backup.Capture{}, fmt.Errorf("%w (last: %v)", ctx.Err(), lastErr)
		case <-time.After(backupRetryPause):
		}
	}
}

func parseCapture(header http.Header, body []byte) (backup.Capture, error) {
	index, indexErr := strconv.Atoi(header.Get(raftIndexHeader))
	term, termErr := strconv.Atoi(header.Get(raftTermHeader))
	configNum, configErr := strconv.Atoi(header.Get(ConfigHeader))
	if err := errors.Join(indexErr, termErr, configErr); err != nil {
		return backup.Capture{}, fmt.Errorf("kvraft: capture headers: %w", err)
	}
	return backup.Capture{Data: body, RaftIndex: index, RaftTerm: term, ConfigNum: configNum}, nil
}
