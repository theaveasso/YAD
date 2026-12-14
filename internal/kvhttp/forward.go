package kvhttp

import (
	"bytes"
	"context"
	"errors"
	"github.com/theaveasso/YAD/internal/kvraft"
	"github.com/theaveasso/YAD/internal/wire"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

const (
	LeaderHeader     = wire.LeaderHeader
	ForwardedHeader  = wire.ForwardedHeader
	ConfigHeader     = wire.ConfigHeader
	TxnOutcomeHeader = wire.TxnOutcomeHeader
)

const statusClientClosedRequest = 499

var forwardClient = &http.Client{Timeout: 5 * time.Second}

type answer struct {
	status      int
	body        []byte
	text        string
	leaderHint  string
	configNum   string
	outcome     string
	unreachable bool
	txnOutcome  string
	frozen      bool
}

type forwarder func(ctx context.Context, address string) answer

func cancelledAnswer(err error) answer {
	return answer{status: statusClientClosedRequest, text: err.Error(), outcome: "cancelled"}
}

func forwarderFor(request *http.Request, body []byte) forwarder {
	return func(ctx context.Context, address string) answer {
		forwarded, err := http.NewRequestWithContext(ctx, request.Method, "http://"+address+request.URL.RequestURI(), bytes.NewReader(body))
		if err != nil {
			return answer{status: http.StatusInternalServerError, text: err.Error(), outcome: "error"}
		}
		forwarded.Header.Set(ClientIDHeader, request.Header.Get(ClientIDHeader))
		forwarded.Header.Set(SequenceHeader, request.Header.Get(SequenceHeader))
		forwarded.Header.Set(ForwardedHeader, "1")

		response, err := forwardClient.Do(forwarded)
		if err != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				return cancelledAnswer(err)
			}
			var networkError *net.OpError
			unreachable := errors.As(err, &networkError) && networkError.Op == "dial"
			return answer{status: http.StatusServiceUnavailable, text: err.Error(), outcome: "forward_failed", unreachable: unreachable}
		}
		defer response.Body.Close()
		responseBody, _ := io.ReadAll(response.Body)
		if response.Header.Get(FrozenHeader) != "" {
			return answer{status: response.StatusCode, text: string(responseBody), outcome: "frozen", frozen: true}
		}
		return answer{
			status:     response.StatusCode,
			body:       responseBody,
			leaderHint: response.Header.Get(LeaderHeader),
			configNum:  response.Header.Get(ConfigHeader),
			outcome:    outcomeForStatus(response.StatusCode),
			txnOutcome: response.Header.Get(TxnOutcomeHeader),
		}
	}
}

func writeAnswer(response http.ResponseWriter, result answer) {
	if result.leaderHint != "" {
		response.Header().Set(LeaderHeader, result.leaderHint)
	}
	if result.configNum != "" {
		response.Header().Set(ConfigHeader, result.configNum)
	}
	if result.txnOutcome != "" {
		response.Header().Set(TxnOutcomeHeader, result.txnOutcome)
	}
	if result.frozen {
		response.Header().Set(FrozenHeader, "1")
	}
	if result.text != "" {
		http.Error(response, result.text, result.status)
		return
	}
	response.WriteHeader(result.status)
	response.Write(result.body)
}

func outcomeForStatus(status int) string {
	switch status {
	case http.StatusOK, http.StatusNoContent:
		return "ok"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusGone:
		return "snapshot_too_old"
	case http.StatusMisdirectedRequest:
		return "not_leader"
	case http.StatusConflict:
		return "wrong_group"
	case http.StatusServiceUnavailable:
		return "timeout"
	case statusClientClosedRequest:
		return "cancelled"
	default:
		return "error"
	}
}

func executeLocally(ctx context.Context, server *kvraft.Server, command kvraft.Command, selfID int, peerHTTP map[int]string) answer {
	value, err := server.Execute(ctx, command)
	switch {
	case err == nil && command.Operation == kvraft.OperationCommit:
		return answer{status: http.StatusOK, body: value, outcome: "ok", txnOutcome: txnOutcomeOf(value)}
	case err == nil && command.Operation != kvraft.OperationPut && command.Operation != kvraft.OperationDelete:
		return answer{status: http.StatusOK, body: value, outcome: "ok"}
	case err == nil:
		return answer{status: http.StatusNoContent, outcome: "ok"}
	case errors.Is(err, kvraft.ErrNotLeader):
		result := answer{status: http.StatusMisdirectedRequest, text: err.Error(), outcome: "not_leader"}
		if leaderID := server.LeaderID(); leaderID != selfID {
			result.leaderHint = peerHTTP[leaderID]
		}
		return result
	case errors.Is(err, kvraft.ErrWrongGroup):
		return answer{status: http.StatusConflict, text: err.Error(), configNum: strconv.Itoa(server.ConfigNumber()), outcome: "wrong_group"}
	case errors.Is(err, kvraft.ErrFrozen):
		return answer{status: http.StatusServiceUnavailable, text: err.Error(), outcome: "frozen", frozen: true}
	case errors.Is(err, kvraft.ErrTimeout), errors.Is(err, kvraft.ErrSnapshotAhead), errors.Is(err, kvraft.ErrRangesNotEnabled):
		return answer{status: http.StatusServiceUnavailable, text: err.Error(), outcome: "timeout"}
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return cancelledAnswer(err)
	default:
		return errorAnswer(err)
	}
}
