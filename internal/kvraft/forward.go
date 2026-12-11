package kvraft

import (
	"bytes"
	"io"
	"net/http"
	"time"
)

const (
	LeaderHeader    = "X-Leader-HTTP"
	ForwardedHeader = "X-YAD-Forwarded"
)

const statusClientClosedRequest = 499

var forwardClient = &http.Client{Timeout: 5 * time.Second}

func forwardToLeader(response http.ResponseWriter, request *http.Request, body []byte, leaderAddress string) (outcome string, handled bool) {
	if request.Header.Get(ForwardedHeader) != "" {
		return "", false
	}

	forwarded, err := http.NewRequestWithContext(request.Context(), request.Method, "http://"+leaderAddress+request.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		return "", false
	}
	forwarded.Header.Set(ClientIDHeader, request.Header.Get(ClientIDHeader))
	forwarded.Header.Set(SequenceHeader, request.Header.Get(SequenceHeader))
	forwarded.Header.Set(ForwardedHeader, "1")

	answer, err := forwardClient.Do(forwarded)
	if err != nil {
		if request.Context().Err() != nil {
			http.Error(response, err.Error(), statusClientClosedRequest)
			return "cancelled", true
		}
		http.Error(response, err.Error(), http.StatusServiceUnavailable)
		return "forward_failed", true
	}
	defer answer.Body.Close()

	response.WriteHeader(answer.StatusCode)
	io.Copy(response, answer.Body)
	return outcomeForStatus(answer.StatusCode), true
}

func outcomeForStatus(status int) string {
	switch status {
	case http.StatusOK, http.StatusNoContent:
		return "ok"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusMisdirectedRequest:
		return "not_leader"
	case http.StatusServiceUnavailable:
		return "timeout"
	case statusClientClosedRequest:
		return "cancelled"
	default:
		return "error"
	}
}
