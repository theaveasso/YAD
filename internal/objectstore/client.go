package objectstore

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ErrNotFound is returned by Get when the object does not exist.
var ErrNotFound = errors.New("objectstore: object not found")

// ErrExists is returned by PutIfAbsent when the key already holds an object.
var ErrExists = errors.New("objectstore: object already exists")

// Config says where the bucket is and how to sign requests to it.
type Config struct {
	Endpoint    string
	Region      string
	Bucket      string
	Credentials Credentials
}

// Client talks to one S3 bucket with path-style URLs.
type Client struct {
	config     Config
	httpClient *http.Client
}

// New returns a client for config.Bucket at config.Endpoint.
func New(config Config) *Client {
	config.Endpoint = strings.TrimRight(config.Endpoint, "/")
	return &Client{config: config, httpClient: &http.Client{Timeout: 30 * time.Second}}
}

// Put stores data under key.
func (client *Client) Put(ctx context.Context, key string, data []byte) error {
	_, err := client.send(ctx, http.MethodPut, objectPath(key), "", data, nil)
	return err
}

// PutIfAbsent stores data under key only if no object is there yet (If-None-Match: *); otherwise ErrExists.
func (client *Client) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	_, err := client.send(ctx, http.MethodPut, objectPath(key), "", data, map[string]string{"If-None-Match": "*"})
	return err
}

// Get returns the object stored under key.
func (client *Client) Get(ctx context.Context, key string) ([]byte, error) {
	return client.send(ctx, http.MethodGet, objectPath(key), "", nil, nil)
}

type listBucketResult struct {
	Contents []struct {
		Key string
	}
	IsTruncated           bool
	NextContinuationToken string
}

// List returns the keys of every object whose name starts with prefix.
func (client *Client) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	continuationToken := ""
	for {
		query := "list-type=2&prefix=" + uriEncode(prefix)
		if continuationToken != "" {
			query += "&continuation-token=" + uriEncode(continuationToken)
		}
		body, err := client.send(ctx, http.MethodGet, "", query, nil, nil)
		if err != nil {
			return nil, err
		}
		var page listBucketResult
		if err := xml.Unmarshal(body, &page); err != nil {
			return nil, fmt.Errorf("objectstore: list: %w", err)
		}
		for _, object := range page.Contents {
			keys = append(keys, object.Key)
		}
		if !page.IsTruncated || page.NextContinuationToken == "" {
			return keys, nil
		}
		continuationToken = page.NextContinuationToken
	}
}

func objectPath(key string) string {
	segments := strings.Split(key, "/")
	for position, segment := range segments {
		segments[position] = uriEncode(segment)
	}
	return "/" + strings.Join(segments, "/")
}

func (client *Client) send(ctx context.Context, method, escapedObjectPath, rawQuery string, body []byte, headers map[string]string) ([]byte, error) {
	target, err := url.Parse(client.config.Endpoint + "/" + uriEncode(client.config.Bucket) + escapedObjectPath)
	if err != nil {
		return nil, err
	}
	target.RawQuery = rawQuery
	request, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	payloadHash := hashHex(body)
	request.Header.Set("X-Amz-Content-Sha256", payloadHash)
	signRequest(request, client.config.Credentials, client.config.Region, "s3", payloadHash, time.Now())

	response, err := client.httpClient.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	if response.StatusCode == http.StatusNotFound && method == http.MethodGet && escapedObjectPath != "" {
		return nil, ErrNotFound
	}
	if headers["If-None-Match"] != "" && (response.StatusCode == http.StatusPreconditionFailed || response.StatusCode == http.StatusConflict) {
		return nil, ErrExists
	}
	if response.StatusCode/100 != 2 {
		return nil, fmt.Errorf("objectstore: %s %s: %s: %.200s", method, target.Path, response.Status, responseBody)
	}
	return responseBody, nil
}
