package objectstore

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

var suiteCredentials = Credentials{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"}

const emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

type signingVector struct {
	name          string
	method        string
	url           string
	headers       map[string]string
	payloadHash   string
	service       string
	signedAt      string
	authorization string
}

var signingVectors = []signingVector{
	{
		name:          "aws suite get-vanilla",
		method:        "GET",
		url:           "http://example.amazonaws.com/",
		payloadHash:   emptyPayloadHash,
		service:       "service",
		signedAt:      "20150830T123600Z",
		authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
	},
	{
		name:          "aws suite get-vanilla-query-order-key-case",
		method:        "GET",
		url:           "http://example.amazonaws.com/?Param2=value2&Param1=value1",
		payloadHash:   emptyPayloadHash,
		service:       "service",
		signedAt:      "20150830T123600Z",
		authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500",
	},
	{
		name:   "aws suite post-x-www-form-urlencoded",
		method: "POST",
		url:    "http://example.amazonaws.com/",
		headers: map[string]string{
			"Content-Type":         "application/x-www-form-urlencoded",
			"Content-Length":       "13",
			"X-Amz-Content-Sha256": "9095672bbd1f56dfc5b65f3e153adc8731a4a654192329106275f4c7b24d0b6e",
		},
		payloadHash:   "9095672bbd1f56dfc5b65f3e153adc8731a4a654192329106275f4c7b24d0b6e",
		service:       "service",
		signedAt:      "20150830T123600Z",
		authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=content-length;content-type;host;x-amz-content-sha256;x-amz-date, Signature=d3875051da38690788ef43de4db0d8f280229d82040bfac253562e56c3f20e0b",
	},
	{
		name:          "curl s3 put object",
		method:        "PUT",
		url:           "http://127.0.0.1:4599/yad-snapshots/snapshots/node-1/00000000000000000042-3.snap",
		headers:       map[string]string{"X-Amz-Content-Sha256": "7783d47a378f6c3ca8d1b29aa1b688ff6b14d26bd3bf8bae14785138db1eff0c"},
		payloadHash:   "7783d47a378f6c3ca8d1b29aa1b688ff6b14d26bd3bf8bae14785138db1eff0c",
		service:       "s3",
		signedAt:      "20261211T061403Z",
		authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261211/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=de345e5cec27951a01abc5ab180e16e6a2fe289a32744a9cc2eabfae24d2978f",
	},
	{
		name:          "curl s3 list objects with encoded query",
		method:        "GET",
		url:           "http://127.0.0.1:4599/yad-snapshots?list-type=2&prefix=snapshots%2F",
		headers:       map[string]string{"X-Amz-Content-Sha256": emptyPayloadHash},
		payloadHash:   emptyPayloadHash,
		service:       "s3",
		signedAt:      "20261211T061636Z",
		authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261211/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=cf55582b04e2b7337775251905d14c04c5da18eac1919d82ec803a90e0117adc",
	},
	{
		name:          "curl s3 query sorted by name",
		method:        "GET",
		url:           "http://127.0.0.1:4599/yad-snapshots?b=2&a=1",
		headers:       map[string]string{"X-Amz-Content-Sha256": emptyPayloadHash},
		payloadHash:   emptyPayloadHash,
		service:       "s3",
		signedAt:      "20261211T061636Z",
		authorization: "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261211/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=1c77cd5f2de2f74df85011246e93b458ed6b5bc90b364a9a778e6b9f56638b26",
	},
}

func TestSignRequestMatchesVectors(t *testing.T) {
	for _, vector := range signingVectors {
		t.Run(vector.name, func(t *testing.T) {
			request, err := http.NewRequest(vector.method, vector.url, nil)
			if err != nil {
				t.Fatal(err)
			}
			for name, value := range vector.headers {
				request.Header.Set(name, value)
			}
			signedAt, err := time.Parse(amzDateFormat, vector.signedAt)
			if err != nil {
				t.Fatal(err)
			}

			signRequest(request, suiteCredentials, "us-east-1", vector.service, vector.payloadHash, signedAt)

			if got := request.Header.Get("Authorization"); got != vector.authorization {
				t.Errorf("Authorization\n got: %s\nwant: %s", got, vector.authorization)
			}
			if got := request.Header.Get("X-Amz-Date"); got != vector.signedAt {
				t.Errorf("X-Amz-Date = %q, want %q", got, vector.signedAt)
			}
		})
	}
}

func TestSignRequestChangesWithSecret(t *testing.T) {
	request, _ := http.NewRequest("GET", "http://example.amazonaws.com/", nil)
	signRequest(request, Credentials{AccessKeyID: "AKIDEXAMPLE", SecretAccessKey: "other"}, "us-east-1", "service", emptyPayloadHash, time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC))
	if strings.HasSuffix(request.Header.Get("Authorization"), "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31") {
		t.Fatal("a different secret produced the same signature")
	}
}

func TestCanonicalQueryKeepsPlusAndEqualsEncoded(t *testing.T) {
	got := canonicalQuery("prefix=snapshots%2F&continuation-token=abc%2Bdef%3D&list-type=2")
	want := "continuation-token=abc%2Bdef%3D&list-type=2&prefix=snapshots%2F"
	if got != want {
		t.Fatalf("canonicalQuery = %q, want %q", got, want)
	}
}
