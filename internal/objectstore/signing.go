package objectstore

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

const (
	amzDateFormat    = "20060102T150405Z"
	signingAlgorithm = "AWS4-HMAC-SHA256"
)

// Credentials is an AWS access key pair.
type Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
}

func signRequest(request *http.Request, credentials Credentials, region, service, payloadHash string, now time.Time) {
	amzDate := now.UTC().Format(amzDateFormat)
	day := amzDate[:8]
	request.Header.Set("X-Amz-Date", amzDate)

	headerNames, canonicalHeaders := canonicalHeaders(request)
	signedHeaders := strings.Join(headerNames, ";")
	canonicalRequest := strings.Join([]string{
		request.Method,
		canonicalPath(request.URL),
		canonicalQuery(request.URL.RawQuery),
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := strings.Join([]string{day, region, service, "aws4_request"}, "/")
	stringToSign := strings.Join([]string{signingAlgorithm, amzDate, scope, hashHex([]byte(canonicalRequest))}, "\n")

	signingKey := hmacSHA256([]byte("AWS4"+credentials.SecretAccessKey), day)
	signingKey = hmacSHA256(signingKey, region)
	signingKey = hmacSHA256(signingKey, service)
	signingKey = hmacSHA256(signingKey, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	request.Header.Set("Authorization", fmt.Sprintf("%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		signingAlgorithm, credentials.AccessKeyID, scope, signedHeaders, signature))
}

func canonicalPath(target *url.URL) string {
	path := target.EscapedPath()
	if path == "" {
		return "/"
	}
	return path
}

func canonicalQuery(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	var pairs []string
	for _, pair := range strings.Split(rawQuery, "&") {
		rawKey, rawValue, _ := strings.Cut(pair, "=")
		key, keyErr := url.PathUnescape(rawKey)
		value, valueErr := url.PathUnescape(rawValue)
		if keyErr != nil || valueErr != nil {
			key, value = rawKey, rawValue
		}
		pairs = append(pairs, uriEncode(key)+"="+uriEncode(value))
	}
	slices.Sort(pairs)
	return strings.Join(pairs, "&")
}

func uriEncode(text string) string {
	var encoded strings.Builder
	for _, character := range []byte(text) {
		isUnreserved := (character >= 'A' && character <= 'Z') || (character >= 'a' && character <= 'z') ||
			(character >= '0' && character <= '9') || strings.IndexByte("-_.~", character) >= 0
		if isUnreserved {
			encoded.WriteByte(character)
		} else {
			fmt.Fprintf(&encoded, "%%%02X", character)
		}
	}
	return encoded.String()
}

func canonicalHeaders(request *http.Request) (names []string, canonical string) {
	host := request.Host
	if host == "" {
		host = request.URL.Host
	}
	values := map[string]string{"host": host}
	for name, headerValues := range request.Header {
		lowerName := strings.ToLower(name)
		if lowerName == "authorization" {
			continue
		}
		var trimmed []string
		for _, headerValue := range headerValues {
			trimmed = append(trimmed, strings.Join(strings.Fields(headerValue), " "))
		}
		values[lowerName] = strings.Join(trimmed, ",")
	}
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	var builder strings.Builder
	for _, name := range names {
		builder.WriteString(name + ":" + values[name] + "\n")
	}
	return names, builder.String()
}

func hashHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, message string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(message))
	return mac.Sum(nil)
}
