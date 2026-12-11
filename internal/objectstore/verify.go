package objectstore

import (
	"crypto/hmac"
	"errors"
	"net/http"
	"strings"
	"time"
)

var errBadSignature = errors.New("objectstore: signature does not match")

// Verify checks a signed request the way S3 does: it signs the request again
// with credentials and compares, and checks body against X-Amz-Content-Sha256.
func Verify(request *http.Request, body []byte, credentials Credentials) error {
	authorization := request.Header.Get("Authorization")
	credentialField := authorizationField(authorization, "Credential=")
	scope := strings.Split(credentialField, "/")
	if len(scope) != 5 || scope[0] != credentials.AccessKeyID {
		return errBadSignature
	}
	signedAt, err := time.Parse(amzDateFormat, request.Header.Get("X-Amz-Date"))
	if err != nil {
		return errBadSignature
	}
	payloadHash := request.Header.Get("X-Amz-Content-Sha256")
	if payloadHash != hashHex(body) {
		return errBadSignature
	}

	copied, err := http.NewRequest(request.Method, request.URL.String(), nil)
	if err != nil {
		return err
	}
	copied.Host = request.Host
	copied.URL.RawPath = request.URL.RawPath
	for _, name := range strings.Split(authorizationField(authorization, "SignedHeaders="), ";") {
		if name != "host" && name != "x-amz-date" {
			copied.Header.Set(name, request.Header.Get(name))
		}
	}
	signRequest(copied, credentials, scope[2], scope[3], payloadHash, signedAt)
	if !hmac.Equal([]byte(copied.Header.Get("Authorization")), []byte(authorization)) {
		return errBadSignature
	}
	return nil
}

func authorizationField(authorization, prefix string) string {
	for _, part := range strings.Split(authorization, " ") {
		part = strings.TrimSuffix(part, ",")
		if value, found := strings.CutPrefix(part, prefix); found {
			return value
		}
	}
	return ""
}
