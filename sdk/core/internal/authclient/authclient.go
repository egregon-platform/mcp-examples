// An issuance call performs exactly one HTTP request and never retries.
package authclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

const (
	OperationTokensPath = "/api/egregon/auth/v1alpha1/operation-tokens"
	ReplyTokensPath     = "/api/egregon/auth/v1alpha1/reply-tokens"
)

// Reasons. For a documented AuthServer error code (invalid_request,
// unauthenticated, forbidden, not_found, identity_conflict,
// unsupported_media_type, invalid_recipient_config) Reason is that code and the
// class is ClassRejected; for unavailable and internal_error the Reason is the
// code and the class is ClassUnavailable.
const (
	ReasonInvalidConfig     = "invalid_authserver_config"
	ReasonInvalidInput      = "invalid_issuance_input"
	ReasonTransport         = "transport"
	ReasonUnexpectedStatus  = "unexpected_status"
	ReasonMalformedResponse = "malformed_response"
)

const (
	issuanceContentType = "application/protobuf"
	jsonMediaType       = "application/json"
	maxResponseBytes    = 64 << 10
	maxDetailBytes      = 512
)

// errorCodes is the AuthError code that OpenAPI (auth.yaml, operation-tokens and
// reply-tokens) assigns to each documented error status. Reason always comes from this table,
// never from the response body.
var errorCodes = map[int]string{
	http.StatusBadRequest:           "invalid_request",
	http.StatusUnauthorized:         "unauthenticated",
	http.StatusForbidden:            "forbidden",
	http.StatusNotFound:             "not_found",
	http.StatusConflict:             "identity_conflict",
	http.StatusUnsupportedMediaType: "unsupported_media_type",
	http.StatusUnprocessableEntity:  "invalid_recipient_config",
	http.StatusServiceUnavailable:   "unavailable",
	http.StatusInternalServerError:  "internal_error",
}

type Config struct {
	BaseURL string
	RootCAs *x509.CertPool
	Timeout time.Duration
}

type Client struct {
	operationEndpoint string
	replyEndpoint     string
	http              *http.Client
}

// New validates the configuration (ClassConfig ReasonInvalidConfig): BaseURL is
// an https URL whose path is empty or "/" and which has no query, fragment or
// userinfo, RootCAs is non-nil and Timeout is positive. The HTTP client trusts
// only RootCAs, speaks TLS 1.2 or newer, uses no proxy and never follows a
// redirect: a 3xx answer is returned to the issuing call as it is.
func New(cfg Config) (*Client, error) {
	invalid := failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidConfig)
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || strings.ContainsAny(cfg.BaseURL, "?#") ||
		u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "" ||
		(u.Path != "" && u.Path != "/") {
		return nil, invalid
	}
	if cfg.RootCAs == nil || cfg.Timeout <= 0 {
		return nil, invalid
	}
	transport := &http.Transport{
		TLSClientConfig:     &tls.Config{RootCAs: cfg.RootCAs, MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: cfg.Timeout,
		DisableCompression:  true,
	}
	origin := "https://" + u.Host
	return &Client{
		operationEndpoint: origin + OperationTokensPath,
		replyEndpoint:     origin + ReplyTokensPath,
		http: &http.Client{
			Transport:     otelhttp.NewTransport(transport),
			Timeout:       cfg.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// IssueOperationToken POSTs body (the exact bytes of the binary
// egregon.messaging.v1alpha1.Envelope, no outer Any) with Content-Type
// application/protobuf and Authorization: Bearer <workloadToken>, and returns
// the compact JWT of a 200 {"jwt": "..."} response. The token must be three
// non-empty base64url segments; nothing else about the JWT is judged here.
// Neither the workload token nor the issued JWT appears in an error.
//
// Classes: a transport failure or timeout is ClassUnavailable ReasonTransport
// (the cause, a context error included, stays reachable through errors.Is);
// for a documented error status, Reason and class always come from the status
// table: ClassRejected, or ClassUnavailable for unavailable and internal_error.
// Detail() carries the AuthServer message only when the body is exactly the
// documented AuthError (code matching the status, non-empty message); a missing
// or malformed body, a wrong media type or a code mismatch leaves Detail empty
// and the class stays the one from the table. ClassProtocol remains for an
// undocumented status (a redirect included) and for a malformed 200 response.
func (c *Client) IssueOperationToken(ctx context.Context, workloadToken string, body []byte) (string, error) {
	if c == nil {
		return "", failure.New(failure.StageIssue, failure.ClassConfig, ReasonInvalidConfig)
	}
	return c.issue(ctx, c.operationEndpoint, workloadToken, body)
}

func (c *Client) IssueReplyToken(ctx context.Context, workloadToken string, body []byte) (string, error) {
	if c == nil {
		return "", failure.New(failure.StageIssue, failure.ClassConfig, ReasonInvalidConfig)
	}
	return c.issue(ctx, c.replyEndpoint, workloadToken, body)
}

func (c *Client) issue(ctx context.Context, endpoint, workloadToken string, body []byte) (string, error) {
	if c == nil || c.http == nil {
		return "", failure.New(failure.StageIssue, failure.ClassConfig, ReasonInvalidConfig)
	}
	if len(body) == 0 || !headerSafe(workloadToken) {
		return "", failure.New(failure.StageIssue, failure.ClassInvalid, ReasonInvalidInput)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return "", failure.New(failure.StageIssue, failure.ClassInvalid, ReasonInvalidInput)
	}
	req.Header.Set("Content-Type", issuanceContentType)
	req.Header.Set("Authorization", "Bearer "+workloadToken)
	req.Header.Set("Accept", jsonMediaType)

	resp, err := c.http.Do(req)
	if err != nil {
		return "", failure.Wrap(failure.StageIssue, failure.ClassUnavailable, ReasonTransport, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		return readGrant(resp)
	}
	code, documented := errorCodes[resp.StatusCode]
	if !documented {
		return "", failure.New(failure.StageIssue, failure.ClassProtocol, ReasonUnexpectedStatus)
	}
	return "", readAuthError(resp, code)
}

func readGrant(resp *http.Response) (string, error) {
	members, err := readJSONMembers(resp)
	if err != nil {
		return "", err
	}
	jwt, ok := members["jwt"]
	if len(members) != 1 || !ok || !compactJWTShape(jwt) {
		return "", malformed()
	}
	return jwt, nil
}

func readAuthError(resp *http.Response, code string) error {
	class := failure.ClassRejected
	if code == "unavailable" || code == "internal_error" {
		class = failure.ClassUnavailable
	}
	refusal := failure.New(failure.StageIssue, class, code)
	members, err := readJSONMembers(resp)
	if err != nil {
		return refusal
	}
	message, hasMessage := members["message"]
	if len(members) != 2 || members["code"] != code || !hasMessage || message == "" {
		return refusal
	}
	return refusal.WithDetail(boundDetail(message))
}

func boundDetail(message string) string {
	var b strings.Builder
	for _, r := range strings.ToValidUTF8(message, "\uFFFD") {
		if unicode.IsControl(r) {
			r = ' '
		}
		if b.Len()+utf8.RuneLen(r) > maxDetailBytes {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}

func readJSONMembers(resp *http.Response) (map[string]string, error) {
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != jsonMediaType {
		return nil, malformed()
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, failure.Wrap(failure.StageIssue, failure.ClassUnavailable, ReasonTransport, err)
	}
	if len(data) > maxResponseBytes {
		return nil, malformed()
	}
	members, ok := stringMembers(data)
	if !ok {
		return nil, malformed()
	}
	return members, nil
}

func stringMembers(data []byte) (map[string]string, bool) {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, false
	}
	members := map[string]string{}
	for dec.More() {
		keyToken, err := dec.Token()
		key, isString := keyToken.(string)
		if err != nil || !isString {
			return nil, false
		}
		valueToken, err := dec.Token()
		value, isString := valueToken.(string)
		if err != nil || !isString {
			return nil, false
		}
		if _, duplicate := members[key]; duplicate {
			return nil, false
		}
		members[key] = value
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return nil, false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, false
	}
	return members, true
}

func compactJWTShape(s string) bool {
	segments := strings.Split(s, ".")
	if len(segments) != 3 {
		return false
	}
	for _, segment := range segments {
		if segment == "" {
			return false
		}
		for i := 0; i < len(segment); i++ {
			b := segment[i]
			isBase64URL := b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '-' || b == '_'
			if !isBase64URL {
				return false
			}
		}
	}
	return true
}

// headerSafe reports whether token is non-empty visible ASCII, so it can be an
// Authorization credential without header injection.
func headerSafe(token string) bool {
	if token == "" {
		return false
	}
	for i := 0; i < len(token); i++ {
		if token[i] <= ' ' || token[i] >= 0x7f {
			return false
		}
	}
	return true
}

func malformed() error {
	return failure.New(failure.StageIssue, failure.ClassProtocol, ReasonMalformedResponse)
}
