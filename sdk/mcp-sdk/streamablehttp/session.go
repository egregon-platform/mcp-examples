package streamablehttp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
)

const (
	maxResponseBytes = 16 << 20
	maxListPages     = 100
)

var supportedProtocolVersions = []string{"2025-06-18", "2025-03-26"}

var protocolHeaders = map[string]bool{
	"Host": true, "Content-Length": true, "Content-Type": true, "Accept": true, "Transfer-Encoding": true,
	"Connection": true, "Upgrade": true, "Mcp-Session-Id": true, "Mcp-Protocol-Version": true,
}

func OwnsHeader(name string) bool { return protocolHeaders[http.CanonicalHeaderKey(name)] }

type Session struct {
	client     *http.Client
	clientName string
	url        string
	headers    http.Header // the credential context's headers, complete; never mixed with another context's
	id         string
	protocol   string
	nextID     atomic.Int64

	binding any
	retired atomic.Bool
	// guarded by Pool.mu: the calls using the session; the last of them closes it; the DELETE was started.
	users            int
	closeWhenDrained bool
	closeScheduled   bool
}

func (s *Session) Binding() any { return s.binding }

// Retire says that the session must not serve another call: the calls that already use it finish, then it is closed at
// the upstream, and the next call opens a new session and runs the Initializer again.
func (s *Session) Retire() { s.retired.Store(true) }

// openSession runs the MCP initialize handshake. When it fails after the upstream issued a session id it returns the
// session together with the error: the session exists at the upstream and the caller must close it.
func openSession(ctx context.Context, client *http.Client, clientName, target string, headers http.Header) (*Session, error) {
	s := &Session{client: client, clientName: clientName, url: target, headers: headers}
	params := fmt.Sprintf(`{"protocolVersion":%q,"capabilities":{},"clientInfo":{"name":%q,"version":"1"}}`, supportedProtocolVersions[0], clientName)
	msg, header, err := s.request(ctx, "initialize", params)
	if err != nil {
		return nil, fmt.Errorf("initialize: %w", err)
	}
	id := header.Get("Mcp-Session-Id")
	if !validSessionID(id) {
		return nil, errors.New("initialize: the upstream sent an Mcp-Session-Id that is not visible ASCII")
	}
	s.id = id
	var result struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools json.RawMessage `json:"tools"`
		} `json:"capabilities"`
	}
	if err := json.Unmarshal(msg.Result, &result); err != nil {
		return s, fmt.Errorf("initialize: the result is not an object: %w", err)
	}
	if !containsString(supportedProtocolVersions, result.ProtocolVersion) {
		return s, fmt.Errorf("initialize: the upstream chose protocol version %q; supported: %s", result.ProtocolVersion, strings.Join(supportedProtocolVersions, ", "))
	}
	if len(result.Capabilities.Tools) == 0 || string(result.Capabilities.Tools) == "null" {
		return s, errors.New("initialize: the upstream did not declare the tools capability")
	}
	s.protocol = result.ProtocolVersion
	if err := s.notify(ctx, "notifications/initialized"); err != nil {
		return s, fmt.Errorf("notifications/initialized: %w", err)
	}
	return s, nil
}

func validSessionID(id string) bool {
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func (s *Session) ListTools(ctx context.Context) ([]json.RawMessage, error) {
	var tools []json.RawMessage
	cursor := ""
	for range maxListPages {
		params := `{}`
		if cursor != "" {
			quoted, _ := json.Marshal(cursor)
			params = `{"cursor":` + string(quoted) + `}`
		}
		msg, _, err := s.request(ctx, "tools/list", params)
		if err != nil {
			return nil, err
		}
		var page struct {
			Tools      []json.RawMessage `json:"tools"`
			NextCursor *string           `json:"nextCursor"`
		}
		if err := json.Unmarshal(msg.Result, &page); err != nil || page.Tools == nil {
			return nil, errors.New("tools/list: the result has no tools array")
		}
		tools = append(tools, page.Tools...)
		if page.NextCursor == nil || *page.NextCursor == "" {
			return tools, nil
		}
		cursor = *page.NextCursor
	}
	return nil, fmt.Errorf("tools/list: more than %d pages", maxListPages)
}

type progressWatch struct {
	token []byte
	send  func(params json.RawMessage)
}

func (w *progressWatch) matches(msg *rpcMessage) bool {
	if w == nil || msg.Method != "notifications/progress" {
		return false
	}
	var params struct {
		ProgressToken json.RawMessage `json:"progressToken"`
	}
	return json.Unmarshal(msg.Params, &params) == nil && bytes.Equal(params.ProgressToken, w.token)
}

// CallTool runs one tool. arguments is the exact JSON object text, or nil when the caller sent none (the member is
// then omitted, which is not the same as {}). It returns the raw CallToolResult. A non-empty progressToken is sent as the
// request's _meta.progressToken, and the upstream's notifications/progress that carry it are handed to onProgress while
// the response is being read; an upstream that answers with plain JSON has no place to send them. An empty
// progressToken sends no _meta.
func (s *Session) CallTool(ctx context.Context, name string, arguments json.RawMessage, progressToken string, onProgress func(json.RawMessage)) (json.RawMessage, error) {
	quoted, _ := json.Marshal(name)
	var params bytes.Buffer
	params.WriteString(`{"name":`)
	params.Write(quoted)
	if arguments != nil {
		params.WriteString(`,"arguments":`)
		params.Write(arguments)
	}
	var watch *progressWatch
	if progressToken != "" {
		token, _ := json.Marshal(progressToken)
		params.WriteString(`,"_meta":{"progressToken":`)
		params.Write(token)
		params.WriteString(`}`)
		watch = &progressWatch{token: token, send: onProgress}
	}
	params.WriteString(`}`)
	msg, _, err := s.requestWatching(ctx, "tools/call", params.String(), watch)
	if err != nil {
		return nil, err
	}
	return msg.Result, nil
}

// close ends the session at the upstream when it has one. The result is not interesting: the upstream may not
// support DELETE (405) or may have forgotten the session already.
func (s *Session) close(ctx context.Context) {
	if s.id == "" {
		return
	}
	req, err := s.newRequest(ctx, http.MethodDelete, nil)
	if err != nil {
		return
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}

type rpcMessage struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    *int64          `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	} `json:"error"`
}

func (s *Session) request(ctx context.Context, method, params string) (*rpcMessage, http.Header, error) {
	return s.requestWatching(ctx, method, params, nil)
}

func (s *Session) requestWatching(ctx context.Context, method, params string, watch *progressWatch) (*rpcMessage, http.Header, error) {
	id := s.nextID.Add(1)
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`, id, method, params)
	resp, err := s.post(ctx, []byte(body))
	if err != nil {
		return nil, nil, err
	}
	defer drainAndClose(resp)
	msg, err := readResponse(resp, id, watch)
	if err != nil {
		return nil, nil, err
	}
	switch {
	case msg.Error != nil && msg.Result != nil:
		return nil, nil, errors.New("the upstream answered with both result and error")
	case msg.Error != nil:
		if msg.Error.Code == nil {
			return nil, nil, errors.New("the upstream error has no code")
		}
		return nil, nil, &RPCFailure{Code: *msg.Error.Code, Message: msg.Error.Message, Data: msg.Error.Data}
	case msg.Result == nil:
		return nil, nil, errors.New("the upstream answered with neither result nor error")
	}
	return msg, resp.Header, nil
}

func (s *Session) notify(ctx context.Context, method string) error {
	resp, err := s.post(ctx, []byte(fmt.Sprintf(`{"jsonrpc":"2.0","method":%q}`, method)))
	if err != nil {
		return err
	}
	drainAndClose(resp)
	return nil
}

func (s *Session) post(ctx context.Context, body []byte) (*http.Response, error) {
	req, err := s.newRequest(ctx, http.MethodPost, body)
	if err != nil {
		return nil, err
	}
	var written atomic.Bool
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				written.Store(true)
			}
		},
	}))
	resp, err := s.client.Do(req)
	if err != nil {
		// The URL is part of *url.Error and may carry a token in its query; only the cause is reported.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		if ctx.Err() == nil && !written.Load() {
			return nil, &EffectFreeFailure{Reason: ReasonUpstreamUnreachable, Message: "the request could not be sent to the upstream: " + err.Error()}
		}
		return nil, fmt.Errorf("the upstream request failed after it was sent: %w", err)
	}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return resp, nil
	case resp.StatusCode == http.StatusNotFound && s.id != "":
		drainAndClose(resp)
		return nil, ErrSessionGone
	case resp.StatusCode >= 300 && resp.StatusCode < 500:
		drainAndClose(resp)
		return nil, &EffectFreeFailure{Reason: ReasonUpstreamRejected, Message: rejectedMessage(resp.StatusCode)}
	}
	drainAndClose(resp)
	return nil, fmt.Errorf("the upstream answered HTTP %d", resp.StatusCode)
}

func (s *Session) newRequest(ctx context.Context, method string, body []byte) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.url, reader)
	if err != nil {
		return nil, &EffectFreeFailure{Reason: ReasonUpstreamURLInvalid, Message: "the upstream request cannot be built"}
	}
	for name, values := range s.headers {
		for _, v := range values {
			req.Header.Add(name, v)
		}
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", s.clientName)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
	}
	if s.id != "" {
		req.Header.Set("Mcp-Session-Id", s.id)
	}
	if s.protocol != "" {
		req.Header.Set("MCP-Protocol-Version", s.protocol)
	}
	return req, nil
}

func drainAndClose(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}

// readResponse returns the JSON-RPC message with the given id from a JSON body or an event stream. Other messages of
// a stream (notifications, requests of the server) are ignored, except the progress notifications of watch: the
// client declares no capabilities.
func readResponse(resp *http.Response, id int64, watch *progressWatch) (*rpcMessage, error) {
	want := []byte(strconv.FormatInt(id, 10))
	mediaType, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case "application/json":
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
		if err != nil {
			return nil, fmt.Errorf("reading the upstream response: %w", err)
		}
		if len(data) > maxResponseBytes {
			return nil, fmt.Errorf("the upstream response exceeds %d bytes", maxResponseBytes)
		}
		var msg rpcMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			return nil, errors.New("the upstream response is not a JSON-RPC message")
		}
		if !bytes.Equal(msg.ID, want) {
			return nil, errors.New("the upstream response has another id than the request")
		}
		return &msg, nil
	case "text/event-stream":
		return readStream(resp.Body, want, watch)
	}
	return nil, fmt.Errorf("the upstream answered with content type %q; expected application/json or text/event-stream", mediaType)
}

func readStream(body io.Reader, want []byte, watch *progressWatch) (*rpcMessage, error) {
	reader := bufio.NewReader(io.LimitReader(body, maxResponseBytes+1))
	var data []byte
	var total int
	dispatch := func() (*rpcMessage, bool) {
		defer func() { data = data[:0] }()
		if len(data) == 0 {
			return nil, false
		}
		var msg rpcMessage
		if json.Unmarshal(data, &msg) != nil {
			return nil, false
		}
		if watch.matches(&msg) {
			watch.send(msg.Params)
			return nil, false
		}
		if msg.Method != "" || !bytes.Equal(msg.ID, want) {
			return nil, false
		}
		return &msg, true
	}
	for {
		line, err := reader.ReadBytes('\n')
		total += len(line)
		if total > maxResponseBytes {
			return nil, fmt.Errorf("the upstream event stream exceeds %d bytes", maxResponseBytes)
		}
		trimmed := bytes.TrimRight(line, "\r\n")
		switch {
		case len(line) > 0 && len(trimmed) == 0:
			if msg, ok := dispatch(); ok {
				return msg, nil
			}
		case bytes.HasPrefix(trimmed, []byte("data:")):
			value := bytes.TrimPrefix(trimmed[len("data:"):], []byte(" "))
			if len(data) > 0 {
				data = append(data, '\n')
			}
			data = append(data, value...)
		}
		if err != nil {
			if err == io.EOF {
				if msg, ok := dispatch(); ok {
					return msg, nil
				}
				return nil, errors.New("the upstream event stream ended without the response")
			}
			return nil, fmt.Errorf("reading the upstream event stream: %w", err)
		}
	}
}
