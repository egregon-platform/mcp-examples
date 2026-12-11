// Command postgres-query shows a native MCP tool backed by an ordinary database
// driver. The caller supplies a business key, never SQL, a DSN or a password.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	mcpsdk "github.com/zefir01/ai-platform/services/egregon/mcp-sdk"
)

var itemTool = json.RawMessage(`{
  "name":"get_item",
  "title":"Get an example item",
  "description":"Reads one item by its business key from the configured example_items table.",
  "inputSchema":{"type":"object","properties":{"key":{"type":"string","minLength":1,"maxLength":128}},"required":["key"],"additionalProperties":false},
  "outputSchema":{"type":"object","properties":{"key":{"type":"string"},"found":{"type":"boolean"},"value":{"type":"string"}},"required":["key","found"],"additionalProperties":false},
  "annotations":{"readOnlyHint":true}
}`)

type itemTools struct {
	lookup func(context.Context, string, string, string) (string, bool, error)
}

func login(credentials mcpsdk.Credentials) (string, string, error) {
	secret, ok := credentials.Secret()
	if !ok || len(secret.Data["username"]) == 0 || len(secret.Data["password"]) == 0 {
		return "", "", errors.New("the selected Secret must contain username and password")
	}
	return string(secret.Data["username"]), string(secret.Data["password"]), nil
}

func (itemTools) Discover(_ context.Context, req mcpsdk.DiscoverRequest) ([]json.RawMessage, error) {
	if _, _, err := login(req.Credentials); err != nil {
		return nil, err
	}
	return []json.RawMessage{itemTool}, nil
}

func (itemTools) Summary(string) string {
	return "Reads one item by its business key from the configured example_items table."
}

func toolError(text string) mcpsdk.Outcome {
	raw, _ := json.Marshal(map[string]any{
		"content": []map[string]string{{"type": "text", "text": text}}, "isError": true,
	})
	return mcpsdk.Result(raw)
}

func (t itemTools) Invoke(ctx context.Context, call mcpsdk.Call) (mcpsdk.Outcome, error) {
	if call.Tool != "get_item" {
		return mcpsdk.RPCError(-32601, "unknown tool", nil), nil
	}
	var args struct {
		Key *string `json:"key"`
	}
	decoder := json.NewDecoder(bytes.NewReader(call.Arguments))
	decoder.DisallowUnknownFields()
	var extra any
	if decoder.Decode(&args) != nil || args.Key == nil || *args.Key == "" || utf8.RuneCountInString(*args.Key) > 128 || decoder.Decode(&extra) != io.EOF {
		return toolError("Supply one key containing 1 to 128 characters."), nil
	}
	username, password, err := login(call.Credentials)
	if err != nil {
		return mcpsdk.LocalRefusal("credentials_missing", "A selected database login is required."), nil
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	value, found, err := t.lookup(ctx, username, password, *args.Key)
	if err != nil {
		// Driver errors can contain connection details. Do not return or log them
		// verbatim, and do not claim a database failure is an empty result.
		return toolError("The configured database could not complete the lookup."), nil
	}
	result := map[string]any{"key": *args.Key, "found": found}
	if found {
		result["value"] = value
	}
	text, _ := json.Marshal(result)
	raw, _ := json.Marshal(map[string]any{
		"content":           []map[string]string{{"type": "text", "text": string(text)}},
		"structuredContent": result,
	})
	return mcpsdk.Result(raw), nil
}

type profile struct{ host, port, database, caFile string }

func profileFromEnv() (profile, error) {
	p := profile{os.Getenv("DB_HOST"), os.Getenv("DB_PORT"), os.Getenv("DB_NAME"), os.Getenv("DB_SSL_ROOT_CERT")}
	if p.port == "" {
		p.port = "5432"
	}
	port, err := strconv.Atoi(p.port)
	if p.host == "" || p.database == "" || err != nil || port < 1 || port > 65535 {
		return profile{}, errors.New("set DB_HOST, DB_NAME and a valid DB_PORT")
	}
	return p, nil
}

func databaseLookup(p profile) func(context.Context, string, string, string) (string, bool, error) {
	return func(ctx context.Context, username, password, key string) (string, bool, error) {
		u := url.URL{Scheme: "postgresql", Host: net.JoinHostPort(p.host, p.port), Path: "/" + p.database, User: url.UserPassword(username, password)}
		q := url.Values{"sslmode": {"verify-full"}, "connect_timeout": {"10"}}
		if p.caFile != "" {
			q.Set("sslrootcert", p.caFile)
		}
		u.RawQuery = q.Encode()
		config, err := pgx.ParseConfig(u.String())
		if err != nil {
			return "", false, errors.New("invalid database configuration")
		}
		conn, err := pgx.ConnectConfig(ctx, config)
		if err != nil {
			return "", false, err
		}
		defer conn.Close(ctx)
		var value string
		// Replace this query and its tool schema with your business operation.
		// Parameters are bound; the caller cannot supply SQL or an identifier.
		err = conn.QueryRow(ctx, "SELECT value FROM example_items WHERE key = $1", key).Scan(&value)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return value, err == nil, err
	}
}

func run() error {
	p, err := profileFromEnv()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return mcpsdk.Run(ctx, mcpsdk.Options{Implementation: itemTools{lookup: databaseLookup(p)}})
}

func main() {
	if err := run(); err != nil {
		slog.Error("MCP controller stopped", "error", fmt.Sprint(err))
		os.Exit(1)
	}
}
