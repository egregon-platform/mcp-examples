// Package credential owns obtaining the process's workload JWT. The token is
// asked for anew on every AuthServer issuance and on every reply, so rotation
// is always observed; nothing is cached here.
package credential

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
)

const (
	ReasonInvalidSource    = "invalid_token_source"       // ClassConfig
	ReasonTokenUnavailable = "workload_token_unavailable" // ClassUnavailable: the source failed
	ReasonEmptyToken       = "workload_token_empty"       // ClassProtocol: the source returned no token and no error
)

// Source returns the current workload JWT of this process. Implementations must
// not put the token into the errors they return.
type Source interface {
	Token(ctx context.Context) (string, error)
}

func Validate(src Source) error {
	if src == nil {
		return failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidSource)
	}
	if v := reflect.ValueOf(src); v.Kind() == reflect.Pointer && v.IsNil() {
		return failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidSource)
	}
	return nil
}

// Fetch makes exactly one src.Token call. A source error is ClassUnavailable
// ReasonTokenUnavailable (the cause stays reachable through Unwrap, so a ended
// ctx is still errors.Is-matchable); an empty token is ClassProtocol
// ReasonEmptyToken. The token itself is never placed in an error.
func Fetch(ctx context.Context, src Source) (string, error) {
	token, err := src.Token(ctx)
	if err != nil {
		return "", failure.Wrap(failure.StageToken, failure.ClassUnavailable, ReasonTokenUnavailable, err)
	}
	if token == "" {
		return "", failure.New(failure.StageToken, failure.ClassProtocol, ReasonEmptyToken)
	}
	return token, nil
}

// File is a Source backed by a mounted projected-token file. It re-reads the
// file on every Token call; it never talks to the Kubernetes API.
type File struct{ path string }

func NewFile(path string) (*File, error) {
	if path == "" {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidSource)
	}
	return &File{path: path}, nil
}

func (f *File) Token(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	data, err := os.ReadFile(f.path)
	if err != nil {
		// Only the operation and the path: the underlying error is not wrapped, and the
		// file's content is never part of it.
		return "", fmt.Errorf("read workload token file %q failed", f.path)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("workload token file %q is empty", f.path)
	}
	return token, nil
}

// Static is a Source that always returns one fixed bearer. It is for a process that holds a credential it never
// re-reads, such as the per-ExternalSandbox client of ExternalSandboxController, which serves the external key it
// reads from the ExternalSandbox's own Secret.
type Static struct{ token string }

func NewStatic(token string) (*Static, error) {
	if token == "" {
		return nil, failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidSource)
	}
	return &Static{token: token}, nil
}

func (s *Static) Token(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return s.token, nil
}
