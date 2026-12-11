package failure

import "errors"

type Stage string

const (
	StageConfig   Stage = "config"
	StageValidate Stage = "validate"
	StageAddress  Stage = "address"
	StageIssue    Stage = "issue"
	StageToken    Stage = "token"
	StageGrant    Stage = "grant"
	StageKeys     Stage = "keys"
	StagePublish  Stage = "publish"
	StageConsumer Stage = "consumer"
	StageRead     Stage = "read"
	StageAdmit    Stage = "admit"
	StageReply    Stage = "reply"
	StageStart    Stage = "start"
)

type Class string

const (
	// ClassConfig: trusted process configuration is invalid; retrying cannot help.
	ClassConfig Class = "config"
	// ClassInvalid: the caller's input violates the outbound contract.
	ClassInvalid Class = "invalid"
	// ClassRejected: an authoritative negative verdict (AuthServer denial, bad
	// signature, digest/identity/scope mismatch, expired, unknown resource).
	ClassRejected Class = "rejected"
	// ClassUnavailable: a required dependency could not answer; no verdict exists.
	ClassUnavailable Class = "unavailable"
	// ClassProtocol: a dependency answered in violation of its published contract.
	ClassProtocol Class = "protocol"
	// ClassUnknownOutcome: the SDK publish was attempted and its result is not known.
	ClassUnknownOutcome Class = "unknown_outcome"
	// ClassClosed: the local reader was stopped or drained to its end.
	ClassClosed Class = "closed"
)

// Error carries Stage, Class and a stable snake_case Reason. Error() renders
// only those three, never a cause. A cause is reachable through Unwrap for
// errors.Is/As (context errors, SDK errors); owners never put credentials,
// JWTs, payload bytes or private keys into a Reason or a cause they create.
type Error struct {
	Stage  Stage
	Class  Class
	Reason string
	cause  error
	detail string
}

// WithDetail returns e with a human-readable message that its producer already
// made safe (bounded, valid UTF-8, no control characters, no credentials).
func (e *Error) WithDetail(detail string) *Error {
	e.detail = detail
	return e
}

// Detail is the optional human-readable message of the dependency that refused
// (for an AuthServer issuance refusal, its AuthError message); empty when none
// was supplied. It never decides Stage, Class or Reason and is not part of Error().
func (e *Error) Detail() string { return e.detail }

func New(stage Stage, class Class, reason string) *Error {
	return &Error{Stage: stage, Class: class, Reason: reason}
}

func Wrap(stage Stage, class Class, reason string, cause error) *Error {
	return &Error{Stage: stage, Class: class, Reason: reason, cause: cause}
}

func (e *Error) Error() string {
	return "egregon core: " + string(e.Stage) + ": " + string(e.Class) + ": " + e.Reason
}

func (e *Error) Unwrap() error { return e.cause }

func As(err error) (*Error, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e, true
	}
	return nil, false
}
