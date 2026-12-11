package jwks

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"sync/atomic"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/zefir01/ai-platform/services/egregon/core/internal/failure"
	"github.com/zefir01/ai-platform/services/egregon/core/internal/jsonstrict"
)

const MaxCacheAgeLimit = 60 * time.Second

// maxSetBytes bounds the JWKS document; real sets are a few kilobytes.
const maxSetBytes = 1 << 20

const (
	ReasonUnknownKeyID    = "unknown_key_id"
	ReasonKeysUnavailable = "keys_unavailable"
	ReasonInvalidKeySet   = "invalid_key_set"
	ReasonInapplicableKey = "inapplicable_key"
	ReasonEmptyKeyID      = "empty_key_id"
	ReasonInvalidProfile  = "invalid_jwks_profile"
)

type Profile struct {
	URL          string
	RootCAs      *x509.CertPool
	File         string
	MaxCacheAge  time.Duration
	FetchTimeout time.Duration
}

func (p Profile) Validate() error {
	if p.MaxCacheAge <= 0 || p.MaxCacheAge > MaxCacheAgeLimit {
		return invalidProfile()
	}
	switch {
	case p.URL != "" && p.File != "":
		return invalidProfile()
	case p.File != "":
		if p.RootCAs != nil || p.FetchTimeout != 0 {
			return invalidProfile()
		}
		return nil
	}
	u, err := url.Parse(p.URL)
	switch {
	case err != nil, u.Scheme != "https", u.Host == "", u.User != nil, u.Fragment != "", u.Opaque != "":
		return invalidProfile()
	case p.RootCAs == nil:
		return invalidProfile()
	case p.FetchTimeout <= 0:
		return invalidProfile()
	}
	return nil
}

func invalidProfile() error {
	return failure.New(failure.StageConfig, failure.ClassConfig, ReasonInvalidProfile)
}

// Rules is the key policy of one trust domain. A key set with a private or symmetric member is invalid as a whole; a key that is
// correct public material but unsuitable for the domain only makes that key inapplicable. There is no trying of other keys or
// algorithms: one kid, one alg, one verdict.
type Rules struct {
	Algorithms []string
	// Strict is nil for a domain that accepts whatever correct public keys its issuer publishes (the Kubernetes workload issuer).
	Strict *StrictForm
}

type StrictForm struct {
	KeyType   string
	Curve     string
	Algorithm string
	Use       string
}

func Supported(alg string) bool {
	_, ok := algorithms[alg]
	return ok
}

type algorithm struct {
	keyType string
	curve   string
}

var algorithms = map[string]algorithm{
	"RS256": {keyType: "RSA"}, "RS384": {keyType: "RSA"}, "RS512": {keyType: "RSA"},
	"PS256": {keyType: "RSA"}, "PS384": {keyType: "RSA"}, "PS512": {keyType: "RSA"},
	"ES256": {keyType: "EC", curve: "P-256"},
	"ES384": {keyType: "EC", curve: "P-384"},
	"ES512": {keyType: "EC", curve: "P-521"},
}

type Key struct {
	KeyID  string
	Public crypto.PublicKey
}

// Source resolves a kid within a trusted key set. A lookup that a fresh snapshot can answer never waits for a fetch in progress.
// Each new unknown kid still costs one HTTP request; limiting that traffic is not this package's job.
type Source struct {
	profile Profile
	rules   Rules
	now     func() time.Time
	client  *http.Client

	// gate admits one refresh at a time; it is a channel so that a waiting caller still obeys its context.
	gate chan struct{}
	snap atomic.Pointer[snapshot]
}

type snapshot struct {
	set        *keySet
	fetchedAt  time.Time
	generation uint64
}

// isFresh: a clock that went backwards makes the snapshot stale, never fresher.
func (p *snapshot) isFresh(now time.Time, maxAge time.Duration) bool {
	if p == nil {
		return false
	}
	age := now.Sub(p.fetchedAt)
	return age >= 0 && age < maxAge
}

func (p *snapshot) generationOf() uint64 {
	if p == nil {
		return 0
	}
	return p.generation
}

// New: with Profile.URL the HTTP client trusts exactly Profile.RootCAs, ignores proxy environment variables and never follows a
// redirect: a 3xx answer is a failed fetch.
func New(p Profile, rules Rules, now func() time.Time) (*Source, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if now == nil || len(rules.Algorithms) == 0 {
		return nil, invalidProfile()
	}
	for _, alg := range rules.Algorithms {
		if !Supported(alg) {
			return nil, invalidProfile()
		}
	}
	if s := rules.Strict; s != nil {
		if s.Algorithm == "" || s.Use == "" || (s.KeyType != "EC" && s.KeyType != "RSA") || (s.KeyType == "EC" && s.Curve == "") {
			return nil, invalidProfile()
		}
	}
	rules.Algorithms = append([]string(nil), rules.Algorithms...)
	source := &Source{profile: p, rules: rules, now: now, gate: make(chan struct{}, 1)}
	if p.File == "" {
		source.client = &http.Client{
			Transport: otelhttp.NewTransport(&http.Transport{
				TLSClientConfig:   &tls.Config{RootCAs: p.RootCAs, MinVersion: tls.VersionTLS12},
				ForceAttemptHTTP2: true,
			}),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return source, nil
}

// Key looks up kid for a token whose protected header alg is alg. There is no stale or empty-set fallback, and an expired token's
// exp is not a reason to drop a key: retirement is the issuer's decision.
func (s *Source) Key(ctx context.Context, kid, alg string) (Key, error) {
	if kid == "" {
		return Key{}, failure.New(failure.StageKeys, failure.ClassRejected, ReasonEmptyKeyID)
	}
	return s.resolve(ctx, s.snap.Load(), kid, alg)
}

func (s *Source) resolve(ctx context.Context, seen *snapshot, kid, alg string) (Key, error) {
	if seen.isFresh(s.now(), s.profile.MaxCacheAge) {
		if _, ok := seen.set.keys[kid]; ok {
			return s.answer(seen, kid, alg)
		}
	}
	snap, err := s.refreshed(ctx, seen.generationOf())
	if err != nil {
		return Key{}, err
	}
	return s.answer(snap, kid, alg)
}

func (s *Source) answer(snap *snapshot, kid, alg string) (Key, error) {
	e, ok := snap.set.keys[kid]
	if !ok {
		return Key{}, failure.New(failure.StageKeys, failure.ClassRejected, ReasonUnknownKeyID)
	}
	if !e.applicable(alg, s.rules) {
		return Key{}, failure.New(failure.StageKeys, failure.ClassRejected, ReasonInapplicableKey)
	}
	return Key{KeyID: kid, Public: e.public}, nil
}

func (s *Source) refreshed(ctx context.Context, observed uint64) (*snapshot, error) {
	select {
	case s.gate <- struct{}{}:
		defer func() { <-s.gate }()
	case <-ctx.Done():
		return nil, failure.Wrap(failure.StageKeys, failure.ClassUnavailable, ReasonKeysUnavailable, ctx.Err())
	}

	current := s.snap.Load()
	if current.generationOf() != observed && current.isFresh(s.now(), s.profile.MaxCacheAge) {
		return current, nil
	}
	body, err := s.obtain(ctx)
	if err != nil {
		return nil, err
	}
	set, err := parseSet(body, s.rules)
	if err != nil {
		return nil, err
	}
	next := &snapshot{set: set, fetchedAt: s.now(), generation: current.generationOf() + 1}
	s.snap.Store(next)
	return next, nil
}

func (s *Source) obtain(ctx context.Context) ([]byte, error) {
	if s.profile.File != "" {
		return s.readFile(ctx)
	}
	return s.fetch(ctx)
}

func (s *Source) readFile(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, failure.Wrap(failure.StageKeys, failure.ClassUnavailable, ReasonKeysUnavailable, err)
	}
	f, err := os.Open(s.profile.File)
	if err != nil {
		return nil, failure.Wrap(failure.StageKeys, failure.ClassUnavailable, ReasonKeysUnavailable, err)
	}
	defer f.Close()
	body, err := io.ReadAll(io.LimitReader(f, maxSetBytes+1))
	if err != nil || len(body) > maxSetBytes {
		return nil, failure.New(failure.StageKeys, failure.ClassUnavailable, ReasonKeysUnavailable)
	}
	return body, nil
}

func (s *Source) fetch(ctx context.Context) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, s.profile.FetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.profile.URL, nil)
	if err != nil {
		return nil, failure.Wrap(failure.StageKeys, failure.ClassUnavailable, ReasonKeysUnavailable, err)
	}
	req.Header.Set("Accept", "application/json, application/jwk-set+json")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, failure.Wrap(failure.StageKeys, failure.ClassUnavailable, ReasonKeysUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, failure.New(failure.StageKeys, failure.ClassUnavailable, ReasonKeysUnavailable)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSetBytes+1))
	if err != nil || len(body) > maxSetBytes {
		return nil, failure.New(failure.StageKeys, failure.ClassUnavailable, ReasonKeysUnavailable)
	}
	return body, nil
}

type keySet struct {
	keys map[string]entry
}

// entry is one key of a valid set. public is nil for a correct public key of a
// kind core cannot verify with (an unknown kty, or an EC curve JWS does not use).
type entry struct {
	kty       string
	crv       string
	alg       string
	hasAlg    bool
	use       string
	hasUse    bool
	keyOps    []string
	hasKeyOps bool
	public    crypto.PublicKey
}

var privateMembers = [...]string{"d", "p", "q", "dp", "dq", "qi", "oth", "k"}

func invalidSet() error {
	return failure.New(failure.StageKeys, failure.ClassUnavailable, ReasonInvalidKeySet)
}

func parseSet(body []byte, rules Rules) (*keySet, error) {
	top, err := jsonstrict.Object(body)
	if err != nil {
		return nil, invalidSet()
	}
	var elements []json.RawMessage
	if err := json.Unmarshal(top["keys"], &elements); err != nil || len(elements) == 0 {
		return nil, invalidSet()
	}
	set := &keySet{keys: make(map[string]entry, len(elements))}
	for _, element := range elements {
		members, err := jsonstrict.Object(element)
		if err != nil {
			return nil, invalidSet()
		}
		for _, name := range privateMembers {
			if _, present := members[name]; present {
				return nil, invalidSet()
			}
		}
		kid, ok := stringMember(members, "kid")
		if !ok || kid == "" {
			return nil, invalidSet()
		}
		if _, dup := set.keys[kid]; dup {
			return nil, invalidSet()
		}
		e, err := parseKey(members, element)
		if err != nil {
			return nil, err
		}
		if rules.Strict != nil && !e.strict(*rules.Strict) {
			return nil, invalidSet()
		}
		set.keys[kid] = e
	}
	return set, nil
}

func stringMember(members map[string]json.RawMessage, name string) (string, bool) {
	raw, ok := members[name]
	if !ok {
		return "", false
	}
	var s string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

func parseKey(members map[string]json.RawMessage, element json.RawMessage) (entry, error) {
	var e entry
	var ok bool
	if e.kty, ok = stringMember(members, "kty"); !ok {
		return entry{}, invalidSet()
	}
	for name, target := range map[string]struct {
		value *string
		has   *bool
	}{"alg": {&e.alg, &e.hasAlg}, "use": {&e.use, &e.hasUse}} {
		if _, present := members[name]; present {
			if *target.value, ok = stringMember(members, name); !ok {
				return entry{}, invalidSet()
			}
			*target.has = true
		}
	}
	if raw, present := members["key_ops"]; present {
		if err := json.Unmarshal(raw, &e.keyOps); err != nil || len(raw) == 0 || raw[0] != '[' {
			return entry{}, invalidSet()
		}
		e.hasKeyOps = true
	}

	switch e.kty {
	case "EC":
		if e.crv, ok = stringMember(members, "crv"); !ok {
			return entry{}, invalidSet()
		}
		if e.crv != "P-256" && e.crv != "P-384" && e.crv != "P-521" {
			return e, nil
		}
		pub, err := parsePublic[*ecdsa.PublicKey](element)
		if err != nil {
			return entry{}, err
		}
		e.public = pub
	case "RSA":
		pub, err := parsePublic[*rsa.PublicKey](element)
		if err != nil {
			return entry{}, err
		}
		e.public = pub
	case "oct":
		return entry{}, invalidSet()
	}
	return e, nil
}

// parsePublic uses go-jose, which also checks that an EC point is on its declared curve.
func parsePublic[K crypto.PublicKey](element json.RawMessage) (K, error) {
	var zero K
	var jwk jose.JSONWebKey
	if err := jwk.UnmarshalJSON(element); err != nil {
		return zero, invalidSet()
	}
	pub, ok := jwk.Key.(K)
	if !ok {
		return zero, invalidSet()
	}
	return pub, nil
}

func (e entry) strict(f StrictForm) bool {
	if e.kty != f.KeyType || !e.hasAlg || e.alg != f.Algorithm || !e.hasUse || e.use != f.Use {
		return false
	}
	if f.KeyType == "EC" && e.crv != f.Curve {
		return false
	}
	return !e.hasKeyOps || (len(e.keyOps) == 1 && e.keyOps[0] == "verify")
}

func (e entry) applicable(alg string, rules Rules) bool {
	want, known := algorithms[alg]
	if !known || e.public == nil || !contains(rules.Algorithms, alg) {
		return false
	}
	if e.kty != want.keyType || (want.curve != "" && e.crv != want.curve) {
		return false
	}
	if e.hasAlg && e.alg != alg {
		return false
	}
	if e.hasUse && e.use != "sig" {
		return false
	}
	return !e.hasKeyOps || contains(e.keyOps, "verify")
}

func contains(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}
