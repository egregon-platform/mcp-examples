package main

import (
	"fmt"
	"net"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	envUpstreamURL            = "MONGODB_MCP_UPSTREAM_URL"
	envSeedHosts              = "MONGODB_SEED_HOSTS"
	envAuthSource             = "MONGODB_AUTH_SOURCE"
	envReplicaSet             = "MONGODB_REPLICA_SET"
	envTLSCAFile              = "MONGODB_TLS_CA_FILE"
	envServerSelectionTimeout = "MONGODB_SERVER_SELECTION_TIMEOUT"
)

// profile is the target, authentication source and TLS of every MongoDB connection the Pod makes. TLS with the
// verification of the server certificate and of its host name is always on; there is no switch for anything weaker.
type profile struct {
	upstreamURL string
	seedHosts   []string
	authSource  string
	replicaSet  string
	// tlsCAFile is a path in the file system of the upstream container, which dials MongoDB. Empty: the system roots.
	tlsCAFile              string
	serverSelectionTimeout time.Duration
}

var hostPattern = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$`)

func profileFromEnvironment(lookup func(string) (string, bool)) (profile, error) {
	required := func(name string) (string, error) {
		value, ok := lookup(name)
		if !ok || strings.TrimSpace(value) == "" {
			return "", fmt.Errorf("%s is required", name)
		}
		return value, nil
	}
	var p profile

	raw, err := required(envUpstreamURL)
	if err != nil {
		return profile{}, err
	}
	if p.upstreamURL, err = loopbackURL(envUpstreamURL, raw); err != nil {
		return profile{}, err
	}

	raw, err = required(envSeedHosts)
	if err != nil {
		return profile{}, err
	}
	for entry := range strings.SplitSeq(raw, ",") {
		host, err := seedHost(strings.TrimSpace(entry))
		if err != nil {
			return profile{}, fmt.Errorf("%s: %w", envSeedHosts, err)
		}
		p.seedHosts = append(p.seedHosts, host)
	}

	if p.authSource, err = required(envAuthSource); err != nil {
		return profile{}, err
	}
	if value, ok := lookup(envReplicaSet); ok {
		if strings.TrimSpace(value) == "" {
			return profile{}, fmt.Errorf("%s is set but empty", envReplicaSet)
		}
		p.replicaSet = value
	}
	if value, ok := lookup(envTLSCAFile); ok {
		if !path.IsAbs(value) {
			return profile{}, fmt.Errorf("%s must be an absolute path", envTLSCAFile)
		}
		p.tlsCAFile = value
	}

	raw, err = required(envServerSelectionTimeout)
	if err != nil {
		return profile{}, err
	}
	if p.serverSelectionTimeout, err = time.ParseDuration(raw); err != nil || p.serverSelectionTimeout < time.Millisecond {
		return profile{}, fmt.Errorf("%s must be a positive duration such as 10s", envServerSelectionTimeout)
	}
	return p, nil
}

// loopbackURL accepts only an http URL of this Pod's own loopback address: the MongoDB MCP server of the Pod is
// never reached over the network.
func loopbackURL(name, raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("%s must be an absolute http URL with a host and no userinfo, query or fragment", name)
	}
	host := u.Hostname()
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return "", fmt.Errorf("%s must address the loopback interface of the Pod", name)
	}
	return raw, nil
}

func seedHost(entry string) (string, error) {
	host, port, err := net.SplitHostPort(entry)
	if err != nil {
		return "", fmt.Errorf("%q is not host:port", entry)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("%q has no valid port", entry)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.To4() == nil {
			return "[" + host + "]:" + port, nil
		}
		return host + ":" + port, nil
	}
	if !hostPattern.MatchString(host) {
		return "", fmt.Errorf("%q has no valid host name", entry)
	}
	return host + ":" + port, nil
}

// connectionString is the URI the hidden connect of a session uses: the profile and the login of the selected Secret,
// nothing else. Every variable component is percent-encoded, so a username or password cannot add a host, an option
// or any other part of the URI.
func (p profile) connectionString(username, password string) string {
	var b strings.Builder
	b.WriteString("mongodb://")
	b.WriteString(percentEncode(username))
	b.WriteByte(':')
	b.WriteString(percentEncode(password))
	b.WriteByte('@')
	b.WriteString(strings.Join(p.seedHosts, ","))
	b.WriteString("/?authSource=")
	b.WriteString(percentEncode(p.authSource))
	b.WriteString("&tls=true")
	if p.tlsCAFile != "" {
		b.WriteString("&tlsCAFile=")
		b.WriteString(percentEncode(p.tlsCAFile))
	}
	if p.replicaSet != "" {
		b.WriteString("&replicaSet=")
		b.WriteString(percentEncode(p.replicaSet))
	}
	b.WriteString("&serverSelectionTimeoutMS=")
	b.WriteString(strconv.FormatInt(p.serverSelectionTimeout.Milliseconds(), 10))
	return b.String()
}

func percentEncode(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&15])
	}
	return b.String()
}
