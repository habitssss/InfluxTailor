package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
)

// Destination selects a line protocol write API. URL is a server or proxy base.
type Destination struct {
	AllowPrecisionLoss bool   `yaml:"allow_precision_loss,omitempty"`
	Type               string `yaml:"type"`
	URL                string `yaml:"url"`
	Database           string `yaml:"database,omitempty"`
	AuthorizationEnv   string `yaml:"authorization_env,omitempty"`
}

// Resolve returns a write URL and the entire Authorization header value.
func (d Destination) Resolve() (endpoint, authorization string, err error) {
	u, e := url.Parse(d.URL)
	if e != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(d.URL, "?#") || (u.Scheme != "http" && u.Scheme != "https") {
		return "", "", errors.New("expected HTTP(S) base URL without credentials, query or fragment")
	}
	authorization = os.Getenv(d.AuthorizationEnv)
	if d.AuthorizationEnv != "" && (strings.TrimSpace(authorization) == "" || strings.ContainsAny(authorization, "\r\n")) {
		return "", "", errors.New("authorization_env must name a nonempty single-line environment variable")
	}
	base := strings.TrimRight(d.URL, "/")
	db := url.QueryEscape(d.Database)
	switch d.Type {
	case "influxdb1", "influxdb3", "greptimedb", "tdengine", "cnosdb":
		if d.AllowPrecisionLoss {
			return "", "", fmt.Errorf("%s does not use allow_precision_loss", d.Type)
		}
		if (d.Type == "tdengine" || d.Type == "cnosdb") && d.AuthorizationEnv == "" {
			return "", "", fmt.Errorf("%s requires authorization_env", d.Type)
		}
		if strings.TrimSpace(d.Database) == "" || strings.ContainsAny(d.Database, "\r\n") {
			return "", "", fmt.Errorf("%s requires database", d.Type)
		}
		switch d.Type {
		case "influxdb1":
			endpoint = base + "/write?db=" + db + "&precision=ns"
		case "influxdb3":
			endpoint = base + "/api/v3/write_lp?db=" + db + "&precision=nanosecond&accept_partial=false"
		case "tdengine":
			endpoint = base + "/influxdb/v1/write?db=" + db + "&precision=ns"
		case "cnosdb":
			endpoint = base + "/api/v1/write?db=" + db + "&precision=ns"
		case "greptimedb":
			endpoint = base + "/v1/influxdb/write?db=" + db + "&precision=ns"
		}
	case "questdb", "victoriametrics":
		if d.Database != "" {
			return "", "", fmt.Errorf("%s does not use database", d.Type)
		}
		endpoint = base + "/write?precision=ns"
	default:
		return "", "", fmt.Errorf("unsupported destination type %q", d.Type)
	}
	return endpoint, authorization, nil
}
