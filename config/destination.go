package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
)

var sqlName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)
var treeRoot = regexp.MustCompile(`^root(\.[A-Za-z_][A-Za-z0-9_]*)+$`)

// Destination selects a database write API. URL is a server or proxy base.
type Destination struct {
	Table              string `yaml:"table,omitempty" json:",omitempty"`
	DSNEnv             string `yaml:"dsn_env,omitempty" json:",omitempty"`
	AllowPrecisionLoss bool   `yaml:"allow_precision_loss,omitempty"`
	Type               string `yaml:"type"`
	URL                string `yaml:"url"`
	Database           string `yaml:"database,omitempty"`
	AuthorizationEnv   string `yaml:"authorization_env,omitempty"`
}

// Resolve returns a write URL and the entire Authorization header value.
func (d Destination) Resolve() (endpoint, authorization string, err error) {
	if d.Type == "timescaledb" {
		if d.URL != "" || d.Database != "" || d.AuthorizationEnv != "" || d.AllowPrecisionLoss || !sqlName.MatchString(d.Table) || strings.TrimSpace(os.Getenv(d.DSNEnv)) == "" {
			return "", "", errors.New("timescaledb requires table and populated dsn_env only")
		}
		return "", "", nil
	}
	if d.DSNEnv != "" || d.Table != "" && d.Type != "clickhouse" {
		return "", "", errors.New("unexpected dsn_env or table")
	}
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
	case "clickhouse":
		if !sqlName.MatchString(d.Database) || !sqlName.MatchString(d.Table) || d.AllowPrecisionLoss {
			return "", "", errors.New("clickhouse requires simple database and table identifiers without precision loss")
		}
		query := "INSERT INTO `" + d.Database + "`.`" + d.Table + "` (time_ns,measurement,tags_json,field_key,field_type,float_value,int_value,uint_value,bool_value,string_value) FORMAT JSONEachRow"
		endpoint = base + "/?" + url.Values{"query": {query}, "wait_end_of_query": {"1"}}.Encode()
	case "prometheus":
		if d.Database != "" {
			return "", "", errors.New("prometheus does not use database")
		}
		endpoint = base + "/api/v1/write"
	case "iotdb":
		if !treeRoot.MatchString(d.Database) || d.AuthorizationEnv == "" {
			return "", "", errors.New("iotdb requires database (root.name) and authorization_env")
		}
		endpoint = base + "/rest/v2/insertRecords"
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
