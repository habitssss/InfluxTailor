package config

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// InfluxDB2 identifies a single bucket. Tokens are never stored in YAML.
type InfluxDB2 struct {
	URL      string `yaml:"url"`
	Org      string `yaml:"org"`
	Bucket   string `yaml:"bucket"`
	TokenEnv string `yaml:"token_env"`
}

func (db InfluxDB2) Validate() error {
	u, err := url.Parse(db.URL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
		return errors.New("expected HTTP(S) base URL without credentials or query")
	}
	if strings.TrimSpace(db.Org) == "" || strings.TrimSpace(db.Bucket) == "" || strings.ContainsAny(db.Bucket, "\r\n") {
		return errors.New("org and bucket are required")
	}
	if db.TokenEnv == "" || strings.TrimSpace(os.Getenv(db.TokenEnv)) == "" {
		return errors.New("token_env must name a nonempty environment variable")
	}
	return nil
}
func (db InfluxDB2) Endpoint(write bool) string {
	q := url.Values{"org": {db.Org}}
	path := "query"
	if write {
		q.Set("bucket", db.Bucket)
		q.Set("precision", "ns")
		path = "write"
	}
	return strings.TrimRight(db.URL, "/") + "/api/v2/" + path + "?" + q.Encode()
}
func (db InfluxDB2) Authorization() string {
	return "Token " + strings.TrimSpace(os.Getenv(db.TokenEnv))
}

type Config struct {
	CheckpointPath string            `yaml:"checkpoint_path,omitempty"`
	MaxRetries     int               `yaml:"max_retries,omitempty"`
	Adaptive       bool              `yaml:"adaptive,omitempty"`
	Destination    *Destination      `yaml:"destination,omitempty"`
	DataPaths      []string          `yaml:"data_paths,omitempty"`
	ReadWorkers    int               `yaml:"read_workers,omitempty"`
	WriteWorkers   int               `yaml:"write_workers,omitempty"`
	Source         *InfluxDB2        `yaml:"influxdb2_source,omitempty"`
	Target         *InfluxDB2        `yaml:"influxdb2_target,omitempty"`
	DataPath       string            `yaml:"data_path,omitempty"`
	OutputPath     string            `yaml:"output_path,omitempty"`
	Overwrite      bool              `yaml:"overwrite,omitempty"`
	Compress       bool              `yaml:"compress"`
	HTTPURL        string            `yaml:"http_url,omitempty"`
	AuthEnv        string            `yaml:"authorization_env,omitempty"`
	BatchSize      int               `yaml:"batch_size,omitempty"`
	Measurements   []string          `yaml:"measurements,omitempty"`
	Start          *time.Time        `yaml:"start,omitempty"`
	End            *time.Time        `yaml:"end,omitempty"`
	AddTags        map[string]string `yaml:"add_tags,omitempty"`
	Script         string            `yaml:"script,omitempty"`
}

func LoadConfig(path string) (*Config, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	c := &Config{BatchSize: 5000}
	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	if e = d.Decode(c); e != nil {
		return nil, e
	}
	if d.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected one YAML document")
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	if (c.DataPath != "" && len(c.DataPaths) > 0) || ((c.DataPath != "" || len(c.DataPaths) > 0) == (c.Source != nil)) {
		return errors.New("choose exactly one of data_path, data_paths or influxdb2_source")
	}
	if c.MaxRetries < 0 || c.MaxRetries > 10 {
		return errors.New("max_retries must be 0..10")
	}
	if c.OutputPath != "" && (c.CheckpointPath != "" || c.MaxRetries != 0 || c.Adaptive) {
		return errors.New("checkpoint_path, adaptive and max_retries require HTTP output")
	}
	if c.CheckpointPath != "" && (c.Source != nil || c.DataPath == "-" || c.Script != "" || !strings.HasSuffix(c.CheckpointPath, ".json")) {
		return errors.New("checkpoint_path must end in .json and requires immutable files without scripts")
	}
	if c.ReadWorkers < 0 || c.ReadWorkers > 8 || c.ReadWorkers > 1 && (c.Source != nil || c.DataPath == "-") {
		return errors.New("read_workers must be 0..8; concurrent reads require files")
	}
	for _, p := range c.DataPaths {
		if p == "" || p == "-" {
			return errors.New("data_paths requires nonempty file or directory paths")
		}
	}
	if c.WriteWorkers < 0 || c.WriteWorkers > 8 || c.WriteWorkers > 1 && c.OutputPath != "" {
		return errors.New("write_workers must be 0..8; concurrent writes require HTTP")
	}
	if c.Source != nil {
		if e := c.Source.Validate(); e != nil {
			return fmt.Errorf("influxdb2_source: %w", e)
		}
		if c.Start == nil || c.End == nil {
			return errors.New("influxdb2_source requires start and end")
		}
	}
	if c.Destination != nil {
		if c.Target != nil || c.HTTPURL != "" || c.OutputPath != "" || c.AuthEnv != "" {
			return errors.New("destination conflicts with other output settings")
		}
		switch c.Destination.Type {
		case "prometheus", "iotdb", "timescaledb":
			if c.Compress {
				return fmt.Errorf("%s does not support compress: true", c.Destination.Type)
			}
			if c.Destination.Type != "iotdb" && c.WriteWorkers > 1 {
				return fmt.Errorf("%s requires serial writes", c.Destination.Type)
			}
			if c.Destination.Type == "timescaledb" && (c.MaxRetries != 0 || c.Adaptive) {
				return errors.New("timescaledb COPY does not support HTTP retries or adaptive mode")
			}
		}
		if _, _, err := c.Destination.Resolve(); err != nil {
			return fmt.Errorf("destination: %w", err)
		}
	} else if c.Target != nil {
		if c.HTTPURL != "" || c.OutputPath != "" || c.AuthEnv != "" {
			return errors.New("influxdb2_target conflicts with other output settings")
		}
		if e := c.Target.Validate(); e != nil {
			return fmt.Errorf("influxdb2_target: %w", e)
		}
		if c.Source != nil && c.Source.Endpoint(true) == c.Target.Endpoint(true) {
			return errors.New("source and target bucket must differ")
		}
	} else if (c.HTTPURL == "") == (c.OutputPath == "") {
		return errors.New("choose exactly one of output_path, http_url, destination or influxdb2_target")
	}
	if (c.HTTPURL != "" || c.Target != nil || c.Destination != nil) && c.BatchSize < 1 {
		return errors.New("batch_size must be positive")
	}
	if c.Start != nil && c.End != nil && !c.Start.Before(*c.End) {
		return errors.New("start must precede end")
	}
	for k, v := range c.AddTags {
		if k == "" || v == "" || strings.ContainsAny(k+v, "\r\n") {
			return errors.New("invalid tag")
		}
	}
	if strings.HasSuffix(c.OutputPath, ".parquet.gz") {
		return errors.New("use .parquet with internal compression")
	}
	if strings.HasSuffix(c.OutputPath, ".gz") && !c.Compress {
		return errors.New(".gz requires compress: true")
	}
	if c.HTTPURL != "" {
		u, e := url.Parse(c.HTTPURL)
		if e != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
			return errors.New("invalid HTTP target")
		}
		if c.AuthEnv != "" && strings.TrimSpace(os.Getenv(c.AuthEnv)) == "" {
			return fmt.Errorf("missing authorization variable %s", c.AuthEnv)
		}
	} else if c.AuthEnv != "" {
		return errors.New("authorization_env requires http_url")
	}
	return nil
}

func SaveConfig(c *Config, path string) error {
	b, e := yaml.Marshal(c)
	if e != nil {
		return e
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	return errors.Join(err, f.Close())
}
