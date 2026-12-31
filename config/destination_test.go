package config

import "testing"

func TestPresets(t *testing.T) {
	t.Setenv("IT_PRESET", "Token testing")
	for typ, path := range map[string]string{
		"influxdb1":  "/write?db=safe%26db&precision=ns",
		"influxdb3":  "/api/v3/write_lp?db=safe%26db&precision=nanosecond&accept_partial=false",
		"greptimedb": "/v1/influxdb/write?db=safe%26db&precision=ns",
		"questdb":    "/write?precision=ns", "victoriametrics": "/write?precision=ns",
	} {
		d := Destination{URL: "https://example.com/base/", Type: typ, AuthorizationEnv: "IT_PRESET"}
		if typ != "questdb" && typ != "victoriametrics" {
			d.Database = "safe&db"
		}
		url, header, err := d.Resolve()
		if err != nil || url != "https://example.com/base"+path || header != "Token testing" {
			t.Fatal(typ, url, err)
		}
		if d.Database == "" {
			d.Database = "test"
		} else {
			d.Database = ""
		}
		if _, _, err := d.Resolve(); err == nil {
			t.Error("wrong database setting accepted", typ)
		}
	}
	for _, url := range []string{"", "https://", "ftp://example.com", "http://u:p@example.com", "https://example.com?x=y", "https://example.com#fragment"} {
		if _, _, err := (Destination{Type: "questdb", URL: url}).Resolve(); err == nil {
			t.Error("accepted invalid base URL", url)
		}
	}
	for _, auth := range []string{"", " ", "a\nb"} {
		t.Setenv("IT_PRESET", auth)
		if _, _, err := (Destination{Type: "questdb", URL: "https://example.com", AuthorizationEnv: "IT_PRESET"}).Resolve(); err == nil {
			t.Error("invalid authorization accepted")
		}
	}
}

func TestSourceAndSinkConflicts(t *testing.T) {
	d := Destination{Type: "questdb", URL: "http://localhost:9000"}
	c := Config{DataPaths: []string{"x.lp", "y.lp"}, ReadWorkers: 8, WriteWorkers: 8, Destination: &d, BatchSize: 1}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.DataPath = "x" },
		func(c *Config) { c.Source = &InfluxDB2{} },
		func(c *Config) { c.DataPaths = []string{"-"} },
		func(c *Config) { c.DataPaths = []string{""} },
		func(c *Config) { c.DataPaths = nil; c.DataPath = "-" },
		func(c *Config) { c.ReadWorkers = -1 },
		func(c *Config) { c.ReadWorkers = 9 },
		func(c *Config) { c.WriteWorkers = -1 },
		func(c *Config) { c.WriteWorkers = 9 },
		func(c *Config) { c.OutputPath = "out" },
		func(c *Config) { c.OutputPath = "out"; c.Destination = nil },
		func(c *Config) { c.HTTPURL = "http://example.com" },
		func(c *Config) { c.AuthEnv = "TOP_LEVEL" },
		func(c *Config) { c.Target = &InfluxDB2{} },
		func(c *Config) { c.BatchSize = 0 },
	} {
		x := c
		change(&x)
		if x.Validate() == nil {
			t.Errorf("invalid settings accepted: %+v", x)
		}
	}
}

func TestRecoverySettings(t *testing.T) {
	base := Config{DataPath: "x.lp", HTTPURL: "http://localhost", BatchSize: 5000, CheckpointPath: "x.json", Adaptive: true, MaxRetries: 3}
	if err := base.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.MaxRetries = -1 },
		func(c *Config) { c.MaxRetries = 11 },
		func(c *Config) { c.DataPath = "-" },
		func(c *Config) { c.Script = "script.js" },
		func(c *Config) { c.CheckpointPath = "x.lp" },
		func(c *Config) { c.OutputPath = "out.lp"; c.HTTPURL = "" },
	} {
		c := base
		change(&c)
		if c.Validate() == nil {
			t.Fatal(c)
		}
	}
}
