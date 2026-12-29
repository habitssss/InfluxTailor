package config

import (
	"path/filepath"
	"testing"
)

func TestSaveLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "job.yml")
	if _, err := LoadConfig(path); err == nil {
		t.Fatal("missing config accepted")
	}
	c := Config{DataPath: "data", OutputPath: "out.lp.gz", Compress: true}
	if err := SaveConfig(&c, path); err != nil {
		t.Fatal(err)
	}
	if err := SaveConfig(&c, path); err == nil {
		t.Fatal("overwrote config")
	}
	got, err := LoadConfig(path)
	if err != nil || got.OutputPath != c.OutputPath || !got.Compress || got.BatchSize != 5000 {
		t.Fatal(got, err)
	}
}
func TestInvalidSettings(t *testing.T) {
	t.Setenv("TEST_EMPTY_AUTH", "")
	for _, c := range []Config{
		{OutputPath: "x"}, {DataPath: "x", HTTPURL: "file:///tmp"}, {DataPath: "x", HTTPURL: "https://example.org"}, {DataPath: "x", HTTPURL: "https://example.org", BatchSize: 1, AuthEnv: "TEST_EMPTY_AUTH"}, {DataPath: "x", OutputPath: "out.gz"}, {DataPath: "x", OutputPath: "out", AuthEnv: "TOKEN"}, {DataPath: "x", OutputPath: "out", AddTags: map[string]string{"a": ""}},
	} {
		if c.Validate() == nil {
			t.Errorf("invalid config accepted: %+v", c)
		}
	}
}

func TestBucketOptions(t *testing.T) {
	t.Setenv("INFLUX_READ_TOKEN", "abc")
	t.Setenv("INFLUX_WRITE_TOKEN", "def")
	c, err := LoadConfig("../examples/influxdb2.yml")
	if err != nil {
		t.Fatal(err)
	}
	if c.Target.Authorization() != "Token def" || c.Source.Endpoint(false) != "http://127.0.0.1:8086/api/v2/query?org=lab" || c.Target.Endpoint(true) != "http://127.0.0.1:8086/api/v2/write?bucket=dst&org=lab&precision=ns" {
		t.Fatal("invalid v2 endpoints")
	}
	for _, change := range []func(*Config){
		func(x *Config) { x.Target = x.Source }, func(x *Config) { x.DataPath = "a.lp" }, func(x *Config) { x.HTTPURL = "https://example.org" }, func(x *Config) { x.End = nil }, func(x *Config) { x.Target.Org = "" }, func(x *Config) { x.Source.URL = "file:///" }, func(x *Config) { x.Target.TokenEnv = "" },
	} {
		x := *c
		x.Source, x.Target = new(*c.Source), new(*c.Target)
		change(&x)
		if x.Validate() == nil {
			t.Fatal("bad combination accepted")
		}
	}
}
