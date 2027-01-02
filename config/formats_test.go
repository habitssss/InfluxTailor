package config

import "testing"

func TestNewFormatOptions(t *testing.T) {
	t.Setenv("IT_PG_DSN", "postgres://localhost/db")
	t.Setenv("IT_AUTH", "Basic test")
	for _, name := range []string{"timescaledb", "clickhouse", "parquet", "iotdb", "prometheus"} {
		if _, err := LoadConfig("../examples/targets/" + name + ".yml"); err != nil {
			t.Fatal(name, err)
		}
	}
	for _, d := range []Destination{
		{Type: "clickhouse", Database: "x", Table: "x; DROP TABLE x"},
		{Type: "clickhouse", Database: "bad`db", Table: "ok"},
		{Type: "timescaledb", DSNEnv: "IT_PG_DSN", Table: "abc"},
		{Type: "iotdb", Database: "root.a.*", AuthorizationEnv: "IT_AUTH"},
		{Type: "iotdb", Database: "root.test"},
		{Type: "prometheus", Database: "no"},
		{Type: "prometheus", Table: "a"},
	} {
		d.URL = "https://example.com"
		if _, _, err := d.Resolve(); err == nil {
			t.Fatal(d)
		}
	}
	for _, name := range []string{"timescaledb", "prometheus", "iotdb"} {
		c, err := LoadConfig("../examples/targets/" + name + ".yml")
		if err != nil {
			t.Fatal(err)
		}
		c.Compress = true
		if c.Validate() == nil {
			t.Fatal(name, "accepted gzip")
		}
		c.Compress = false
		c.WriteWorkers = 2
		if name != "iotdb" && c.Validate() == nil {
			t.Fatal(name, "accepted parallel writes")
		}
	}
}
