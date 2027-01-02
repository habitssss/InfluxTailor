package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/golang/snappy"
	"github.com/parquet-go/parquet-go"
	"influxtailor/config"
)

func TestTypedParquet(t *testing.T) {
	for _, compressed := range []bool{true, false} {
		d := t.TempDir()
		c := config.Config{DataPath: save(t, d+"/in.lp", `m,room=A\ B f=0,b=false,i=-9223372036854775808i,s="",u=18446744073709551615u 1710000000000000001`), OutputPath: d + "/out.parquet", Compress: compressed, AddTags: map[string]string{"site": "上海"}}
		_, err := run(t.Context(), c, true)
		must(t, err)
		if _, err = os.Stat(c.OutputPath); !os.IsNotExist(err) {
			t.Fatal(err)
		}
		_, err = run(t.Context(), c, false)
		must(t, err)
		rows, err := parquet.ReadFile[fieldRow](c.OutputPath)
		must(t, err)
		if len(rows) != 5 {
			t.Fatal(len(rows))
		}
		for _, r := range rows {
			if r.Time != 1710000000000000001 || r.Tags != `{"room":"A B","site":"上海"}` || r.Measurement != "m" {
				t.Fatal(r)
			}
		}
		if *rows[0].Float != 0 || *rows[1].Bool || *rows[2].Int != math.MinInt64 || *rows[3].String != "" || *rows[4].Uint != math.MaxUint64 || rows[0].Int != nil || rows[4].Float != nil {
			t.Fatal(rows)
		}
		before := read(t, c.OutputPath)
		c.Overwrite = true
		save(t, c.DataPath, "m x=1 1\nbroken\n")
		if _, e := run(t.Context(), c, false); e == nil || read(t, c.OutputPath) != before {
			t.Fatal("failed job replaced parquet")
		}
		if fi, _ := filepath.Glob(d + "/.influxtailor-*"); len(fi) > 0 {
			t.Fatal(fi)
		}
		c.Measurements = []string{"other"}
		save(t, c.DataPath, "m x=1 1\n")
		_, err = run(t.Context(), c, false)
		must(t, err)
		empty, err := parquet.ReadFile[fieldRow](c.OutputPath)
		must(t, err)
		if len(empty) != 0 {
			t.Fatal(empty)
		}
	}
}

func TestEncodedHTTP(t *testing.T) {
	for _, kind := range []string{"clickhouse", "prometheus", "iotdb"} {
		t.Run(kind, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("Authorization") != "Basic abc" {
					t.Error("missing header")
				}
				b, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				switch kind {
				case "clickhouse":
					if !strings.HasPrefix(r.URL.Query().Get("query"), "INSERT INTO `demo`.`points` ") || r.URL.Query().Get("wait_end_of_query") != "1" {
						t.Error(r.URL)
					}
					gz, e := gzip.NewReader(bytes.NewReader(b))
					if e != nil {
						t.Error(e)
						return
					}
					defer gz.Close()
					var f fieldRow
					if e = json.NewDecoder(gz).Decode(&f); e != nil || f.Tags != "{}" || f.Key != "x" || f.Int == nil || *f.Int != 2 {
						t.Error(e, f)
					}
				case "prometheus":
					if r.URL.Path != "/api/v1/write" || r.Header.Get("Content-Encoding") != "snappy" || r.Header.Get("X-Prometheus-Remote-Write-Version") != "0.1.0" {
						t.Error("wrong remote write headers")
					}
					raw, e := snappy.Decode(nil, b)
					if e != nil || !bytes.Contains(raw, []byte("m_x")) {
						t.Error(e, raw)
					}
				case "iotdb":
					if r.URL.Path != "/rest/v2/insertRecords" || !json.Valid(b) {
						t.Error("bad REST request")
					}
					io.WriteString(w, `{"code":200}`)
				}
			}))
			defer srv.Close()
			t.Setenv("AUTH_TEST", "Basic abc")
			dest := &config.Destination{Type: kind, URL: srv.URL, AuthorizationEnv: "AUTH_TEST"}
			if kind == "iotdb" {
				dest.Database = "root.demo"
			}
			if kind == "clickhouse" {
				dest.Database = "demo"
				dest.Table = "points"
			}
			c := config.Config{DataPath: save(t, t.TempDir()+"/in.lp", "m x=2i 1000000\n"), Destination: dest, BatchSize: 2, Compress: kind == "clickhouse"}
			s, e := run(t.Context(), c, true)
			must(t, e)
			if calls.Load() != 0 || s.accepted != 0 {
				t.Fatal("dry-run sent data")
			}
			s, e = run(t.Context(), c, false)
			must(t, e)
			if calls.Load() != 1 || s.accepted != 1 {
				t.Fatal(s)
			}
		})
	}
}
func TestInBandErrors(t *testing.T) {
	t.Setenv("AUTH_TEST", "Basic test")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, `{"code":507}`) }))
	defer srv.Close()
	for _, dest := range []*config.Destination{{Type: "clickhouse", Database: "demo", Table: "points"}, {Type: "iotdb", Database: "root.demo", AuthorizationEnv: "AUTH_TEST"}} {
		dest.URL = srv.URL
		c := config.Config{DataPath: save(t, t.TempDir()+"/in.lp", "m x=1 1000000\n"), Destination: dest, BatchSize: 1}
		s, err := run(t.Context(), c, false)
		if err == nil || s.accepted != 0 {
			t.Fatal(s, err)
		}
	}
}
func TestPGDry(t *testing.T) {
	t.Setenv("TEST_PG_DSN", "postgres://test:secret@127.0.0.1:1/db?sslmode=disable")
	c := config.Config{DataPath: "examples/sample.lp", BatchSize: 2, Destination: &config.Destination{Type: "timescaledb", Table: "points", DSNEnv: "TEST_PG_DSN"}}
	s, e := run(t.Context(), c, true)
	must(t, e)
	if s.copied != 0 || s.prepared != 3 {
		t.Fatal(s)
	}
	t.Setenv("TEST_PG_DSN", "postgres://bad:secret@localhost:notaport/db")
	_, e = run(t.Context(), c, true)
	if e == nil || strings.Contains(e.Error(), "secret") {
		t.Fatal("unsafe or missing DSN error")
	}
}
