package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/influxdata/influxdb/models"
	"influxtailor/config"
)

const fluxFixture = `#datatype,string,long,dateTime:RFC3339,unsignedLong,string,string,string
#group,false,false,false,false,true,true,true
#default,_result,,,,,,A
,result,table,_time,_value,_measurement,_field,room
,,0,2024-03-09T16:00:00.000000001Z,18446744073709551615,power,count,

#datatype,string,long,string,string,string,dateTime:RFC3339
#group,false,false,true,true,false,false
#default,_result,,,,,
,result,table,_measurement,_field,_value,_time
,,1,power,label,"a,b",2024-03-09T16:00:00.000000002Z
`

func TestNativeBucketTransfer(t *testing.T) {
	t.Setenv("IT_SOURCE", "read-token")
	t.Setenv("IT_TARGET", "write-token")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Query().Get("org") != "a & b" {
			t.Errorf("bad request %s", r.URL)
		}
		switch r.URL.Path {
		case "/proxy/api/v2/query":
			var request struct {
				Query string `json:"query"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
			}
			if r.Header.Get("Authorization") != "Token read-token" || !strings.Contains(request.Query, `from(bucket: "src\"\${x}")`) || !strings.Contains(request.Query, "2024-03-09T16:00:00.000000001Z") {
				t.Errorf("bad query: %s", request.Query)
			}
			fmt.Fprint(w, fluxFixture)
		case "/proxy/api/v2/write":
			if r.Header.Get("Authorization") != "Token write-token" || r.URL.Query().Get("bucket") != "dst+1" || r.URL.Query().Get("precision") != "ns" {
				t.Error("bad write parameters")
			}
			b, err := io.ReadAll(r.Body)
			if err != nil || string(b) != "power,room=A count=18446744073709551615u 1710000000000000001\npower label=\"a,b\" 1710000000000000002\n" {
				t.Errorf("unexpected body %s: %v", b, err)
			}
			w.WriteHeader(204)
		default:
			t.Errorf("unexpected endpoint %s", r.URL)
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	a := time.Unix(0, 1710000000000000001)
	c := config.Config{BatchSize: 2, Source: &config.InfluxDB2{URL: srv.URL + "/proxy/", Org: "a & b", Bucket: `src"${x}`, TokenEnv: "IT_SOURCE"}, Target: &config.InfluxDB2{URL: srv.URL + "/proxy", Org: "a & b", Bucket: "dst+1", TokenEnv: "IT_TARGET"}, Start: &a, End: new(a.Add(time.Second))}
	s, err := run(t.Context(), c, false)
	must(t, err)
	if s.accepted != 2 {
		t.Fatal(s)
	}
	c.Target = c.Source
	if c.Validate() == nil {
		t.Fatal("allowed self-write")
	}
	c.Target = nil
	c.OutputPath = "out.lp"
	c.Start = nil
	if c.Validate() == nil {
		t.Fatal("allowed unbounded query")
	}
}
func TestFluxStreamFailure(t *testing.T) {
	for _, body := range []string{fluxFixture + "\n#datatype,string,string\n,error,reference\n,boom,1\n", "#datatype,string\n", "<html>error</html>", strings.Replace(fluxFixture, "unsignedLong", "other", 1)} {
		if err := readFlux(strings.NewReader(body), func(models.Point) error { return nil }); err == nil {
			t.Fatal("invalid stream accepted")
		}
	}
}
