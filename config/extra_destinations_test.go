package config

import (
	"strings"
	"testing"
)

func TestExtraDestinations(t *testing.T) {
	const auth = "Basic cm9vdDo="
	t.Setenv("IT_EXTRA_AUTH", auth)
	for typ, path := range map[string]string{"tdengine": "/influxdb/v1/write", "cnosdb": "/api/v1/write"} {
		t.Run(typ, func(t *testing.T) {
			d := Destination{Type: typ, URL: "https://host/proxy/", Database: "a&b", AuthorizationEnv: "IT_EXTRA_AUTH"}

			endpoint, header, err := d.Resolve()
			if err != nil || header != auth || endpoint != "https://host/proxy"+path+"?db=a%26b&precision=ns" {
				t.Fatalf("endpoint=%q err=%v", endpoint, err)
			}
			for _, db := range []string{"", " ", "test\n"} {
				d.Database = db
				if _, _, err := d.Resolve(); err == nil {
					t.Fatalf("accepted database %q", db)
				}
			}
			d.Database, d.AuthorizationEnv = "test", ""
			if _, _, err := d.Resolve(); err == nil {
				t.Fatal("accepted missing authorization_env")
			}
		})
	}
	d := Destination{Type: "unknown", URL: "https://host"}
	if _, _, err := d.Resolve(); err == nil || !strings.Contains(err.Error(), "unsupported") {
		t.Fatalf("expected unsupported destination error, got %v", err)
	}
}
