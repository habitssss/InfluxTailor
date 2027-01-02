package main

import (
	"encoding/hex"
	"testing"

	"github.com/golang/snappy"
	"influxtailor/config"
)

func TestPromWire(t *testing.T) {
	// The uppercase label sorts before __name__. -1ns floors to -1ms,
	// encoded as a signed int64 varint, not zigzag. Both samples share a series.
	payload, err := encodeProm(config.Destination{AllowPrecisionLoss: true}, []byte("m,z=y,Z=x f=1i -1\nm,Z=x,z=y f=2u 1999999\n"))
	if err != nil {
		t.Fatal(err)
	}
	wire, err := snappy.Decode(nil, payload)
	if err != nil {
		t.Fatal(err)
	}
	const want = "0a44" +
		"0a060a015a120178" +
		"0a0f0a085f5f6e616d655f5f12036d5f66" +
		"0a060a017a120179" +
		"121409000000000000f03f10ffffffffffffffffff01" +
		"120b0900000000000000401001"
	if got := hex.EncodeToString(wire); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestPromReject(t *testing.T) {
	for _, line := range []string{
		"m f=1", "m f=1 1", "m f=true 0", `m f="abc" 0`,
		"m f=9007199254740992u 0", "m f=-9007199254740992i 0", "m f=9007199254740992i 0",
		"9m f=1 0", "m f.g=1 0", "m,a-b=x f=1 0", "m,__name__=x f=1 0", "m,__tmp=x f=1 0", "m,t=\xff f=1 0",
		"m f=1 1000000\nm f=2 0", "m f=1 0\nm f=2 0", "a_b c=1 0\na b_c=2 1000000",
	} {
		if data, err := encodeProm(config.Destination{}, []byte(line+"\n")); err == nil || data != nil {
			t.Errorf("accepted %q", line)
		}
	}
	if _, err := encodeProm(config.Destination{}, []byte("m,t=雪 a=9007199254740991u,b=-9007199254740991i,c=-2.5 0\n")); err != nil {
		t.Fatal(err)
	}
}
