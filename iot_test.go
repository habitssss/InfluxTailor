package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"influxtailor/config"
)

func TestIoTRecords(t *testing.T) {
	d := config.Destination{Database: "root.demo", AllowPrecisionLoss: true}
	body, err := encodeIoT(d, []byte("m,z=B,a=A i=9007199254740993i,d=3.25,b=true,s=\"abc\" -1\nm,a=A,z=B i=1i 2000000\n"))
	if err != nil {
		t.Fatal(err)
	}
	var got iotRecords
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&got); err != nil {
		t.Fatal(err)
	}
	device := "root.demo.m_6d_t_61_41_t_7a_42"
	want := iotRecords{
		Devices: []string{device, device}, Timestamps: []int64{-1, 2},
		Measurements: [][]string{{"f_69", "f_64", "f_62", "f_73"}, {"f_69"}},
		Types:        [][]string{{"INT64", "DOUBLE", "BOOLEAN", "TEXT"}, {"INT64"}},
		Values:       [][]any{{json.Number("9007199254740993"), json.Number("3.25"), true, "abc"}, {json.Number("1")}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected payload: %s", body)
	}
}

func TestIoTGuards(t *testing.T) {
	for _, line := range []string{"", "m x=1 1", "m x=2u 0", "m x=1,x=2 0", "m x=\"\xff\" 0", "m x=1 0\nm x=1i 1000000", "m x=1"} {
		if _, err := encodeIoT(config.Destination{Database: "root.demo"}, []byte(line)); err == nil {
			t.Errorf("accepted %q", line)
		}
	}
}

func TestIoTStatus(t *testing.T) {
	for _, body := range []string{"", `{}`, `null`, `{"code":507,"message":"bad"}`, `{"code":"200"}`, `{"code":200} junk`} {
		if checkIoT([]byte(body)) == nil {
			t.Errorf("accepted %q", body)
		}
	}
	if err := checkIoT([]byte(`{"code":200,"message":"SUCCESS_STATUS"}`)); err != nil {
		t.Fatal(err)
	}
}
