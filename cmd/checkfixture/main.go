// checkfixture validates the complete, unordered single-field TSM export of an lpgen fixture.
package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func number(s string) int64 {
	n, e := strconv.ParseInt(s, 10, 64)
	if e != nil {
		panic(e)
	}
	return n
}
func main() {
	rows := number(os.Args[1])
	if rows < 1 || rows > 30000000 {
		panic("invalid size")
	}
	seen := make([]byte, rows)
	var count int64
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		l := sc.Text()
		key, rest, _ := strings.Cut(l, " ")
		pair, stamp, _ := strings.Cut(rest, " ")
		field, value, _ := strings.Cut(pair, "=")
		id, tags, _ := strings.Cut(strings.TrimPrefix(key, "telemetry,device=sensor-"), ",")
		dev := number(id)
		ns := number(stamp)
		i := (ns/1000000-1710000000000)*10000 + dev
		if !strings.HasPrefix(key, "telemetry,device=sensor-") || dev < 0 || dev >= 10000 || ns%1000000 != 0 || i < 0 || i >= rows || tags != "plant=simulation,rack=r"+strconv.FormatInt(dev%64, 10)+",zone=test" {
			panic(l)
		}
		var mask byte
		var want int64
		switch field {
		case "value":
			mask, want = 1, i*7919%10000
		case "load":
			mask, want = 2, i%101
		case "voltage":
			mask, want = 4, 215+i%21
		default:
			panic(l)
		}
		if seen[i]&mask != 0 || number(value) != want {
			panic(l)
		}
		seen[i] |= mask
		count++
	}
	if sc.Err() != nil {
		panic(sc.Err())
	}
	if count != rows*3 {
		panic(fmt.Sprintf("got %d of %d", count, rows*3))
	}
	fmt.Printf("PASS: %d unique verified fields\n", count)
}
