// lpgen emits deterministic synthetic metrics for streaming tests, never production data.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"strconv"
)

func main() {
	rows := flag.Int64("rows", 100000, "points to emit")
	series := flag.Int64("series", 10000, "distinct device IDs")
	start := flag.Int64("start-ms", 1710000000000, "first sample time, Unix milliseconds")
	flag.Parse()
	if *rows < 1 || *series < 1 || *series > 1000000000 || *start < 1 || *start > 9223372036854 || (*rows-1) / *series > 9223372036854-*start {
		fmt.Fprintln(os.Stderr, "invalid rows, series or timestamp range")
		os.Exit(2)
	}
	w := bufio.NewWriterSize(os.Stdout, 256<<10)
	var count int64
	for i := int64(0); i < *rows; i++ {
		line := w.AvailableBuffer()
		line = append(line, "telemetry,device=sensor-"...)
		line = strconv.AppendInt(line, i%*series, 10)
		line = append(line, ",plant=simulation,rack=r"...)
		line = strconv.AppendInt(line, i%*series%64, 10)
		line = append(line, ",zone=test value="...)
		line = strconv.AppendInt(line, (i*7919)%10000, 10)
		line = append(line, ",voltage="...)
		line = strconv.AppendInt(line, 215+i%21, 10)
		line = append(line, ",load="...)
		line = strconv.AppendInt(line, i%101, 10)
		line = append(line, ' ')
		line = strconv.AppendInt(line, (*start + i / *series)*1000000, 10)
		line = append(line, '\n')
		n, err := w.Write(line)
		if err != nil {
			panic(err)
		}
		count += int64(n)
	}
	if err := w.Flush(); err != nil {
		panic(err)
	}
	fmt.Fprintf(os.Stderr, "synthetic rows=%d series=%d bytes=%d\n", *rows, min(*rows, *series), count)
}
