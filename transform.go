package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/dop251/goja"
	"github.com/dop251/goja/parser"
	"github.com/influxdata/influxdb/models"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

type transform func(models.Point) (models.Point, error)

const scriptTimeout = time.Second

func loadScript(ctx context.Context, path string) (transform, func(), error) {
	if path == "" {
		return nil, func() {}, nil
	}
	b, e := os.ReadFile(path)
	if e != nil {
		return nil, nil, e
	}
	switch filepath.Ext(path) {
	case ".js":
		return javascript(ctx, string(b))
	case ".wasm":
		return wasm(ctx, b)
	}
	return nil, nil, errors.New("script must end in .js or .wasm")
}

func javascript(ctx context.Context, src string) (transform, func(), error) {
	vm := goja.New()
	vm.SetParserOptions(parser.WithDisableSourceMaps)
	vm.SetMaxCallStackSize(512)
	interrupt := func() { vm.Interrupt("script timed out or cancelled") }
	stop := context.AfterFunc(ctx, interrupt)
	timer := time.AfterFunc(scriptTimeout, interrupt)
	v, e := vm.RunString(src + "\n;transform")
	timer.Stop()
	fn, ok := goja.AssertFunction(v)
	if e != nil || !ok {
		stop()
		if e == nil {
			e = errors.New("missing transform(point)")
		}
		return nil, nil, e
	}
	return func(p models.Point) (q models.Point, err error) {
		fields, e := p.Fields()
		if e != nil {
			return nil, e
		}
		obj, tags, fs := vm.CreateObject(nil), vm.CreateObject(nil), vm.CreateObject(nil)
		for _, tag := range p.Tags() {
			tags.Set(string(tag.Key), string(tag.Value))
		}
		for k, v := range fields {
			switch n := v.(type) {
			case int64:
				v = big.NewInt(n)
			case uint64:
				v = new(big.Int).SetUint64(n)
			}
			fs.Set(k, v)
		}
		obj.Set("measurement", string(p.Name()))
		obj.Set("tags", tags)
		obj.Set("fields", fs)
		obj.Set("timestamp", big.NewInt(p.UnixNano()))
		timer := time.AfterFunc(scriptTimeout, interrupt)
		defer timer.Stop()
		val, e := fn(goja.Undefined(), obj)
		if e != nil || goja.IsNull(val) {
			return nil, e
		}
		if ex := vm.Try(func() { q, err = fromJS(val.Export(), fields) }); ex != nil {
			return nil, ex
		}
		return
	}, func() { stop() }, nil
}

func fromJS(v any, original models.Fields) (models.Point, error) {
	o, _ := v.(map[string]any)
	name, _ := o["measurement"].(string)
	ts, _ := o["timestamp"].(*big.Int)
	tags, _ := o["tags"].(map[string]any)
	fs, _ := o["fields"].(map[string]any)
	if name == "" || ts == nil || !ts.IsInt64() || tags == nil || len(fs) == 0 {
		return nil, errors.New("return null or {measurement, timestamp: BigInt, tags, fields}")
	}
	m := map[string]string{}
	for k, v := range tags {
		s, ok := v.(string)
		if k == "" || !ok || s == "" {
			return nil, errors.New("expected nonempty string tags")
		}
		m[k] = s
	}
	for k, v := range fs {
		if k == "" {
			return nil, errors.New("empty field")
		}
		switch n := v.(type) {
		case *big.Int:
			if _, unsigned := original[k].(uint64); unsigned {
				if !n.IsUint64() {
					return nil, errors.New("uint64 overflow")
				}
				fs[k] = n.Uint64()
			} else {
				if !n.IsInt64() {
					return nil, errors.New("int64 overflow")
				}
				fs[k] = n.Int64()
			}
		case int64:
			fs[k] = float64(n)
		case float64, string, bool:
		default:
			return nil, fmt.Errorf("invalid field %s", k)
		}
	}
	return models.NewPoint(name, models.NewTags(m), fs, time.Unix(0, ts.Int64()))
}

// Modules own their scratch space. transform returns offset<<32 | length, or zero to drop.
func wasm(ctx context.Context, code []byte) (transform, func(), error) {
	r := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfig().WithMemoryLimitPages(1024).WithCloseOnContextDone(true))
	closeFn := func() { r.Close(context.Background()) }
	initCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	mod, e := r.Instantiate(initCtx, code)
	if e != nil {
		closeFn()
		return nil, nil, e
	}
	mem, alloc, fn := mod.ExportedMemory("memory"), mod.ExportedFunction("alloc"), mod.ExportedFunction("transform")
	signature := func(f api.Function, result api.ValueType, args ...api.ValueType) bool {
		return f != nil && slices.Equal(f.Definition().ParamTypes(), args) && slices.Equal(f.Definition().ResultTypes(), []api.ValueType{result})
	}
	if mem == nil || !signature(alloc, api.ValueTypeI32, api.ValueTypeI32) || !signature(fn, api.ValueTypeI64, api.ValueTypeI32, api.ValueTypeI32) {
		closeFn()
		return nil, nil, errors.New("expected memory, alloc and transform exports")
	}
	var scratch []byte
	var stack [2]uint64
	return func(p models.Point) (models.Point, error) {
		call, cancel := context.WithTimeout(ctx, scriptTimeout)
		defer cancel()
		scratch = p.AppendString(scratch[:0])
		b := scratch
		stack[0] = uint64(len(b))
		if e := alloc.CallWithStack(call, stack[:1]); e != nil {
			return nil, e
		}
		if !mem.Write(uint32(stack[0]), b) {
			return nil, errors.New("invalid WASM input range")
		}
		stack[1] = uint64(len(b))
		if e := fn.CallWithStack(call, stack[:]); e != nil || stack[0] == 0 {
			return nil, e
		}
		n := uint32(stack[0])
		data, ok := mem.Read(uint32(stack[0]>>32), n)
		if !ok || n > maxLine {
			return nil, errors.New("invalid WASM output range")
		}
		if bytes.Equal(data, b) {
			return p, nil
		}
		return parseLine(data)
	}, closeFn, nil
}
