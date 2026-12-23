//go:build js && wasm

// Command wasm exposes the simulator to the demo page as window.tinydb. It
// only converts values: all behaviour lives in internal/demo and below.
package main

import (
	"encoding/json"
	"fmt"
	"syscall/js"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/demo"
)

func main() {
	d := demo.New(1)
	// Each function returns an error message, or "" if all went well.
	export := func(fn func(args []js.Value) error) js.Func {
		return js.FuncOf(func(_ js.Value, args []js.Value) (out any) {
			defer func() {
				if r := recover(); r != nil {
					out = fmt.Sprint("internal error: ", r)
				}
			}()
			if err := fn(args); err != nil {
				return err.Error()
			}
			return ""
		})
	}
	js.Global().Set("tinydb", map[string]any{
		"reset": export(func(a []js.Value) error { d = demo.New(int64(a[0].Float())); return nil }),
		"advance": export(func(a []js.Value) error {
			return d.Advance(time.Duration(a[0].Float() * float64(time.Millisecond)))
		}),
		"step":   export(func([]js.Value) error { return d.Step() }),
		"replay": export(func([]js.Value) error { d = d.Replay(); return nil }),
		"act": export(func(a []js.Value) error {
			var act demo.Action
			if err := json.Unmarshal([]byte(a[0].String()), &act); err != nil {
				return err
			}
			return d.Act(act)
		}),
		"state": js.FuncOf(func(js.Value, []js.Value) any {
			b, _ := json.Marshal(d.State())
			return string(b)
		}),
	})
	js.Global().Call("tinydbReady")
	select {}
}
