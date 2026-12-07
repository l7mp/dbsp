// Command dbsp-go runs a micro-benchmark script on the dbsp JavaScript
// runtime with a native Go Endpoints controller attached to the runtime's
// pub/sub bus. The script is the one the circuit realizations run on: in
// the go modes it compiles no circuit, and the controller
// of this program takes the circuit's place on the same topics.
//
// Usage:
//
//	dbsp-go <script.js> --mode=<go|go-watch|go-typed|go-typed-watch> [script arguments]
package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"

	dbspjs "github.com/l7mp/dbsp/js"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: %s <script.js> --mode=<go|go-watch|go-typed|go-typed-watch> [script arguments]", os.Args[0])
	}
	// The script's own mode argument selects the variant of the controller.
	var mode string
	for _, arg := range os.Args[2:] {
		if m, ok := strings.CutPrefix(arg, "--mode="); ok {
			mode = m
		}
	}
	if !slices.Contains([]string{"go", "go-watch", "go-typed", "go-typed-watch"}, mode) {
		return fmt.Errorf("mode must be go, go-watch, go-typed or go-typed-watch")
	}
	watch, typed := strings.HasSuffix(mode, "-watch"), strings.HasPrefix(mode, "go-typed")

	vm, err := dbspjs.NewVMWithOptions(dbspjs.Options{})
	if err != nil {
		return err
	}
	defer vm.Close()

	// The controller subscribes on creation, before the script publishes
	// anything: the bus retains nothing.
	ctrl, err := NewController(vm.Runtime(), watch, typed)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		if err := ctrl.Start(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "controller:", err)
		}
	}()

	if err := vm.SetProcessArgv(os.Args); err != nil {
		return fmt.Errorf("set process argv: %w", err)
	}
	return vm.RunFile(os.Args[1])
}
