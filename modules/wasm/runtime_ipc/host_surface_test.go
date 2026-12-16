package wasm_runtime

import (
	"context"
	"testing"

	wasm_context "vsc-node/modules/wasm/context"
	sdkTypes "vsc-node/modules/wasm/sdk/types"
)

// A new host function changes what a contract module can link against, and
// WasmEdge resolves imports at instantiation: a module importing a name the
// table lacks does not get an error, it fails to load. An upgraded node that
// simply had one extra function would therefore RUN a contract its
// not-yet-upgraded peers REFUSE, and the two would write different outputs for
// the same block. hostSurface is what keeps the table at the consensus version
// the chain is actually on, so these tests pin it.

type surfaceCtx struct {
	wasm_context.ExecContextValue
	bls bool
}

func (c surfaceCtx) BlsVerifyG1Active() bool { return c.bls }

func surfaceWith(bls bool) context.Context {
	return context.WithValue(context.Background(), wasm_context.WasmExecCtxKey,
		wasm_context.ExecContextValue(surfaceCtx{bls: bls}))
}

func names(ts []sdkTypes.SdkType) map[string]bool {
	out := make(map[string]bool, len(ts))
	for _, t := range ts {
		out[t.Name] = true
	}
	return out
}

func TestHostSurface_BlsOnlyAboveTheGate(t *testing.T) {
	off := names(hostSurface(surfaceWith(false)))
	on := names(hostSurface(surfaceWith(true)))

	if off["crypto.bls_verify_g1"] {
		t.Error("below 0.21.0 the import table offers crypto.bls_verify_g1")
	}
	if !on["crypto.bls_verify_g1"] {
		t.Error("above 0.21.0 the import table is missing crypto.bls_verify_g1")
	}

	// The gate must move that one name and nothing else: a filter that dropped
	// or added anything more would change how every older contract links.
	if len(on) != len(off)+1 {
		t.Fatalf("surface sizes: gate on %d, gate off %d, want exactly one more", len(on), len(off))
	}
	for name := range on {
		if name == "crypto.bls_verify_g1" {
			continue
		}
		if !off[name] {
			t.Errorf("%q appears only above the gate", name)
		}
	}
}

// The surface below the gate must be the whole generated table less the gated
// name, so nothing that shipped earlier is withheld by accident.
func TestHostSurface_BelowGateIsThePreviousRelease(t *testing.T) {
	off := hostSurface(surfaceWith(false))
	if got, want := len(off), len(sdkTypes.SdkTypes)-1; got != want {
		t.Fatalf("surface below the gate has %d functions, want %d (every generated one but the gated)", got, want)
	}
	for _, f := range off {
		if f.Name == "crypto.bls_verify_g1" {
			t.Fatal("the gated function is in the surface below the gate")
		}
	}
}

// Fails closed: an execution that carries no context cannot say which version
// it runs at, so it gets the surface every node agrees on.
func TestHostSurface_NoExecContextGivesTheOldSurface(t *testing.T) {
	bare := names(hostSurface(context.Background()))
	if bare["crypto.bls_verify_g1"] {
		t.Error("a context without an execution context offers crypto.bls_verify_g1")
	}
	if len(bare) != len(sdkTypes.SdkTypes)-1 {
		t.Errorf("bare surface has %d functions, want %d", len(bare), len(sdkTypes.SdkTypes)-1)
	}
}

// Every entry keeps its generated signature: the filter copies, it does not
// rebuild.
func TestHostSurface_KeepsGeneratedTypes(t *testing.T) {
	byName := map[string]sdkTypes.SdkType{}
	for _, f := range sdkTypes.SdkTypes {
		byName[f.Name] = f
	}
	for _, f := range hostSurface(surfaceWith(true)) {
		want, ok := byName[f.Name]
		if !ok {
			t.Fatalf("%q is not a generated host function", f.Name)
		}
		if len(f.Type.Parameters) != len(want.Type.Parameters) || len(f.Type.Result) != len(want.Type.Result) {
			t.Errorf("%q signature changed in the filter", f.Name)
		}
	}
}
