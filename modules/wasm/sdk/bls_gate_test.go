package sdk

import (
	"context"
	"testing"

	wasm_context "vsc-node/modules/wasm/context"
)

// The gate on crypto.bls_verify_g1 is not a pricing or validation switch: it
// decides whether the name EXISTS for an execution. These tests pin the two
// ways a contract can reach a host function, because a name that resolves on
// one node and not another is the divergence the gate exists to prevent.

func TestFuncAvailable_UngatedNamesAlwaysResolve(t *testing.T) {
	// Nothing that shipped before 0.21.0 depends on a gate, including on a
	// context that carries no execution context at all.
	for _, name := range []string{
		"crypto.keccak256", "crypto.ecrecover", "crypto.rlp_decode",
		"crypto.sp1_verify_groth16", "system.call", "db.set_object",
	} {
		if !FuncAvailable(name, context.Background()) {
			t.Errorf("%s should always be available", name)
		}
		if !FuncAvailable(name, blsCtx(false)) {
			t.Errorf("%s should not depend on the BLS gate", name)
		}
	}
}

func TestFuncAvailable_BlsFollowsTheGate(t *testing.T) {
	const name = "crypto.bls_verify_g1"
	if FuncAvailable(name, blsCtx(false)) {
		t.Error("gate off: bls_verify_g1 is available")
	}
	if !FuncAvailable(name, blsCtx(true)) {
		t.Error("gate on: bls_verify_g1 is not available")
	}
	// Fails closed: an execution that cannot say which consensus version it
	// runs at gets the old surface, the one every node agrees on.
	if FuncAvailable(name, context.Background()) {
		t.Error("no execution context: bls_verify_g1 is available")
	}
}

// system.call resolves names through the same table as the import list, so it
// is a second way into a gated function. Below the line it must answer exactly
// what an older binary answers for a name it has never heard of — not a
// different error, and certainly not a verification.
func TestSystemCall_BlsHiddenBelowTheGate(t *testing.T) {
	fn := SdkNamespaces["system"]["call"].(func(context.Context, any, any) SdkResult)
	const args = `{"arg0":"00"}`

	unknown := fn(blsCtx(false), "crypto.no_such_function", args)
	if !unknown.IsErr() {
		t.Fatal("an unknown name did not error")
	}
	wantErr := unknown.UnwrapErr().Error()

	gatedOff := fn(blsCtx(false), "crypto.bls_verify_g1", args)
	if !gatedOff.IsErr() {
		t.Fatal("gate off: bls_verify_g1 resolved through system.call")
	}
	if got := gatedOff.UnwrapErr().Error(); got != wantErr {
		t.Fatalf("gate off: system.call answered %q, want the unknown-name answer %q", got, wantErr)
	}

	// Without an execution context it is hidden too, for the same reason.
	noCtx := fn(context.Background(), "crypto.bls_verify_g1", args)
	if !noCtx.IsErr() || noCtx.UnwrapErr().Error() != wantErr {
		t.Fatalf("no execution context: system.call answered %v, want the unknown-name answer", noCtx)
	}

	// Above the line the dispatcher does reach it, and refuses it for its
	// arity instead (system.call only dispatches one-argument functions). A
	// DIFFERENT error from the unknown-name one is the point: it proves the
	// lookup now finds the function, which is what makes hiding it below the
	// line necessary.
	gatedOn := fn(blsCtx(true), "crypto.bls_verify_g1", args)
	if !gatedOn.IsErr() {
		t.Fatal("gate on: a three-argument function dispatched through system.call")
	}
	if got := gatedOn.UnwrapErr().Error(); got == wantErr {
		t.Fatal("gate on: system.call still answers as if the name does not exist")
	}
}

// Every gated name must name a function that actually exists, or the gate is
// guarding nothing and the real function is ungated.
func TestGatedSdkFuncsAllExist(t *testing.T) {
	for name := range gatedSdkFuncs {
		if _, ok := Resolve(name); !ok {
			t.Errorf("gated name %q resolves to no host function", name)
		}
	}
}

// Resolve itself is the raw table lookup and is deliberately NOT gated: it is
// what the gate consults a name against. Anything that reaches a host function
// through Resolve must apply FuncAvailable itself, which is what this test
// records for the next person to add a dispatch path.
func TestResolveIsUngatedByDesign(t *testing.T) {
	if _, ok := Resolve("crypto.bls_verify_g1"); !ok {
		t.Fatal("Resolve should see every registered function, gated or not")
	}
}

var _ = wasm_context.WasmExecCtxKey
