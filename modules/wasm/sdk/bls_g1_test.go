package sdk

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"

	"vsc-node/modules/common/params"
	wasm_context "vsc-node/modules/wasm/context"
)

// Known answers from the live drand Quicknet beacon, chain hash
// 52db9ba70e0cc0f6eaf7803dd07447a1f5477735fd3f661792ba94600c84e971, fetched
// from api.drand.sh on 2026-12-16. Quicknet's scheme is
// bls-unchained-g1-rfc9380: the group public key below is a 96-byte compressed
// G2 point and each round signature a 48-byte compressed G1 point.
//
// These are real signatures over a real group key, so they pin the whole
// construction at once: the DST, the round-to-message rule, which group each
// argument is read in, and the pairing's orientation. Any one of them wrong and
// no round verifies.
const quicknetPubkey = "83cf0f2896adee7eb8b5f01fcad3912212c437e0073e911fb90022d3e760183c" +
	"8c4b450b6a0a6c3ac6a5776a2d1064510d1fec758c921cc22b0e17e63aaf4bcb" +
	"5ed66304de9cf809bd274ca73bab4af5a6e9c76a4bc09e76eae8991ef5ece45a"

var quicknetRounds = []struct {
	round uint64
	sig   string
}{
	{1, "b55e7cb2d5c613ee0b2e28d6750aabbb78c39dcc96bd9d38c2c2e12198df95571de8e8e402a0cc48871c7089a2b3af4b"},
	{2, "b6b6a585449b66eb12e875b64fcbab3799861a00e4dbf092d99e969a5eac57dd3f798acf61e705fe4f093db926626807"},
	{3, "b3fab6df720b68cc47175f2c777e86d84187caab5770906f515ff1099cb01e4deaa027075d860823e49477b93c72bd64"},
	{1000, "b44679b9a59af2ec876b1a6b1ad52ea9b1615fc3982b19576350f93447cb1125e342b73a8dd2bacbe47e4b6b63ed5e39"},
	{1234567, "8068f47bd33833955d4d98d9db1974f3865da6aa9acce5200ae26f8b196f16f62d95e6393382321b2a415300ddf43503"},
	{5000000, "a597f735255263bf239b481d8065e0ef91eed416290da51e3ee6f128a9be29b4429525552c32fbbdb0dee406743a863b"},
	{20000000, "96892582a33552a7b67ba44ef09c3ccd535bbebe760c93ecf45be8958d0c0f06390c6d19d7bf492eb806af7eef6b125c"},
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad test hex: %v", err)
	}
	return b
}

// The message a drand unchained round signs is SHA-256 of the round number in
// 8 big-endian bytes. Pinned against digests computed outside this package, so
// an endianness or hash mistake cannot pass by agreeing with itself.
func TestDrandRoundMessage(t *testing.T) {
	for _, c := range []struct {
		round uint64
		want  string
	}{
		{1, "cd2662154e6d76b2b2b92e70c0cac3ccf534f9b74eb5b89819ec509083d00a50"},
		{2, "cd04a4754498e06db5a13c5f371f1f04ff6d2470f24aa9bd886540e5dce77f70"},
		{1000, "f652498d092acd949bad74e40683bf3824fb817980504a0c7e6722cfc5a9c0a3"},
		{5000000, "a944c631bf5ec94a11363615c3db2dcef9f87d161b50ad75295a459632ac271a"},
	} {
		if got := hex.EncodeToString(DrandRoundMessage(c.round)); got != c.want {
			t.Errorf("round %d message = %s, want %s", c.round, got, c.want)
		}
	}
}

func TestBlsVerifyG1_QuicknetKnownAnswers(t *testing.T) {
	pk := mustHex(t, quicknetPubkey)
	for _, c := range quicknetRounds {
		ok, err := BlsVerifyG1(pk, DrandRoundMessage(c.round), mustHex(t, c.sig))
		if err != nil {
			t.Fatalf("round %d: unexpected error: %v", c.round, err)
		}
		if !ok {
			t.Errorf("round %d: did not verify", c.round)
		}
	}
}

// A signature is bound to its round: the round-1 signature must not verify as
// any other round. This is the property a randomness consumer depends on, and
// the one a missing or constant message would break while the happy path still
// passed.
func TestBlsVerifyG1_WrongRound(t *testing.T) {
	pk := mustHex(t, quicknetPubkey)
	sig := mustHex(t, quicknetRounds[0].sig)
	for _, round := range []uint64{0, 2, 3, 1000, 1 << 40} {
		ok, err := BlsVerifyG1(pk, DrandRoundMessage(round), sig)
		if err != nil {
			t.Fatalf("round %d: unexpected error: %v", round, err)
		}
		if ok {
			t.Errorf("round 1 signature verified as round %d", round)
		}
	}
}

// Every round's signature verifies only for its own round, across the set.
func TestBlsVerifyG1_SignaturesDoNotCrossRounds(t *testing.T) {
	pk := mustHex(t, quicknetPubkey)
	for i, a := range quicknetRounds {
		for j, b := range quicknetRounds {
			if i == j {
				continue
			}
			ok, err := BlsVerifyG1(pk, DrandRoundMessage(a.round), mustHex(t, b.sig))
			if err != nil {
				t.Fatalf("round %d sig against round %d: unexpected error: %v", b.round, a.round, err)
			}
			if ok {
				t.Errorf("round %d signature verified as round %d", b.round, a.round)
			}
		}
	}
}

// A mutated signature must never verify. A flipped bit usually leaves the
// 48 bytes off-curve or outside the subgroup, which is an error rather than
// "false"; either is a refusal, and the test accepts both but never a pass.
func TestBlsVerifyG1_MutatedSignature(t *testing.T) {
	pk := mustHex(t, quicknetPubkey)
	for _, bit := range []uint{0, 1, 7, 100, 200, 383} {
		sig := mustHex(t, quicknetRounds[0].sig)
		sig[bit/8] ^= 1 << (bit % 8)
		ok, _ := BlsVerifyG1(pk, DrandRoundMessage(1), sig)
		if ok {
			t.Errorf("signature with bit %d flipped verified", bit)
		}
	}
}

// A mutated public key must never verify the untouched signature.
func TestBlsVerifyG1_MutatedPubkey(t *testing.T) {
	sig := mustHex(t, quicknetRounds[0].sig)
	for _, bit := range []uint{0, 1, 9, 300, 700, 767} {
		pk := mustHex(t, quicknetPubkey)
		pk[bit/8] ^= 1 << (bit % 8)
		ok, _ := BlsVerifyG1(pk, DrandRoundMessage(1), sig)
		if ok {
			t.Errorf("pubkey with bit %d flipped verified", bit)
		}
	}
}

// The two groups are not interchangeable. Handing the G2 key where the G1
// signature belongs (and the reverse) must be refused on length alone, so a
// caller cannot stumble into verifying under the other arrangement — which is
// the scheme crypto.bls_verify on feat/dash-is-login implements.
func TestBlsVerifyG1_SwappedGroups(t *testing.T) {
	pk := mustHex(t, quicknetPubkey)
	sig := mustHex(t, quicknetRounds[0].sig)
	if _, err := BlsVerifyG1(sig, DrandRoundMessage(1), pk); err == nil {
		t.Error("swapped pubkey/signature was accepted")
	}
	if _, err := BlsVerifyG1(pk, DrandRoundMessage(1), pk); err == nil {
		t.Error("a G2 point as the signature was accepted")
	}
	if _, err := BlsVerifyG1(sig, DrandRoundMessage(1), sig); err == nil {
		t.Error("a G1 point as the pubkey was accepted")
	}
}

// The identity point verifies against every key in the naive pairing check
// (e(0, pk) == e(0, g2) for all pk), so both arguments must refuse it.
func TestBlsVerifyG1_IdentityPoint(t *testing.T) {
	g1Inf := make([]byte, 48)
	g1Inf[0] = 0xc0 // compression + infinity flags, body all zero
	g2Inf := make([]byte, 96)
	g2Inf[0] = 0xc0

	pk := mustHex(t, quicknetPubkey)
	sig := mustHex(t, quicknetRounds[0].sig)

	if _, err := BlsVerifyG1(pk, DrandRoundMessage(1), g1Inf); err == nil {
		t.Error("identity signature was accepted")
	}
	if _, err := BlsVerifyG1(g2Inf, DrandRoundMessage(1), sig); err == nil {
		t.Error("identity pubkey was accepted")
	}
	if _, err := BlsVerifyG1(g2Inf, DrandRoundMessage(1), g1Inf); err == nil {
		t.Error("identity pubkey with identity signature was accepted")
	}
}

// Non-canonical encodings are refused rather than normalised: the compression
// flag must be set, the infinity flag must come with an all-zero body, and a
// field element at or above the modulus is not a point.
func TestBlsVerifyG1_NonCanonicalEncoding(t *testing.T) {
	pk := mustHex(t, quicknetPubkey)
	sig := mustHex(t, quicknetRounds[0].sig)
	msg := DrandRoundMessage(1)

	t.Run("compression flag clear", func(t *testing.T) {
		bad := append([]byte(nil), sig...)
		bad[0] &^= 1 << 7
		if _, err := BlsVerifyG1(pk, msg, bad); err == nil {
			t.Error("accepted an uncompressed-flagged G1 point")
		}
	})
	t.Run("infinity flag with nonzero body", func(t *testing.T) {
		bad := make([]byte, 48)
		bad[0] = 0xc0
		bad[47] = 1
		if _, err := BlsVerifyG1(pk, msg, bad); err == nil {
			t.Error("accepted an infinity flag over a nonzero body")
		}
	})
	t.Run("field element above the modulus", func(t *testing.T) {
		bad := make([]byte, 48)
		for i := range bad {
			bad[i] = 0xff
		}
		bad[0] = 0x9f // compression set, infinity clear, x = 2^381-ish > p
		if _, err := BlsVerifyG1(pk, msg, bad); err == nil {
			t.Error("accepted a field element at or above the modulus")
		}
	})
	t.Run("all zero bytes", func(t *testing.T) {
		if _, err := BlsVerifyG1(make([]byte, 96), msg, make([]byte, 48)); err == nil {
			t.Error("accepted all-zero points")
		}
	})
}

func TestBlsVerifyG1_WrongLengths(t *testing.T) {
	pk := mustHex(t, quicknetPubkey)
	sig := mustHex(t, quicknetRounds[0].sig)
	msg := DrandRoundMessage(1)

	for _, n := range []int{0, 1, 47, 49, 96} {
		if _, err := BlsVerifyG1(pk, msg, make([]byte, n)); err == nil {
			t.Errorf("accepted a %d-byte signature", n)
		}
	}
	for _, n := range []int{0, 1, 48, 95, 97, 192} {
		if _, err := BlsVerifyG1(make([]byte, n), msg, sig); err == nil {
			t.Errorf("accepted a %d-byte pubkey", n)
		}
	}
}

// An empty message is a message: it must be verifiable (and not panic), it just
// does not match this signature.
func TestBlsVerifyG1_EmptyMessage(t *testing.T) {
	pk := mustHex(t, quicknetPubkey)
	sig := mustHex(t, quicknetRounds[0].sig)
	ok, err := BlsVerifyG1(pk, nil, sig)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("the round-1 signature verified over an empty message")
	}
}

// ---------------------------------------------------------------------------
// the host call
// ---------------------------------------------------------------------------

// blsGateCtx is an execution context that answers only the BLS gate, the way
// sp1GateCtx answers only the SP1 pricing gate.
type blsGateCtx struct {
	wasm_context.ExecContextValue
	on bool
}

func (c blsGateCtx) BlsVerifyG1Active() bool { return c.on }

func blsCtx(on bool) context.Context {
	return context.WithValue(context.Background(), wasm_context.WasmExecCtxKey,
		wasm_context.ExecContextValue(blsGateCtx{on: on}))
}

func blsHostFn(t *testing.T) func(context.Context, any, any, any) SdkResult {
	t.Helper()
	fn, ok := SdkNamespaces["crypto"]["bls_verify_g1"].(func(context.Context, any, any, any) SdkResult)
	if !ok {
		t.Fatal("crypto.bls_verify_g1 is not registered with three arguments")
	}
	return fn
}

func TestBlsHostCall_ReturnsTrueAndFalse(t *testing.T) {
	fn := blsHostFn(t)
	ctx := blsCtx(true)

	res := fn(ctx, quicknetPubkey, hex.EncodeToString(DrandRoundMessage(1)), quicknetRounds[0].sig)
	if res.IsErr() {
		t.Fatalf("valid beacon errored: %v", res.UnwrapErr())
	}
	if got := res.Unwrap().Result; got != "true" {
		t.Errorf("valid beacon returned %q, want \"true\"", got)
	}

	res = fn(ctx, quicknetPubkey, hex.EncodeToString(DrandRoundMessage(2)), quicknetRounds[0].sig)
	if res.IsErr() {
		t.Fatalf("wrong round errored instead of returning false: %v", res.UnwrapErr())
	}
	if got := res.Unwrap().Result; got != "false" {
		t.Errorf("wrong round returned %q, want \"false\"", got)
	}
}

// Malformed input is an error; a signature that simply does not match is
// "false". Mixing the two would let a contract treat a bad encoding as a
// failed check.
func TestBlsHostCall_MalformedInputErrors(t *testing.T) {
	fn := blsHostFn(t)
	ctx := blsCtx(true)
	msg := hex.EncodeToString(DrandRoundMessage(1))

	for name, args := range map[string][3]string{
		"pubkey not hex": {"zz", msg, quicknetRounds[0].sig},
		"msg not hex":    {quicknetPubkey, "zz", quicknetRounds[0].sig},
		"sig not hex":    {quicknetPubkey, msg, "zz"},
		"short pubkey":   {quicknetPubkey[:100], msg, quicknetRounds[0].sig},
		"short sig":      {quicknetPubkey, msg, quicknetRounds[0].sig[:40]},
		"swapped groups": {quicknetRounds[0].sig, msg, quicknetPubkey},
	} {
		if res := fn(ctx, args[0], args[1], args[2]); !res.IsErr() {
			t.Errorf("%s: returned %q, want an error", name, res.Unwrap().Result)
		}
	}
}

// Gas: the measured base plus a per-byte term, so a long message cannot buy
// hash-to-curve work for the price of a short one (audit M23).
func TestBlsHostCall_Gas(t *testing.T) {
	fn := blsHostFn(t)
	ctx := blsCtx(true)
	msg32 := hex.EncodeToString(DrandRoundMessage(1))

	res := fn(ctx, quicknetPubkey, msg32, quicknetRounds[0].sig)
	if res.IsErr() {
		t.Fatalf("unexpected error: %v", res.UnwrapErr())
	}
	want := uint(blsVerifyG1BaseGas + 32*blsG1GasPerMsgByte)
	if got := res.Unwrap().Gas; got != want {
		t.Fatalf("32-byte message gas = %d, want %d", got, want)
	}

	// The base alone must be the price of the pairing work, anchored to the
	// SP1 verify already on this surface: the same measured time, the same RC.
	if blsVerifyG1BaseGas != sp1VerifyBaseGas {
		t.Errorf("base gas %d is not the measured SP1 anchor %d", blsVerifyG1BaseGas, sp1VerifyBaseGas)
	}
	if blsVerifyG1BaseGas != params.CYCLE_GAS_PER_RC*200 {
		t.Errorf("base gas %d is not 200 RC", blsVerifyG1BaseGas)
	}

	// A longer message costs strictly more, and a failing verify is charged
	// the same as a passing one.
	long := strings.Repeat("ab", 4096) // 4 KiB
	res = fn(ctx, quicknetPubkey, long, quicknetRounds[0].sig)
	if res.IsErr() {
		t.Fatalf("unexpected error: %v", res.UnwrapErr())
	}
	if got, want := res.Unwrap().Gas, uint(blsVerifyG1BaseGas+4096*blsG1GasPerMsgByte); got != want {
		t.Fatalf("4 KiB message gas = %d, want %d", got, want)
	}
	if res.Unwrap().Result != "false" {
		t.Fatal("the 4 KiB message should not have verified")
	}
}
