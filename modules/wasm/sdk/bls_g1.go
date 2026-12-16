package sdk

// crypto.bls_verify_g1 — BLS12-381 signature verification in the
// "minimal-signature-size" arrangement: the signature is a G1 point, the public
// key a G2 point. This is the scheme drand's Quicknet beacon signs with,
// bls-unchained-g1-rfc9380, so a contract can check a randomness beacon (or any
// other G1-signature attestation) on the host instead of carrying a pairing
// implementation inside its own wasm.
//
// It is deliberately NOT the same function as the crypto.bls_verify on
// feat/dash-is-login, which is the other arrangement (48-byte G1 pubkey,
// 96-byte G2 signature, POP domain). The two cannot be merged behind one name:
// the group each argument lives in is part of the scheme, and a function that
// guessed from the byte length would let a caller verify under a domain it did
// not intend.

import (
	"crypto/sha256"
	"errors"
	"fmt"

	bls12381 "github.com/kilic/bls12-381"
)

// blsG1DST is the RFC 9380 ciphersuite drand Quicknet signs under:
// BLS12-381 G1, SHA-256, SSWU, random-oracle encoding, NUL (no
// proof-of-possession) domain.
//
// FIXED ON PURPOSE — it is not a parameter. A caller-supplied DST would let a
// contract be handed a signature valid under some other domain (another
// protocol's, or a proof-of-possession suite) together with the DST that makes
// it verify, which is a cross-protocol forgery against the contract. A contract
// that needs a different suite needs a different host function, reviewed on its
// own terms.
const blsG1DST = "BLS_SIG_BLS12381G1_XMD:SHA-256_SSWU_RO_NUL_"

// Sizes of the compressed encodings this function accepts. A G1 point is one
// field element (48 bytes) with the sign and infinity flags in its top bits; a
// G2 point is two (96 bytes).
const (
	blsG1CompressedLen = 48
	blsG2CompressedLen = 96
)

var (
	errBlsPubkeyLen = fmt.Errorf("pubkey must be %d bytes hex (compressed G2)", blsG2CompressedLen)
	errBlsSigLen    = fmt.Errorf("sig must be %d bytes hex (compressed G1)", blsG1CompressedLen)
	errBlsIdentity  = errors.New("identity point is not a valid pubkey or signature")
)

// BlsVerifyG1 reports whether sig is a valid signature on msg under pubkey, in
// the bls-unchained-g1-rfc9380 scheme. A well-formed signature that does not
// match is (false, nil); an error means the input could not be read as points
// at all, which the host call reports as an SDK error rather than "false".
//
// Both encodings are rejected unless they are canonical and in the prime-order
// subgroup. kilic's FromCompressed enforces both: it requires the compression
// flag, requires an all-zero body when the infinity flag is set, rejects a
// field element that is not a canonical little-endian-free big-endian
// representation below the modulus (fromBytes), solves the curve equation so an
// off-curve x cannot be passed, and calls InCorrectSubgroup. The identity point
// passes all of that, so it is rejected here: e(0, pk) == e(0, g2) holds for
// every key, so an identity signature would otherwise verify against anything.
func BlsVerifyG1(pubkey, msg, sig []byte) (bool, error) {
	if len(pubkey) != blsG2CompressedLen {
		return false, errBlsPubkeyLen
	}
	if len(sig) != blsG1CompressedLen {
		return false, errBlsSigLen
	}
	g1, g2 := bls12381.NewG1(), bls12381.NewG2()

	pk, err := g2.FromCompressed(pubkey)
	if err != nil {
		return false, fmt.Errorf("pubkey: %w", err)
	}
	if g2.IsZero(pk) {
		return false, errBlsIdentity
	}
	sigPoint, err := g1.FromCompressed(sig)
	if err != nil {
		return false, fmt.Errorf("sig: %w", err)
	}
	if g1.IsZero(sigPoint) {
		return false, errBlsIdentity
	}

	hashed, err := g1.HashToCurve(msg, []byte(blsG1DST))
	if err != nil {
		return false, fmt.Errorf("hash to curve: %w", err)
	}

	// e(H(msg), pubkey) == e(sig, g2) rearranged to a single product that is
	// 1 exactly when the signature is valid, which is what Engine.Check tests.
	eng := bls12381.NewEngine()
	eng.AddPair(hashed, pk)
	eng.AddPairInv(sigPoint, g2.One())
	return eng.Check(), nil
}

// DrandRoundMessage is the message a drand *unchained* beacon signs for a
// round: SHA-256 of the round number as 8 big-endian bytes. Chained schemes
// sign the previous signature too; Quicknet does not, which is what lets a
// contract check any round in isolation.
//
// Exported so a contract-side test and the node agree on the one construction;
// the host function itself takes the message already built, because a contract
// may want to verify something other than a beacon.
func DrandRoundMessage(round uint64) []byte {
	var b [8]byte
	for i := 0; i < 8; i++ {
		b[7-i] = byte(round >> (8 * i))
	}
	h := sha256.Sum256(b[:])
	return h[:]
}
