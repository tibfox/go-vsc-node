package sdk

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"vsc-node/lib/dids"
	"vsc-node/modules/common/params"
	"vsc-node/modules/db/vsc/contracts"
	tss_db "vsc-node/modules/db/vsc/tss"
	wasm_context "vsc-node/modules/wasm/context"

	wasm_types "vsc-node/modules/wasm/types"

	ethCrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"

	"github.com/JustinKnueppel/go-result"
)

type SdkResultStruct = wasm_types.WasmResultStruct
type SdkResult = result.Result[SdkResultStruct]

var (
	ErrInvalidArgument = result.Err[SdkResultStruct](
		errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid argument")),
	)
	ErrUnimplemented = result.Err[SdkResultStruct](
		errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("unimplemented")),
	)
)

type sdkFunc any

// sdkNamespacesRef is set by init() so that system.call can look up functions
// without creating an initialization cycle (SdkNamespaces → Resolve → SdkNamespaces).
var sdkNamespacesRef *map[string]map[string]sdkFunc

// onMainnet is set once at startup via Init and controls which Bitcoin address
// prefix is valid in verify_address.
var onMainnet bool

// Init configures network-dependent SDK behaviour. Call this once at startup,
// before any contract execution, passing sysConfig.OnMainnet().
func Init(mainnet bool) {
	onMainnet = mainnet
}

func init() {
	sdkNamespacesRef = &SdkNamespaces
}

// Resolve looks up an SDK function by its full "namespace.method" name.
func Resolve(name string) (sdkFunc, bool) {
	ns, method, ok := strings.Cut(name, ".")
	if !ok {
		return nil, false
	}
	methods, ok := SdkNamespaces[ns]
	if !ok {
		return nil, false
	}
	fn, ok := methods[method]
	return fn, ok
}

// SdkNamespaces groups SDK functions by namespace. The full import name seen by
// contracts is "namespace.method", e.g. "tss.create_key" or "tss_v2.create_key".
// Add a new versioned namespace (e.g. "tss_v2") to introduce breaking changes
// while keeping old namespaces intact for deployed contracts.
var SdkNamespaces = map[string]map[string]sdkFunc{

	// -------------------------------------------------------------------------
	// console
	// -------------------------------------------------------------------------
	"console": {
		"log": func(ctx context.Context, a any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			s, ok := a.(string)
			if !ok {
				return ErrInvalidArgument
			}
			session := eCtx.IOSession()
			eCtx.Log(s)
			gas := session.End()
			return result.Ok(SdkResultStruct{Gas: gas})
		},
	},

	// -------------------------------------------------------------------------
	// db — persistent contract state
	// -------------------------------------------------------------------------
	"db": {
		"set_object": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			key, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			val, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			session := eCtx.IOSession()
			return result.Map(
				eCtx.SetState(key, val),
				func(struct{}) SdkResultStruct { return SdkResultStruct{Gas: session.End()} },
			)
		},
		"get_object": func(ctx context.Context, a any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			key, ok := a.(string)
			if !ok {
				return ErrInvalidArgument
			}
			session := eCtx.IOSession()
			return result.Map(
				eCtx.GetState(key),
				func(s string) SdkResultStruct { return SdkResultStruct{Result: s, Gas: session.End()} },
			)
		},
		"rm_object": func(ctx context.Context, a any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			key, ok := a.(string)
			if !ok {
				return ErrInvalidArgument
			}
			session := eCtx.IOSession()
			return result.Map(
				eCtx.DeleteState(key),
				func(struct{}) SdkResultStruct { return SdkResultStruct{Gas: session.End()} },
			)
		},
	},

	// -------------------------------------------------------------------------
	// ephem_db — ephemeral (non-persistent) contract state
	// -------------------------------------------------------------------------
	"ephem_db": {
		"get_object": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			contractId, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			key, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return result.Map(
				eCtx.GetEphemState(contractId, key),
				func(s string) SdkResultStruct {
					return SdkResultStruct{
						Result: s,
						Gas:    ephemGas(eCtx, len(key)+len(s)),
					}
				},
			)
		},
		"set_object": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			key, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			val, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return result.Map(
				eCtx.SetEphemState(key, val),
				func(struct{}) SdkResultStruct {
					return SdkResultStruct{Gas: ephemGas(eCtx, len(key)+len(val))}
				},
			)
		},
		"rm_object": func(ctx context.Context, a any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			key, ok := a.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return result.Map(
				eCtx.DeleteEphemState(key),
				func(struct{}) SdkResultStruct {
					return SdkResultStruct{Gas: ephemGas(eCtx, len(key))}
				},
			)
		},
	},

	// -------------------------------------------------------------------------
	// system
	// -------------------------------------------------------------------------
	"system": {
		"call": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			callArg, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			rawValArg, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			var valArg struct {
				Arg0 string `json:"arg0"`
			}
			if err := json.Unmarshal([]byte(rawValArg), &valArg); err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("INVALID_ARGUMENT_JSON"), err),
				)
			}

			// Use sdkNamespacesRef (set in init()) to avoid an init cycle.
			//
			// A name the execution's consensus version does not have is not
			// resolved here either, so it falls through to the same
			// INVALID_CALL an older binary returns for a name it does not
			// know. Without this the dispatcher would reach a gated function
			// and answer ARITY_MISMATCH (it only dispatches 1-argument
			// functions) where the older binary answers INVALID_CALL: a
			// different contract output for the same call, which is the
			// divergence the gate exists to prevent.
			if ns, method, hasDot := strings.Cut(callArg, "."); hasDot && FuncAvailable(callArg, ctx) {
				if methods, ok2 := (*sdkNamespacesRef)[ns]; ok2 {
					if f, ok3 := methods[method]; ok3 {
						fn, ok4 := f.(func(context.Context, any) SdkResult)
						if !ok4 {
							return result.Err[SdkResultStruct](
								errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("ARITY_MISMATCH")),
							)
						}
						return func() (ret SdkResult) {
							defer func() {
								if r := recover(); r != nil {
									ret = result.Err[SdkResultStruct](
										errors.Join(
											fmt.Errorf(contracts.SDK_ERROR),
											fmt.Errorf("SYSTEM_CALL_PANIC"),
											fmt.Errorf("%v", r),
										),
									)
								}
							}()

							out := fn(ctx, valArg.Arg0)
							if out.IsErr() {
								return out
							}
							unwrapped := out.Unwrap()
							payload, err := json.Marshal(map[string]string{"result": unwrapped.Result})
							if err != nil {
								return result.Err[SdkResultStruct](
									errors.Join(
										fmt.Errorf(contracts.SDK_ERROR),
										fmt.Errorf("SERIALIZATION_ERROR"),
										err,
									),
								)
							}
							unwrapped.Result = string(payload)
							return result.Ok(unwrapped)
						}()
					}
				}
			}
			return result.Err[SdkResultStruct](errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("INVALID_CALL")))
		},
		"get_env_key": func(ctx context.Context, a any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			envArg, ok := a.(string)
			if !ok {
				return ErrInvalidArgument
			}
			session := eCtx.IOSession()
			return result.Map(
				eCtx.EnvVar(envArg),
				func(s string) SdkResultStruct { return SdkResultStruct{Result: s, Gas: session.End()} },
			)
		},
		"get_env": func(ctx context.Context, a any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			session := eCtx.IOSession()
			return result.Map(
				eCtx.GetEnv(),
				func(s string) SdkResultStruct { return SdkResultStruct{Result: s, Gas: session.End()} },
			)
		},
		"verify_address": func(ctx context.Context, a any) SdkResult {
			addr, ok := a.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return result.Ok(
				SdkResultStruct{Result: dids.VerifyAddress(addr, onMainnet), Gas: params.CYCLE_GAS_PER_RC / 4},
			)
		},
		// pendulum_apply_swap_fees: pool contracts call this from inside their
		// swap handler with just (asset_in, asset_out, x, x_reserve, y_reserve,
		// exacerbates). The SDK derives gross output, both base fees, the
		// stabilizer surplus, the network cut, and the pendulum split — all on
		// the output side, matching the existing pre-pendulum contract math.
		// Returns JSON-encoded PendulumSwapFeeOutput.
		// Whitelist + math + node-side accrual all happen inside the applier
		// behind eCtx — the SDK function itself is a thin marshalling shim.
		"pendulum_apply_swap_fees": func(ctx context.Context, a any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			payload, ok := a.(string)
			if !ok {
				return ErrInvalidArgument
			}
			var in pendulumSwapFeeInput
			if err := json.Unmarshal([]byte(payload), &in); err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("INVALID_ARGUMENT_JSON"), err),
				)
			}
			args := wasm_context.PendulumSwapFeeArgs{
				AssetIn:  in.AssetIn,
				AssetOut: in.AssetOut,
				Curve:    string(in.Curve),
				Amp:      string(in.Amp),
				DecIn:    string(in.DecIn),
				DecOut:   string(in.DecOut),
			}
			if eCtx.BigSwapAmountsActive() {
				// SP-0d (0.13.0): big amounts, so an 18-decimal pool (ETH in wei)
				// is not refused past ~9.22 of the asset.
				var ok1, ok2, ok3 bool
				args.XBig, ok1 = parseBigInt(in.X)
				args.XReserveBig, ok2 = parseBigInt(in.XReserve)
				args.YReserveBig, ok3 = parseBigInt(in.YReserve)
				if !ok1 || !ok2 || !ok3 {
					return ErrInvalidArgument
				}
			} else {
				x, ok := parseInt64(in.X)
				if !ok {
					return ErrInvalidArgument
				}
				xRes, ok := parseInt64(in.XReserve)
				if !ok {
					return ErrInvalidArgument
				}
				yRes, ok := parseInt64(in.YReserve)
				if !ok {
					return ErrInvalidArgument
				}
				args.X, args.XReserve, args.YReserve = x, xRes, yRes
			}
			session := eCtx.IOSession()
			res := eCtx.PendulumApplySwapFees(args)
			return result.Map(res, func(r wasm_context.PendulumSwapFeeResult) SdkResultStruct {
				if r.Big != nil {
					out := pendulumSwapFeeOutput{
						UserOutput:            r.Big.UserOutput.String(),
						NewXReserve:           r.Big.NewXReserve.String(),
						NewYReserve:           r.Big.NewYReserve.String(),
						NodeBucketCreditedHBD: strconv.FormatInt(r.NodeBucketCreditedHBD, 10),
						MultiplierBps:         strconv.FormatInt(r.MultiplierBps, 10),
						SAfterBps:             strconv.FormatInt(r.SAfterBps, 10),
						NetworkCreditOutput:   r.Big.NetworkCreditOutput.String(),
						LpShareOutput:         r.Big.LpShareOutput.String(),
						NodeShareOutput:       r.Big.NodeShareOutput.String(),
						Curve:                 r.Curve,
					}
					js, _ := json.Marshal(out)
					return SdkResultStruct{Result: string(js), Gas: session.End()}
				}
				out := pendulumSwapFeeOutput{
					UserOutput:            strconv.FormatInt(r.UserOutput, 10),
					NewXReserve:           strconv.FormatInt(r.NewXReserve, 10),
					NewYReserve:           strconv.FormatInt(r.NewYReserve, 10),
					NodeBucketCreditedHBD: strconv.FormatInt(r.NodeBucketCreditedHBD, 10),
					MultiplierBps:         strconv.FormatInt(r.MultiplierBps, 10),
					SAfterBps:             strconv.FormatInt(r.SAfterBps, 10),
					NetworkCreditOutput:   strconv.FormatInt(r.NetworkCreditOutput, 10),
					LpShareOutput:         strconv.FormatInt(r.LpShareOutput, 10),
					NodeShareOutput:       strconv.FormatInt(r.NodeShareOutput, 10),
					Curve:                 r.Curve,
				}
				js, _ := json.Marshal(out)
				return SdkResultStruct{Result: string(js), Gas: session.End()}
			})
		},
	},

	// -------------------------------------------------------------------------
	// hive — token operations
	// -------------------------------------------------------------------------
	"hive": {
		"get_balance": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			account, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			asset, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return result.Ok(SdkResultStruct{
				Result: fmt.Sprint(eCtx.GetBalance(account, asset)),
				Gas:    params.CYCLE_GAS_PER_RC / 2,
			})
		},
		"draw": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			amountString, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			amount, err := strconv.ParseInt(amountString, 10, 64)
			if err != nil {
				return result.Err[SdkResultStruct](errors.Join(fmt.Errorf(contracts.SDK_ERROR), err))
			}
			if amount <= 0 {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("amount must be positive")),
				)
			}
			asset, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return result.Map(
				eCtx.PullBalance("", amount, asset),
				func(struct{}) SdkResultStruct { return SdkResultStruct{Gas: params.CYCLE_GAS_PER_RC} },
			)
		},
		"transfer": func(ctx context.Context, arg1 any, arg2 any, arg3 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			to, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			amountString, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			amount, err := strconv.ParseInt(amountString, 10, 64)
			if err != nil {
				return result.Err[SdkResultStruct](errors.Join(fmt.Errorf(contracts.SDK_ERROR), err))
			}
			if amount <= 0 {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("amount must be positive")),
				)
			}
			asset, ok := arg3.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return result.Map(
				eCtx.SendBalance(to, amount, asset),
				func(struct{}) SdkResultStruct { return SdkResultStruct{Gas: params.CYCLE_GAS_PER_RC} },
			)
		},
		"withdraw": func(ctx context.Context, arg1 any, arg2 any, arg3 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			to, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			amountString, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			amount, err := strconv.ParseInt(amountString, 10, 64)
			if err != nil {
				return result.Err[SdkResultStruct](errors.Join(fmt.Errorf(contracts.SDK_ERROR), err))
			}
			if amount <= 0 {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("amount must be positive")),
				)
			}
			asset, ok := arg3.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return result.Map(
				eCtx.WithdrawBalance(to, amount, asset),
				func(struct{}) SdkResultStruct { return SdkResultStruct{Gas: 5 * params.CYCLE_GAS_PER_RC} },
			)
		},
	},

	// -------------------------------------------------------------------------
	// contracts — inter-contract calls
	// -------------------------------------------------------------------------
	"contracts": {
		"read": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			contractId, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			key, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			session := eCtx.IOSession()
			return result.Map(
				eCtx.ContractStateGet(contractId, key),
				func(r string) SdkResultStruct { return SdkResultStruct{Result: r, Gas: session.End()} },
			)
		},
		"call": func(ctx context.Context, arg1 any, arg2 any, arg3 any, arg4 any) SdkResult {
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			contractId, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			method, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			payload, ok := arg3.(string)
			if !ok {
				return ErrInvalidArgument
			}
			options, ok := arg4.(string)
			if !ok {
				return ErrInvalidArgument
			}
			return eCtx.ContractCall(contractId, method, payload, options)
		},
	},

	// -------------------------------------------------------------------------
	// tss — threshold signature operations (v1, backward compatible)
	// -------------------------------------------------------------------------
	"tss": {
		// create_key — legacy 2-arg form; defaults epochs to MaxKeyEpochs.
		// Kept for contracts compiled against the original SDK.
		"create_key": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			keyName, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			matched, _ := regexp.Match("^[a-zA-Z0-9]+$", []byte(keyName))
			if !matched {
				return ErrInvalidArgument
			}
			keyType, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			if keyType != "eddsa" && keyType != "ecdsa" {
				return ErrInvalidArgument
			}
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			res := eCtx.TssCreateKey(keyName, keyType, tss_db.MaxKeyEpochs)
			if res.IsOk() {
				return result.Ok(SdkResultStruct{Result: res.Unwrap(), Gas: 1_000_000})
			}
			return result.Err[SdkResultStruct](res.UnwrapErr())
		},
		"sign_key": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			keyId, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			signPayload, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			res := eCtx.TssKeySign(keyId, signPayload)
			return result.Ok(SdkResultStruct{Result: res.Unwrap(), Gas: 100_000})
		},
		"get_key": func(ctx context.Context, arg1 any) SdkResult {
			keyId, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			res := eCtx.TssGetKey(keyId)
			return result.Ok(SdkResultStruct{Result: res.Unwrap(), Gas: 10_000})
		},
	},

	// -------------------------------------------------------------------------
	// tss_v2 — TSS operations with explicit epoch control
	// -------------------------------------------------------------------------
	"tss_v2": {
		// create_key — 3-arg form with explicit epochs.
		"create_key": func(ctx context.Context, arg1 any, arg2 any, arg3 any) SdkResult {
			keyName, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			matched, _ := regexp.Match("^[a-zA-Z0-9]+$", []byte(keyName))
			if !matched {
				return ErrInvalidArgument
			}
			keyType, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			if keyType != "eddsa" && keyType != "ecdsa" {
				return ErrInvalidArgument
			}
			epochsStr, ok := arg3.(string)
			if !ok {
				return ErrInvalidArgument
			}
			epochs, parseErr := strconv.ParseUint(epochsStr, 10, 64)
			if parseErr != nil || epochs == 0 || epochs > tss_db.MaxKeyEpochs {
				return ErrInvalidArgument
			}
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			res := eCtx.TssCreateKey(keyName, keyType, epochs)
			if res.IsOk() {
				return result.Ok(SdkResultStruct{Result: res.Unwrap(), Gas: 1_000_000})
			}
			return result.Err[SdkResultStruct](res.UnwrapErr())
		},
		"renew_key": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			keyName, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			matched, _ := regexp.Match("^[a-zA-Z0-9]+$", []byte(keyName))
			if !matched {
				return ErrInvalidArgument
			}
			epochsStr, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			epochs, parseErr := strconv.ParseUint(epochsStr, 10, 64)
			if parseErr != nil || epochs == 0 || epochs > tss_db.MaxKeyEpochs {
				return ErrInvalidArgument
			}
			eCtx := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
			res := eCtx.TssRenewKey(keyName, epochs)
			if res.IsOk() {
				return result.Ok(SdkResultStruct{Result: res.Unwrap(), Gas: 100_000})
			}
			return result.Err[SdkResultStruct](res.UnwrapErr())
		},
	},

	// -------------------------------------------------------------------------
	// crypto — pure cryptographic operations run on the host, not in WASM
	// -------------------------------------------------------------------------
	"crypto": {
		"keccak256": func(ctx context.Context, arg1 any) SdkResult {
			hexData, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			data, err := hexDecode(hexData)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid hex")),
				)
			}
			hash := ethCrypto.Keccak256(data)
			return result.Ok(SdkResultStruct{
				Result: hexEncode(hash),
				Gas:    params.CYCLE_GAS_PER_RC/4 + uint(len(data))*keccak256GasPerByte,
			})
		},
		"ecrecover": func(ctx context.Context, arg1 any, arg2 any) SdkResult {
			hashHex, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			sigHex, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			hash, err := hexDecode(hashHex)
			if err != nil || len(hash) != 32 {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("hash must be 32 bytes hex")),
				)
			}
			sig, err := hexDecode(sigHex)
			if err != nil || len(sig) != 65 {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("sig must be 65 bytes hex (r+s+v)")),
				)
			}
			pubkey, err := ethCrypto.Ecrecover(hash, sig)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("ecrecover failed: %w", err)),
				)
			}
			addr := ethCrypto.Keccak256(pubkey[1:])[12:]
			return result.Ok(SdkResultStruct{Result: hexEncode(addr), Gas: params.CYCLE_GAS_PER_RC})
		},
		"rlp_decode": func(ctx context.Context, arg1 any) SdkResult {
			hexData, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			data, err := hexDecode(hexData)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid hex")),
				)
			}
			decoded, err := rlpDecodeToJSON(data)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("rlp decode failed: %w", err)),
				)
			}
			return result.Ok(SdkResultStruct{
				Result: decoded,
				Gas:    params.CYCLE_GAS_PER_RC/4 + uint(len(data))*rlpDecodeGasPerByte,
			})
		},
		"sp1_verify_groth16": func(ctx context.Context, arg1 any, arg2 any, arg3 any, arg4 any, arg5 any) SdkResult {
			proofHex, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			publicInputsHex, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			sp1VkeyHashHex, ok := arg3.(string)
			if !ok {
				return ErrInvalidArgument
			}
			groth16VkHex, ok := arg4.(string)
			if !ok {
				return ErrInvalidArgument
			}
			vkRootHex, ok := arg5.(string)
			if !ok {
				return ErrInvalidArgument
			}
			proof, err := hexDecode(proofHex)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid proof hex")),
				)
			}
			publicInputs, err := hexDecode(publicInputsHex)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid public inputs hex")),
				)
			}
			vkeyHash, err := hexDecode(sp1VkeyHashHex)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid vkey hash hex")),
				)
			}
			groth16Vk, err := hexDecode(groth16VkHex)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid groth16 vk hex")),
				)
			}
			vkRoot, err := hexDecode(vkRootHex)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid vk root hex")),
				)
			}
			// Below consensus 0.10.0 the legacy flat cost applies, so history
			// re-executes unchanged; from 0.10.0 the cost follows the work.
			sp1Gas := uint(params.CYCLE_GAS_PER_RC * 10)
			if eCtx, ok := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue); ok && eCtx.Sp1WorkPricingActive() {
				sp1Gas = sp1VerifyBaseGas + uint(len(publicInputs))*sp1GasPerInputByte
			}
			if err := Sp1VerifyGroth16(proof, publicInputs, vkeyHash, groth16Vk, vkRoot); err != nil {
				return result.Ok(SdkResultStruct{Result: "false", Gas: sp1Gas})
			}
			return result.Ok(SdkResultStruct{Result: "true", Gas: sp1Gas})
		},
		// bls_verify_g1 checks a BLS12-381 signature in the scheme drand's
		// Quicknet beacon uses, bls-unchained-g1-rfc9380: the signature is a
		// compressed G1 point (48 bytes), the public key a compressed G2 point
		// (96 bytes), and the domain is fixed to the RFC 9380 NUL suite inside
		// the function. All three arguments are hex.
		//
		//   pubkey: 96-byte compressed G2 point (192 hex chars)
		//   msg:    the message as signed — for a drand round, SHA-256 of the
		//           round number in 8 big-endian bytes (32 bytes)
		//   sig:    48-byte compressed G1 point (96 hex chars)
		//
		// Returns the deterministic "true" or "false". A well-formed signature
		// that does not match is "false", not an error; an error means the
		// input is not readable as points (wrong length, non-canonical
		// encoding, off-curve, outside the prime-order subgroup, or the
		// identity point).
		//
		// AVAILABLE ONLY FROM CONSENSUS 0.21.0. Below the line the name is not
		// in the import table and system.call does not resolve it, so a node
		// running this code offers the 0.20.0 surface exactly
		// (consensusversion.BlsVerifyG1Active).
		"bls_verify_g1": func(ctx context.Context, arg1 any, arg2 any, arg3 any) SdkResult {
			pubkeyHex, ok := arg1.(string)
			if !ok {
				return ErrInvalidArgument
			}
			msgHex, ok := arg2.(string)
			if !ok {
				return ErrInvalidArgument
			}
			sigHex, ok := arg3.(string)
			if !ok {
				return ErrInvalidArgument
			}
			// Belt and braces: both ways into this function (the import table
			// and system.call) are filtered by the same gate, so below 0.21.0
			// this is unreachable. It fails closed rather than verifying if a
			// third dispatch path is ever added without consulting the gate.
			if !FuncAvailable("crypto.bls_verify_g1", ctx) {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("INVALID_CALL")),
				)
			}
			pubkey, err := hexDecode(pubkeyHex)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid pubkey hex")),
				)
			}
			msg, err := hexDecode(msgHex)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid msg hex")),
				)
			}
			sig, err := hexDecode(sigHex)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), fmt.Errorf("invalid sig hex")),
				)
			}
			// Charged before the result is known: a failing verify costs the
			// same as a passing one, since the pairing has already run.
			gas := blsVerifyG1BaseGas + uint(len(msg))*blsG1GasPerMsgByte
			verified, err := BlsVerifyG1(pubkey, msg, sig)
			if err != nil {
				return result.Err[SdkResultStruct](
					errors.Join(fmt.Errorf(contracts.SDK_ERROR), err),
				)
			}
			outResult := "false"
			if verified {
				outResult = "true"
			}
			return result.Ok(SdkResultStruct{Result: outResult, Gas: gas})
		},
	},
}

// gatedSdkFuncs lists the host functions a consensus version introduced, by
// their full "namespace.method" name, with the predicate that reports whether
// the execution's chain-active version has them.
//
// A host function cannot be added ungated. The import table a contract links
// against is built from SdkNamespaces, so a contract that imports a name an
// older node does not have fails at WasmEdge INSTANTIATION rather than getting
// an error it can handle: the upgraded node runs the contract, the
// non-upgraded one refuses to load it, and the two write different contract
// outputs for the same block. Both ways in consult this table — the import
// table (modules/wasm/runtime_ipc/wasm.go hostSurface) and the system.call
// dispatcher — so below the line the surface is byte-identical to the previous
// release's.
var gatedSdkFuncs = map[string]func(wasm_context.ExecContextValue) bool{
	"crypto.bls_verify_g1": func(e wasm_context.ExecContextValue) bool { return e.BlsVerifyG1Active() },
}

// FuncAvailable reports whether the host function name is part of the surface
// this execution links against. Every name that is not gated is always
// available.
//
// It FAILS CLOSED on a context without an execution context: a gated function
// is withheld rather than offered, so a path that forgot to carry the gate
// gives the old surface (which every node agrees on) instead of a new one only
// some nodes have.
func FuncAvailable(name string, ctx context.Context) bool {
	gate, gated := gatedSdkFuncs[name]
	if !gated {
		return true
	}
	eCtx, ok := ctx.Value(wasm_context.WasmExecCtxKey).(wasm_context.ExecContextValue)
	if !ok || eCtx == nil {
		return false
	}
	return gate(eCtx)
}

// ephemGas is the price of one ephem_db host call moving n bytes: per byte,
// plus from 0.19.0 a base per call (EPHEM-CALL-UNDERPRICED-1).
func ephemGas(eCtx wasm_context.ExecContextValue, n int) uint {
	gas := uint(params.EPHEM_IO_GAS * n)
	if eCtx.EphemCallPricedActive() {
		gas += params.EPHEM_CALL_BASE_GAS
	}
	return gas
}

func hexDecode(s string) ([]byte, error) {
	s = strings.TrimPrefix(s, "0x")
	return hex.DecodeString(s)
}

func hexEncode(b []byte) string {
	return hex.EncodeToString(b)
}

// Per-byte gas for host-side crypto. Keccak256 and RLP decode are both O(n)
// in input size; charging constant gas lets a contract DoS the node with
// large inputs. Values picked so that a 10 KB input costs roughly one RC.
const (
	keccak256GasPerByte = params.CYCLE_GAS_PER_RC / 256
	rlpDecodeGasPerByte = params.CYCLE_GAS_PER_RC / 128

	// sp1_verify_groth16 runs up to two pairing checks plus a hash over the
	// public inputs. The pairing work is fixed and dominates the cost; the hash
	// scales with the public-input length. Pricing both stops the call being
	// looped cheaply to overrun a slot, the way a flat cost allowed. The base
	// must stay large enough that the free resource tier funds far fewer calls
	// than a slot's worth of pairing work; the exact figure is set from the
	// measured per-call time.
	sp1VerifyBaseGas   = params.CYCLE_GAS_PER_RC * 200
	sp1GasPerInputByte = params.CYCLE_GAS_PER_RC / 256

	// bls_verify_g1 decompresses a G2 point (a subgroup check, which is a
	// scalar multiplication), decompresses a G1 point, hashes the message to
	// G1, and runs a two-pair pairing with one final exponentiation. The fixed
	// part dominates and is what the base pays for; the hash-to-curve step is
	// linear in the message, which the per-byte part pays for (audit M23 on
	// feat/dash-is-login: a flat charge under-prices a long message).
	//
	// The base is set from measured time against the anchor already on this
	// surface. On an EPYC-Genoa core, Sp1VerifyGroth16 over the repository's
	// own proof fixture runs in ~2.18 ms and is priced at 200 RC; one
	// bls_verify_g1 over a 32-byte message runs in ~1.9-2.1 ms. The work is
	// the same size, so the price is the same, and a contract cannot buy
	// pairing time more cheaply through the newer of the two functions. A
	// nominal 5 RC (what the unmerged dash branch charged) would have sold the
	// same ~2 ms for 1/40th of what the SP1 check costs, and the 10,000 RC free
	// tier would have funded ~1,400 pairings per account.
	blsVerifyG1BaseGas = params.CYCLE_GAS_PER_RC * 200
	blsG1GasPerMsgByte = params.CYCLE_GAS_PER_RC / 256
)

// rlpMaxDecodeDepth bounds recursion to prevent stack exhaustion. Ethereum
// transactions reach depth 3 (tx → accessList → [addr, [storageKeys]]); 16
// is comfortably above any legitimate payload.
const rlpMaxDecodeDepth = 16

// rlpDecodeToJSON decodes RLP into a JSON document where byte strings become
// hex-encoded JSON strings and lists become JSON arrays. Output is
// consensus-critical: every node must produce byte-identical JSON.
func rlpDecodeToJSON(data []byte) (string, error) {
	stream := rlp.NewStream(bytes.NewReader(data), uint64(len(data)))
	val, err := decodeRlpValue(stream, 0)
	if err != nil {
		return "", err
	}
	// Reject trailing bytes — only a single top-level RLP item is valid.
	if _, _, err := stream.Kind(); err != io.EOF {
		if err == nil {
			return "", fmt.Errorf("trailing data after RLP item")
		}
		return "", err
	}
	out, err := json.Marshal(val)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func decodeRlpValue(s *rlp.Stream, depth int) (interface{}, error) {
	if depth > rlpMaxDecodeDepth {
		return nil, fmt.Errorf("max nesting depth %d exceeded", rlpMaxDecodeDepth)
	}
	kind, _, err := s.Kind()
	if err != nil {
		return nil, err
	}
	switch kind {
	case rlp.Byte, rlp.String:
		b, err := s.Bytes()
		if err != nil {
			return nil, err
		}
		return hex.EncodeToString(b), nil
	case rlp.List:
		if _, err := s.List(); err != nil {
			return nil, err
		}
		arr := []interface{}{}
		for {
			item, err := decodeRlpValue(s, depth+1)
			if err == rlp.EOL {
				break
			}
			if err != nil {
				return nil, err
			}
			arr = append(arr, item)
		}
		if err := s.ListEnd(); err != nil {
			return nil, err
		}
		return arr, nil
	}
	return nil, fmt.Errorf("unexpected RLP kind %v", kind)
}

// pendulumSwapFeeInput is the JSON shape contracts pass to
// system.pendulum_apply_swap_fees. All amounts are decimal strings to
// keep precision (wasm guests typically pass big-int-like values). The
// SDK derives gross output, both base fees, the stabilizer push
// direction, and the surplus internally — the contract only supplies
// the swap inputs.
type pendulumSwapFeeInput struct {
	AssetIn  string `json:"asset_in"`
	AssetOut string `json:"asset_out"`
	X        string `json:"x"`
	XReserve string `json:"x_reserve"`
	YReserve string `json:"y_reserve"`
	// A StableSwap pool's parameters (pendulum StableSwapActive, 0.13.0),
	// kept RAW: any JSON value parses, as it does for a binary without these
	// keys, so a contract that sends them early (or as numbers) cannot make
	// this binary refuse a swap an older one accepts. The applier reads them
	// only once the line is active.
	Curve  json.RawMessage `json:"curve,omitempty"`
	Amp    json.RawMessage `json:"amp,omitempty"`
	DecIn  json.RawMessage `json:"dec_in,omitempty"`
	DecOut json.RawMessage `json:"dec_out,omitempty"`
}

// pendulumSwapFeeOutput is the JSON shape returned to contracts.
// network_credit_output is the 25% network cut on (totalCLP + totalProtocol),
// in the output asset of the swap (both fee components live on the output
// side under the unified model).
type pendulumSwapFeeOutput struct {
	UserOutput            string `json:"user_output"`
	NewXReserve           string `json:"new_x_reserve"`
	NewYReserve           string `json:"new_y_reserve"`
	NodeBucketCreditedHBD string `json:"node_bucket_credited_hbd"`
	MultiplierBps         string `json:"multiplier_bps"`
	SAfterBps             string `json:"s_after_bps"`
	NetworkCreditOutput   string `json:"network_credit_output"`
	LpShareOutput         string `json:"lp_share_output"`
	NodeShareOutput       string `json:"node_share_output"`
	// "stable" when the StableSwap curve priced the swap; omitted otherwise,
	// so a constant-product pool gets the same bytes as before 0.13.0.
	Curve string `json:"curve,omitempty"`
}

// parseBigInt reads a base-10 integer of any size (as parseInt64, but big).
func parseBigInt(s string) (*big.Int, bool) {
	if s == "" {
		return nil, false
	}
	v, ok := new(big.Int).SetString(s, 10)
	return v, ok
}

func parseInt64(s string) (int64, bool) {
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}
