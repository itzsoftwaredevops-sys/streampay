# Template authoring guide

This guide explains how to propose, review, approve, and instantiate reusable StreamPay templates. It is intended for protocol governors, payroll operators, and integrators. A template is a versioned set of stream terms; it is not itself a stream and does not move funds.

> **Source of truth:** the deployed contract and its current policy are authoritative. Frontend preflight checks are indicative and cannot replace on-chain validation.

## 1. Template fields

The contract's `StreamTemplate` is defined in [`templates.rs`](../contracts/stream-admin/src/templates.rs).

| Field | Meaning | Authoring guidance |
|---|---|---|
| `id` | Stable template identifier (`u32`). | Reuse the ID for later versions of the same template family. |
| `version` | Immutable version number (`u32`). | The next approved version must be exactly latest + 1. |
| `token` | Stellar `Address` for the asset contract. | Use the network-specific token contract address, not a display ticker such as `USDC`. |
| `duration` | Duration in seconds (`u64`). | Must be positive and no greater than `MAX_DURATION_SECONDS`. |
| `cancelable` | Whether the resulting stream may be cancelled under contract rules. | Treat as a material, governance-approved term. |
| `use_oracle` | Whether the stream uses the oracle-priced accrual path. | Enable only when the target deployment has the required oracle configuration. |
| `min_deposit` | Inclusive minimum deposit in smallest token units (`i128`). | Must be positive and produce a non-zero floored rate. |
| `max_deposit` | Inclusive maximum deposit in smallest token units (`i128`). | Must be at least `min_deposit`; check policy limits too. |
| `created_at` | Ledger timestamp assigned during approval. | The contract overwrites this field; caller input is not authoritative. |

A `TemplateLineage` record stores `template_id` and `version` for a stream
created from a template. This pins the stream to the exact approved version;
publishing a newer version does not rewrite existing streams or their lineage.

## 2. Approval and versioning

1. Choose a stable template ID and read its latest approved version.
2. Specify the token contract address, duration, cancellation and oracle modes,
   and inclusive deposit bounds.
3. Check the minimum deposit against duration and effective token stream policy.
4. Submit approval using the configured governor authorization.
5. Read the approved version back and verify the emitted event.

Approval is governor-only. The contract requires
`version == latest_version + 1`; it rejects repeated, older, and skipped
versions. It also validates duration, deposit bounds, the floored minimum
rate, and applicable stream policy.

Templates are immutable versioned records. To change a material term, propose
the next version. Do not assume that editing a proposal or approving a new
version updates streams already created.

## 3. Deposit bounds and rate arithmetic

The bounds are inclusive:

`min_deposit <= deposit <= max_deposit`.

Amounts are integers in the token's smallest unit. The indicative base rate is:

`rate_per_second = deposit / duration_seconds`

using integer floor division. A valid template must have
`min_deposit / duration > 0`; a positive deposit can still floor to a zero
rate when it is too small for the duration. StreamPay's accrual calculation
uses integer floor arithmetic for partial intervals and reaches the full
deposit at the end of the stream window. See
[ADR 0004: Floor-Per-Second Accrual Math](./adr/0004-floor-per-second-accrual.md).

Template bounds do not override the effective stream policy. Token-specific
or global policy can impose additional minimum deposit, duration, and rate
constraints, so every instantiation must still satisfy the current policy.

## 4. Worked examples

The amounts below are illustrative smallest-unit amounts, not claims about a
specific token's decimals or current policy. Replace the token address and
confirm policy on the target network before proposing a template.

### A. Fixed-term salary

- Duration: 30 days = 2,592,000 seconds.
- Deposit bounds: 2,592,000,000 to 25,920,000,000 units.
- Instantiation deposit: 7,776,000,000 units.
- Terms: `cancelable = false`, `use_oracle = false`.

Arithmetic: 7,776,000,000 / 2,592,000 = **3,000 units/second**, remainder
**0**. This is a predictable fixed-term payroll preset whose duration and
cancellation terms cannot be changed by an instantiator.

### B. Cancelable contractor engagement

- Duration: 14 days = 1,209,600 seconds.
- Deposit bounds: 1,209,600 to 12,096,000 units.
- Instantiation deposit: 5,000,003 units.
- Terms: `cancelable = true`, `use_oracle = false`.

Arithmetic: floor(5,000,003 / 1,209,600) = **4 units/second**; remainder
= 5,000,003 - (4 × 1,209,600) = **161,603 units**. Partial accrual is floored;
the remainder is resolved by the contract's end-of-window clamp, not by
fractional token transfers. Cancelability remains subject to the contract's
authorization and lifecycle rules; it is not a promise of unilateral
cancellation by either party.

### C. Oracle-priced stream

- Duration: 7 days = 604,800 seconds.
- Deposit bounds: 604,800,000 to 6,048,000,000 units.
- Instantiation deposit: 1,814,400,000 units.
- Terms: `cancelable = false`, `use_oracle = true`.

Indicative deposit/duration baseline:
1,814,400,000 / 604,800 = **3,000 units/second**, remainder **0**.
The oracle flag selects oracle-related behavior; this arithmetic is not a
promise that the effective price remains constant. Verify the actual oracle
configuration, freshness/threshold requirements, supported asset, and
deployed contract behavior. Do not describe an oracle-dependent pricing path
as a guaranteed fixed-rate stream.

## 5. Instantiation, lineage, and events

Instantiation references an already-approved template ID and version. The
template's token, duration, cancelability, and oracle mode are approved
terms, not arbitrary per-stream overrides. The deposit must remain within
the approved inclusive bounds. The deployed contract/client's actual
instantiation entrypoint defines which additional per-stream parameters are
accepted; a UI draft field alone does not prove on-chain support.

The `template_approved` event has the template ID as a topic and includes
`version`, `token`, and `duration` in its data. The
`template_instantiated` event has the template ID as a topic and includes
`version`, `stream_id`, `sender`, `recipient`, and `deposit`.
See the canonical [approval schema](../schemas/events/v1/events/template_approved.json),
[instantiation schema](../schemas/events/v1/events/template_instantiated.json),
and [event registry](./EVENTS.md).

Approval stores a reusable template; it does not create a stream, select a
sender or recipient, or transfer funds. Templates do not custody funds,
perform KYC, or replace regulated onboarding that may be required from an
external provider.

## 6. Pre-approval checklist

- [ ] Confirm the token contract address for the exact network. Testnet and
      publicnet addresses are different.
- [ ] Confirm the governor account and its authorization path.
- [ ] Read the latest version and choose exactly latest + 1.
- [ ] Confirm duration is positive and within the contract maximum.
- [ ] Confirm `0 < min_deposit <= max_deposit`.
- [ ] Confirm `min_deposit / duration > 0` with integer floor division.
- [ ] Check the bounds and expected deposit against effective token policy.
- [ ] Decide whether cancellation is intended and oracle pricing is configured.
- [ ] Recompute the rate and remainder using smallest-unit integer amounts.
- [ ] Verify event schemas and downstream indexer expectations.
- [ ] Test on the intended network before announcing the template.

## 7. Common mistakes

**Bounds too tight.** A narrow range can reject legitimate payroll variations;
a broad range can permit deposits outside the reviewed use case. Choose
bounds deliberately and check policy constraints.

**Rate floors to zero.** A positive deposit is not enough. If
`deposit < duration_seconds`, integer division may produce zero units per
second. Raise the minimum deposit or shorten the duration.

**Token code confused with contract address.** `USDC` is a display code,
not the Stellar `Address` expected by the contract. Use the correct
network-specific token contract address.

**Assuming a new version mutates live streams.** Versions are immutable
presets. Existing streams retain their original terms and lineage.

**Assuming approval creates streams.** Approval stores a reusable template and
emits `template_approved`; it does not create a stream or transfer funds.

**Assuming templates custody funds or collect KYC.** They are metadata and
validation presets. They do not custody funds, perform KYC, or replace
external regulated onboarding.

**Treating frontend preflight as a guarantee.** Preflight is indicative.
State and policy can change; the contract remains the final validator.

## 8. Network and publishing notes

A template ID/version is meaningful within the state of a deployed contract;
do not assume it identifies the same record across networks or deployments.
When publishing a template for integrators, include its network, contract
address, ID, version, token contract address, duration, cancellation mode,
oracle mode, and deposit bounds. Never publish a ticker alone where an
address is required.
