# Daedalus Server Automation

Status: draft — managed-key capacity layer designed; automation workflow design open
Date: 2026-11-16
Prev: `spec/001-bootstrap.md`

## Purpose

Server automation is the next step after the bootstrap baseline (001): users submit bugs and feature requests, approved work is dispatched to Daedalus, and reviewed GitHub pull requests come back. Round dispatch depends on reliable agent-API capacity, so this spec records the managed-key capacity layer first: how keys are quota-checked, ordered, and consumed near their window boundaries. The relay-managed-key system itself is designed in `~/Projects/tasks/daedalus/relay-managed-key.md` (design closed; implementation handoffs P1–P5 in flight) — that doc is blocked by ongoing runs, so the rulings below live here and amend the parent's postures in place; the parent's open UQ1–UQ5 blocks are superseded by this section and remain unstamped there.

## Managed-key quota mng (stamped 2026-11-16)

Subscription keys gain an active quota-check loop, relay-owned:

- Key entry fields: optional `quota_format` (agnostic enum, first member `plan-quota` — the coding-plan quota-monitor endpoint, per-key, key sent raw in `Authorization` without a Bearer prefix) and `subscription` bool (default false). Quota checks fire only when both are set; non-subscription entries never generate quota traffic.
- Each check returning a stated reset timestamp schedules exactly one pending recheck close to that refill boundary (newer reset replaces; no stated reset schedules none; never an interval ticker). A refilled entry re-enters the existing revival path as a probe-pass — liveness-gated, capacity-gated, priority-ordered.
- Quota-state record per entry: `window_type`, `used_percentage`, `reset_timestamp`, all nullable, never guessed. Passive source for format-less entries: response headers observed on traffic the relay already handles; no admin-key class is introduced.
- Check-firing posture: probe call, explicit operator action, refill-anchored recheck — no polling.
- Quota state drives recheck scheduling, `dry_until` refresh (when a dry event carried no reset), and keys-screen display — it never gates redirect, revival ordering, or admission by itself.
- Out of scope: admin-usage consumption accounting (key-mng-defer item 1's trigger), any telemetry normalization beyond the triple.
- Evidence and the full implementation brief (dev/test phases, test pins, verification commands): `~/Projects/tasks/daedalus/20261116-0943-managed-key-quota-mng.md` (post-relay prerequisite: P1–P5 landed). Its part B (window budget accounting) stays trigger-gated per the 2026-11-13 fence.

## Key urgency (stamped 2026-11-16)

- **Home (UQ1):** this spec — the parent doc is blocked by ongoing runs; decisions record here.
- **Boundary sources (UQ2):** window boundaries for 5h/week window kinds are inferred from provider-stated reset timestamps observed at dry events and quota checks. Expiry stays permanent-dry. If a weekly reset passes and the quota does not refresh (observed via the quota check or probe), the key is considered expired.
- **Priority (UQ3):** a boundary-imminent key has the highest selection priority, crossing tiers — a dying key outranks fresh keys of any tier; imminent means near either boundary (about to expire: consume the remainder; about to refill: brought back into service first). Non-imminent keys keep tier-then-LRU.
- **Caps (UQ4):** runs and workers caps are dynamic for boundary-imminent keys — no stamped +1 constant; the caps flex to concentrate use near the boundary, bounded by provider enforcement (a 429 at the boundary dries the key into its known, cheap cooldown).
- **Concentration and redistribution (UQ5):** urgency acts at assignment/selection. When an imminent-refill key refills, all workers use that same key first, then redistribute across the pool.

## Mechanical amendments to the closed parent design

- Observed-reset inference (UQ2) reads the reactive-truthful fence as: provider-observed statements (dry-event reset stamps, quota-check responses) are truthful boundaries; extrapolating the next boundary from them is allowed for 5h/week kinds.
- D14's lower-tier-as-reserve yields for boundary-imminent keys per UQ3.
- D16's revival FIFO/capacity gates bend for imminent-refill keys per UQ5 (concentrated use on the revived key, then redistribute); the FIFO and gates remain unchanged for ordinary revivals.

## Open questions

- None. QA1 (initial check on entry save) stamped 2026-11-16: check fires on save of an entry with `subscription` + `quota_format` set — save counts as the stamped posture's explicit operator action; the re-submit-only-on-change form semantics keep no-op saves from re-firing.
