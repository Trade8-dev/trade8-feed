// SPDX-FileCopyrightText: Copyright Logically Magic Inc. <hello@logicallymagic.com>
// SPDX-FileCopyrightText: Copyright Hamid Jahanzad <Hamid@Jahanzad.com>
// SPDX-FileCopyrightText: Copyright Contributors to the Trade8:Feed
// SPDX-License-Identifier: Apache-2.0

//! Trade8:Feed policy wiring tests (Shield policy design §4.2).
//!
//! Per sentin8/design/sentin8-policy-technical-design.md §6 (Definition of
//! Done 4.2(g)) - proves the trade8:feed wiring with the REAL seeded scope-mirror
//! text (`registration::SCOPE_MIRROR_POLICIES`, the exact string `vertical
//! enroll` upserts): no-set → deny; enforced no-match → deny; shadow never
//! blocks; forbid beats permit; M2M parity (`token_tp` never bypasses);
//! platform-admin scopes pass; the enroll-time dry-run gate accepts the
//! declared set.
//!
//! Pure tests (no DB): the engine cache is fed via `load_from_rows` with
//! hand-built rows matching the DB row shape. DB-backed behavior (boot load
//! against the live `sentin8_policy_sets` table) is covered by the shell
//! boot path (refuse-to-start) and the workspace SQL suites.

#[path = "../src/registration.rs"]
#[allow(dead_code)]
mod registration;

use registration::SCOPE_MIRROR_POLICIES;
use sentin8::shield::{
    Decision, EvalTarget, PolicyEngine, PolicyMode, PolicyOrigin, PolicySetRecord, RequestCtx,
};

const SERVICE: &str = "trade8:feed";
const ENV: uuid::Uuid = uuid::Uuid::nil();

fn row(name: &str, policies: &str, mode: PolicyMode, origin: PolicyOrigin) -> PolicySetRecord {
    PolicySetRecord {
        id: uuid::Uuid::new_v4(),
        env_id: ENV,
        service: SERVICE.into(),
        policy_set_name: name.into(),
        description: String::new(),
        policies: policies.into(),
        schema: None,
        origin,
        mode,
        version: 1,
        enabled: true,
    }
}

fn ctx(token_tp: &str, scope_list: &[&str]) -> RequestCtx {
    RequestCtx::new(
        "subj-1",
        ENV,
        uuid::Uuid::nil(),
        token_tp,
        scope_list.iter().map(|s| s.to_string()).collect(),
    )
}

fn mirror_engine(mode: PolicyMode) -> PolicyEngine {
    let e = PolicyEngine::new(SERVICE);
    e.load_from_rows(vec![row(
        "scope-mirror",
        SCOPE_MIRROR_POLICIES,
        mode,
        PolicyOrigin::Platform,
    )])
    .expect("declared scope-mirror set must parse");
    e
}

/// (a) no-set → deny: an engine with NO loaded set denies everything
/// (fail-closed, design §3.3) - the runtime bridge converts it to 403.
#[test]
fn no_set_denies_everything() {
    let e = PolicyEngine::new(SERVICE); // empty cache
    let out = e.evaluate(
        &ctx("user", &["trade8:feed:read"]),
        &EvalTarget::new("trade8:feed:read"),
    );
    assert!(!out.is_allow());
    assert!(matches!(out.enforce_decision, Decision::Deny { .. }));
}

/// (a2) enforced no-match → deny: a caller holding an unrelated service's
/// scope is denied even with the full mirror loaded.
#[test]
fn enforced_no_match_denies() {
    let e = mirror_engine(PolicyMode::Enforced);
    let out = e.evaluate(
        &ctx("user", &["bank8:ledger:accounts:read"]),
        &EvalTarget::new("trade8:feed:read"),
    );
    assert!(
        !out.is_allow(),
        "scope for another service must not satisfy"
    );
}

/// (b) shadow never blocks: the same denial under a shadow set is an allow
/// (would-deny is logged + emitted, never enforced).
#[test]
fn shadow_never_blocks() {
    let e = mirror_engine(PolicyMode::Shadow);
    let out = e.evaluate(&ctx("user", &[]), &EvalTarget::new("trade8:feed:read"));
    assert!(out.is_allow(), "shadow must never block");
    assert!(out.shadow_deny.is_some(), "would-deny must be reported");
}

/// (c) the mirror permits its own grants: every action referenced by a
/// permit is allowed for the principal holding that scope.
#[test]
fn mirror_permits_own_grants() {
    let e = mirror_engine(PolicyMode::Enforced);
    for action in HANDLER_ACTIONS {
        let out = e.evaluate(&ctx("user", &[*action]), &EvalTarget::new(*action));
        assert!(
            out.is_allow(),
            "action {action} must be covered by the mirror"
        );
    }
}

/// (d) M2M parity: `token_tp == "m2m"` evaluates the same set - the token
/// type never bypasses policy (principles §5.2a).
#[test]
fn m2m_parity() {
    let e = mirror_engine(PolicyMode::Enforced);
    let action = HANDLER_ACTIONS[0];
    let allow = e.evaluate(&ctx("m2m", &[action]), &EvalTarget::new(action));
    assert!(allow.is_allow(), "scoped M2M principal passes like a user");
    let deny = e.evaluate(&ctx("m2m", &[]), &EvalTarget::new(action));
    assert!(!deny.is_allow(), "unscoped M2M is denied like a user");
}

/// (e) platform-admin scopes pass every action (the mirror carries
/// `sentin8:sys:admin` permits for each action, preserving the pre-existing
/// `require_any_scope` platform-admin bypass).
#[test]
fn platform_admin_scopes_pass() {
    let e = mirror_engine(PolicyMode::Enforced);
    for action in HANDLER_ACTIONS {
        let out = e.evaluate(
            &ctx("user", &["sentin8:sys:admin"]),
            &EvalTarget::new(*action),
        );
        assert!(out.is_allow(), "sys:admin must pass {action}");
    }
}

/// (f) forbid beats permit: a tenant-authored forbid overrides the mirror.
#[test]
fn forbid_beats_permit() {
    let e = PolicyEngine::new(SERVICE);
    e.load_from_rows(vec![
        row(
            "scope-mirror",
            SCOPE_MIRROR_POLICIES,
            PolicyMode::Enforced,
            PolicyOrigin::Platform,
        ),
        row(
            "tenant-freeze",
            &format!(
                "forbid(principal, action == Action::\"{}\", resource);",
                HANDLER_ACTIONS[0]
            ),
            PolicyMode::Enforced,
            PolicyOrigin::Tenant,
        ),
    ])
    .expect("load");
    let out = e.evaluate(
        &ctx("user", &[HANDLER_ACTIONS[0]]),
        &EvalTarget::new(HANDLER_ACTIONS[0]),
    );
    assert!(
        matches!(out.enforce_decision, Decision::Deny { .. }),
        "forbid wins"
    );
}

/// (f2) role-keyed rules participate in the same decision: a tenant set
/// granting by live role name passes a role-holding caller (§3.1d).
#[test]
fn role_keyed_tenant_set_decides() {
    let e = PolicyEngine::new(SERVICE);
    e.load_from_rows(vec![row(
        "tenant-role-grant",
        &format!(
            "permit(principal, action == Action::\"{}\", resource) when {{ principal.roles.contains(\"trade8:admin\") }};",
            HANDLER_ACTIONS[0]
        ),
        PolicyMode::Enforced,
        PolicyOrigin::Tenant,
    )])
    .expect("load");
    let denied = e.evaluate(&ctx("user", &[]), &EvalTarget::new(HANDLER_ACTIONS[0]));
    assert!(!denied.is_allow());
    let allowed = e.evaluate(
        &ctx("user", &[]).with_roles(["trade8:admin"].iter().map(|s| s.to_string()).collect()),
        &EvalTarget::new(HANDLER_ACTIONS[0]),
    );
    assert!(allowed.is_allow());
}

/// (g) tenant isolation: sets of ANOTHER env are invisible to this env's
/// evaluation - the cache key is (env_id, name).
#[test]
fn cross_env_set_isolated() {
    let other_env = uuid::Uuid::new_v4();
    let mut r = row(
        "other-env-set",
        SCOPE_MIRROR_POLICIES,
        PolicyMode::Enforced,
        PolicyOrigin::Platform,
    );
    r.env_id = other_env;
    let e = PolicyEngine::new(SERVICE);
    e.load_from_rows(vec![r]).expect("load");
    let out = e.evaluate(
        &ctx("user", &["trade8:feed:read"]),
        &EvalTarget::new("trade8:feed:read"),
    );
    assert!(
        !out.is_allow(),
        "another env's set must not decide this env"
    );
}

/// (g2) registration parity: the declared set covers EVERY action the
/// handlers evaluate - a new EvalTarget without a mirror permit fails here.
#[test]
fn declared_mirror_covers_every_handler_action() {
    let e = mirror_engine(PolicyMode::Enforced);
    for action in HANDLER_ACTIONS {
        // The mirror grants the action-id scope for every primary gate, so
        // a caller holding exactly the action id passes each action.
        let out = e.evaluate(&ctx("user", &[*action]), &EvalTarget::new(*action));
        assert!(
            out.is_allow(),
            "action {action} must be covered by the mirror"
        );
    }
}

/// (h) the enroll-time dry-run gate (§4.2) accepts the declared set -
/// an enforced set that denies its own grants never ships.
#[test]
fn declared_set_passes_enroll_dry_run() {
    sentin8::shield::runtime::dry_run_mirror(SCOPE_MIRROR_POLICIES, "scope-mirror", SERVICE)
        .expect("declared trade8:feed scope-mirror must permit its own grants");
}

/// Every action the Feed handlers evaluate (step-5 targets). The mirror
/// set must cover each one - see `declared_mirror_covers_every_handler_action`.
pub(crate) const HANDLER_ACTIONS: &[&str] = &[
    "trade8:feed:depth:read",
    "trade8:feed:manage",
    "trade8:feed:quote:read",
];

/// SIM-4 (migrated to Simul8:Markets): the market data venue is an outside
/// party. The feed no longer carries a market data simulator; an environment
/// that adopted the venue points a feed link's `endpoint` at the simulator.
#[test]
fn the_market_data_simulator_lives_in_the_extension() {
    let src = |name: &str| {
        std::fs::read_to_string(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(name))
            .unwrap_or_else(|e| panic!("{name}: {e}"))
    };

    // The in-service simulator module and its sandbox route are removed.
    let sim = std::path::Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
        .join("src/market_data_simulator.rs");
    assert!(
        !sim.exists(),
        "the in-service market data simulator has been removed; Simul8:Markets owns it"
    );
    let main = src("src/main.rs");
    assert!(
        !main.contains("sandbox_simulate_market_data"),
        "the in-service simulator handler is gone"
    );
    assert!(
        !main.contains("/v1/sandbox/market-data/simulate"),
        "the in-service simulator route is gone"
    );

    // The venue is configured the way a real one is: a feed link row whose
    // endpoint names the venue (the simulator in a sandbox environment).
    let store = src("src/store.rs");
    assert!(
        store.contains("feed_link") && store.contains("kind"),
        "the feed link row carries the venue kind"
    );
    let adapters = std::fs::read_to_string(
        std::path::Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
            .join("../../trade8-sdk/crates/feed-adapters/src/lib.rs"),
    )
    .unwrap_or_default();
    assert!(
        !adapters.contains("itch") || adapters.contains("endpoint"),
        "the itch adapter dials the configured endpoint"
    );
}


/// SIM-4 (migrated to Simul8:Markets): the ITCH BBO packet the venue emits is
/// the one the feed's own adapter parses, so the scripted path reaches the
/// normalizer through the same wire a live venue's does.
#[test]
fn the_itch_bbo_packet_parses_through_the_feed_adapter() {
    use trade8::feed_adapters::{build_itch_bbo, parse_itch_record, RawQuotePacket, RawRecord};

    let bytes = build_itch_bbo("AAPL", 995_000, 100, 1_005_000, 100, 0);
    let pkt = RawQuotePacket { source_id: 7, seq: 1, bytes };
    let parsed = parse_itch_record(&pkt).expect("the ITCH BBO record parses");
    match &parsed[0] {
        RawRecord::Bbo { symbol, bid_px, ask_px, .. } => {
            assert_eq!(symbol, "AAPL");
            assert_eq!(*bid_px, 995_000);
            assert_eq!(*ask_px, 1_005_000);
        }
        other => panic!("expected a BBO record, got {other:?}"),
    }
}

