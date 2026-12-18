// SPDX-FileCopyrightText: Copyright Logically Magic Inc. <hello@logicallymagic.com>
// SPDX-FileCopyrightText: Copyright Hamid Jahanzad <Hamid@Jahanzad.com>
// SPDX-FileCopyrightText: Copyright Contributors to the Trade8:Feed
// SPDX-License-Identifier: Apache-2.0

//! Typed OpenAPI bodies . Shared between the spec module and the
//! binary handlers.

/// Liveness/build identity (typed body).
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct HealthInfo {
    /// Always `ok` while serving.
    pub status: String,
    /// The service identifier.
    pub service: String,
    /// The build version.
    pub version: String,
    /// The build hash.
    pub build: String,
}

/// Depth ladder envelope (one level = `[px_i128-as-text, qty]`).
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct DepthResponse {
    /// Bid ladder (best first).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bids: Option<Vec<Vec<serde_json::Value>>>,
    /// Ask ladder (best first).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asks: Option<Vec<Vec<serde_json::Value>>>,
}

/// Alert-rule row.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct AlertRuleRow {
    /// The rule id.
    pub rule_id: uuid::Uuid,
    /// The owning principal.
    pub usr_id: String,
    /// The watched symbol.
    pub symbol: String,
    /// Human-readable condition.
    pub condition: String,
}

/// Alert-rules list envelope.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct AlertRulesResponse {
    /// The configured rules.
    pub rules: Vec<AlertRuleRow>,
}

/// Alert creation request.
#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct CreateAlertRequest {
    /// The symbol to watch.
    pub symbol: String,
    /// Comparison op (defaults to `gt`).
    #[serde(default)]
    pub op: Option<String>,
    /// The raw threshold (scaled i128, parsed as i64 for the engine hot path).
    pub threshold_raw: String,
}

/// Ack envelope.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct AckResponse {
    /// The action status (e.g. `ok`, `acked`).
    pub status: String,
}

/// One run of the market data simulator (SIM-4): a scripted price path for a
/// symbol with a controlled shock, published through the feed's own quote
/// route.
#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct MarketDataSimulateRequest {
    /// The symbol the scripted path is for.
    pub symbol: String,
    /// The scene to play: `stable`, `shock` or `rally`.
    pub scene: String,
    /// The base price, in the symbol's currency (decimal text, e.g.
    /// `"123.45"`).
    pub base_price: String,
    /// The scene's move in basis points of the base price.
    #[serde(default)]
    pub shock_bps: Option<i32>,
    /// How many points the scripted path carries (at least one).
    #[serde(default)]
    pub steps: Option<u32>,
}

/// The simulator's answer: the path it played and the packets it published.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct MarketDataSimulateResponse {
    pub simulated: bool,
    pub symbol: String,
    pub scene: String,
    /// The scripted prices, in order, at the feed's scale.
    pub prices: Vec<String>,
    /// The lowest scripted price.
    pub low: String,
    /// The highest scripted price.
    pub high: String,
    /// How many quote packets were published through the engine.
    pub published: usize,
    /// The quote the feed now serves for the symbol (the last path point).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote: Option<trade8::contracts::QuoteUpdate>,
}

/// Feed links list envelope.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct FeedLinksResponse {
    /// The configured feed links.
    pub feeds: Vec<crate::store::FeedLinkRow>,
}
