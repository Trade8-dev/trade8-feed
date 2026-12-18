// SPDX-FileCopyrightText: Copyright Logically Magic Inc. <hello@logicallymagic.com>
// SPDX-FileCopyrightText: Copyright Hamid Jahanzad <Hamid@Jahanzad.com>
// SPDX-FileCopyrightText: Copyright Contributors to the Trade8:Feed
// SPDX-License-Identifier: Apache-2.0

//! The market data simulator's script (SIM-4, DESIGN.md "The market data
//! simulator").
//!
//! A scripted price path per symbol with a controlled shock, published through
//! the feed's own quote route. The script is pure - no I/O, no clock, no
//! randomness - so the same scene produces the same prices, and the same
//! packets, every run.
//!
//! A path is a base price and a list of steps: each step is a move in basis
//! points of the base price, so a `-1500` shock step falls the price by fifteen
//! percent of its base. The path is turned into ITCH BBO packets
//! (`trade8::feed_adapters::build_itch_bbo`) with a fixed spread around each
//! price, so the feed's normalizer ingests the scripted quotes exactly the way
//! it ingests a live venue's.

use trade8::feed_adapters::{build_itch_bbo, RawQuotePacket};

/// Marks this module as a simulator component for the exposure guard.
pub const SIMULATED: bool = true;

/// The spread the scripted book quotes around each path price, in basis
/// points of the price.
pub const DEFAULT_SPREAD_BPS: i32 = 4;

/// One scripted scene: the price path the simulator follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scene {
    /// The price holds at its base with no move.
    Stable,
    /// A controlled shock: the price steps down by the shock and recovers.
    Shock,
    /// A steady climb: each step rises by the shock's basis points.
    Rally,
}

impl Scene {
    /// Parse a scene from the API's word.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "stable" => Some(Self::Stable),
            "shock" => Some(Self::Shock),
            "rally" => Some(Self::Rally),
            _ => None,
        }
    }

    /// The scene's own word.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Stable => "stable",
            Self::Shock => "shock",
            Self::Rally => "rally",
        }
    }
}

/// A scripted price path: the base price (in the symbol's scaled 1e-4 units),
/// the steps in basis points of that base, and the number of points the path
/// carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PricePath {
    /// The base price, scaled ×10⁴ (the feed's internal scale).
    pub base_raw: i128,
    /// Each step's move, in basis points of the base price.
    pub steps_bps: Vec<i32>,
    /// The spread either side of a price, in basis points.
    pub spread_bps: i32,
}

impl PricePath {
    /// Build the scripted path for a scene.
    ///
    /// `shock_bps` is the size of the move; a positive value falls the price
    /// (a shock is a decline), a negative value rises it. `steps` is the number
    /// of points the path carries (at least one).
    #[must_use]
    pub fn for_scene(scene: Scene, base_raw: i128, shock_bps: i32, steps: usize) -> Self {
        let steps = steps.max(1);
        let steps_bps: Vec<i32> = match scene {
            Scene::Stable => vec![0; steps],
            // The shock lands after the first point and the price recovers by
            // the last: the path shows the fall and the bounce.
            Scene::Shock => (0..steps)
                .map(|i| {
                    if steps == 1 {
                        -shock_bps
                    } else if i == 0 || i == steps - 1 {
                        0
                    } else {
                        -shock_bps
                    }
                })
                .collect(),
            // A steady climb: each step adds the move, never compounding.
            Scene::Rally => (0..steps).map(|i| -shock_bps * i as i32).collect(),
        };
        Self {
            base_raw,
            steps_bps,
            spread_bps: DEFAULT_SPREAD_BPS,
        }
    }

    /// The price at one point of the path: the base moved by that point's
    /// basis points, floored at one tick so the quote is well formed.
    #[must_use]
    pub fn price_at(&self, index: usize) -> i128 {
        let bps = self.steps_bps.get(index).copied().unwrap_or(0);
        // base * (10_000 + bps) / 10_000, integer arithmetic and no overflow
        // for the scaled prices the feed carries.
        let moved = self.base_raw * (10_000 + i128::from(bps)) / 10_000;
        moved.max(1)
    }

    /// The bid and ask at one point of the path: the price either side of the
    /// spread, the bid always below the ask.
    #[must_use]
    pub fn book_at(&self, index: usize) -> (i128, i128) {
        let mid = self.price_at(index);
        let half = (mid * i128::from(self.spread_bps) / 10_000).max(1);
        (mid - half, mid + half)
    }

    /// Every price of the path, in order.
    #[must_use]
    pub fn prices(&self) -> Vec<i128> {
        (0..self.steps_bps.len())
            .map(|i| self.price_at(i))
            .collect()
    }
}

/// Build the scripted BBO packets for a path of one symbol.
///
/// Each packet is the ITCH BBO record the feed's normalizer already parses, so
/// the scripted quotes reach the quote route through the same path a venue's
/// quotes do.
#[must_use]
pub fn packets_for(symbol: &str, path: &PricePath, source_id: u32) -> Vec<RawQuotePacket> {
    (0..path.steps_bps.len())
        .map(|i| {
            let (bid, ask) = path.book_at(i);
            RawQuotePacket {
                source_id,
                seq: i as u64 + 1,
                bytes: build_itch_bbo(symbol, bid, 100, ask, 100, 0),
            }
        })
        .collect()
}

/// The price as a decimal string at the feed's 1e-4 scale (for the response
/// body and the log narration).
#[must_use]
pub fn price_text(raw: i128) -> String {
    let sign = if raw < 0 { "-" } else { "" };
    let abs = raw.abs();
    format!("{sign}{}.{:04}", abs / 10_000, abs % 10_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use trade8::feed_adapters::{parse_itch_record, RawRecord};

    #[test]
    fn a_stable_path_holds_the_base_price() {
        let path = PricePath::for_scene(Scene::Stable, 1_000_000, 1500, 4);
        let prices = path.prices();
        assert_eq!(prices.len(), 4);
        assert!(prices.iter().all(|p| *p == 1_000_000));
    }

    #[test]
    fn a_shock_falls_the_price_by_the_scripted_basis_points_and_recovers() {
        let path = PricePath::for_scene(Scene::Shock, 1_000_000, 1500, 4);
        let prices = path.prices();
        // Base at both ends, down fifteen percent in the middle.
        assert_eq!(prices[0], 1_000_000);
        assert_eq!(prices[1], 850_000);
        assert_eq!(prices[2], 850_000);
        assert_eq!(prices[3], 1_000_000);
    }

    #[test]
    fn a_rally_climbs_by_the_scripted_basis_points() {
        let path = PricePath::for_scene(Scene::Rally, 1_000_000, 50, 4);
        let prices = path.prices();
        assert_eq!(prices[0], 1_000_000);
        assert_eq!(prices[1], 995_000);
        assert_eq!(prices[2], 990_000);
        assert_eq!(prices[3], 985_000);
    }

    #[test]
    fn the_script_is_deterministic() {
        let a = PricePath::for_scene(Scene::Shock, 1_000_000, 1500, 5);
        let b = PricePath::for_scene(Scene::Shock, 1_000_000, 1500, 5);
        assert_eq!(a, b);
        assert_eq!(a.prices(), b.prices());
    }

    #[test]
    fn the_book_keeps_the_bid_below_the_ask() {
        let path = PricePath::for_scene(Scene::Shock, 1_000_000, 1500, 4);
        for i in 0..path.steps_bps.len() {
            let (bid, ask) = path.book_at(i);
            assert!(bid < ask, "bid {bid} must be below ask {ask} at step {i}");
        }
    }

    #[test]
    fn the_packets_are_the_feeds_own_itch_bbo_and_parse_back() {
        let path = PricePath::for_scene(Scene::Shock, 1_000_000, 1500, 4);
        let packets = packets_for("AAPL", &path, 7);
        assert_eq!(packets.len(), 4);
        for (i, pkt) in packets.iter().enumerate() {
            assert_eq!(pkt.seq, i as u64 + 1);
            assert_eq!(pkt.source_id, 7);
            let records = parse_itch_record(pkt).expect("the scripted packet parses");
            assert_eq!(records.len(), 1);
            match &records[0] {
                RawRecord::Bbo {
                    symbol,
                    bid_px,
                    ask_px,
                    ..
                } => {
                    assert_eq!(symbol, "AAPL");
                    let (bid, ask) = path.book_at(i);
                    assert_eq!(*bid_px, bid);
                    assert_eq!(*ask_px, ask);
                }
                other => panic!("expected a BBO record, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_price_is_rendered_at_the_feeds_scale() {
        assert_eq!(price_text(1_234_500), "123.4500");
        assert_eq!(price_text(100), "0.0100");
    }

    #[test]
    fn the_scene_words_round_trip_and_an_unknown_scene_is_refused() {
        for scene in [Scene::Stable, Scene::Shock, Scene::Rally] {
            assert_eq!(Scene::parse(scene.as_str()), Some(scene));
        }
        assert_eq!(Scene::parse("moon"), None);
    }

    #[test]
    fn the_module_is_marked_as_simulated() {
        let src = include_str!("market_data_simulator.rs");
        assert!(src.contains("pub const SIMULATED: bool = true;"));
    }
}
