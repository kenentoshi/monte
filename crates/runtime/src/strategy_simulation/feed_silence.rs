//! Holds a simulated strategy while one of its feeds is silent, on the same
//! timer, limits and recovery rules as the live loop. See "Silent feeds" in
//! `docs/architecture/feed-validity.md`.

use crate::live_feed_health::{
    FeedAgePolicy, FeedEnvelopeRef, FeedSilence, ONCHAIN_SNAPSHOT_INTERVAL_NS,
    is_unexpected_snapshot, update_feed_age,
};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataEngine, MarketDataPacket, MarketDataUpdate, SourceExchange};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// How often and how long a feed was held for silence within the run's
/// trading window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub(crate) struct SilentFeedStats {
    pub(crate) holds: usize,
    pub(crate) held_seconds: f64,
}

/// How often an on-chain recorder snapshots each book.
const SNAPSHOT_NS: u64 = ONCHAIN_SNAPSHOT_INTERVAL_NS;

/// A feed's silence limit: the strategy's, else the live default.
pub(crate) fn silence_limit_ns(instrument: &InstrumentId, seconds: Option<f64>) -> u64 {
    let limits = seconds.map(|seconds| (instrument.clone(), seconds));
    FeedSilence::from_seconds(FeedAgePolicy::default(), &limits.into_iter().collect())
        .limit_ns(instrument)
}

/// An on-chain feed with a limit short enough to pass between two of its
/// recorder's snapshots.
///
/// Live, each snapshot resets the timer and ends a hold: it shows the recorder
/// is still following the chain. Replay does not deliver them, but knows when
/// they came. A recorder takes one at every UTC minute of chain time, traded or
/// not, and one that was down fills in the minutes it missed, so the archive
/// has every minute. A limit of a minute or more therefore never runs out.
#[derive(Default)]
struct SnapshotFeed {
    limit_ns: u64,
    /// The later of its last packet and the last snapshot that reset its timer,
    /// which can be the coming one. `None` before its first packet.
    heard_ns: Option<Timestamp>,
}

pub(crate) struct ReplayFeedSilence {
    silence: FeedSilence,
    age_policy: FeedAgePolicy,
    /// Feeds replayed from an external archive. It has one row per live
    /// message, with the live receive time, so nothing about it is inferred
    /// from what Monte's recorders write.
    external_feeds: BTreeSet<InstrumentId>,
    /// Feeds whose book has been heard and whose book rows carry a venue time,
    /// so one without is a recorder's minute image. See
    /// [`Self::is_minute_image`].
    venue_timed_books: BTreeSet<InstrumentId>,
    snapshot_feeds: BTreeMap<InstrumentId, SnapshotFeed>,
    /// The latest packet or check, which a deadline never precedes: a feed can
    /// seed from a book recorded well before the replay starts.
    now_ns: Timestamp,
    start_ns: Timestamp,
    /// When each feed held now went silent.
    held_since: BTreeMap<InstrumentId, Timestamp>,
    stats: BTreeMap<InstrumentId, SilentFeedStats>,
}

impl ReplayFeedSilence {
    pub(crate) fn new(
        mut limits_ns: BTreeMap<InstrumentId, u64>,
        external_feeds: BTreeSet<InstrumentId>,
        start_ns: Timestamp,
    ) -> Self {
        let age_policy = FeedAgePolicy::default();
        let mut snapshot_feeds = BTreeMap::new();
        for (instrument, limit_ns) in &mut limits_ns {
            if !SourceExchange::from_instrument(instrument).is_onchain()
                || external_feeds.contains(instrument)
            {
                continue;
            }
            if *limit_ns >= SNAPSHOT_NS {
                *limit_ns = u64::MAX;
            } else {
                let feed = SnapshotFeed {
                    limit_ns: *limit_ns,
                    heard_ns: None,
                };
                snapshot_feeds.insert(instrument.clone(), feed);
            }
        }
        Self {
            silence: FeedSilence::new(age_policy.clone(), limits_ns),
            age_policy,
            external_feeds,
            venue_timed_books: BTreeSet::new(),
            snapshot_feeds,
            now_ns: 0,
            start_ns,
            held_since: BTreeMap::new(),
            stats: BTreeMap::new(),
        }
    }

    /// Account for `packet` before the engine applies it. Returns whether it
    /// ended its feed's hold.
    pub(crate) fn heard(
        &mut self,
        market_data: &mut MarketDataEngine,
        packet: &MarketDataPacket,
    ) -> bool {
        let instrument = packet.instrument();
        let now_ns = packet.timestamp();
        self.now_ns = self.now_ns.max(now_ns);
        if self.is_minute_image(packet) {
            return false;
        }
        if let Some(quoted_ns) = self.first_equity_image(packet) {
            let feed = FeedEnvelopeRef::direct(instrument);
            self.silence
                .heard_envelope(market_data, feed, None, quoted_ns);
            return false;
        }
        self.silence
            .heard_direct(market_data, instrument, packet, now_ns);
        if !self.snapshot_feeds.is_empty() {
            self.reset_until_snapshot(market_data, instrument, now_ns);
        }
        if self.held_since.is_empty()
            || !self.held_since.contains_key(instrument)
            || !self.silence.last_envelope_was_new(instrument)
            || is_unexpected_snapshot(packet, market_data)
            || update_feed_age(market_data, packet, None, now_ns, &self.age_policy).is_none()
        {
            return false;
        }
        self.end_hold(&instrument.clone(), now_ns);
        true
    }

    /// Whether `packet` is only an off-chain recorder's minute image, which
    /// repeats a book already heard. Live, an image keeps the receive time of
    /// the last depth it holds, so it neither resets the timer nor ends a
    /// hold. Its archived row has the time it was written instead, and no
    /// venue time.
    ///
    /// Some venues send no venue time on any book row, so a row without one is
    /// an image only once the feed's book has shown one. An empty snapshot
    /// drops the book, and the next snapshot is then news whoever wrote it.
    /// Images of a Binance equity are marked as such, so its first can be told
    /// apart too: see [`Self::first_equity_image`].
    fn is_minute_image(&mut self, packet: &MarketDataPacket) -> bool {
        let instrument = packet.instrument();
        if self.external_feeds.contains(instrument) {
            return false;
        }
        let mut only_images = true;
        for update in packet.updates() {
            let snapshot = update.as_book_snapshot();
            if snapshot.is_some_and(|book| book.bids.is_empty() && book.asks.is_empty()) {
                self.venue_timed_books.remove(instrument);
                only_images = false;
            } else if update.header.venue_timestamp_ns.is_some() || is_equity_quote(update) {
                if update.updates_book() && !self.venue_timed_books.contains(instrument) {
                    self.venue_timed_books.insert(instrument.clone());
                }
                only_images = false;
            } else if snapshot.is_none() {
                only_images = false;
            }
        }
        only_images && self.venue_timed_books.contains(instrument)
    }

    /// When the quote that `packet` repeats was received, if `packet` is the
    /// minute image a Binance equity feed gets its book from: a replay that
    /// starts among the images reads one first. The archive has that time, so
    /// the timer counts from it, as in a replay that read the quote itself. The
    /// feed's later images then repeat a book already heard.
    fn first_equity_image(&mut self, packet: &MarketDataPacket) -> Option<Timestamp> {
        let instrument = packet.instrument();
        if self.external_feeds.contains(instrument) || !packet.updates().iter().all(is_equity_image)
        {
            return None;
        }
        self.venue_timed_books.insert(instrument.clone());
        let written_ns = packet.timestamp();
        let quoted_ns = packet.updates()[0].header.source_received_timestamp_ns;
        Some(quoted_ns.map_or(written_ns, |quoted_ns| quoted_ns.min(written_ns)))
    }

    /// Reset an on-chain feed's timer at `at_ns`, when a packet or snapshot
    /// came, and again at the next snapshot if that comes within the limit.
    fn reset_until_snapshot(
        &mut self,
        market_data: &MarketDataEngine,
        instrument: &InstrumentId,
        at_ns: Timestamp,
    ) {
        let Some(feed) = self.snapshot_feeds.get_mut(instrument) else {
            return;
        };
        let snapshot_ns = next_snapshot_ns(at_ns);
        let heard_ns = match snapshot_ns - at_ns <= feed.limit_ns {
            true => snapshot_ns,
            false => at_ns,
        };
        feed.heard_ns = Some(heard_ns);
        self.silence.heard_envelope(
            market_data,
            FeedEnvelopeRef::direct(instrument),
            None,
            heard_ns,
        );
    }

    /// When the next snapshot ends a hold on an on-chain feed.
    fn next_release_ns(&self) -> Option<Timestamp> {
        self.held_since
            .iter()
            .filter(|(instrument, _)| self.snapshot_feeds.contains_key(*instrument))
            .map(|(_, &since_ns)| next_snapshot_ns(since_ns))
            .min()
    }

    /// End the hold on each on-chain feed that a snapshot has reached by
    /// `now_ns`, and return those feeds.
    pub(crate) fn release_on_snapshot(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: Timestamp,
    ) -> Vec<InstrumentId> {
        if self.next_release_ns().is_none_or(|due_ns| due_ns > now_ns) {
            return Vec::new();
        }
        let released: Vec<_> = self
            .held_since
            .iter()
            .filter(|&(instrument, &since_ns)| {
                self.snapshot_feeds.contains_key(instrument) && next_snapshot_ns(since_ns) <= now_ns
            })
            .map(|(instrument, _)| instrument.clone())
            .collect();
        for instrument in &released {
            market_data.set_feed_stale(instrument, false);
            self.reset_until_snapshot(market_data, instrument, now_ns);
            self.end_hold(instrument, now_ns);
        }
        released
    }

    /// When the next feed outlasts its limit, or a snapshot ends a hold.
    pub(crate) fn next_check_ns(&self) -> Option<Timestamp> {
        self.silence
            .next_check_ns()
            .filter(|&check_ns| check_ns < Timestamp::MAX)
            .into_iter()
            .chain(self.next_release_ns())
            .min()
            .map(|check_ns| check_ns.max(self.now_ns))
    }

    /// Whether a check at `now_ns` would hold or release a feed that `reads`
    /// accepts.
    pub(crate) fn is_due(&self, now_ns: Timestamp, reads: impl Fn(&InstrumentId) -> bool) -> bool {
        self.silence.newly_silent(now_ns).any(&reads)
            || self.held_since.iter().any(|(instrument, &since_ns)| {
                self.snapshot_feeds.contains_key(instrument)
                    && next_snapshot_ns(since_ns) <= now_ns
                    && reads(instrument)
            })
    }

    /// Mark stale each feed that has outlasted its limit by `now_ns`, and
    /// return those that were not stale before.
    pub(crate) fn hold_silent(
        &mut self,
        market_data: &mut MarketDataEngine,
        now_ns: Timestamp,
    ) -> Vec<InstrumentId> {
        self.now_ns = self.now_ns.max(now_ns);
        // A feed seeded from a book recorded well before the replay starts has
        // had snapshots since.
        let snapshot_ns = now_ns - now_ns % SNAPSHOT_NS;
        let behind: Vec<_> = self
            .snapshot_feeds
            .iter()
            .filter(|(instrument, feed)| {
                feed.heard_ns.is_some_and(|heard_ns| heard_ns < snapshot_ns)
                    && !self.held_since.contains_key(*instrument)
            })
            .map(|(instrument, _)| instrument.clone())
            .collect();
        for instrument in &behind {
            self.reset_until_snapshot(market_data, instrument, snapshot_ns);
        }
        let held: Vec<_> = self
            .silence
            .hold_silent(market_data, now_ns)
            .into_iter()
            .map(|hold| hold.instrument)
            .collect();
        for instrument in &held {
            self.held_since.insert(instrument.clone(), now_ns);
        }
        held
    }

    fn end_hold(&mut self, instrument: &InstrumentId, now_ns: Timestamp) {
        let Some(since_ns) = self.held_since.remove(instrument) else {
            return;
        };
        let held_ns = now_ns.saturating_sub(since_ns.max(self.start_ns));
        if held_ns == 0 {
            return;
        }
        let stats = self.stats.entry(instrument.clone()).or_default();
        stats.holds += 1;
        stats.held_seconds += held_ns as f64 / 1e9;
    }

    /// Count the holds still open at `end_ns`.
    pub(crate) fn finish(&mut self, end_ns: Timestamp) {
        for instrument in self.held_since.keys().cloned().collect::<Vec<_>>() {
            self.end_hold(&instrument, end_ns);
        }
    }

    /// The feeds held in the trading window that `reads` accepts.
    pub(crate) fn stats(
        &self,
        reads: impl Fn(&InstrumentId) -> bool,
    ) -> BTreeMap<InstrumentId, SilentFeedStats> {
        self.stats
            .iter()
            .filter(|(instrument, _)| reads(instrument))
            .map(|(instrument, stats)| (instrument.clone(), *stats))
            .collect()
    }
}

/// Whether `update` is a book the Binance equity recorder repeated.
fn is_equity_image(update: &MarketDataUpdate) -> bool {
    update.header.source_exchange == SourceExchange::BinanceEquity
        && update.is_recorder_book_snapshot()
}

/// Whether `update` is a book Binance quoted for an equity. That recorder marks
/// its images, so a quote is known as one even without a venue time.
fn is_equity_quote(update: &MarketDataUpdate) -> bool {
    update.header.source_exchange == SourceExchange::BinanceEquity
        && update.as_book_snapshot().is_some()
        && !update.is_recorder_book_snapshot()
}

/// The first snapshot after `at_ns`.
fn next_snapshot_ns(at_ns: Timestamp) -> Timestamp {
    at_ns - at_ns % SNAPSHOT_NS + SNAPSHOT_NS
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_feed::{BookSnapshot, FeedBookLevel};
    use monte_signals::SignalRegistry;

    const SECOND: u64 = 1_000_000_000;
    const FAST: &str = "BINANCE.MONUSDTP";
    const SLOW: &str = "COINBASE.MONUSD";
    const ONCHAIN: &str = "KURU2.MONUSDC";
    const EQUITY: &str = "BINANCE_EQUITY.SPY";

    fn setup(limits: &[(&str, f64)], start_ns: u64) -> (MarketDataEngine, ReplayFeedSilence) {
        setup_with_external(limits, &[], start_ns)
    }

    fn setup_with_external(
        limits: &[(&str, f64)],
        external: &[&str],
        start_ns: u64,
    ) -> (MarketDataEngine, ReplayFeedSilence) {
        let instruments = [FAST, SLOW, ONCHAIN, EQUITY].map(InstrumentId::from);
        let limits: BTreeMap<_, _> = limits.iter().copied().collect();
        let limits_ns = instruments
            .iter()
            .map(|id| {
                (
                    id.clone(),
                    silence_limit_ns(id, limits.get(id.as_str()).copied()),
                )
            })
            .collect();
        let external = external.iter().copied().map(InstrumentId::from).collect();
        let silence = ReplayFeedSilence::new(limits_ns, external, start_ns);
        let engine = MarketDataEngine::from_signal_configs(
            &[],
            instruments.to_vec(),
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        (engine, silence)
    }

    fn book(instrument: &str, timestamp: u64) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
            timestamp,
            InstrumentId::from(instrument),
            vec![FeedBookLevel::aggregate(1.0, 1.0)],
            vec![FeedBookLevel::aggregate(1.1, 1.0)],
        ))])
    }

    #[test]
    fn a_configured_limit_replaces_the_default() {
        let (mut engine, mut silence) = setup(&[(FAST, 2.0)], 0);
        for instrument in [FAST, SLOW, ONCHAIN] {
            silence.heard(&mut engine, &book(instrument, 100 * SECOND));
        }
        // Exactly at the limit is not yet silent.
        assert_eq!(silence.next_check_ns(), Some(102 * SECOND + 1));
        assert!(silence.hold_silent(&mut engine, 102 * SECOND).is_empty());
        assert!(silence.is_due(102 * SECOND + 1, |id| id.as_str() == FAST));
        assert!(!silence.is_due(102 * SECOND + 1, |id| id.as_str() == SLOW));
        assert_eq!(
            silence.hold_silent(&mut engine, 102 * SECOND + 1),
            [InstrumentId::from(FAST)]
        );
        // The off-chain default is 30 s. Snapshots keep the on-chain feed fresh.
        assert_eq!(silence.next_check_ns(), Some(130 * SECOND + 1));
        assert_eq!(
            silence.hold_silent(&mut engine, 130 * SECOND + 1),
            [InstrumentId::from(SLOW)]
        );
        assert_eq!(silence.next_check_ns(), None);
        assert!(!engine.feed_is_stale(&InstrumentId::from(ONCHAIN)));
    }

    #[test]
    fn an_update_ends_only_its_own_feeds_hold() {
        let (mut engine, mut silence) = setup(&[(FAST, 2.0), (SLOW, 2.0)], 101 * SECOND);
        silence.heard(&mut engine, &book(FAST, 98 * SECOND));
        silence.heard(&mut engine, &book(SLOW, 98 * SECOND));
        assert_eq!(silence.hold_silent(&mut engine, 100 * SECOND + 1).len(), 2);
        assert!(silence.hold_silent(&mut engine, 101 * SECOND).is_empty());

        assert!(silence.heard(&mut engine, &book(FAST, 104 * SECOND)));
        assert!(!silence.heard(&mut engine, &book(FAST, 105 * SECOND)));
        assert!(!engine.feed_is_stale(&InstrumentId::from(FAST)));
        assert!(engine.feed_is_stale(&InstrumentId::from(SLOW)));
        assert_eq!(silence.next_check_ns(), Some(107 * SECOND + 1));

        // Only time held inside the trading window counts.
        silence.finish(111 * SECOND);
        let stats = silence.stats(|_| true);
        let held = |id: &str| {
            (
                stats[&InstrumentId::from(id)].holds,
                stats[&InstrumentId::from(id)].held_seconds,
            )
        };
        assert_eq!(held(FAST), (1, 3.0));
        assert_eq!(held(SLOW), (1, 10.0));
        assert_eq!(silence.stats(|id| id.as_str() == FAST).len(), 1);
    }

    fn venue_timed(packet: MarketDataPacket) -> MarketDataPacket {
        let venue_ns = packet.timestamp() - 1;
        let mut updates = packet.updates().to_vec();
        for update in &mut updates {
            update.header.venue_timestamp_ns = Some(venue_ns);
        }
        MarketDataPacket::new(updates)
    }

    fn empty_book(instrument: &str, timestamp: u64) -> MarketDataPacket {
        MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
            timestamp,
            InstrumentId::from(instrument),
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        ))])
    }

    /// A recorder keeps writing its minute image after the venue's depth
    /// stops. It must neither delay the hold nor end it, as live.
    #[test]
    fn a_minute_image_neither_resets_the_timer_nor_ends_a_hold() {
        let (mut engine, mut silence) = setup(&[], 0);
        let fast = InstrumentId::from(FAST);
        silence.heard(&mut engine, &venue_timed(book(FAST, 100 * SECOND)));
        silence.heard(&mut engine, &book(FAST, 120 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(130 * SECOND + 1));
        assert_eq!(silence.hold_silent(&mut engine, 130 * SECOND + 1).len(), 1);
        for minute in [180, 240] {
            assert!(!silence.heard(&mut engine, &book(FAST, minute * SECOND)));
            assert!(engine.feed_is_stale(&fast));
        }
        assert!(silence.heard(&mut engine, &venue_timed(book(FAST, 250 * SECOND))));
        assert!(!engine.feed_is_stale(&fast));
    }

    /// The same for the minute images of a real `BINANCE_EQUITY` recording,
    /// which replay at the time they were written, not at their quote's.
    #[test]
    fn a_replayed_equity_image_neither_resets_the_timer_nor_ends_a_hold() {
        let archive = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/market_data"
        );
        // 2026-12-31T14:59:00Z and 15:02:00Z.
        let packets = monte_market_data::replay::HistoricalReplayRun::from_paths(
            Some(archive.into()),
            vec![InstrumentId::from(EQUITY)],
            1_798_729_140_000_000_000,
            1_798_729_320_000_000_000,
        )
        .unwrap()
        .load_packets()
        .unwrap();
        let equity = InstrumentId::from(EQUITY);
        let (mut engine, mut silence) = setup(&[], 0);
        let mut images = 0;
        for packet in packets {
            let has_book = packet
                .updates()
                .iter()
                .filter_map(MarketDataUpdate::as_book_snapshot)
                .any(|book| !book.bids.is_empty());
            let venue_time = packet.updates()[0].header.venue_timestamp_ns;
            if !has_book || venue_time.is_some() {
                silence.heard(&mut engine, &packet);
                continue;
            }
            images += 1;
            // On time, it leaves the timer alone.
            let check_ns = silence.next_check_ns();
            assert!(check_ns.is_some_and(|check_ns| check_ns > packet.timestamp()));
            assert!(!silence.heard(&mut engine, &packet));
            assert_eq!(silence.next_check_ns(), check_ns);
            // Repeated once the feed is silent, it does not end the hold.
            let silent_ns = check_ns.unwrap();
            assert_eq!(silence.hold_silent(&mut engine, silent_ns).len(), 1);
            assert!(!silence.heard(&mut engine, &packet));
            assert!(engine.feed_is_stale(&equity));
        }
        assert!(images >= 1, "the recording has no image");
    }

    /// The minute image that a recorder wrote at `written_ns` of the equity
    /// quote it received at `quoted_ns`.
    fn equity_image(written_ns: u64, quoted_ns: u64) -> MarketDataPacket {
        let quote = book(EQUITY, written_ns);
        let mut image = MarketDataUpdate::recorder_book_snapshot(
            quote.updates()[0].as_book_snapshot().unwrap().clone(),
        );
        image.header.source_received_timestamp_ns = Some(quoted_ns);
        MarketDataPacket::new(vec![image])
    }

    /// What a replay of `packets` from `start_ns` makes of the feed: whether it
    /// is held once the replay has reached `start_ns`, then each change after
    /// that and when. As a replay does, it reads the last book before its start
    /// first.
    fn equity_holds(packets: &[MarketDataPacket], limit: f64, start_ns: u64) -> Vec<(u64, bool)> {
        let equity = InstrumentId::from(EQUITY);
        let (mut engine, mut silence) = setup(&[(EQUITY, limit)], start_ns);
        let first = packets.partition_point(|packet| packet.timestamp() <= start_ns);
        let mut stale = Vec::new();
        let mut note = |at_ns: u64, engine: &MarketDataEngine| {
            let held = engine.feed_is_stale(&equity);
            if stale.last().is_none_or(|&(_, last)| last != held) {
                stale.push((at_ns, held));
            }
        };
        for packet in &packets[first.saturating_sub(1)..] {
            while let Some(check_ns) = silence.next_check_ns()
                && check_ns < packet.timestamp()
            {
                silence.hold_silent(&mut engine, check_ns);
                note(check_ns, &engine);
            }
            silence.heard(&mut engine, packet);
            note(packet.timestamp(), &engine);
        }
        let started = stale.partition_point(|&(at_ns, _)| at_ns <= start_ns);
        let mut seen = stale.split_off(started.saturating_sub(1));
        seen[0].0 = start_ns;
        seen
    }

    /// Wherever a replay of an equity starts, it holds and releases the feed
    /// when a replay of the whole recording does. One that starts among the
    /// minute images first reads an image, whose quote can be past the limit.
    #[test]
    fn an_equity_replay_holds_alike_wherever_it_starts() {
        for venue_time in [true, false] {
            let quote = |second: u64| match venue_time {
                true => venue_timed(book(EQUITY, second * SECOND)),
                false => book(EQUITY, second * SECOND),
            };
            let image = |written: u64, quoted: u64| equity_image(written * SECOND, quoted * SECOND);
            let mut packets: Vec<_> = (1..=50).map(quote).collect();
            packets.extend([60, 120, 180].map(|minute| image(minute, 50)));
            packets.extend((200..=230).map(quote));
            packets.push(image(240, 230));
            // The quote expired, and a new one came.
            packets.push(empty_book(EQUITY, 300 * SECOND));
            packets.extend([310, 320].map(quote));
            packets.push(image(360, 320));
            packets.push(quote(600));
            for (limit, expected) in [
                (
                    30.0,
                    vec![
                        (1, false),
                        (80, true),
                        (200, false),
                        (260, true),
                        (300, false),
                    ],
                ),
                (120.0, vec![(1, false), (170, true), (200, false)]),
            ] {
                let whole = equity_holds(&packets, limit, SECOND);
                let at = |(second, held): (u64, bool)| (second * SECOND + u64::from(held), held);
                let expected: Vec<_> = expected.into_iter().map(at).collect();
                assert_eq!(whole[..expected.len()], expected, "{limit}");
                for start_ns in [
                    60 * SECOND + 1,
                    90 * SECOND,
                    120 * SECOND + 1,
                    179 * SECOND,
                    190 * SECOND,
                    250 * SECOND,
                    400 * SECOND,
                ] {
                    let before = whole.partition_point(|&(at_ns, _)| at_ns <= start_ns) - 1;
                    let mut expected = whole[before..].to_vec();
                    expected[0].0 = start_ns;
                    assert_eq!(
                        equity_holds(&packets, limit, start_ns),
                        expected,
                        "from {start_ns} with {limit} s, venue time {venue_time}"
                    );
                }
            }
        }
    }

    /// A first image never counts as heard after the time it replays at, and one
    /// without its quote's time counts from its own.
    #[test]
    fn a_first_equity_image_is_never_newer_than_its_own_time() {
        for (quoted_ns, heard_ns) in [
            (Some(200 * SECOND), 100 * SECOND),
            (None, 100 * SECOND),
            (Some(95 * SECOND), 95 * SECOND),
        ] {
            let (mut engine, mut silence) = setup(&[], 0);
            let packet = equity_image(100 * SECOND, 0)
                .map_updates(|update| update.header.source_received_timestamp_ns = quoted_ns);
            assert!(!silence.heard(&mut engine, &packet));
            assert_eq!(silence.next_check_ns(), Some(heard_ns + 30 * SECOND + 1));
        }
    }

    /// Binance spot's partial depth is all snapshots without a venue time.
    #[test]
    fn a_book_that_never_has_a_venue_time_still_counts() {
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &book(FAST, 100 * SECOND));
        silence.heard(&mut engine, &book(FAST, 120 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(150 * SECOND + 1));
        assert_eq!(silence.hold_silent(&mut engine, 150 * SECOND + 1).len(), 1);
        assert!(silence.heard(&mut engine, &book(FAST, 160 * SECOND)));
    }

    /// Some venues reseed a lost book with a snapshot that has no venue time.
    #[test]
    fn a_snapshot_after_the_book_is_lost_counts() {
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &venue_timed(book(FAST, 100 * SECOND)));
        silence.heard(&mut engine, &empty_book(FAST, 110 * SECOND));
        silence.heard(&mut engine, &book(FAST, 120 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(150 * SECOND + 1));
    }

    /// An on-chain market goes quiet at 100 s. Its recorder's snapshots at 120 s
    /// and 180 s reset the timer and end a hold, as live, whether or not the
    /// limit had run out.
    #[test]
    fn a_snapshot_resets_an_onchain_timer_and_ends_its_hold() {
        let onchain = InstrumentId::from(ONCHAIN);
        let (mut engine, mut silence) = setup(&[(ONCHAIN, 25.0)], 0);
        silence.heard(&mut engine, &book(ONCHAIN, 100 * SECOND));
        // The snapshot at 120 s is within the limit.
        assert_eq!(silence.next_check_ns(), Some(145 * SECOND + 1));
        assert_eq!(
            silence.hold_silent(&mut engine, 145 * SECOND + 1),
            std::slice::from_ref(&onchain)
        );
        assert_eq!(silence.next_check_ns(), Some(180 * SECOND));
        assert!(!silence.is_due(180 * SECOND - 1, |_| true));
        assert!(silence.is_due(180 * SECOND, |id| *id == onchain));
        assert!(!silence.is_due(180 * SECOND, |id| id.as_str() == FAST));
        assert_eq!(
            silence.release_on_snapshot(&mut engine, 180 * SECOND),
            std::slice::from_ref(&onchain)
        );
        assert!(!engine.feed_is_stale(&onchain));
        // Quiet again after it, until an update.
        assert_eq!(silence.next_check_ns(), Some(205 * SECOND + 1));
        assert_eq!(silence.hold_silent(&mut engine, 205 * SECOND + 1).len(), 1);
        assert!(silence.heard(&mut engine, &book(ONCHAIN, 210 * SECOND)));
        assert!(!engine.feed_is_stale(&onchain));
        assert_eq!(silence.stats(|_| true)[&onchain].holds, 2);
    }

    #[test]
    fn snapshots_keep_an_onchain_feed_fresh_under_a_limit_of_a_minute_or_more() {
        for limit in [60.0, 90.0] {
            let (mut engine, mut silence) = setup(&[(ONCHAIN, limit)], 0);
            silence.heard(&mut engine, &book(ONCHAIN, 100 * SECOND));
            assert_eq!(silence.next_check_ns(), None);
        }
    }

    /// An external archive of an on-chain feed holds only what its publisher
    /// sent, so no snapshot is assumed under a long limit or a short one.
    #[test]
    fn an_external_onchain_feed_has_no_assumed_snapshots() {
        for (limits, silent_ns) in [
            (vec![], 190 * SECOND + 1),
            (vec![(ONCHAIN, 25.0)], 125 * SECOND + 1),
        ] {
            let (mut engine, mut silence) = setup_with_external(&limits, &[ONCHAIN], 0);
            silence.heard(&mut engine, &book(ONCHAIN, 100 * SECOND));
            assert_eq!(silence.next_check_ns(), Some(silent_ns));
            assert_eq!(silence.hold_silent(&mut engine, silent_ns).len(), 1);
            assert_eq!(silence.next_check_ns(), None);
            assert!(
                silence
                    .release_on_snapshot(&mut engine, 600 * SECOND)
                    .is_empty()
            );
            assert!(engine.feed_is_stale(&InstrumentId::from(ONCHAIN)));
        }
    }

    /// A publisher can send a venue time on some snapshots only. Each one
    /// counts, as live.
    #[test]
    fn an_external_snapshot_without_a_venue_time_counts() {
        let (mut engine, mut silence) = setup_with_external(&[], &[FAST], 0);
        silence.heard(&mut engine, &venue_timed(book(FAST, 100 * SECOND)));
        silence.heard(&mut engine, &book(FAST, 120 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(150 * SECOND + 1));
    }

    /// The seed is as of 100 s and the replay starts at 610 s, 10 s after a
    /// snapshot the timer must count from.
    #[test]
    fn an_old_onchain_seed_counts_the_snapshots_since() {
        let (mut engine, mut silence) = setup(&[(ONCHAIN, 25.0)], 0);
        silence.heard(&mut engine, &book(ONCHAIN, 100 * SECOND));
        silence.heard(&mut engine, &book(FAST, 610 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(610 * SECOND));
        assert!(silence.hold_silent(&mut engine, 610 * SECOND).is_empty());
        assert_eq!(silence.next_check_ns(), Some(625 * SECOND + 1));
    }

    /// A book recorded before the replay starts seeds a feed that is already
    /// past its limit. The check must not run in the past.
    #[test]
    fn a_check_never_runs_before_the_latest_packet() {
        let (mut engine, mut silence) = setup(&[], 0);
        silence.heard(&mut engine, &book(SLOW, 10 * SECOND));
        silence.heard(&mut engine, &book(FAST, 100 * SECOND));
        assert_eq!(silence.next_check_ns(), Some(100 * SECOND));
    }
}
