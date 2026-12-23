//! What each Bitget connection carries, and which subscriptions the venue has
//! yet to acknowledge.
//!
//! Bitget answers each topic of a `subscribe` with its own
//! `{"event":"subscribe","arg":{...}}` text frame, on the SBE endpoint too. A
//! topic it never answers would otherwise go unrecorded with nothing said.

use super::config::BookChannel;
use anyhow::{Result, bail};
use tokio::time::{Duration, Instant};

/// How long the venue has to acknowledge a subscription, doubling with each
/// request in a row it leaves unanswered up to 32 times this.
pub(super) const ACK_TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });

/// Something one market is subscribed to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Topic {
    Book(BookChannel),
    Trades,
}

impl Topic {
    pub(super) fn parse(name: &str) -> Option<Self> {
        match name {
            "publicTrade" => Some(Self::Trades),
            name => BookChannel::parse(name).ok().map(Self::Book),
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Book(channel) => channel.as_str(),
            Self::Trades => "publicTrade",
        }
    }
}

/// How a recorder's topics are spread over connections to Bitget
/// (`BITGET_TRADE_CONNECTION`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TradeConnection {
    /// Trades have their own, so losing the book connection loses none.
    Separate,
    /// One connection carries everything.
    Shared,
}

impl TradeConnection {
    pub(super) fn parse(value: &str) -> Result<Self> {
        match value.trim() {
            "separate" => Ok(Self::Separate),
            "shared" => Ok(Self::Shared),
            other => bail!(
                "unsupported BITGET_TRADE_CONNECTION {other:?}; use \"separate\" or \"shared\""
            ),
        }
    }

    pub(super) fn lanes(self) -> &'static [Carries] {
        match self {
            Self::Separate => &[Carries::Trades, Carries::Books],
            Self::Shared => &[Carries::Everything],
        }
    }
}

/// The topics one connection carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Carries {
    Books,
    Trades,
    Everything,
}

impl Carries {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Books => "books",
            Self::Trades => "trades",
            Self::Everything => "books and trades",
        }
    }

    pub(super) fn has(self, topic: Topic) -> bool {
        match topic {
            Topic::Book(_) => self.has_books(),
            Topic::Trades => self.has_trades(),
        }
    }

    pub(super) fn has_books(self) -> bool {
        matches!(self, Self::Books | Self::Everything)
    }

    pub(super) fn has_trades(self) -> bool {
        matches!(self, Self::Trades | Self::Everything)
    }

    /// One market's topics on this connection.
    pub(super) fn topics(self, books: &[BookChannel]) -> impl Iterator<Item = Topic> {
        books
            .iter()
            .copied()
            .map(Topic::Book)
            .chain([Topic::Trades])
            .filter(move |&topic| self.has(topic))
    }
}

/// A subscription the venue has not acknowledged.
#[derive(Debug)]
struct Unacked {
    symbol: String,
    topic: Topic,
    asked: Instant,
    /// Requests in a row left unanswered, this one included.
    requests: u32,
    /// Whether it sends data all the same.
    has_data: bool,
}

/// An [`Unacked`] subscription past its time.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Overdue {
    pub(super) symbol: String,
    pub(super) topic: Topic,
    pub(super) requests: u32,
    pub(super) has_data: bool,
}

/// The subscriptions waiting to be acknowledged: none, once a connection has
/// settled, so noting data costs the live path nothing.
#[derive(Debug, Default)]
pub(super) struct Subscriptions {
    unacked: Vec<Unacked>,
}

impl Subscriptions {
    fn find(&mut self, symbol: &str, topic: Topic) -> Option<&mut Unacked> {
        self.unacked
            .iter_mut()
            .find(|waiting| waiting.topic == topic && waiting.symbol == symbol)
    }

    /// A `subscribe` to `topic` was sent.
    pub(super) fn asked(&mut self, symbol: &str, topic: Topic, now: Instant) {
        if let Some(waiting) = self.find(symbol, topic) {
            waiting.asked = now;
            waiting.requests += 1;
            waiting.has_data = false;
            return;
        }
        self.unacked.push(Unacked {
            symbol: symbol.to_owned(),
            topic,
            asked: now,
            requests: 1,
            has_data: false,
        });
    }

    pub(super) fn acked(&mut self, symbol: &str, topic: Topic) {
        self.unacked
            .retain(|waiting| waiting.topic != topic || waiting.symbol != symbol);
    }

    /// `topic` sent something only a working subscription sends.
    pub(super) fn has_data(&mut self, symbol: &str, topic: Topic) {
        if let Some(waiting) = self.find(symbol, topic) {
            waiting.has_data = true;
        }
    }

    /// Forget what was asked of a connection that is gone.
    pub(super) fn forget(&mut self, carried: Carries) {
        self.unacked.retain(|waiting| !carried.has(waiting.topic));
    }

    /// The subscriptions past their time at `now`. One that sends data works,
    /// so it is reported this once and no longer waited for; any other stays
    /// until it is asked for again.
    pub(super) fn overdue(&mut self, now: Instant) -> Vec<Overdue> {
        let mut overdue = Vec::new();
        self.unacked.retain(|waiting| {
            let patience = ACK_TIMEOUT * (1 << (waiting.requests - 1).min(5));
            if now.saturating_duration_since(waiting.asked) < patience {
                return true;
            }
            overdue.push(Overdue {
                symbol: waiting.symbol.clone(),
                topic: waiting.topic,
                requests: waiting.requests,
                has_data: waiting.has_data,
            });
            !waiting.has_data
        });
        overdue
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_topic_is_on_exactly_one_connection() {
        let books = [BookChannel::Books1, BookChannel::Books50];
        for spread in [TradeConnection::Separate, TradeConnection::Shared] {
            let mut topics: Vec<_> = spread
                .lanes()
                .iter()
                .flat_map(|carries| carries.topics(&books))
                .map(Topic::as_str)
                .collect();
            topics.sort_unstable();
            assert_eq!(topics, ["books1", "books50", "publicTrade"], "{spread:?}");
        }
    }

    #[test]
    fn an_unanswered_subscription_is_overdue_less_and_less_often() {
        let start = Instant::now();
        let mut subscriptions = Subscriptions::default();
        subscriptions.asked("BTCUSDT", Topic::Trades, start);
        subscriptions.asked("ETHUSDT", Topic::Trades, start);
        subscriptions.acked("ETHUSDT", Topic::Trades);
        let mut asked = start;
        for (requests, patience) in [(1, 1), (2, 2), (3, 4), (4, 8), (5, 16), (6, 32), (7, 32)] {
            let due = asked + ACK_TIMEOUT * patience;
            assert_eq!(subscriptions.overdue(due - Duration::from_millis(1)), []);
            let expected = Overdue {
                symbol: "BTCUSDT".to_owned(),
                topic: Topic::Trades,
                requests,
                has_data: false,
            };
            assert_eq!(subscriptions.overdue(due), [expected]);
            asked = due;
            subscriptions.asked("BTCUSDT", Topic::Trades, asked);
        }
        subscriptions.forget(Carries::Books);
        assert_eq!(subscriptions.unacked.len(), 1);
        subscriptions.forget(Carries::Trades);
        assert_eq!(subscriptions.unacked.len(), 0);
    }

    #[test]
    fn a_subscription_that_sends_data_is_overdue_once() {
        let start = Instant::now();
        let topic = Topic::Book(BookChannel::Books50);
        let mut subscriptions = Subscriptions::default();
        subscriptions.asked("BTCUSDT", topic, start);
        subscriptions.has_data("BTCUSDT", topic);
        assert!(subscriptions.overdue(start + ACK_TIMEOUT)[0].has_data);
        assert_eq!(subscriptions.overdue(start + ACK_TIMEOUT * 100), []);
    }

    /// Data from before a topic was asked for again says nothing about the new
    /// request, which is asked again if it brings none.
    #[test]
    fn asking_again_forgets_the_data_sent_before() {
        let start = Instant::now();
        let topic = Topic::Book(BookChannel::Books50);
        let mut subscriptions = Subscriptions::default();
        subscriptions.asked("BTCUSDT", topic, start);
        subscriptions.has_data("BTCUSDT", topic);
        subscriptions.asked("BTCUSDT", topic, start);
        for _ in 0..2 {
            let overdue = subscriptions.overdue(start + ACK_TIMEOUT * 2);
            assert_eq!(overdue.len(), 1);
            assert_eq!((overdue[0].requests, overdue[0].has_data), (2, false));
        }
        subscriptions.has_data("BTCUSDT", topic);
        assert!(subscriptions.overdue(start + ACK_TIMEOUT * 2)[0].has_data);
    }
}
