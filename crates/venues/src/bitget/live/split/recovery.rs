//! A split session's start, its recovery's part in the connections, and its
//! end.

use super::connection::{LaneError, LaneEvent, open_push, open_trade};
use super::metrics::SplitMetrics;
use super::{Lanes, Source, SplitTransport, end};
use crate::bitget::live::recovery::{SHUTDOWN_WAIT, give_up};
use crate::bitget::live::{BitgetLiveConfig, Session, Timing, Transport, VENUE};
use crate::live_session::{
    SessionEnd, disconnected, reject_command_during_recovery, retry_until_or_shutdown,
};
use futures_util::future::join_all;
use std::convert::Infallible;
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Utf8Bytes;

/// Open all three connections at once, each within `limit`; the pushes that
/// came before the subscriptions were confirmed are returned. If one fails so
/// do all.
async fn open_lanes(
    config: &BitgetLiveConfig,
    write_limit: Duration,
    limit: Duration,
) -> Result<(Lanes, Vec<Utf8Bytes>), LaneError> {
    // Boxed: opening one takes about 20 KB, which every caller would hold.
    let ((push, backlog), urgent, primary) = tokio::try_join!(
        Box::pin(open_push(config.clone(), write_limit, limit)),
        Box::pin(open_trade(config.clone(), write_limit, limit)),
        Box::pin(open_trade(config.clone(), write_limit, limit)),
    )?;
    Ok((Lanes::new(push, urgent, primary), backlog))
}

impl Transport for SplitTransport {
    async fn open(
        config: &BitgetLiveConfig,
        timing: Timing,
    ) -> Result<(Self, Vec<Utf8Bytes>), String> {
        let (lanes, backlog) = open_lanes(config, timing.lanes.write, timing.handshake).await?;
        let transport = Self {
            lanes: Some(lanes),
            metrics: SplitMetrics::new(),
        };
        Ok((transport, backlog))
    }

    async fn trade(session: &mut Session<Self>) -> Result<Infallible, SessionEnd> {
        let Some(mut lanes) = session.transport.lanes.take() else {
            return Err(disconnected(format!("{VENUE} has no connection")));
        };
        let ended = session.trade_on(&mut lanes).await;
        // For the cancels of a shutdown; a recovery drops them.
        session.transport.lanes = Some(lanes);
        ended
    }

    fn drop_connections(session: &mut Session<Self>, reason: &str) {
        let line = session.transport.metrics.full_recovery(reason);
        eprintln!("{line}");
        if let Some(mut lanes) = session.transport.lanes.take() {
            for conn in lanes.conns_mut() {
                if let Some(write) = conn.abandon_write() {
                    session.time(write);
                }
            }
        }
    }

    async fn reopen(session: &mut Session<Self>) -> Result<Vec<Utf8Bytes>, SessionEnd> {
        let config = session.config.clone();
        let (write_limit, limit) = (session.timing.lanes.write, session.timing.handshake);
        let opened = retry_until_or_shutdown(
            Instant::now() + session.limits.reconnect,
            "Bitget reconnect",
            &mut session.commands,
            &session.output,
            VENUE,
            async || match open_lanes(&config, write_limit, limit).await {
                Err(LaneError::Lost(why)) => Err(why),
                // Not to be tried again.
                opened => Ok(opened),
            },
        );
        let opened = opened.await.ok_or(SessionEnd::Shutdown)?;
        let opened = opened.map_err(|error| give_up(format!("reconnect failed: {error}")))?;
        let (lanes, backlog) = opened.map_err(end)?;
        session.transport.lanes = Some(lanes);
        Ok(backlog)
    }

    async fn wait_poll(session: &mut Session<Self>) -> Result<(), SessionEnd> {
        let Some(mut lanes) = session.transport.lanes.take() else {
            return Err(disconnected(format!("{VENUE} has no connection")));
        };
        let waited = session.wait_poll_on(&mut lanes).await;
        session.transport.lanes = Some(lanes);
        waited
    }

    async fn cancel_at_shutdown(session: &mut Session<Self>) {
        if let Some(mut lanes) = session.transport.lanes.take() {
            let _ = timeout(SHUTDOWN_WAIT, session.cancel_all_on(&mut lanes)).await;
            session.transport.lanes = Some(lanes);
        }
    }

    async fn close(session: &mut Session<Self>) {
        if let Some(mut lanes) = session.transport.lanes.take() {
            let limit = session.timing.lanes.write;
            let writes = join_all(lanes.conns_mut().map(|conn| conn.close(limit))).await;
            for write in writes.into_iter().flatten() {
                session.time(write);
            }
        }
    }

    fn summary(session: &Session<Self>) -> Option<String> {
        let overtakes = session.orders.early_cancel_overtakes;
        Some(session.transport.metrics.summary(overtakes))
    }
}

impl Session<SplitTransport> {
    /// Wait between recovery reads, still reading and pinging every
    /// connection: with one of them lost recovery starts over, so that it
    /// never ends with fewer than all three.
    pub(super) async fn wait_poll_on(&mut self, lanes: &mut Lanes) -> Result<(), SessionEnd> {
        let wake = sleep(self.limits.poll);
        tokio::pin!(wake);
        let timing = self.timing;
        for conn in lanes.conns_mut() {
            if conn.ping_is_due(timing.ping) {
                conn.want_ping(timing.pong_timeout);
            }
        }
        loop {
            let now = Instant::now();
            for conn in lanes.conns_mut() {
                let late = conn.overdue(now).map_or(Ok(()), Err);
                // Only pings: no request is written while recovery runs.
                let written = late.and_then(|()| conn.write_now(&mut Vec::new(), || None));
                written.map_err(|why| disconnected(format!("{VENUE} websocket {why}")))?;
            }
            let deadline = lanes.conns_mut().filter_map(|conn| conn.deadline()).min();
            tokio::select! {
                biased;
                _ = &mut wake => return Ok(()),
                command = self.commands.recv() => {
                    let command = command.ok_or(SessionEnd::Shutdown)?;
                    reject_command_during_recovery(command, &self.output, VENUE);
                }
                event = std::future::poll_fn(|cx| lanes.poll_lanes(cx)) => {
                    self.on_recovery_event(event)?;
                }
                () = sleep_until(deadline.unwrap_or(now)), if deadline.is_some() => {}
            }
        }
    }

    /// One frame while no request is written: any trouble with a connection
    /// ends the wait.
    fn on_recovery_event(&mut self, (_, event): (Source, LaneEvent)) -> Result<(), SessionEnd> {
        match event {
            LaneEvent::Text(text) => {
                let error = self.orders.on_lane_text(&text, self.now());
                let error = self.report(error)?.map(LaneError::from);
                error.map_or(Ok(()), |error| Err(end(error)))
            }
            LaneEvent::Lost(why) => Err(disconnected(why)),
            LaneEvent::Flushed(write) => {
                self.time(write);
                Ok(())
            }
            LaneEvent::Pong | LaneEvent::Other => Ok(()),
        }
    }

    /// Cancel every open order over a healthy connection, if there is one, and
    /// read until all have ended. The sweep that follows settles the rest.
    pub(super) async fn cancel_all_on(&mut self, lanes: &mut Lanes) -> Result<(), SessionEnd> {
        let healthy = super::TRADE_LANES
            .into_iter()
            .find(|lane| lanes.is_healthy(*lane));
        let Some(lane) = healthy else {
            return Ok(());
        };
        let mut frames = self
            .orders
            .cancel_all_frames(self.now())
            .into_iter()
            .peekable();
        while self.orders.has_open_orders() || frames.peek().is_some() {
            if let Some(up) = lanes.up_mut(lane) {
                let mut writes = Vec::new();
                let written = up.conn.write_now(&mut writes, || frames.next());
                writes.into_iter().for_each(|write| self.time(write));
                written.map_err(disconnected)?;
            }
            match std::future::poll_fn(|cx| lanes.poll_lanes(cx)).await {
                // Its successor is subscribed, so it may end.
                (Source::Draining, LaneEvent::Lost(_)) => lanes.push.draining = None,
                event => self.on_recovery_event(event)?,
            }
        }
        Ok(())
    }
}
