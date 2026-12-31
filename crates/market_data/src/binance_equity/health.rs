//! The recorder's health file: whether its websocket works, and when each kind
//! of frame last arrived.
//!
//! The recorder stays up while Binance refuses it (see `super`), so its unit
//! being active says nothing about whether it is recording. A supervisor reads
//! this file instead. Times are Unix seconds.

use anyhow::{Context, Result};
use serde::Serialize;
use std::path::{Path, PathBuf};

/// A gap between two valid quotes longer than this starts a new
/// `quote_active_since_epoch`: the market was closed, not slow.
const QUOTE_BREAK_SECONDS: f64 = 1_500.0;

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(super) struct Health {
    /// The handshake succeeded, Binance accepted every subscription, and
    /// an event or Pong arrived since.
    pub(super) ws_connected: bool,
    /// When `ws_connected` last turned false. A failed attempt while it is
    /// already false leaves it alone, so it measures the whole outage.
    pub(super) ws_disconnected_since_epoch: Option<f64>,
    /// Open connections lost without the recorder meaning to, each of which
    /// started reconnecting. Attempts refused while reconnecting, and the
    /// planned daily change of connection, do not count.
    pub(super) ws_reconnects_total: u64,
    pub(super) started_epoch: f64,
    /// The last event the recorder subscribed, or Pong. A Close, a Ping, and
    /// the answer to a subscription do not count: a server that accepts and
    /// then drops every connection sends those. Neither does an event of an
    /// equity it did not subscribe, or one without its data.
    pub(super) last_frame_epoch: Option<f64>,
    pub(super) last_pong_epoch: Option<f64>,
    /// The last usable two-sided quote of any equity.
    pub(super) last_quote_epoch: Option<f64>,
    pub(super) quote_active_since_epoch: Option<f64>,
    pub(super) updated_epoch: f64,
}

impl Health {
    pub(super) fn new(now: f64) -> Self {
        Self {
            ws_connected: false,
            ws_disconnected_since_epoch: Some(now),
            ws_reconnects_total: 0,
            started_epoch: now,
            last_frame_epoch: None,
            last_pong_epoch: None,
            last_quote_epoch: None,
            quote_active_since_epoch: None,
            updated_epoch: now,
        }
    }

    /// Whether this changed anything.
    pub(super) fn connected(&mut self) -> bool {
        let changed = !self.ws_connected;
        self.ws_connected = true;
        self.ws_disconnected_since_epoch = None;
        changed
    }

    pub(super) fn disconnected(&mut self, now: f64) {
        if self.ws_connected {
            self.ws_connected = false;
            self.ws_disconnected_since_epoch = Some(now);
        }
    }

    pub(super) fn frame(&mut self, now: f64) {
        self.last_frame_epoch = Some(now);
    }

    pub(super) fn pong(&mut self, now: f64) {
        self.last_pong_epoch = Some(now);
        self.last_frame_epoch = Some(now);
    }

    pub(super) fn quote(&mut self, now: f64) {
        if self
            .last_quote_epoch
            .is_none_or(|last| now - last > QUOTE_BREAK_SECONDS)
        {
            self.quote_active_since_epoch = Some(now);
        }
        self.last_quote_epoch = Some(now);
    }
}

/// Where the health file goes, if anywhere.
pub(super) struct HealthFile {
    path: Option<PathBuf>,
    failed: bool,
}

impl HealthFile {
    pub(super) fn new(path: Option<PathBuf>) -> Self {
        Self {
            path,
            failed: false,
        }
    }

    /// Write `health` as of `now`. A failure is reported once and recording
    /// goes on: the file then ages, which is what a supervisor looks for.
    pub(super) fn write(&mut self, health: &mut Health, now: f64) {
        health.updated_epoch = now;
        let Some(path) = &self.path else {
            return;
        };
        let written = serde_json::to_vec(health)
            .context("failed to encode the health file")
            .and_then(|json| write_atomically(path, &json));
        if let Err(error) = &written
            && !self.failed
        {
            eprintln!("Binance equity: {error:#}");
        }
        self.failed = written.is_err();
    }
}

/// Replace `path` with `contents`, so a reader sees the old file or the new
/// one and never part of either.
pub(super) fn write_atomically(path: &Path, contents: &[u8]) -> Result<()> {
    let describe = || format!("failed to write {}", path.display());
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(describe)?;
    }
    let mut name = path.file_name().with_context(describe)?.to_os_string();
    name.push(format!(".{}.tmp", std::process::id()));
    let temporary = path.with_file_name(name);
    std::fs::write(&temporary, contents)
        .and_then(|()| std::fs::rename(&temporary, path))
        .inspect_err(|_| {
            let _ = std::fs::remove_file(&temporary);
        })
        .with_context(describe)
}
