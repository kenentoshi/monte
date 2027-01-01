use std::env;
use std::fmt;
use std::path::PathBuf;

use monte_market_data::nats_auth::{NatsUrl, parse_nats_url, redact_nats_url};
use monte_market_data::shm::{is_shm_url, parse_shm_namespace};
use monte_strategy::StrategyMode;

use super::CliError;

const MARKET_DATA_URL_FLAG: &str = "--market-data-url";
const MARKET_DATA_URL_ENV: &str = "MARKET_DATA_FEED_URL";
const DISABLE_NATS_COMMS_FLAG: &str = "--disable-nats-comms";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CliArgs {
    pub(super) config_path: PathBuf,
    pub(super) strategy_path: PathBuf,
    pub(super) secrets_env_path: Option<PathBuf>,
    /// `--output-dir`: where a live or shadow run writes its files. Unset means
    /// `/data/post_trade/<strategy name>`.
    pub(super) output_dir: Option<PathBuf>,
    pub(super) mode: CliMode,
    pub(super) prod_strategy_id: u64,
}

impl CliArgs {
    pub(super) fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, CliError> {
        let mut config_path = None;
        let mut strategy_path = None;
        let mut secrets_env_path = None;
        let mut output_dir = None;
        let mut mode = None;
        let mut prod_strategy_id = 0;
        let mut nats_label = env::var("NATS_URL")
            .or_else(|_| env::var("NATS_ADDR"))
            .unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned());
        let mut market_data_url = None;
        let mut disable_nats_comms = false;
        let mut subjects = Vec::new();
        let mut max_messages = None;
        let mut status_every_messages = 1_000;
        let mut strategy_status_subject = None;
        let mut strategy_control_subject = None;
        let mut initial_strategy_mode = Some(StrategyMode::Stopped);
        let mut busy_poll = false;
        let mut pin_cpu = None;
        let mut allow_unauthenticated_nats = false;
        let mut sim_config_path = None;
        let mut disable_kuru2_reconcile = false;
        let mut args = args.into_iter();

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--config" => {
                    let Some(path) = args.next() else {
                        return Err(CliError::Usage("--config requires a path".to_owned()));
                    };
                    config_path = Some(PathBuf::from(path));
                }
                "--strategy" | "--strategy-json" => {
                    strategy_path = Some(PathBuf::from(next_cli_value(&mut args, arg.as_str())?));
                }
                "--secrets-env" | "--env-file" => {
                    let Some(path) = args.next() else {
                        return Err(CliError::Usage(format!("{arg} requires a path")));
                    };
                    secrets_env_path = Some(PathBuf::from(path));
                }
                "--prod-strategy-id" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--prod-strategy-id requires an unsigned integer".to_owned(),
                        ));
                    };
                    prod_strategy_id = value.parse::<u64>().map_err(|_| {
                        CliError::Usage(
                            "--prod-strategy-id requires an unsigned integer".to_owned(),
                        )
                    })?;
                }
                "--nats-url" | "--nats-addr" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(format!(
                            "{arg} requires a URL or host:port"
                        )));
                    };
                    nats_label = value;
                }
                MARKET_DATA_URL_FLAG => {
                    let value = next_cli_value(&mut args, MARKET_DATA_URL_FLAG)?;
                    if value.starts_with("--") {
                        return Err(CliError::Usage(format!("{arg} requires a value")));
                    }
                    if market_data_url.replace(value).is_some() {
                        return Err(given_twice(&arg));
                    }
                }
                DISABLE_NATS_COMMS_FLAG => {
                    if std::mem::replace(&mut disable_nats_comms, true) {
                        return Err(given_twice(&arg));
                    }
                }
                "--allow-unauthenticated-nats" => allow_unauthenticated_nats = true,
                "--disable-kuru2-reconcile" => disable_kuru2_reconcile = true,
                "--subject" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage("--subject requires a subject".to_owned()));
                    };
                    subjects.push(value);
                }
                "--clear-subjects" => subjects.clear(),
                "--max-messages" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--max-messages requires an unsigned integer".to_owned(),
                        ));
                    };
                    max_messages = Some(value.parse::<u64>().map_err(|_| {
                        CliError::Usage("--max-messages requires an unsigned integer".to_owned())
                    })?);
                }
                "--status-every-messages" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--status-every-messages requires an unsigned integer".to_owned(),
                        ));
                    };
                    status_every_messages = value.parse::<u64>().map_err(|_| {
                        CliError::Usage(
                            "--status-every-messages requires an unsigned integer".to_owned(),
                        )
                    })?;
                }
                "--strategy-status-subject" => {
                    strategy_status_subject =
                        Some(next_cli_value(&mut args, "--strategy-status-subject")?);
                }
                "--strategy-control-subject" => {
                    strategy_control_subject =
                        Some(next_cli_value(&mut args, "--strategy-control-subject")?);
                }
                "--output-dir" => {
                    output_dir = Some(PathBuf::from(next_cli_value(&mut args, "--output-dir")?));
                }
                "--initial-strategy-mode" => {
                    let value = next_cli_value(&mut args, "--initial-strategy-mode")?;
                    initial_strategy_mode = Some(parse_initial_strategy_mode(&value)?);
                }
                "--busy-poll" => busy_poll = true,
                "--pin-cpu" => {
                    let value = next_cli_value(&mut args, "--pin-cpu")?;
                    pin_cpu = Some(value.parse::<usize>().map_err(|_| {
                        CliError::Usage("--pin-cpu requires a CPU number".to_owned())
                    })?);
                }
                "--validate-only" => set_mode(&mut mode, CliMode::ValidateOnly)?,
                "--dry-run" => set_mode(&mut mode, CliMode::DryRun)?,
                "--shadow-live" => set_mode(
                    &mut mode,
                    CliMode::ShadowLive(ShadowLiveSettings::default()),
                )?,
                "--live-sim" => set_mode(
                    &mut mode,
                    CliMode::LiveSim {
                        settings: ShadowLiveSettings::default(),
                        sim_config: None,
                    },
                )?,
                "--live" => set_mode(&mut mode, CliMode::Live(ShadowLiveSettings::default()))?,
                "--sim-config" => {
                    sim_config_path =
                        Some(PathBuf::from(next_cli_value(&mut args, "--sim-config")?));
                }
                "--help" | "-h" => return Err(CliError::Usage(usage().to_owned())),
                unknown => {
                    return Err(CliError::Usage(format!(
                        "unknown argument {unknown}\n{}",
                        usage()
                    )));
                }
            }
        }

        if sim_config_path.is_some() && !matches!(mode, Some(CliMode::LiveSim { .. })) {
            return Err(CliError::Usage(
                "--sim-config requires --live-sim".to_owned(),
            ));
        }
        if prod_strategy_id != 0 && matches!(mode, Some(CliMode::LiveSim { .. })) {
            return Err(CliError::Usage(
                "--prod-strategy-id must be 0 in --live-sim".to_owned(),
            ));
        }

        if sim_config_path.is_none() && matches!(mode, Some(CliMode::LiveSim { .. })) {
            return Err(CliError::Usage(
                "--live-sim requires --sim-config PATH with submit and cancel latencies".to_owned(),
            ));
        }

        if matches!(
            mode,
            Some(CliMode::ShadowLive(_) | CliMode::LiveSim { .. } | CliMode::Live(_))
        ) {
            let needs_auth = matches!(mode, Some(CliMode::Live(_))) && !allow_unauthenticated_nats;
            let market_data_url = market_data_source(
                market_data_url.as_deref(),
                market_data_env()?.as_deref(),
                disable_nats_comms,
                needs_auth,
            )?;
            // The label is printed; the address keeps the credentials. With no
            // NATS comms nothing connects there, so it is not even checked.
            let (nats_label, nats_addr) = if disable_nats_comms {
                (String::new(), String::new())
            } else {
                let parsed_nats = parse_nats_url(&nats_label).map_err(|error| {
                    CliError::Usage(format!(
                        "invalid NATS address {}: {error}",
                        redact_nats_url(&nats_label)
                    ))
                })?;
                if needs_auth {
                    require_nats_auth(&parsed_nats, "NATS_URL")?;
                }
                (parsed_nats.redacted(), parsed_nats.address())
            };
            let settings = ShadowLiveSettings {
                nats_label,
                nats_addr,
                market_data_url,
                disable_nats_comms,
                subjects,
                max_messages,
                status_every_messages,
                strategy_status_subject,
                strategy_control_subject,
                initial_strategy_mode,
                busy_poll,
                pin_cpu,
                disable_kuru2_reconcile,
            };
            mode = Some(match mode {
                Some(CliMode::ShadowLive(_)) => CliMode::ShadowLive(settings),
                Some(CliMode::LiveSim { .. }) => CliMode::LiveSim {
                    settings,
                    sim_config: sim_config_path,
                },
                Some(CliMode::Live(_)) => CliMode::Live(settings),
                other => other.expect("live mode checked above"),
            });
        }

        Ok(Self {
            config_path: config_path
                .ok_or_else(|| CliError::Usage(format!("missing --config <PATH>\n{}", usage())))?,
            strategy_path: strategy_path.ok_or_else(|| {
                CliError::Usage(format!("missing --strategy <PATH>\n{}", usage()))
            })?,
            secrets_env_path,
            output_dir,
            mode: mode.ok_or_else(|| {
                CliError::Usage(format!(
                    "choose exactly one mode: --validate-only, --dry-run, --shadow-live, --live-sim, or --live\n{}",
                    usage()
                ))
            })?,
            prod_strategy_id,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum CliMode {
    ValidateOnly,
    DryRun,
    ShadowLive(ShadowLiveSettings),
    LiveSim {
        settings: ShadowLiveSettings,
        sim_config: Option<PathBuf>,
    },
    Live(ShadowLiveSettings),
}

/// `Debug` is written out to redact `nats_addr`, which carries the NATS
/// credentials.
#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct ShadowLiveSettings {
    pub(super) nats_label: String,
    pub(super) nats_addr: String,
    /// `--market-data-url`: where market data comes from instead of
    /// `nats_addr`, as `shm://<namespace>` or a NATS address with its
    /// credentials.
    pub(super) market_data_url: Option<String>,
    /// `--disable-nats-comms`: keep the strategy log on this machine only, and
    /// take no control commands.
    pub(super) disable_nats_comms: bool,
    pub(super) subjects: Vec<String>,
    pub(super) max_messages: Option<u64>,
    pub(super) status_every_messages: u64,
    pub(super) strategy_status_subject: Option<String>,
    pub(super) strategy_control_subject: Option<String>,
    pub(super) initial_strategy_mode: Option<StrategyMode>,
    /// `--busy-poll`: wait for market data by spinning on the socket instead
    /// of sleeping in the kernel. Costs a whole core.
    pub(super) busy_poll: bool,
    /// `--pin-cpu`: the CPU the loop's thread runs on.
    pub(super) pin_cpu: Option<usize>,
    /// `--disable-kuru2-reconcile`: skip KURU2 periodic in-run reconciliation
    /// against `RECONCILE_RPC_URL`.
    pub(super) disable_kuru2_reconcile: bool,
}

impl ShadowLiveSettings {
    /// Where market data comes from, without credentials.
    pub(super) fn market_data_label(&self) -> String {
        match &self.market_data_url {
            Some(url) if is_shm_url(url) => url.clone(),
            Some(address) => format!("nats://{}", redact_nats_url(address)),
            None => self.nats_label.clone(),
        }
    }
}

impl fmt::Debug for ShadowLiveSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ShadowLiveSettings")
            .field("nats_label", &self.nats_label)
            .field("nats_addr", &redact_nats_url(&self.nats_addr))
            .field(
                "market_data_url",
                &self
                    .market_data_url
                    .as_ref()
                    .map(|_| self.market_data_label()),
            )
            .field("disable_nats_comms", &self.disable_nats_comms)
            .field("subjects", &self.subjects)
            .field("max_messages", &self.max_messages)
            .field("status_every_messages", &self.status_every_messages)
            .field("strategy_status_subject", &self.strategy_status_subject)
            .field("strategy_control_subject", &self.strategy_control_subject)
            .field("initial_strategy_mode", &self.initial_strategy_mode)
            .field("busy_poll", &self.busy_poll)
            .field("pin_cpu", &self.pin_cpu)
            .field("disable_kuru2_reconcile", &self.disable_kuru2_reconcile)
            .finish()
    }
}

/// What [`MARKET_DATA_URL_ENV`] says; `None` when unset or blank.
fn market_data_env() -> Result<Option<String>, CliError> {
    match env::var(MARKET_DATA_URL_ENV) {
        Ok(url) => Ok(Some(url)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(CliError::Usage(format!(
            "{MARKET_DATA_URL_ENV} is not UTF-8"
        ))),
    }
}

/// Where market data comes from, the flag before the environment, or `None`
/// for the NATS server everything else uses. A NATS URL comes back as an
/// address with its credentials.
fn market_data_source(
    flag: Option<&str>,
    env: Option<&str>,
    disable_nats_comms: bool,
    needs_auth: bool,
) -> Result<Option<String>, CliError> {
    let env = env.filter(|url| !url.trim().is_empty());
    let (url, named) = match flag {
        Some(url) => (Some(url), MARKET_DATA_URL_FLAG),
        None => (env, MARKET_DATA_URL_ENV),
    };
    if let Some(url) = url
        && is_shm_url(url)
    {
        parse_shm_namespace(url).map_err(|error| CliError::Usage(format!("{named}: {error:#}")))?;
        return Ok(Some(url.trim().to_owned()));
    }
    if disable_nats_comms {
        return Err(CliError::Usage(format!(
            "{DISABLE_NATS_COMMS_FLAG} needs {MARKET_DATA_URL_FLAG} shm://<namespace>: this \
             run's market data comes over NATS"
        )));
    }
    let Some(url) = url else {
        return Ok(None);
    };
    let parsed =
        parse_nats_url(url).map_err(|error| CliError::Usage(format!("{named}: {error}")))?;
    if needs_auth {
        require_nats_auth(&parsed, named)?;
    }
    Ok(Some(parsed.address()))
}

/// Refuse `url`, which came from `named`, unless it carries credentials.
fn require_nats_auth(url: &NatsUrl<'_>, named: &str) -> Result<(), CliError> {
    let auth = url.auth().map_err(|error| {
        CliError::Usage(format!(
            "invalid NATS credentials in {}: {error}",
            url.redacted()
        ))
    })?;
    if auth.is_none() {
        return Err(CliError::Usage(format!(
            "--live requires credentials in {named} (nats://user:pass@host:port or \
             nats://token@host:port); pass --allow-unauthenticated-nats to override"
        )));
    }
    Ok(())
}

fn given_twice(flag: &str) -> CliError {
    CliError::Usage(format!("{flag} is given more than once"))
}

fn set_mode(mode: &mut Option<CliMode>, next: CliMode) -> Result<(), CliError> {
    if mode.replace(next).is_some() {
        return Err(CliError::Usage(
            "choose only one mode: --validate-only, --dry-run, --shadow-live, --live-sim, or --live"
                .to_owned(),
        ));
    }
    Ok(())
}

fn next_cli_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, CliError> {
    args.next()
        .ok_or_else(|| CliError::Usage(format!("{flag} requires a value")))
}

fn parse_initial_strategy_mode(value: &str) -> Result<StrategyMode, CliError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "normal" => Ok(StrategyMode::Normal),
        "reduceposition" | "reduce_position" | "reduce-position" => {
            Ok(StrategyMode::ReducePosition)
        }
        "stopped" => Ok(StrategyMode::Stopped),
        _ => Err(CliError::Usage(format!(
            "--initial-strategy-mode must be Normal, ReducePosition, or Stopped; got {value}"
        ))),
    }
}

fn usage() -> &'static str {
    "usage: monte_bot --config <RUNTIME_JSON> --strategy <STRATEGY_JSON> [--secrets-env PATH] [--prod-strategy-id ID] (--validate-only | --dry-run | --shadow-live | --live-sim --sim-config PATH | --live [--nats-url URL] [--allow-unauthenticated-nats] [--market-data-url URL [--disable-nats-comms]] [--disable-kuru2-reconcile] [--subject SUBJECT]... [--max-messages N] [--initial-strategy-mode MODE] [--strategy-status-subject SUBJECT] [--strategy-control-subject SUBJECT] [--output-dir DIR] [--busy-poll] [--pin-cpu CPU])"
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOT: [&str; 4] = ["--config", "bot.json", "--strategy", "strategy.json"];

    fn parse(rest: &[&str]) -> Result<ShadowLiveSettings, String> {
        let args: Vec<_> = BOT
            .iter()
            .chain(rest)
            .map(|arg| (*arg).to_owned())
            .collect();
        match CliArgs::parse(args)
            .map_err(|error| error.to_string())?
            .mode
        {
            CliMode::Live(settings) | CliMode::ShadowLive(settings) => Ok(settings),
            other => panic!("not a live mode: {other:?}"),
        }
    }

    /// The flag goes before the environment, a blank variable is none at all,
    /// and only a lowercase `shm://` is shared memory.
    #[test]
    fn market_data_comes_from_the_flag_then_the_environment_then_nats() {
        let source = |flag, env| {
            market_data_source(flag, env, false, false).map_err(|error| error.to_string())
        };
        assert_eq!(source(None, None), Ok(None));
        assert_eq!(source(None, Some("")), Ok(None));
        assert_eq!(source(None, Some("  ")), Ok(None));
        let shm = Some("shm://mm-01".to_owned());
        assert_eq!(source(None, Some("shm://mm-01")), Ok(shm.clone()));
        assert_eq!(source(Some(" shm://mm-01 "), Some("shm://other")), Ok(shm));
        assert_eq!(
            source(Some("nats://bot:pw@10.0.0.2:4333"), Some("shm://other")),
            Ok(Some("bot:pw@10.0.0.2:4333".to_owned()))
        );
        for (flag, env, named) in [
            (Some("shm://"), None, MARKET_DATA_URL_FLAG),
            (Some("shm://a/b"), None, MARKET_DATA_URL_FLAG),
            (None, Some("shm://a b"), MARKET_DATA_URL_ENV),
            (Some("SHM://mm-01"), None, MARKET_DATA_URL_FLAG),
            (None, Some("Shm://mm-01"), MARKET_DATA_URL_ENV),
            // A flag given blank is a mistake, not a variable left unset.
            (Some(""), None, MARKET_DATA_URL_FLAG),
        ] {
            let error = source(flag, env).unwrap_err();
            assert!(error.contains(named), "{flag:?} {env:?}: {error}");
        }
    }

    /// `--live` needs credentials wherever it connects to NATS, and none for
    /// shared memory, which its file's owner and mode guard.
    #[test]
    fn live_needs_credentials_for_each_nats_server_it_uses() {
        const BARE: &str = "nats://127.0.0.1:4222";
        const WITH_AUTH: &str = "nats://bot:pw@127.0.0.1:4222";
        let live = |rest: &[&str]| parse(&[&["--live"], rest].concat());

        let error = live(&["--nats-url", BARE, "--market-data-url", "shm://mm"]).unwrap_err();
        assert!(error.contains("credentials in NATS_URL"), "{error}");
        let error = live(&["--nats-url", WITH_AUTH, "--market-data-url", BARE]).unwrap_err();
        assert!(
            error.contains("credentials in --market-data-url"),
            "{error}"
        );
        assert!(error.contains("nats://user:pass@host:port"), "{error}");
        live(&[
            "--nats-url",
            BARE,
            "--market-data-url",
            BARE,
            "--allow-unauthenticated-nats",
        ])
        .unwrap();

        let split = live(&["--nats-url", WITH_AUTH, "--market-data-url", "shm://mm"]).unwrap();
        assert_eq!(split.nats_addr, "bot:pw@127.0.0.1:4222");
        assert_eq!(split.market_data_url.as_deref(), Some("shm://mm"));
        assert_eq!(split.market_data_label(), "shm://mm");
        let split = live(&[
            "--nats-url",
            WITH_AUTH,
            "--market-data-url",
            "nats://md:s3@h:1",
        ]);
        let split = split.unwrap();
        assert_eq!(split.market_data_label(), "nats://md:***@h:1");
        assert!(!format!("{split:?}").contains("s3"), "{split:?}");
    }

    /// A run cut off from NATS has nowhere else to get market data, and never
    /// looks at the NATS address.
    #[test]
    fn a_run_without_nats_reads_shared_memory() {
        let shm = ["--market-data-url", "shm://mm", "--disable-nats-comms"];
        for mode in ["--live", "--shadow-live"] {
            let settings = parse(&[&[mode, "--nats-url", "not an address"], &shm[..]].concat());
            let settings = settings.unwrap();
            assert!(settings.disable_nats_comms);
            assert_eq!(
                (settings.nats_addr.as_str(), settings.nats_label.as_str()),
                ("", "")
            );
            assert_eq!(settings.market_data_label(), "shm://mm");
        }
        for rest in [
            &["--live", "--disable-nats-comms"][..],
            &[
                "--live",
                "--disable-nats-comms",
                "--market-data-url",
                "nats://u:p@h:1",
            ],
        ] {
            let error = parse(rest).unwrap_err();
            assert!(error.contains("--market-data-url shm://"), "{error}");
        }
    }

    #[test]
    fn a_market_data_flag_is_given_once_and_with_its_value_apart() {
        for (rest, message) in [
            (
                &[
                    "--market-data-url",
                    "shm://a",
                    "--market-data-url",
                    "shm://a",
                ][..],
                "--market-data-url is given more than once",
            ),
            (
                &["--disable-nats-comms", "--disable-nats-comms"],
                "--disable-nats-comms is given more than once",
            ),
            (&["--market-data-url"], "--market-data-url"),
            (
                &["--market-data-url", "--disable-nats-comms"],
                "requires a value",
            ),
            // No flag here takes its value after `=`.
            (&["--market-data-url=shm://a"], "unknown argument"),
        ] {
            let error = parse(&[&["--shadow-live"], rest].concat()).unwrap_err();
            assert!(error.contains(message), "{rest:?}: {error}");
        }
    }

    /// Unless asked otherwise a run is as it was: everything over one server.
    #[test]
    fn without_these_flags_everything_comes_over_one_server() {
        let settings = parse(&["--live", "--nats-url", "nats://bot:pw@127.0.0.1:4222"]).unwrap();
        assert_eq!(settings.market_data_url, None);
        assert!(!settings.disable_nats_comms);
        assert_eq!(settings.nats_addr, "bot:pw@127.0.0.1:4222");
        assert_eq!(settings.market_data_label(), settings.nats_label);
    }
}
