#[tokio::main]
async fn main() -> anyhow::Result<()> {
    eprintln!("{}", monte_core::startup_line!());
    monte_market_data::binance_equity::run_from_env().await
}
