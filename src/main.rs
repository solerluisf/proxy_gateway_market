mod config;
mod adapters;
mod ports;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use config::ProxyConfig;
use adapters::zmq_proxy::MarketDataProxy;
use ports::{ProxyConfigurable, ProxyRunnable};

#[tokio::main]
async fn main() {
    let config = ProxyConfig::from_env();

    println!("Starting Proxy 1 - Market Data Fabric");
    println!("XSUB endpoint: {}", config.xsub_endpoint());
    println!("XPUB endpoint: {}", config.xpub_endpoint());
    println!("XPUB secondary: {}", config.xpub_secondary());
    println!("HWM: {}", config.hwm());
    println!("Verbose: {}", config.verbose());

    let proxy = MarketDataProxy::new(config);
    let metrics = proxy.metrics().clone();

    let stop_signal = Arc::new(AtomicUsize::new(0));
    let stop_signal_clone = stop_signal.clone();

    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        println!("\nReceived shutdown signal, stopping proxy...");
        stop_signal_clone.store(1, Ordering::Relaxed);
    });

    let proxy_handle = tokio::task::spawn_blocking({
        let stop_signal = stop_signal.clone();
        move || proxy.run_with_stop_signal(stop_signal)
    });

    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(5));
    loop {
        interval.tick().await;
        println!(
            "[Metrics] Messages: {} | Bytes: {} | Subscriptions: {} | Msg/sec: {:.2}",
            metrics.messages_forwarded.load(Ordering::Relaxed),
            metrics.bytes_forwarded.load(Ordering::Relaxed),
            metrics.subscription_count.load(Ordering::Relaxed),
            metrics.messages_per_sec()
        );
        if stop_signal.load(Ordering::Relaxed) == 1 {
            break;
        }
    }

    match proxy_handle.await.unwrap() {
        Ok(_) => println!("Proxy stopped gracefully"),
        Err(e) => eprintln!("Proxy error: {}", e),
    }
}
