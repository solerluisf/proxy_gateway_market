use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;
use zmq;
use crate::config::ProxyConfig;
use crate::ports::ProxyRunnable;

#[derive(Clone, Default)]
pub struct ProxyMetrics {
    pub messages_forwarded: Arc<AtomicU64>,
    pub bytes_forwarded: Arc<AtomicU64>,
    pub subscription_count: Arc<AtomicUsize>,
    pub start_time: Arc<std::sync::Mutex<Option<Instant>>>,
}

impl ProxyMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn messages_per_sec(&self) -> f64 {
        let guard = self.start_time.lock().unwrap();
        if let Some(start) = *guard {
            let elapsed = start.elapsed().as_secs_f64();
            if elapsed > 0.0 {
                self.messages_forwarded.load(Ordering::Relaxed) as f64 / elapsed
            } else {
                0.0
            }
        } else {
            0.0
        }
    }

    pub fn increment_messages(&self, count: u64, bytes: usize) {
        self.messages_forwarded.fetch_add(count, Ordering::Relaxed);
        self.bytes_forwarded.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub fn set_subscriptions(&self, count: usize) {
        self.subscription_count.store(count, Ordering::Relaxed);
    }

    pub fn start(&self) {
        let mut guard = self.start_time.lock().unwrap();
        *guard = Some(Instant::now());
    }

    #[allow(dead_code)]
    pub fn reset(&self) {
        self.messages_forwarded.store(0, Ordering::Relaxed);
        self.bytes_forwarded.store(0, Ordering::Relaxed);
        self.subscription_count.store(0, Ordering::Relaxed);
        let mut guard = self.start_time.lock().unwrap();
        *guard = None;
    }
}

pub struct MarketDataProxy {
    config: ProxyConfig,
    metrics: ProxyMetrics,
}

impl MarketDataProxy {
    pub fn new(config: ProxyConfig) -> Self {
        Self {
            config,
            metrics: ProxyMetrics::new(),
        }
    }

    pub fn metrics(&self) -> &ProxyMetrics {
        &self.metrics
    }

    #[allow(dead_code)]
    pub fn run(&self) -> Result<(), zmq::Error> {
        let ctx = zmq::Context::new();
        let mut frontend = ctx.socket(zmq::XSUB)?;
        let mut backend = ctx.socket(zmq::XPUB)?;

        frontend.bind(&self.config.xsub_endpoint)?;
        backend.bind(&self.config.xpub_endpoint)?;

        self.apply_socket_options(&mut frontend, &mut backend)?;

        self.metrics.start();
        zmq::proxy(&mut frontend, &mut backend)?;

        Ok(())
    }

    #[allow(dead_code)]
    pub fn run_with_secondary(&self) -> Result<(), zmq::Error> {
        let ctx = zmq::Context::new();
        let mut frontend = ctx.socket(zmq::XSUB)?;
        let mut backend = ctx.socket(zmq::XPUB)?;
        let mut secondary = ctx.socket(zmq::XPUB)?;

        frontend.bind(&self.config.xsub_endpoint)?;
        backend.bind(&self.config.xpub_endpoint)?;
        secondary.bind(&self.config.xpub_secondary)?;

        self.apply_socket_options(&mut frontend, &mut backend)?;
        self.apply_socket_options(&mut frontend, &mut secondary)?;

        self.metrics.start();

        let mut poll_items = vec![
            zmq::PollItem::from_fd(frontend.get_fd()?, zmq::POLLIN),
            zmq::PollItem::from_fd(backend.get_fd()?, zmq::POLLIN),
            zmq::PollItem::from_fd(secondary.get_fd()?, zmq::POLLIN),
        ];

        let mut msg = zmq::Message::new();
        let mut sub_count: usize = 0;

        loop {
            zmq::poll(&mut poll_items, -1)?;

            if poll_items[0].is_readable() {
                while frontend.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                    let bytes = msg.len();
                    let data: Vec<u8> = msg.to_vec();

                    if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                        if data[0] == 0x01 {
                            sub_count += 1;
                        } else {
                            sub_count = sub_count.saturating_sub(1);
                        }
                        self.metrics.set_subscriptions(sub_count);
                    }

                    backend.send(&data, zmq::DONTWAIT).ok();
                    secondary.send(&data, zmq::DONTWAIT).ok();

                    self.metrics.increment_messages(1, bytes);
                }
            }

            if poll_items[1].is_readable() {
                while backend.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                    let data: Vec<u8> = msg.to_vec();
                    if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                        if data[0] == 0x01 {
                            sub_count += 1;
                        } else {
                            sub_count = sub_count.saturating_sub(1);
                        }
                        self.metrics.set_subscriptions(sub_count);
                    }
                    frontend.send(&data, zmq::DONTWAIT).ok();
                }
            }

            if poll_items[2].is_readable() {
                while secondary.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                    let data: Vec<u8> = msg.to_vec();
                    if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                        if data[0] == 0x01 {
                            sub_count += 1;
                        } else {
                            sub_count = sub_count.saturating_sub(1);
                        }
                        self.metrics.set_subscriptions(sub_count);
                    }
                    frontend.send(&data, zmq::DONTWAIT).ok();
                }
            }
        }
    }

    pub fn run_async(&self, stop_signal: Arc<AtomicUsize>) -> Result<(), zmq::Error> {
        let ctx = zmq::Context::new();
        let mut frontend = ctx.socket(zmq::XSUB)?;
        let mut backend = ctx.socket(zmq::XPUB)?;
        let mut secondary = ctx.socket(zmq::XPUB)?;

        frontend.bind(&self.config.xsub_endpoint)?;
        backend.bind(&self.config.xpub_endpoint)?;
        secondary.bind(&self.config.xpub_secondary)?;

        self.apply_socket_options(&mut frontend, &mut backend)?;
        self.apply_socket_options(&mut frontend, &mut secondary)?;

        self.metrics.start();

        let mut poll_items = vec![
            zmq::PollItem::from_fd(frontend.get_fd()?, zmq::POLLIN),
            zmq::PollItem::from_fd(backend.get_fd()?, zmq::POLLIN),
            zmq::PollItem::from_fd(secondary.get_fd()?, zmq::POLLIN),
        ];

        let mut msg = zmq::Message::new();
        let mut sub_count: usize = 0;

        while stop_signal.load(Ordering::Relaxed) == 0 {
            zmq::poll(&mut poll_items, 100)?;

            if poll_items[0].is_readable() {
                while frontend.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                    let bytes = msg.len();
                    let data: Vec<u8> = msg.to_vec();

                    if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                        if data[0] == 0x01 {
                            sub_count += 1;
                        } else {
                            sub_count = sub_count.saturating_sub(1);
                        }
                        self.metrics.set_subscriptions(sub_count);
                    }

                    backend.send(&data, zmq::DONTWAIT).ok();
                    secondary.send(&data, zmq::DONTWAIT).ok();

                    self.metrics.increment_messages(1, bytes);
                }
            }

            if poll_items[1].is_readable() {
                while backend.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                    let data: Vec<u8> = msg.to_vec();
                    if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                        if data[0] == 0x01 {
                            sub_count += 1;
                        } else {
                            sub_count = sub_count.saturating_sub(1);
                        }
                        self.metrics.set_subscriptions(sub_count);
                    }
                    frontend.send(&data, zmq::DONTWAIT).ok();
                }
            }

            if poll_items[2].is_readable() {
                while secondary.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                    let data: Vec<u8> = msg.to_vec();
                    if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                        if data[0] == 0x01 {
                            sub_count += 1;
                        } else {
                            sub_count = sub_count.saturating_sub(1);
                        }
                        self.metrics.set_subscriptions(sub_count);
                    }
                    frontend.send(&data, zmq::DONTWAIT).ok();
                }
            }
        }

        Ok(())
    }

    fn apply_socket_options(
        &self,
        frontend: &mut zmq::Socket,
        backend: &mut zmq::Socket,
    ) -> Result<(), zmq::Error> {
        let hwm = self.config.hwm as i32;

        frontend.set_sndhwm(hwm)?;
        frontend.set_rcvhwm(hwm)?;
        backend.set_sndhwm(hwm)?;
        backend.set_rcvhwm(hwm)?;

        frontend.set_sndbuf(1_048_576)?;
        frontend.set_rcvbuf(1_048_576)?;
        backend.set_sndbuf(1_048_576)?;
        backend.set_rcvbuf(1_048_576)?;

        backend.set_immediate(true)?;

        if self.config.verbose {
            backend.set_xpub_verbose(true)?;
        }

        Ok(())
    }
}

impl ProxyRunnable for MarketDataProxy {
    fn run(&self) -> Result<(), zmq::Error> {
        let ctx = zmq::Context::new();
        let mut frontend = ctx.socket(zmq::XSUB)?;
        let mut backend = ctx.socket(zmq::XPUB)?;
        let mut secondary = ctx.socket(zmq::XPUB)?;

        frontend.bind(&self.config.xsub_endpoint)?;
        backend.bind(&self.config.xpub_endpoint)?;
        secondary.bind(&self.config.xpub_secondary)?;

        self.apply_socket_options(&mut frontend, &mut backend)?;
        self.apply_socket_options(&mut frontend, &mut secondary)?;

        self.metrics.start();
        zmq::proxy(&mut frontend, &mut backend)?;

        Ok(())
    }

    fn run_with_stop_signal(&self, stop_signal: Arc<AtomicUsize>) -> Result<(), zmq::Error> {
        self.run_async(stop_signal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_proxy_creation() {
        let config = ProxyConfig::new(
            "tcp://127.0.0.1:5560".to_string(),
            "tcp://127.0.0.1:5561".to_string(),
            "tcp://127.0.0.1:5562".to_string(),
            100000,
            false,
        );
        let proxy = MarketDataProxy::new(config);
        assert_eq!(proxy.config.xsub_endpoint, "tcp://127.0.0.1:5560");
    }

    #[test]
    fn test_metrics_increment() {
        let metrics = ProxyMetrics::new();
        metrics.start();
        metrics.increment_messages(100, 5000);
        assert_eq!(metrics.messages_forwarded.load(Ordering::Relaxed), 100);
        assert_eq!(metrics.bytes_forwarded.load(Ordering::Relaxed), 5000);
    }

    #[test]
    fn test_metrics_subscriptions() {
        let metrics = ProxyMetrics::new();
        metrics.set_subscriptions(5);
        assert_eq!(metrics.subscription_count.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn test_metrics_messages_per_sec() {
        let metrics = ProxyMetrics::new();
        assert_eq!(metrics.messages_per_sec(), 0.0);
        metrics.start();
        metrics.increment_messages(1000, 0);
        std::thread::sleep(Duration::from_millis(100));
        let mps = metrics.messages_per_sec();
        assert!(mps > 0.0);
    }

    #[test]
    fn test_metrics_reset() {
        let metrics = ProxyMetrics::new();
        metrics.start();
        metrics.increment_messages(100, 5000);
        metrics.set_subscriptions(5);
        metrics.reset();
        assert_eq!(metrics.messages_forwarded.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.bytes_forwarded.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.subscription_count.load(Ordering::Relaxed), 0);
    }
}
