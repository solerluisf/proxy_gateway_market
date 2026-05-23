use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

pub trait ProxyConfigurable {
    fn xsub_endpoint(&self) -> &str;
    fn xpub_endpoint(&self) -> &str;
    fn xpub_secondary(&self) -> &str;
    fn hwm(&self) -> usize;
    fn verbose(&self) -> bool;
}

pub trait ProxyRunnable {
    #[allow(dead_code)]
    fn run(&self) -> Result<(), zmq::Error>;
    fn run_with_stop_signal(&self, stop_signal: Arc<AtomicUsize>) -> Result<(), zmq::Error>;
}
