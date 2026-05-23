use std::env;
use crate::ports::ProxyConfigurable;

pub struct ProxyConfig {
    pub xsub_endpoint: String,
    pub xpub_endpoint: String,
    pub xpub_secondary: String,
    pub hwm: usize,
    pub verbose: bool,
}

impl ProxyConfigurable for ProxyConfig {
    fn xsub_endpoint(&self) -> &str {
        &self.xsub_endpoint
    }

    fn xpub_endpoint(&self) -> &str {
        &self.xpub_endpoint
    }

    fn xpub_secondary(&self) -> &str {
        &self.xpub_secondary
    }

    fn hwm(&self) -> usize {
        self.hwm
    }

    fn verbose(&self) -> bool {
        self.verbose
    }
}

fn env_var_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_var_parse<T: std::str::FromStr>(name: &str, default: T) -> T {
    env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

impl ProxyConfig {
    pub fn from_env() -> Self {
        Self {
            xsub_endpoint: env_var_or("PROXY1_XSUB", "tcp://127.0.0.1:5560"),
            xpub_endpoint: env_var_or("PROXY1_XPUB", "tcp://127.0.0.1:5561"),
            xpub_secondary: env_var_or("PROXY1_XPUB_SEC", "tcp://127.0.0.1:5562"),
            hwm: env_var_parse("PROXY1_HWM", 100000),
            verbose: env_var_parse("PROXY1_VERBOSE", false),
        }
    }

    #[allow(dead_code)]
    pub fn new(
        xsub_endpoint: String,
        xpub_endpoint: String,
        xpub_secondary: String,
        hwm: usize,
        verbose: bool,
    ) -> Self {
        Self {
            xsub_endpoint,
            xpub_endpoint,
            xpub_secondary,
            hwm,
            verbose,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = ProxyConfig::new(
            "tcp://127.0.0.1:5560".to_string(),
            "tcp://127.0.0.1:5561".to_string(),
            "tcp://127.0.0.1:5562".to_string(),
            100000,
            false,
        );

        assert_eq!(config.xsub_endpoint, "tcp://127.0.0.1:5560");
        assert_eq!(config.xpub_endpoint, "tcp://127.0.0.1:5561");
        assert_eq!(config.xpub_secondary, "tcp://127.0.0.1:5562");
        assert_eq!(config.hwm, 100000);
        assert!(!config.verbose);
    }

    #[test]
    fn test_custom_config() {
        let config = ProxyConfig::new(
            "tcp://127.0.0.1:6000".to_string(),
            "tcp://127.0.0.1:6001".to_string(),
            "tcp://127.0.0.1:6002".to_string(),
            50000,
            true,
        );

        assert_eq!(config.xsub_endpoint, "tcp://127.0.0.1:6000");
        assert_eq!(config.xpub_endpoint, "tcp://127.0.0.1:6001");
        assert_eq!(config.xpub_secondary, "tcp://127.0.0.1:6002");
        assert_eq!(config.hwm, 50000);
        assert!(config.verbose);
    }
}
