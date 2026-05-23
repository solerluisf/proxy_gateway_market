#[cfg(test)]
mod tests {
    use std::env;

    #[test]
    fn test_env_var_or_with_default() {
        let result = env::var("NON_EXISTENT_VAR").unwrap_or_else(|_| "default_value".to_string());
        assert_eq!(result, "default_value");
    }

    #[test]
    fn test_topic_prefix_format() {
        let topics = vec![
            "market_data.tick.AAPL",
            "market_data.bar.GOOG.1m",
            "market_data.trade.MSFT",
            "market_data.depth.TSLA",
            "service.market_data.processed.AAPL",
        ];

        for topic in topics {
            assert!(topic.starts_with("market_data.") || topic.starts_with("service."));
        }
    }

    #[test]
    fn test_subscription_event_format() {
        let subscribe_prefix: u8 = 0x01;
        let unsubscribe_prefix: u8 = 0x00;
        let topic = b"market_data.tick.AAPL";

        let sub_event = [vec![subscribe_prefix], topic.to_vec()].concat();
        let unsub_event = [vec![unsubscribe_prefix], topic.to_vec()].concat();

        assert_eq!(sub_event[0], 0x01);
        assert_eq!(unsub_event[0], 0x00);
        assert_eq!(&sub_event[1..], topic);
        assert_eq!(&unsub_event[1..], topic);
    }

    #[test]
    fn test_wire_format_prefix() {
        let prefix: &[u8] = b"BGW1";
        assert_eq!(prefix.len(), 4);
        assert_eq!(prefix, &[0x42, 0x47, 0x57, 0x31]);
    }
}
