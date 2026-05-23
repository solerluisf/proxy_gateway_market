use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use zmq;

fn find_available_port(start: u16) -> u16 {
    for port in start..(start + 100) {
        let addr = format!("127.0.0.1:{}", port);
        if std::net::TcpListener::bind(&addr).is_ok() {
            return port;
        }
    }
    panic!("No available ports found");
}

fn setup_proxy_sockets(ctx: &zmq::Context, xsub_port: u16, xpub_port: u16) -> (zmq::Socket, zmq::Socket) {
    let xsub_endpoint = format!("tcp://127.0.0.1:{}", xsub_port);
    let xpub_endpoint = format!("tcp://127.0.0.1:{}", xpub_port);

    let frontend = ctx.socket(zmq::XSUB).unwrap();
    frontend.bind(&xsub_endpoint).unwrap();

    let backend = ctx.socket(zmq::XPUB).unwrap();
    backend.bind(&xpub_endpoint).unwrap();
    backend.set_xpub_verbose(true).unwrap();
    backend.set_immediate(true).unwrap();

    (frontend, backend)
}

fn run_proxy_loop(
    frontend: zmq::Socket,
    backend: zmq::Socket,
    stop_signal: Arc<AtomicUsize>,
) {
    let mut msg = zmq::Message::new();

    while stop_signal.load(Ordering::Relaxed) == 0 {
        if frontend.recv(&mut msg, zmq::DONTWAIT).is_ok() {
            let data: Vec<u8> = msg.to_vec();
            backend.send(&data, zmq::DONTWAIT).ok();
        }
        if backend.recv(&mut msg, zmq::DONTWAIT).is_ok() {
            let data: Vec<u8> = msg.to_vec();
            frontend.send(&data, zmq::DONTWAIT).ok();
        }
        thread::sleep(Duration::from_millis(1));
    }
}

fn recv_with_timeout(socket: &zmq::Socket, timeout_ms: u64) -> Option<zmq::Message> {
    let start = Instant::now();
    let timeout = Duration::from_millis(timeout_ms);
    let mut msg = zmq::Message::new();
    
    while start.elapsed() < timeout {
        if socket.recv(&mut msg, zmq::DONTWAIT).is_ok() {
            return Some(msg);
        }
        thread::sleep(Duration::from_millis(1));
    }
    None
}

#[test]
fn proxy_forwards_messages() {
    let ctx = zmq::Context::new();
    let xsub_port = find_available_port(15560);
    let xpub_port = find_available_port(15561);

    let xsub_endpoint = format!("tcp://127.0.0.1:{}", xsub_port);
    let xpub_endpoint = format!("tcp://127.0.0.1:{}", xpub_port);

    let (frontend, backend) = setup_proxy_sockets(&ctx, xsub_port, xpub_port);

    let stop_signal = Arc::new(AtomicUsize::new(0));
    let stop_clone = stop_signal.clone();

    let proxy_thread = thread::spawn(move || {
        run_proxy_loop(frontend, backend, stop_clone);
    });

    thread::sleep(Duration::from_millis(200));

    let pub_socket = ctx.socket(zmq::PUB).unwrap();
    pub_socket.connect(&xsub_endpoint).unwrap();

    let sub_socket = ctx.socket(zmq::SUB).unwrap();
    sub_socket.connect(&xpub_endpoint).unwrap();
    sub_socket.set_subscribe(b"").unwrap();

    thread::sleep(Duration::from_millis(500));

    pub_socket.send("market_data.tick.AAPL", 0).unwrap();
    pub_socket.send(&b"test_payload"[..], 0).unwrap();

    thread::sleep(Duration::from_millis(200));

    let topic_msg = recv_with_timeout(&sub_socket, 1000);
    assert!(topic_msg.is_some(), "Should receive topic");
    let topic = String::from_utf8(topic_msg.unwrap().to_vec()).unwrap();
    assert_eq!(topic, "market_data.tick.AAPL");

    let payload_msg = recv_with_timeout(&sub_socket, 1000);
    assert!(payload_msg.is_some(), "Should receive payload");
    let payload = String::from_utf8(payload_msg.unwrap().to_vec()).unwrap();
    assert_eq!(payload, "test_payload");

    stop_signal.store(1, Ordering::Relaxed);
    thread::sleep(Duration::from_millis(100));
    proxy_thread.join().ok();
}

#[test]
fn proxy_handles_subscriptions() {
    let ctx = zmq::Context::new();
    let xsub_port = find_available_port(15570);
    let xpub_port = find_available_port(15571);

    let xsub_endpoint = format!("tcp://127.0.0.1:{}", xsub_port);
    let xpub_endpoint = format!("tcp://127.0.0.1:{}", xpub_port);

    let (frontend, backend) = setup_proxy_sockets(&ctx, xsub_port, xpub_port);

    let stop_signal = Arc::new(AtomicUsize::new(0));
    let stop_clone = stop_signal.clone();

    let proxy_thread = thread::spawn(move || {
        run_proxy_loop(frontend, backend, stop_clone);
    });

    thread::sleep(Duration::from_millis(200));

    let pub_socket = ctx.socket(zmq::PUB).unwrap();
    pub_socket.connect(&xsub_endpoint).unwrap();

    thread::sleep(Duration::from_millis(200));

    let sub_socket = ctx.socket(zmq::SUB).unwrap();
    sub_socket.connect(&xpub_endpoint).unwrap();
    sub_socket.set_subscribe(b"market_data.tick").unwrap();

    thread::sleep(Duration::from_millis(500));

    pub_socket.send("market_data.tick.AAPL", 0).unwrap();
    pub_socket.send(&b"sub_test"[..], 0).unwrap();

    thread::sleep(Duration::from_millis(200));

    let msg = recv_with_timeout(&sub_socket, 1000);
    assert!(msg.is_some(), "Should receive message after subscription");
    let topic = String::from_utf8(msg.unwrap().to_vec()).unwrap();
    assert_eq!(topic, "market_data.tick.AAPL");

    stop_signal.store(1, Ordering::Relaxed);
    thread::sleep(Duration::from_millis(100));
    proxy_thread.join().ok();
}

#[test]
fn proxy_handles_reconnection() {
    let ctx = zmq::Context::new();
    let xsub_port = find_available_port(15590);
    let xpub_port = find_available_port(15591);

    let xsub_endpoint = format!("tcp://127.0.0.1:{}", xsub_port);
    let xpub_endpoint = format!("tcp://127.0.0.1:{}", xpub_port);

    let (frontend, backend) = setup_proxy_sockets(&ctx, xsub_port, xpub_port);

    let stop_signal = Arc::new(AtomicUsize::new(0));
    let stop_clone = stop_signal.clone();

    let proxy_thread = thread::spawn(move || {
        run_proxy_loop(frontend, backend, stop_clone);
    });

    thread::sleep(Duration::from_millis(200));

    let pub_socket = ctx.socket(zmq::PUB).unwrap();
    pub_socket.connect(&xsub_endpoint).unwrap();

    thread::sleep(Duration::from_millis(200));

    let sub_socket = ctx.socket(zmq::SUB).unwrap();
    sub_socket.connect(&xpub_endpoint).unwrap();
    sub_socket.set_subscribe(b"").unwrap();

    thread::sleep(Duration::from_millis(500));

    pub_socket.send("market_data.tick.MSFT", 0).unwrap();
    pub_socket.send(&b"before_reconnect"[..], 0).unwrap();

    thread::sleep(Duration::from_millis(200));

    let topic_msg = recv_with_timeout(&sub_socket, 1000);
    assert!(topic_msg.is_some(), "Should receive topic before reconnect");
    let topic = String::from_utf8(topic_msg.unwrap().to_vec()).unwrap();
    assert_eq!(topic, "market_data.tick.MSFT");

    drop(sub_socket);
    thread::sleep(Duration::from_millis(300));

    let sub_socket2 = ctx.socket(zmq::SUB).unwrap();
    sub_socket2.connect(&xpub_endpoint).unwrap();
    sub_socket2.set_subscribe(b"").unwrap();

    thread::sleep(Duration::from_millis(500));

    pub_socket.send("market_data.tick.MSFT", 0).unwrap();
    pub_socket.send(&b"after_reconnect"[..], 0).unwrap();

    thread::sleep(Duration::from_millis(200));

    let topic2_msg = recv_with_timeout(&sub_socket2, 1000);
    assert!(topic2_msg.is_some(), "Should receive topic after reconnect");
    let topic2 = String::from_utf8(topic2_msg.unwrap().to_vec()).unwrap();
    assert_eq!(topic2, "market_data.tick.MSFT");

    stop_signal.store(1, Ordering::Relaxed);
    thread::sleep(Duration::from_millis(100));
    proxy_thread.join().ok();
}

#[test]
fn proxy_multiple_subscribers() {
    let ctx = zmq::Context::new();
    let xsub_port = find_available_port(15580);
    let xpub_port = find_available_port(15581);

    let xsub_endpoint = format!("tcp://127.0.0.1:{}", xsub_port);
    let xpub_endpoint = format!("tcp://127.0.0.1:{}", xpub_port);

    let (frontend, backend) = setup_proxy_sockets(&ctx, xsub_port, xpub_port);

    let stop_signal = Arc::new(AtomicUsize::new(0));
    let stop_clone = stop_signal.clone();

    let proxy_thread = thread::spawn(move || {
        run_proxy_loop(frontend, backend, stop_clone);
    });

    thread::sleep(Duration::from_millis(200));

    let pub_socket = ctx.socket(zmq::PUB).unwrap();
    pub_socket.connect(&xsub_endpoint).unwrap();

    let mut subs = Vec::new();
    for _ in 0..3 {
        let sub = ctx.socket(zmq::SUB).unwrap();
        sub.connect(&xpub_endpoint).unwrap();
        sub.set_subscribe(b"").unwrap();
        subs.push(sub);
    }

    thread::sleep(Duration::from_millis(500));

    pub_socket.send("market_data.tick.GOOG", 0).unwrap();
    pub_socket.send(&b"multi_payload"[..], 0).unwrap();

    thread::sleep(Duration::from_millis(200));

    for sub in &mut subs {
        let result = recv_with_timeout(sub, 1000);
        assert!(result.is_some(), "Subscriber should receive message");
        let topic = String::from_utf8(result.unwrap().to_vec()).unwrap();
        assert_eq!(topic, "market_data.tick.GOOG");
    }

    stop_signal.store(1, Ordering::Relaxed);
    thread::sleep(Duration::from_millis(100));
    proxy_thread.join().ok();
}

#[test]
fn proxy_high_throughput() {
    let ctx = zmq::Context::new();
    let xsub_port = find_available_port(15600);
    let xpub_port = find_available_port(15601);

    let xsub_endpoint = format!("tcp://127.0.0.1:{}", xsub_port);
    let xpub_endpoint = format!("tcp://127.0.0.1:{}", xpub_port);

    let (frontend, backend) = setup_proxy_sockets(&ctx, xsub_port, xpub_port);

    let stop_signal = Arc::new(AtomicUsize::new(0));
    let stop_clone = stop_signal.clone();

    let proxy_thread = thread::spawn(move || {
        run_proxy_loop(frontend, backend, stop_clone);
    });

    thread::sleep(Duration::from_millis(200));

    let pub_socket = ctx.socket(zmq::PUB).unwrap();
    pub_socket.connect(&xsub_endpoint).unwrap();

    let sub_socket = ctx.socket(zmq::SUB).unwrap();
    sub_socket.connect(&xpub_endpoint).unwrap();
    sub_socket.set_subscribe(b"").unwrap();

    thread::sleep(Duration::from_millis(500));

    let msg_count = 10000;
    let payload = vec![0u8; 64];

    let start = Instant::now();

    for i in 0..msg_count {
        let topic = format!("market_data.tick.SYM{}", i % 100);
        pub_socket.send(&topic, zmq::SNDMORE).unwrap();
        pub_socket.send(&payload, 0).unwrap();
    }

    let mut received = 0;
    let timeout = Duration::from_secs(10);
    let poll_start = Instant::now();
    let mut msg = zmq::Message::new();

    while received < msg_count && poll_start.elapsed() < timeout {
        if sub_socket.recv(&mut msg, zmq::DONTWAIT).is_ok() {
            received += 1;
        } else {
            thread::sleep(Duration::from_millis(1));
        }
    }

    let elapsed = start.elapsed();
    let msgs_per_sec = received as f64 / elapsed.as_secs_f64();

    println!(
        "Throughput: {} messages in {:.3}s = {:.0} msg/sec",
        received,
        elapsed.as_secs_f64(),
        msgs_per_sec
    );

    assert!(received >= 1000, "Should receive at least 1000 messages (got {})", received);

    stop_signal.store(1, Ordering::Relaxed);
    thread::sleep(Duration::from_millis(100));
    proxy_thread.join().ok();
}

#[test]
fn test_socket_creation() {
    let ctx = zmq::Context::new();
    let xsub = ctx.socket(zmq::XSUB);
    assert!(xsub.is_ok());

    let xpub = ctx.socket(zmq::XPUB);
    assert!(xpub.is_ok());

    let pub_socket = ctx.socket(zmq::PUB);
    assert!(pub_socket.is_ok());

    let sub_socket = ctx.socket(zmq::SUB);
    assert!(sub_socket.is_ok());
}

#[test]
fn test_socket_bind_and_connect() {
    let ctx = zmq::Context::new();

    let xsub = ctx.socket(zmq::XSUB).unwrap();
    xsub.bind("tcp://127.0.0.1:15610").unwrap();

    let xpub = ctx.socket(zmq::XPUB).unwrap();
    xpub.bind("tcp://127.0.0.1:15611").unwrap();

    let pub_socket = ctx.socket(zmq::PUB).unwrap();
    pub_socket.connect("tcp://127.0.0.1:15610").unwrap();

    let sub_socket = ctx.socket(zmq::SUB).unwrap();
    sub_socket.connect("tcp://127.0.0.1:15611").unwrap();
}

#[test]
fn test_socket_options() {
    let ctx = zmq::Context::new();
    let socket = ctx.socket(zmq::XPUB).unwrap();

    socket.set_sndhwm(100000).unwrap();
    socket.set_rcvhwm(100000).unwrap();
    socket.set_sndbuf(1_048_576).unwrap();
    socket.set_rcvbuf(1_048_576).unwrap();
    socket.set_immediate(true).unwrap();
    socket.set_xpub_verbose(true).unwrap();
}

#[test]
fn test_topic_format() {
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
fn gateway_to_mds_via_proxy() {
    let ctx = zmq::Context::new();
    let xsub_port = find_available_port(15550);
    let xpub_port = find_available_port(15551);
    let xpub_sec_port = find_available_port(15552);

    let xsub_endpoint = format!("tcp://127.0.0.1:{}", xsub_port);
    let xpub_endpoint = format!("tcp://127.0.0.1:{}", xpub_port);
    let xpub_sec_endpoint = format!("tcp://127.0.0.1:{}", xpub_sec_port);

    let frontend = ctx.socket(zmq::XSUB).unwrap();
    frontend.bind(&xsub_endpoint).unwrap();

    let backend = ctx.socket(zmq::XPUB).unwrap();
    backend.bind(&xpub_endpoint).unwrap();
    backend.set_xpub_verbose(true).unwrap();
    backend.set_immediate(true).unwrap();

    let secondary = ctx.socket(zmq::XPUB).unwrap();
    secondary.bind(&xpub_sec_endpoint).unwrap();
    secondary.set_xpub_verbose(true).unwrap();
    secondary.set_immediate(true).unwrap();

    let stop_signal = Arc::new(AtomicUsize::new(0));
    let stop_clone = stop_signal.clone();

    let proxy_thread = thread::spawn(move || {
        let mut msg = zmq::Message::new();
        let mut sub_count: usize = 0;

        while stop_clone.load(Ordering::Relaxed) == 0 {
            if frontend.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                let data: Vec<u8> = msg.to_vec();
                if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                    if data[0] == 0x01 { sub_count += 1; } else { sub_count = sub_count.saturating_sub(1); }
                }
                backend.send(&data, zmq::DONTWAIT).ok();
                secondary.send(&data, zmq::DONTWAIT).ok();
            }
            if backend.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                let data: Vec<u8> = msg.to_vec();
                if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                    if data[0] == 0x01 { sub_count += 1; } else { sub_count = sub_count.saturating_sub(1); }
                }
                frontend.send(&data, zmq::DONTWAIT).ok();
            }
            if secondary.recv(&mut msg, zmq::DONTWAIT).is_ok() {
                let data: Vec<u8> = msg.to_vec();
                if data.len() >= 1 && (data[0] == 0x00 || data[0] == 0x01) {
                    if data[0] == 0x01 { sub_count += 1; } else { sub_count = sub_count.saturating_sub(1); }
                }
                frontend.send(&data, zmq::DONTWAIT).ok();
            }
            thread::sleep(Duration::from_millis(1));
        }
    });

    thread::sleep(Duration::from_millis(200));

    let gateway_pub = ctx.socket(zmq::PUB).unwrap();
    gateway_pub.connect(&xsub_endpoint).unwrap();

    thread::sleep(Duration::from_millis(200));

    let mds_sub = ctx.socket(zmq::SUB).unwrap();
    mds_sub.connect(&xpub_endpoint).unwrap();
    mds_sub.set_subscribe(b"market_data.").unwrap();

    let feature_sub = ctx.socket(zmq::SUB).unwrap();
    feature_sub.connect(&xpub_sec_endpoint).unwrap();
    feature_sub.set_subscribe(b"").unwrap();

    thread::sleep(Duration::from_millis(500));

    gateway_pub.send("market_data.tick.AAPL", 0).unwrap();
    gateway_pub.send(&b"{\"price\": 150.25, \"volume\": 1000}"[..], 0).unwrap();

    gateway_pub.send("market_data.bar.TSLA.1m", 0).unwrap();
    gateway_pub.send(&b"{\"open\": 250.0, \"high\": 255.0, \"low\": 248.0, \"close\": 253.0}"[..], 0).unwrap();

    gateway_pub.send("market_data.trade.MSFT", 0).unwrap();
    gateway_pub.send(&b"{\"side\": \"buy\", \"price\": 380.50, \"qty\": 500}"[..], 0).unwrap();

    gateway_pub.send("market_data.depth.GOOGL", 0).unwrap();
    gateway_pub.send(&b"{\"bids\": [[140.0, 100]], \"asks\": [[140.5, 200]]}"[..], 0).unwrap();

    thread::sleep(Duration::from_millis(500));

    let mut mds_received = Vec::new();
    for _ in 0..8 {
        if let Some(msg) = recv_with_timeout(&mds_sub, 500) {
            mds_received.push(String::from_utf8(msg.to_vec()).unwrap());
        }
    }

    assert!(mds_received.contains(&"market_data.tick.AAPL".to_string()), "MDS should receive tick topic");
    assert!(mds_received.contains(&"market_data.bar.TSLA.1m".to_string()), "MDS should receive bar topic");
    assert!(mds_received.contains(&"market_data.trade.MSFT".to_string()), "MDS should receive trade topic");
    assert!(mds_received.contains(&"market_data.depth.GOOGL".to_string()), "MDS should receive depth topic");

    let mut feature_received = Vec::new();
    for _ in 0..8 {
        if let Some(msg) = recv_with_timeout(&feature_sub, 500) {
            feature_received.push(String::from_utf8(msg.to_vec()).unwrap());
        }
    }

    assert!(feature_received.contains(&"market_data.tick.AAPL".to_string()), "Feature Service should receive tick");
    assert!(feature_received.contains(&"market_data.bar.TSLA.1m".to_string()), "Feature Service should receive bar");

    stop_signal.store(1, Ordering::Relaxed);
    thread::sleep(Duration::from_millis(100));
    proxy_thread.join().ok();
}

#[test]
fn test_wire_format_prefix() {
    let prefix: &[u8] = b"BGW1";
    assert_eq!(prefix.len(), 4);
    assert_eq!(prefix, &[0x42, 0x47, 0x57, 0x31]);
}
