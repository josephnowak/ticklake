//! Messages between two threads over loopback: ZeroMQ, plain and with CURVE, and TCP, plain and with TLS. Each side does
//! what a node would: it takes a message out of the socket into memory of its own. Then one sender and four receivers of
//! everything: PUB and SUB, against a connection for each.
//!
//! `cargo run --release`

mod network;

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio_rustls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use tokio_rustls::rustls::{ClientConfig, DigitallySignedStruct, Error, ServerConfig, SignatureScheme};

const TIME: Duration = Duration::from_secs(3);
const TRIPS: usize = 3_000;
const RECEIVERS: usize = 4;

fn show(what: &str, size: usize, count: u64, passed: Duration, mut trips: Vec<Duration>) {
    trips.sort_unstable();
    println!(
        "{what:<14} {size:>8} bytes: {:>9.0} messages/s, {:>6.2} GB/s, there and back {:>7.1} us (p50) {:>7.1} us (p99)",
        count as f64 / passed.as_secs_f64(),
        (count * size as u64) as f64 / passed.as_secs_f64() / 1e9,
        trips[trips.len() / 2].as_secs_f64() * 1e6,
        trips[trips.len() * 99 / 100].as_secs_f64() * 1e6,
    );
}

fn zeromq(curve: bool, size: usize) {
    let context = zmq::Context::new();
    let pair = || zmq::CurveKeyPair::new().unwrap_or(zmq::CurveKeyPair { public_key: [0; 32], secret_key: [0; 32] });
    let (server, client) = (pair(), pair());
    let accept = |kind| {
        let socket = context.socket(kind).unwrap();
        if curve {
            socket.set_curve_server(true).unwrap();
            socket.set_curve_secretkey(&server.secret_key).unwrap();
        }
        socket.bind("tcp://127.0.0.1:*").unwrap();
        let address = socket.get_last_endpoint().unwrap().unwrap();
        (socket, address)
    };
    let connect = |kind, address: &str| {
        let socket = context.socket(kind).unwrap();
        if curve {
            socket.set_curve_serverkey(&server.public_key).unwrap();
            socket.set_curve_publickey(&client.public_key).unwrap();
            socket.set_curve_secretkey(&client.secret_key).unwrap();
        }
        socket.connect(address).unwrap();
        socket
    };
    let (pull, address) = accept(zmq::PULL);
    let push = connect(zmq::PUSH, &address);
    let data = vec![7u8; size];
    let sender = std::thread::spawn(move || {
        let begun = Instant::now();
        while begun.elapsed() < TIME {
            push.send(&data, 0).unwrap();
        }
        push.send(Vec::new(), 0).unwrap();
    });
    pull.recv_msg(0).unwrap();
    let (begun, mut count) = (Instant::now(), 0);
    while !pull.recv_msg(0).unwrap().is_empty() {
        count += 1;
    }
    let passed = begun.elapsed();
    sender.join().unwrap();

    let (reply, address) = accept(zmq::REP);
    let ask = connect(zmq::REQ, &address);
    let answers = std::thread::spawn(move || {
        for _ in 0..TRIPS {
            reply.recv_msg(0).unwrap();
            reply.send("ok", 0).unwrap();
        }
    });
    let data = vec![7u8; size];
    let trip = |_| {
        let begun = Instant::now();
        ask.send(&data, 0).unwrap();
        ask.recv_msg(0).unwrap();
        begun.elapsed()
    };
    let trips: Vec<Duration> = (0..TRIPS).map(trip).collect();
    answers.join().unwrap();
    show(if curve { "zeromq, curve" } else { "zeromq" }, size, count, passed, trips);
}

trait Wire: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Wire for T {}

async fn send(to: &mut (impl AsyncWrite + Unpin), data: &[u8]) {
    to.write_u64_le(data.len() as u64).await.unwrap();
    to.write_all(data).await.unwrap();
}

async fn receive(from: &mut (impl AsyncRead + Unpin)) -> Vec<u8> {
    let size = from.read_u64_le().await.unwrap();
    let mut data = vec![0; size as usize];
    from.read_exact(&mut data).await.unwrap();
    data
}

/// How many messages arrive at four receivers together. A PUB socket drops what a slow one cannot take.
fn zeromq_fan_out(size: usize) {
    let context = zmq::Context::new();
    let publisher = context.socket(zmq::PUB).unwrap();
    publisher.bind("tcp://127.0.0.1:*").unwrap();
    let address = publisher.get_last_endpoint().unwrap().unwrap();
    let receivers: Vec<_> = (0..RECEIVERS)
        .map(|_| {
            let socket = context.socket(zmq::SUB).unwrap();
            socket.connect(&address).unwrap();
            socket.set_subscribe(b"").unwrap();
            socket.set_rcvtimeo(500).unwrap();
            std::thread::spawn(move || {
                let mut count = 0_u64;
                loop {
                    match socket.recv_msg(0) {
                        Ok(_) => count += 1,
                        Err(_) if count > 0 => return count,
                        Err(_) => {}
                    }
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));
    let (data, begun, mut sent) = (vec![7u8; size], Instant::now(), 0_u64);
    while begun.elapsed() < TIME {
        publisher.send(&data, 0).unwrap();
        sent += 1;
    }
    let passed = begun.elapsed().as_secs_f64();
    let got: u64 = receivers.into_iter().map(|receiver| receiver.join().unwrap()).sum();
    show_fan_out("zeromq pub/sub", size, got as f64 / passed, 1.0 - got as f64 / (sent * RECEIVERS as u64) as f64);
}

fn show_fan_out(what: &str, size: usize, speed: f64, dropped: f64) {
    let bytes = speed * size as f64 / 1e9;
    println!("{what:<14} {size:>8} bytes to {RECEIVERS}: {speed:>9.0} messages/s, {bytes:>6.2} GB/s, {:.0}% dropped", dropped * 100.0);
}

async fn tcp_fan_out(size: usize) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut receivers = Vec::new();
    let mut senders = Vec::new();
    for _ in 0..RECEIVERS {
        let (there, here) = tokio::join!(listener.accept(), tokio::net::TcpStream::connect(address));
        let mut read = BufReader::with_capacity(256 << 10, here.unwrap());
        receivers.push(tokio::spawn(async move {
            let mut count = 0_u64;
            while !receive(&mut read).await.is_empty() {
                count += 1;
            }
            count
        }));
        senders.push(there.unwrap().0);
    }
    // All send the same memory, each at the speed of its receiver.
    let (data, begun) = (Arc::new(vec![7u8; size]), Instant::now());
    let senders: Vec<_> = senders
        .into_iter()
        .map(|stream| {
            let data = data.clone();
            tokio::spawn(async move {
                let mut write = BufWriter::with_capacity(256 << 10, stream);
                while begun.elapsed() < TIME {
                    send(&mut write, &data).await;
                }
                send(&mut write, b"").await;
                write.flush().await.unwrap();
            })
        })
        .collect();
    for sender in senders {
        sender.await.unwrap();
    }
    let mut got = 0;
    for receiver in receivers {
        got += receiver.await.unwrap();
    }
    show_fan_out("tcp", size, got as f64 / begun.elapsed().as_secs_f64(), 0.0);
}

/// `buffer`: how much is collected before the system is called. ZeroMQ collects 8 kB.
async fn tcp(tls: bool, size: usize, buffer: usize) {
    let pair = rcgen::generate_simple_self_signed(vec!["x".into()]).unwrap();
    let key = PrivateKeyDer::try_from(pair.signing_key.serialize_der()).unwrap();
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let server = ServerConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions().unwrap();
    let server = server.with_no_client_auth().with_single_cert(vec![pair.cert.der().clone()], key).unwrap();
    let client = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap();
    let client = client.dangerous().with_custom_certificate_verifier(Arc::new(Anyone)).with_no_client_auth();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let accept = async {
        let (stream, _) = listener.accept().await.unwrap();
        stream.set_nodelay(true).unwrap();
        let stream: Box<dyn Wire> = if tls {
            Box::new(tokio_rustls::TlsAcceptor::from(Arc::new(server)).accept(stream).await.unwrap())
        } else {
            Box::new(stream)
        };
        stream
    };
    let connect = async {
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let stream: Box<dyn Wire> = if tls {
            let name = ServerName::try_from("x").unwrap();
            Box::new(tokio_rustls::TlsConnector::from(Arc::new(client)).connect(name, stream).await.unwrap())
        } else {
            Box::new(stream)
        };
        stream
    };
    let (there, here) = tokio::join!(accept, connect);
    let (read, mut write) = tokio::io::split(here);
    let (their_read, mut their_write) = tokio::io::split(there);
    let mut read = BufReader::with_capacity(buffer, read);
    let mut their_read = BufReader::with_capacity(buffer, their_read);
    let data = vec![7u8; size];
    let sent = data.clone();
    let sender = tokio::spawn(async move {
        let begun = Instant::now();
        let mut buffered = BufWriter::with_capacity(buffer, &mut write);
        while begun.elapsed() < TIME {
            send(&mut buffered, &sent).await;
        }
        send(&mut buffered, b"").await;
        buffered.flush().await.unwrap();
        drop(buffered);
        write
    });
    let answers = tokio::spawn(async move {
        receive(&mut their_read).await;
        let (begun, mut count) = (Instant::now(), 0);
        while !receive(&mut their_read).await.is_empty() {
            count += 1;
        }
        let passed = begun.elapsed();
        for _ in 0..TRIPS {
            receive(&mut their_read).await;
            send(&mut their_write, b"ok").await;
            their_write.flush().await.unwrap();
        }
        (count, passed)
    });
    let mut write = BufWriter::with_capacity(buffer, sender.await.unwrap());
    let mut trips = Vec::new();
    for _ in 0..TRIPS {
        let begun = Instant::now();
        send(&mut write, &data).await;
        write.flush().await.unwrap();
        receive(&mut read).await;
        trips.push(begun.elapsed());
    }
    let (count, passed) = answers.await.unwrap();
    // The first trip waits for what was still on its way.
    let name = match (tls, buffer) {
        (true, _) => "tcp, tls",
        (_, 8_192) => "tcp, 8 kB",
        _ => "tcp",
    };
    show(name, size, count, passed, trips.split_off(1));
}

#[derive(Debug)]
struct Anyone;

impl ServerCertVerifier for Anyone {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        let provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
        provider.signature_verification_algorithms.supported_schemes()
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["serve", ip] => return tokio::task::block_in_place(|| network::serve(ip)),
        ["to", ip] => return tokio::task::block_in_place(|| network::to(ip)),
        _ => {}
    }
    println!("curve is there: {}", zmq::has("curve").unwrap_or(false));
    for size in [200, 5_000, 450_000] {
        tokio::task::block_in_place(|| zeromq(false, size));
        if zmq::has("curve").unwrap_or(false) {
            tokio::task::block_in_place(|| zeromq(true, size));
        }
        tcp(false, size, 8_192).await;
        tcp(false, size, 256 << 10).await;
        tcp(true, size, 256 << 10).await;
        tokio::task::block_in_place(|| zeromq_fan_out(size));
        tcp_fan_out(size).await;
    }
}
