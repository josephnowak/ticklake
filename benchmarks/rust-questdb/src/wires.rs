//! The messages of Ticklake over ZeroMQ, and over QUIC, which is UDP with order, repetition and encryption. The messages, the
//! node and the client are the same as over TCP: only what carries the bytes differs. The start of the address of a node
//! says which one it is.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quinn::crypto::rustls::QuicClientConfig;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use ticklake::TcpNetwork;
use ticklake::core::{Error, Result};
use ticklake::node::{Network, Node, Reply, Request};
use ticklake::wire::{read_reply, read_request, write_reply, write_request};
use tokio::io::unix::AsyncFd;
use tokio::sync::{OnceCell, mpsc, oneshot};

fn gone(error: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("network: {error}"))
}

/// What a node does with a message, whatever brought it.
async fn answer(node: Arc<Node>, head: &[u8], body: Bytes) -> (Vec<u8>, Bytes) {
    let reply = match read_request(head, body) {
        Ok(request) => node.handle(request).await,
        Err(error) => Err(error),
    };
    let (head, body) = write_reply(reply).or_else(|error| write_reply(Err(error))).unwrap();
    (head, body.concat().into())
}

#[derive(Debug, Default)]
pub struct AnyNetwork {
    tcp: TcpNetwork,
    zmq: Mutex<HashMap<String, Arc<Dealer>>>,
    quic: Mutex<HashMap<String, Arc<OnceCell<quinn::Connection>>>>,
}

#[async_trait::async_trait]
impl Network for AnyNetwork {
    async fn call(&self, endpoint: &str, request: Request) -> Result<Reply> {
        if let Some(address) = endpoint.strip_prefix("zmq://") {
            let dealer = {
                let mut known = self.zmq.lock().unwrap();
                known.entry(address.to_owned()).or_insert_with(|| Arc::new(Dealer::connect(address))).clone()
            };
            return dealer.call(request).await;
        }
        if let Some(address) = endpoint.strip_prefix("quic://") {
            let slot = self.quic.lock().unwrap().entry(address.to_owned()).or_default().clone();
            let connection = slot.get_or_try_init(|| connect_quic(address)).await?;
            let (mut write, mut read) = connection.open_bi().await.map_err(gone)?;
            let (head, body) = write_request(request)?;
            write_quic(&mut write, head, body.concat().into()).await?;
            let (head, body) = read_quic(&mut read).await?;
            return read_reply(&head, body);
        }
        self.tcp.call(endpoint, request).await
    }
}

// ZeroMQ. A socket is used by one task, which waits for its file.

struct Part(zmq::Message);

impl AsRef<[u8]> for Part {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

struct Events(RawFd);

impl std::os::fd::AsRawFd for Events {
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

type Parts = Vec<zmq::Message>;

fn context() -> zmq::Context {
    let context = zmq::Context::new();
    context.set_io_threads(4).unwrap();
    context
}

fn socket(context: &zmq::Context, kind: zmq::SocketType) -> zmq::Socket {
    let socket = context.socket(kind).unwrap();
    // The producer and the queues of the node are the limit. A full queue here would drop messages.
    socket.set_sndhwm(0).unwrap();
    socket.set_rcvhwm(0).unwrap();
    socket.set_linger(0).unwrap();
    socket
}

fn send(socket: &zmq::Socket, parts: Parts) {
    let last = parts.len() - 1;
    for (at, part) in parts.into_iter().enumerate() {
        let more = if at < last { zmq::SNDMORE } else { 0 };
        // A peer that has gone is no trouble of the others.
        let _ = socket.send(part, zmq::DONTWAIT | more);
    }
}

async fn turn(socket: zmq::Socket, mut out: mpsc::UnboundedReceiver<Parts>, mut take: impl FnMut(Parts)) {
    let events = AsyncFd::new(Events(socket.get_fd().unwrap())).unwrap();
    loop {
        let mut busy = false;
        for _ in 0..64 {
            let Ok(first) = socket.recv_msg(zmq::DONTWAIT) else { break };
            let mut parts = vec![first];
            while socket.get_rcvmore().unwrap() {
                parts.push(socket.recv_msg(0).unwrap());
            }
            take(parts);
            busy = true;
        }
        for _ in 0..64 {
            let Ok(parts) = out.try_recv() else { break };
            send(&socket, parts);
            busy = true;
        }
        if busy {
            // The file tells of changes only, so all must be taken before waiting for it.
            tokio::task::yield_now().await;
            continue;
        }
        tokio::select! {
            ready = events.readable() => ready.unwrap().clear_ready(),
            parts = out.recv() => match parts {
                Some(parts) => send(&socket, parts),
                None => return,
            }
        }
    }
}

struct Dealer {
    out: mpsc::UnboundedSender<Parts>,
    waiting: Arc<Mutex<HashMap<u64, oneshot::Sender<Parts>>>>,
    next: AtomicU64,
    _context: zmq::Context,
}

impl std::fmt::Debug for Dealer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Dealer")
    }
}

impl Dealer {
    fn connect(address: &str) -> Self {
        let context = context();
        let socket = socket(&context, zmq::DEALER);
        socket.connect(&format!("tcp://{address}")).unwrap();
        let (out, queue) = mpsc::unbounded_channel();
        let waiting: Arc<Mutex<HashMap<u64, oneshot::Sender<Parts>>>> = Arc::default();
        let own = waiting.clone();
        tokio::spawn(turn(socket, queue, move |parts| {
            let id = u64::from_le_bytes(parts[0][..].try_into().unwrap());
            if let Some(one) = own.lock().unwrap().remove(&id) {
                let _ = one.send(parts);
            }
        }));
        Self { out, waiting, next: AtomicU64::new(0), _context: context }
    }

    async fn call(&self, request: Request) -> Result<Reply> {
        let (head, body) = write_request(request)?;
        let id = self.next.fetch_add(1, Relaxed);
        let (sender, reply) = oneshot::channel();
        {
            let mut waiting = self.waiting.lock().unwrap();
            waiting.retain(|_, one| !one.is_closed());
            waiting.insert(id, sender);
        }
        let parts = vec![id.to_le_bytes().to_vec().into(), head.into(), body.concat().into()];
        self.out.send(parts).map_err(gone)?;
        let mut parts = reply.await.map_err(gone)?;
        let body = Bytes::from_owner(Part(parts.pop().unwrap()));
        read_reply(&parts[1], body)
    }
}

pub async fn serve_zmq(address: &str, node: Arc<Node>) {
    let context = context();
    let socket = socket(&context, zmq::ROUTER);
    socket.bind(&format!("tcp://{address}")).unwrap();
    let (out, queue) = mpsc::unbounded_channel::<Parts>();
    turn(socket, queue, move |mut parts| {
        let (node, out) = (node.clone(), out.clone());
        tokio::spawn(async move {
            let body = Bytes::from_owner(Part(parts.pop().unwrap()));
            let head = parts.pop().unwrap();
            let (head, body) = answer(node, &head, body).await;
            parts.extend([head.into(), Vec::from(body).into()]);
            let _ = out.send(parts);
        });
    })
    .await;
}

// QUIC. Each request has a stream of its own, so that a lost packet holds up only one of them.

fn transport() -> Arc<quinn::TransportConfig> {
    let mut config = quinn::TransportConfig::default();
    config.stream_receive_window((64u32 << 20).into()).receive_window((256u32 << 20).into()).send_window(256 << 20);
    config.max_concurrent_bidi_streams(4_096u32.into());
    // The network of a cloud takes packets of 9,001 bytes.
    let mut discovery = quinn::MtuDiscoveryConfig::default();
    discovery.upper_bound(8_900);
    config.mtu_discovery_config(Some(discovery));
    config.keep_alive_interval(Some(Duration::from_secs(5)));
    Arc::new(config)
}

fn endpoint(address: SocketAddr, server: Option<quinn::ServerConfig>) -> quinn::Endpoint {
    let mut config = quinn::EndpointConfig::default();
    config.max_udp_payload_size(8_972).unwrap();
    let socket = std::net::UdpSocket::bind(address).unwrap();
    quinn::Endpoint::new(config, server, socket, Arc::new(quinn::TokioRuntime)).unwrap()
}

async fn write_quic(write: &mut quinn::SendStream, head: Vec<u8>, body: Bytes) -> Result<()> {
    let size = Bytes::copy_from_slice(&(head.len() as u64).to_le_bytes());
    write.write_all_chunks(&mut [size, head.into(), body]).await.map_err(gone)?;
    write.finish().map_err(gone)
}

async fn read_quic(read: &mut quinn::RecvStream) -> Result<(Vec<u8>, Bytes)> {
    let mut size = [0; 8];
    read.read_exact(&mut size).await.map_err(gone)?;
    let mut head = vec![0; u64::from_le_bytes(size) as usize];
    read.read_exact(&mut head).await.map_err(gone)?;
    Ok((head, read.read_to_end(1 << 30).await.map_err(gone)?.into()))
}

async fn connect_quic(address: &str) -> Result<quinn::Connection> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Anyone))
        .with_no_client_auth();
    let mut client = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(config).unwrap()));
    client.transport_config(transport());
    let endpoint = endpoint("0.0.0.0:0".parse().unwrap(), None);
    endpoint.connect_with(client, address.parse().unwrap(), "x").map_err(gone)?.await.map_err(gone)
}

pub async fn serve_quic(address: &str, node: Arc<Node>) {
    let pair = rcgen::generate_simple_self_signed(vec!["x".into()]).unwrap();
    let key = PrivateKeyDer::try_from(pair.signing_key.serialize_der()).unwrap();
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut config = quinn::ServerConfig::with_single_cert(vec![pair.cert.der().clone()], key).unwrap();
    config.transport_config(transport());
    let endpoint = endpoint(address.parse().unwrap(), Some(config));
    while let Some(incoming) = endpoint.accept().await {
        let node = node.clone();
        tokio::spawn(async move {
            let Ok(connection) = incoming.await else { return };
            while let Ok((mut write, mut read)) = connection.accept_bi().await {
                let node = node.clone();
                tokio::spawn(async move {
                    let Ok((head, body)) = read_quic(&mut read).await else { return };
                    let (head, body) = answer(node, &head, body).await;
                    let _ = write_quic(&mut write, head, body).await;
                });
            }
        });
    }
}

/// Encrypted, but whoever answers is trusted. This is a benchmark.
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
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms.supported_schemes()
    }
}
