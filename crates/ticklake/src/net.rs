//! The messages of `ticklake-node` over TCP, encrypted.
//!
//! A node makes a certificate and a secret when it starts, and puts the fingerprint of the one and the other
//! into its address, which it writes only to the store. So whoever can read the store can talk to the nodes,
//! nobody else can, and nobody can stand in between. There is no authority and nothing to set up.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use ticklake_core::{Error, Result};
use ticklake_node::{Network, Node, Reply, Request};
use ticklake_store::hex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout};
use tokio_rustls::rustls::Error as TlsError;
use tokio_rustls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use tokio_rustls::rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use tokio_rustls::rustls::{ClientConfig, DigitallySignedStruct, ServerConfig, SignatureScheme};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use tracing::warn;

use crate::access::{Identity, Rights};
use crate::files::reserve;
use crate::wire;

const CONNECT: Duration = Duration::from_secs(5);
/// No message is larger. A length beyond it is a broken peer.
const MOST_BYTES: u64 = 16 << 30;
/// Before it has said the secret, a peer can send no more than this.
const HELLO_BYTES: u64 = 64 << 10;

trait Wire: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Wire for T {}

/// No limit.
const ANY: (usize, usize) = (usize::MAX, 0);

fn gone(error: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("network: {error}"))
}

fn broken(error: impl std::fmt::Display) -> Error {
    Error::invalid(format!("tls: {error}"))
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider())
}

/// Where a node listens, and what the others need to reach it.
pub struct Listener {
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    secret: String,
    /// For the store alone: it has the secret.
    pub endpoint: String,
    /// So many connections at once, and how many more only for the cluster itself.
    room: (usize, usize),
}

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Listener({})", without_secret(&self.endpoint))
    }
}

/// An address that may be shown.
pub fn without_secret(endpoint: &str) -> &str {
    endpoint.split('#').next().unwrap_or(endpoint)
}

impl Listener {
    /// `bind` is where to listen, and `advertise` where the others find it, by default the same. Without
    /// encryption anybody who reaches the port can read and write.
    pub async fn bind(bind: &str, advertise: Option<&str>, encrypt: bool) -> Result<Self> {
        let listener = TcpListener::bind(bind).await.map_err(|error| Error::invalid(format!("{bind}: {error}")))?;
        let own = listener.local_addr().map_err(gone)?;
        let address = match advertise {
            None => own.to_string(),
            // With port 0 only the listener knows it.
            Some(given) if given.ends_with(":0") => format!("{}{}", &given[..given.len() - 1], own.port()),
            Some(given) => given.to_owned(),
        };
        if !encrypt {
            return Ok(Self { listener, tls: None, secret: String::new(), endpoint: address, room: ANY });
        }
        let pair = rcgen::generate_simple_self_signed(vec!["ticklake".into()]).map_err(broken)?;
        let certificate = pair.cert.der().clone();
        let key = PrivateKeyDer::try_from(pair.signing_key.serialize_der()).map_err(broken)?;
        let config = ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .map_err(broken)?
            .with_no_client_auth()
            .with_single_cert(vec![certificate.clone()], key)
            .map_err(broken)?;
        let secret = ticklake_store::random_id()?;
        let endpoint = format!("{address}#{}#{secret}", hex(&Sha256::digest(&certificate)));
        Ok(Self { listener, tls: Some(TlsAcceptor::from(Arc::new(config))), secret, endpoint, room: ANY })
    }

    /// The process may open so many files. Some of them stay free for the store, the log and the other nodes: a node that
    /// cannot open them any more would be slow for everybody.
    pub fn limit(&mut self, files: Option<u64>) {
        if let Some(files) = files {
            let kept = reserve(files);
            self.room = (files.saturating_sub(kept) as usize, kept as usize / 4);
        }
    }

    /// Answer for a node until this is dropped.
    pub async fn serve(self, node: Arc<Node>, rights: Arc<Rights>) {
        let mut connections = tokio::task::JoinSet::new();
        let (room, more) = self.room;
        let mut warned: Option<Instant> = None;
        loop {
            while connections.try_join_next().is_some() {}
            let Ok((stream, _)) = self.listener.accept().await else {
                tokio::time::sleep(Duration::from_millis(100)).await; // out of files, perhaps
                continue;
            };
            while connections.try_join_next().is_some() {}
            let is_full = connections.len() >= room;
            if is_full && warned.is_none_or(|at| at.elapsed() >= Duration::from_secs(60)) {
                warned = Some(Instant::now());
                warn!("{room} clients are connected, and no more can be: this process may not open more files");
            }
            if connections.len() >= room.saturating_add(more) {
                continue;
            }
            let _ = stream.set_nodelay(true);
            let (tls, secret, node, rights) = (self.tls.clone(), self.secret.clone(), node.clone(), rights.clone());
            connections.spawn(async move {
                let stream: Box<dyn Wire> = match tls {
                    None => Box::new(stream),
                    Some(tls) => match timeout(CONNECT, tls.accept(stream)).await {
                        Ok(Ok(stream)) => Box::new(stream),
                        _ => return,
                    },
                };
                let _ = answer(stream, &secret, node, rights, is_full).await;
            });
        }
    }
}

/// What the nodes ask each other, and what finds them. Without these a full node would seem dead.
fn is_of_the_cluster(request: &Request) -> bool {
    matches!(
        request,
        Request::Ping { .. }
            | Request::View { .. }
            | Request::Release { .. }
            | Request::Refresh { .. }
            | Request::Forget { .. }
            | Request::Join { .. }
            | Request::Leave { .. }
            | Request::Ensure { .. }
    )
}

/// With `is_full` it has no room for clients: they hear why, and the connection ends.
async fn answer(
    stream: Box<dyn Wire>,
    secret: &str,
    node: Arc<Node>,
    rights: Arc<Rights>,
    is_full: bool,
) -> Result<()> {
    let (read, write) = tokio::io::split(stream);
    let mut read = BufReader::with_capacity(256 << 10, read);
    let hello = timeout(CONNECT, read_frame(&mut read, HELLO_BYTES)).await.map_err(gone)??;
    let hello: wire::Hello = serde_json::from_slice(&hello.head).map_err(gone)?;
    if !is_same(&hello.secret, secret) {
        return Err(Error::Unavailable("a stranger".into()));
    }
    let stranger = hello.refusal();
    let (frames, queue) = mpsc::channel::<Outgoing>(256);
    let writer = tokio::spawn(write_frames(write, queue));
    let mut work = tokio::task::JoinSet::new();
    while let Ok(frame) = read_frame(&mut read, MOST_BYTES).await {
        while work.try_join_next().is_some() {}
        if let Some(why) = &stranger {
            let (head, body) = wire::write_reply(Err(Error::invalid(why.clone())))?;
            let _ = frames.send(Outgoing { id: frame.id, head, body }).await;
            break;
        }
        let request = wire::read_request(&frame.head, frame.body);
        if is_full && !request.as_ref().is_ok_and(is_of_the_cluster) {
            let why =
                "the node has as many clients as it may open files for: raise its `ulimit -n`, or share connections";
            let (head, body) = wire::write_reply(Err(Error::Unavailable(why.into())))?;
            let _ = frames.send(Outgoing { id: frame.id, head, body }).await;
            break;
        }
        let (node, frames) = (node.clone(), frames.clone());
        let (rights, identity) = (rights.clone(), hello.identity.clone());
        work.spawn(async move {
            let reply = match request {
                Ok(request) => match rights.check(identity.as_ref(), &request) {
                    Ok(()) => node.handle(request).await,
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            };
            let encoded = wire::write_reply(reply).or_else(|error| wire::write_reply(Err(error)));
            if let Ok((head, body)) = encoded {
                let _ = frames.send(Outgoing { id: frame.id, head, body }).await;
            }
        });
    }
    // The other side is gone. What it asked for is still done.
    while work.join_next().await.is_some() {}
    drop(frames);
    let _ = writer.await;
    Ok(())
}

/// The time it takes says nothing about where they differ.
fn is_same(a: &str, b: &str) -> bool {
    Sha256::digest(a.as_bytes()) == Sha256::digest(b.as_bytes())
}

#[derive(Debug)]
struct Frame {
    id: u64,
    head: Vec<u8>,
    body: Bytes,
}

/// The body can be in parts, which others may send too.
#[derive(Debug)]
struct Outgoing {
    id: u64,
    head: Vec<u8>,
    body: Vec<Bytes>,
}

async fn read_frame(read: &mut (impl AsyncRead + Unpin), most: u64) -> Result<Frame> {
    let id = read.read_u64_le().await.map_err(gone)?;
    let head = read.read_u64_le().await.map_err(gone)?;
    let body = read.read_u64_le().await.map_err(gone)?;
    if head > most || body > most {
        return Err(gone("a message is too large"));
    }
    let mut data = vec![0; head as usize];
    read.read_exact(&mut data).await.map_err(gone)?;
    let mut rows = vec![0; body as usize];
    read.read_exact(&mut rows).await.map_err(gone)?;
    Ok(Frame { id, head: data, body: rows.into() })
}

async fn write_frames(write: impl AsyncWrite + Unpin, mut queue: mpsc::Receiver<Outgoing>) -> Result<()> {
    let mut write = BufWriter::with_capacity(256 << 10, write);
    while let Some(first) = queue.recv().await {
        let mut next = Some(first);
        // Everything that waits goes together.
        while let Some(frame) = next.take() {
            write.write_u64_le(frame.id).await.map_err(gone)?;
            write.write_u64_le(frame.head.len() as u64).await.map_err(gone)?;
            write.write_u64_le(frame.body.iter().map(Bytes::len).sum::<usize>() as u64).await.map_err(gone)?;
            write.write_all(&frame.head).await.map_err(gone)?;
            for part in &frame.body {
                write.write_all(part).await.map_err(gone)?;
            }
            next = queue.try_recv().ok();
        }
        write.flush().await.map_err(gone)?;
    }
    Ok(())
}

type Waiting = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<Frame>>>>>;

#[derive(Debug)]
struct Connection {
    frames: mpsc::Sender<Outgoing>,
    /// Who waits for which answer. Nothing once the connection is over.
    waiting: Waiting,
    next: AtomicU64,
    tasks: [tokio::task::AbortHandle; 2],
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.tasks.iter().for_each(tokio::task::AbortHandle::abort);
    }
}

type Slot = Arc<tokio::sync::Mutex<Option<Arc<Connection>>>>;

/// One connection to each node, for all requests at once.
#[derive(Debug, Default)]
pub struct TcpNetwork {
    identity: Option<Identity>,
    connections: Mutex<HashMap<String, Slot>>,
}

impl TcpNetwork {
    /// With a name and its key, for a cluster that has rights.
    pub fn new(identity: Option<Identity>) -> Self {
        Self { identity, connections: Mutex::default() }
    }

    async fn connection(&self, endpoint: &str) -> Result<Arc<Connection>> {
        let slot = {
            let mut connections = self.connections.lock().unwrap_or_else(PoisonError::into_inner);
            // A node that starts again has another address: forget those that nobody uses.
            if connections.len() > 256 {
                connections.retain(|_, slot| slot.try_lock().is_ok_and(|held| held.is_some()));
            }
            connections.entry(endpoint.to_owned()).or_default().clone()
        };
        let mut held = slot.lock().await;
        let works =
            |connection: &Arc<Connection>| connection.waiting.lock().unwrap_or_else(PoisonError::into_inner).is_some();
        if let Some(connection) = held.as_ref().filter(|connection| works(connection)) {
            return Ok(connection.clone());
        }
        let connection = Arc::new(timeout(CONNECT, self.connect(endpoint)).await.map_err(gone)??);
        *held = Some(connection.clone());
        Ok(connection)
    }

    async fn connect(&self, endpoint: &str) -> Result<Connection> {
        let mut parts = endpoint.split('#');
        let (address, fingerprint, secret) = (parts.next().unwrap_or(""), parts.next(), parts.next().unwrap_or(""));
        let stream = TcpStream::connect(address).await.map_err(gone)?;
        let _ = stream.set_nodelay(true);
        let stream: Box<dyn Wire> = match fingerprint {
            None => Box::new(stream),
            Some(fingerprint) => {
                let verifier = Pinned { fingerprint: fingerprint.into(), provider: provider() };
                let config = ClientConfig::builder_with_provider(provider())
                    .with_safe_default_protocol_versions()
                    .map_err(broken)?
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(verifier))
                    .with_no_client_auth();
                let name = ServerName::try_from("ticklake").map_err(broken)?;
                Box::new(TlsConnector::from(Arc::new(config)).connect(name, stream).await.map_err(gone)?)
            }
        };
        let (read, write) = tokio::io::split(stream);
        let (frames, queue) = mpsc::channel(256);
        let waiting: Waiting = Arc::new(Mutex::new(Some(HashMap::new())));
        let hello = wire::Hello::new(secret, self.identity.clone());
        let head = serde_json::to_vec(&hello).map_err(broken)?;
        let end = |waiting: &Waiting| drop(waiting.lock().unwrap_or_else(PoisonError::into_inner).take());
        let own = waiting.clone();
        let writer = tokio::spawn(async move {
            let _ = write_frames(write, queue).await;
            end(&own);
        });
        let own = waiting.clone();
        let reader = tokio::spawn(async move {
            let mut read = BufReader::with_capacity(256 << 10, read);
            while let Ok(frame) = read_frame(&mut read, MOST_BYTES).await {
                let mut waiting = own.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(one) = waiting.as_mut().and_then(|waiting| waiting.remove(&frame.id)) {
                    let _ = one.send(frame);
                }
            }
            end(&own);
        });
        frames.send(Outgoing { id: 0, head, body: Vec::new() }).await.map_err(gone)?;
        let tasks = [writer.abort_handle(), reader.abort_handle()];
        Ok(Connection { frames, waiting, next: AtomicU64::new(1), tasks })
    }
}

#[async_trait]
impl Network for TcpNetwork {
    async fn call(&self, endpoint: &str, request: Request) -> Result<Reply> {
        let (head, body) = wire::write_request(request)?;
        let connection = self.connection(endpoint).await?;
        let id = connection.next.fetch_add(1, Relaxed);
        let (sender, answer) = oneshot::channel();
        {
            let mut waiting = connection.waiting.lock().unwrap_or_else(PoisonError::into_inner);
            let waiting = waiting.as_mut().ok_or_else(|| gone("the connection is over"))?;
            waiting.retain(|_, one| !one.is_closed()); // whoever gave up
            waiting.insert(id, sender);
        }
        connection.frames.send(Outgoing { id, head, body }).await.map_err(gone)?;
        let frame = answer.await.map_err(|_| gone("the connection ended"))?;
        wire::read_reply(&frame.head, frame.body)
    }
}

/// Trusts one certificate, whoever signed it.
#[derive(Debug)]
struct Pinned {
    fingerprint: String,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        certificate: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        if hex(&Sha256::digest(certificate)) == self.fingerprint {
            return Ok(ServerCertVerified::assertion());
        }
        Err(TlsError::General("another certificate than the store names".into()))
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(message, certificate, signature, &self.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(message, certificate, signature, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}
