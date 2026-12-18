//! TCP+TLS transport for OpenRaft benchmarks: one cached TLS stream per peer, 4-byte big-endian length plus bincode, runtime rcgen certificates.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::sync::Arc;

use openraft::error::Fatal;
use openraft::error::InstallSnapshotError;
use openraft::error::RPCError;
use openraft::error::RaftError;
use openraft::error::ReplicationClosed;
use openraft::error::StreamingError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::network::RaftNetwork;
use openraft::network::RaftNetworkFactory;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendEntriesResponse;
use openraft::raft::InstallSnapshotRequest;
use openraft::raft::InstallSnapshotResponse;
use openraft::raft::SnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use openraft::BasicNode;
use openraft::Raft;
use openraft::Snapshot;
use openraft::Vote;
use rcgen::BasicConstraints;
use rcgen::IsCa;
use rcgen::KeyPair;
use rcgen::SanType;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::version::TLS13;
use tokio_rustls::rustls::ClientConfig;
use tokio_rustls::rustls::RootCertStore;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::TlsConnector;

use crate::types::TypeConfig;

type NodeId = u64;
type C = TypeConfig;

// ── wire protocol ─────────────────────────────────────────────────────────────

/// Bincode message envelope sent from client to server over TLS.
#[derive(serde::Serialize, serde::Deserialize)]
enum RpcMessage {
    AppendEntries(AppendEntriesRequest<C>),
    Vote(VoteRequest<NodeId>),
    InstallSnapshot(InstallSnapshotRequest<C>),
}

/// Bincode response envelope sent from server back to client.
#[derive(serde::Serialize, serde::Deserialize)]
enum RpcResponse {
    AppendEntries(AppendEntriesResponse<NodeId>),
    Vote(VoteResponse<NodeId>),
    InstallSnapshot(InstallSnapshotResponse<NodeId>),
    Error(String),
}

// ── TLS configuration ─────────────────────────────────────────────────────────

/// Runtime-generated TLS material: server config and a client connector backed
/// by the same CA so the client trusts the server certificate.
pub struct TlsMaterial {
    pub server_config: Arc<ServerConfig>,
    pub connector: TlsConnector,
}

/// Generate a self-signed CA and a node certificate signed by that CA, both
/// ECDSA P-256 (#1490), returning the CA, the node certificate and its key.
fn generate_certificates() -> (rcgen::Certificate, rcgen::Certificate, KeyPair) {
    // ── CA ──────────────────────────────────────────────────────────────────
    let ca_key =
        KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("CA key generation failed");
    let mut ca_params =
        rcgen::CertificateParams::new(vec!["bench-ca".to_string()]).expect("CA params failed");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_cert = ca_params.self_signed(&ca_key).expect("CA self-sign failed");

    // ── end-entity (node) cert ───────────────────────────────────────────────
    // Used for both server and client auth (mutual TLS).
    let node_key =
        KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("node key generation failed");
    let mut node_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("node params failed");
    node_params
        .subject_alt_names
        .push(SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    let node_cert = node_params
        .signed_by(&node_key, &rcgen::Issuer::from_params(&ca_params, &ca_key))
        .expect("node cert signing failed");
    (ca_cert, node_cert, node_key)
}

/// Generate a self-signed CA and a node certificate signed by that CA.
/// The same cert is used for both server and client auth (mutual TLS),
/// matching the mTLS configuration of QuicRaft, Dragonboat, and etcd.
/// No files are written to disk.
pub fn generate_tls_material() -> TlsMaterial {
    let (ca_cert, node_cert, node_key) = generate_certificates();

    // Convert DER bytes into rustls types.
    let cert_der = CertificateDer::from(node_cert.der().to_vec());
    let ca_der = CertificateDer::from(ca_cert.der().to_vec());
    let key_der = PrivateKeyDer::Pkcs8(node_key.serialize_der().into());

    // ── CA root store (shared by server and client) ─────────────────────────
    let mut root_store = RootCertStore::empty();
    root_store
        .add(ca_der)
        .expect("CA cert add to root store failed");

    // ── server TLS config (require + verify client certs) ───────────────────
    let client_verifier = WebPkiClientVerifier::builder(Arc::new(root_store.clone()))
        .build()
        .expect("client cert verifier build failed");
    // TLS 1.3 is the minimum (and, in rustls, the only version above it), as
    // in every other engine's harness. The crate is also built without the
    // rustls `tls12` feature, so 1.2 cannot be negotiated at all.
    let server_config = ServerConfig::builder_with_protocol_versions(&[&TLS13])
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(vec![cert_der.clone()], key_der.clone_key())
        .expect("server TLS config failed");

    // ── client TLS config (present cert for mutual auth) ────────────────────
    let client_config = ClientConfig::builder_with_protocol_versions(&[&TLS13])
        .with_root_certificates(root_store)
        .with_client_auth_cert(vec![cert_der], key_der)
        .expect("client TLS config with cert failed");

    TlsMaterial {
        server_config: Arc::new(server_config),
        connector: TlsConnector::from(Arc::new(client_config)),
    }
}

// ── TlsNetworkState ───────────────────────────────────────────────────────────

/// Shared, cheaply-cloneable state for the TLS network: peer address map and
/// the client-side TLS connector.
pub struct TlsNetworkState {
    /// Map from NodeId to "host:port" string for each peer.
    pub peers: BTreeMap<NodeId, String>,
    pub connector: TlsConnector,
}

// ── TlsNetworkFactory ─────────────────────────────────────────────────────────

/// Produces [`TlsNetworkConnection`] instances on demand.
pub struct TlsNetworkFactory {
    pub state: Arc<TlsNetworkState>,
}

impl RaftNetworkFactory<C> for TlsNetworkFactory {
    type Network = TlsNetworkConnection;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
        let addr = self.state.peers.get(&target).cloned().unwrap_or_default();
        TlsNetworkConnection {
            target,
            addr,
            connector: self.state.connector.clone(),
            stream: None,
            connecting: None,
        }
    }
}

// ── TlsNetworkConnection ──────────────────────────────────────────────────────

/// A connection handle for one peer.  Caches a persistent TLS stream that is
/// reused across RPC calls.  Since `RaftNetwork` trait methods take `&mut self`,
/// we have exclusive access and no `Mutex` is needed.
pub struct TlsNetworkConnection {
    target: NodeId,
    addr: String,
    connector: TlsConnector,
    stream: Option<tokio_rustls::client::TlsStream<TcpStream>>,
    /// A handshake in flight. OpenRaft bounds each replication RPC by
    /// `heartbeat_interval` (5 ms) and drops the future on expiry; a mutual
    /// TLS handshake that outlasts it would be cancelled on every heartbeat
    /// and followers would never hear the leader (#1461). The handshake runs
    /// in its own task, so a cancelled RPC leaves it to finish, and the next
    /// RPC takes up the stream. Dropping the connection aborts the task (#1565).
    connecting: Option<tokio::task::JoinHandle<Result<TlsClientStream, WireError>>>,
}

/// A dropped client takes its handshake with it. `JoinHandle` detaches on
/// drop, so without this a client OpenRaft drops at replication teardown or
/// cluster shutdown would keep its TCP/TLS attempt and socket alive for up to
/// [`HANDSHAKE_TIMEOUT`], overlapping the next timed election sample. A
/// cancelled RPC drops only its future, not the client, so the task survives
/// that (#1565).
impl Drop for TlsNetworkConnection {
    fn drop(&mut self) {
        if let Some(handshake) = self.connecting.take() {
            handshake.abort();
        }
    }
}

type TlsClientStream = tokio_rustls::client::TlsStream<TcpStream>;

/// A handshake task outliving its connection would hold a socket and a TLS
/// session nobody can take up until `HANDSHAKE_TIMEOUT`; abort it (#1565).
impl Drop for TlsNetworkConnection {
    fn drop(&mut self) {
        if let Some(task) = self.connecting.take() {
            task.abort();
        }
    }
}

/// Upper bound on one spawned TCP connect plus mutual TLS handshake. Far above
/// a loopback handshake (well under a millisecond), so it never shapes a timed
/// election; it only frees `connecting` when a peer stalls mid-handshake.
const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Internal wire-level error type returned by `rpc_call`.
#[derive(Debug)]
struct WireError(String);

impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for WireError {}

impl TlsNetworkConnection {
    /// Cache a TLS stream to the peer, starting a handshake task or awaiting
    /// the one already in flight. Cancel-safe: if this future is dropped the
    /// task keeps running and stays in `connecting` for the next call.
    async fn ensure_connected(&mut self) -> Result<(), WireError> {
        if self.stream.is_some() {
            return Ok(());
        }
        if self.connecting.is_none() {
            let addr = self.addr.clone();
            let connector = self.connector.clone();
            self.connecting = Some(tokio::spawn(async move {
                // Bounded so a peer that accepts TCP but never finishes the
                // handshake cannot hold every later RPC on this task.
                tokio::time::timeout(HANDSHAKE_TIMEOUT, Self::connect(addr, connector))
                    .await
                    .unwrap_or_else(|_| {
                        let msg = format!("TLS handshake timed out after {HANDSHAKE_TIMEOUT:?}");
                        Err(WireError(msg))
                    })
            }));
        }
        let handle = self
            .connecting
            .as_mut()
            .expect("handshake task was just set");
        let joined = handle.await;
        self.connecting = None;
        match joined {
            Ok(Ok(tls)) => {
                self.stream = Some(tls);
                Ok(())
            }
            Ok(Err(e)) => Err(e),
            Err(e) => Err(WireError(format!("handshake task: {e}"))),
        }
    }

    /// Open a TCP connection to `addr` and complete the mutual TLS handshake.
    async fn connect(addr: String, connector: TlsConnector) -> Result<TlsClientStream, WireError> {
        let tcp = TcpStream::connect(&addr)
            .await
            .map_err(|e| WireError(format!("connect {addr}: {e}")))?;

        tcp.set_nodelay(true)
            .map_err(|e| WireError(format!("set TCP_NODELAY: {e}")))?;

        let server_name = ServerName::try_from("localhost")
            .expect("'localhost' is always a valid server name")
            .to_owned();

        connector
            .connect(server_name, tcp)
            .await
            .map_err(|e| WireError(format!("TLS handshake: {e}")))
    }

    /// Send a length-prefixed bincode message over the given stream and read
    /// the length-prefixed bincode response.
    async fn send_recv(
        tls: &mut tokio_rustls::client::TlsStream<TcpStream>,
        msg: &RpcMessage,
    ) -> Result<RpcResponse, WireError> {
        // Encode request as length-prefixed bincode.
        let req_bytes =
            bincode::serialize(msg).map_err(|e| WireError(format!("serialize request: {e}")))?;
        let req_len = (req_bytes.len() as u32).to_be_bytes();
        tls.write_all(&req_len)
            .await
            .map_err(|e| WireError(format!("write len: {e}")))?;
        tls.write_all(&req_bytes)
            .await
            .map_err(|e| WireError(format!("write body: {e}")))?;
        tls.flush()
            .await
            .map_err(|e| WireError(format!("flush: {e}")))?;

        // Read length-prefixed bincode response.
        let mut len_buf = [0u8; 4];
        tls.read_exact(&mut len_buf)
            .await
            .map_err(|e| WireError(format!("read resp len: {e}")))?;
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        let mut resp_buf = vec![0u8; resp_len];
        tls.read_exact(&mut resp_buf)
            .await
            .map_err(|e| WireError(format!("read resp body: {e}")))?;

        bincode::deserialize(&resp_buf).map_err(|e| WireError(format!("deserialize response: {e}")))
    }

    /// Send msg over the cached connection, reconnecting once; the stream is cached again only after a complete response, so a dropped future closes it.
    async fn rpc_call(&mut self, msg: &RpcMessage) -> Result<RpcResponse, WireError> {
        // Ensure we have a connection.
        self.ensure_connected().await?;

        // First attempt on the cached stream.
        let mut tls = self.stream.take().expect("stream was just established");
        if let Ok(resp) = Self::send_recv(&mut tls, msg).await {
            self.stream = Some(tls);
            return Ok(resp);
        }
        // Connection is broken; it is dropped here. Reconnect and retry once.
        drop(tls);

        self.ensure_connected().await?;
        let mut tls = self.stream.take().expect("stream was just established");
        let resp = Self::send_recv(&mut tls, msg).await?;
        self.stream = Some(tls);
        Ok(resp)
    }

    /// Map a `WireError` to an `RPCError::Unreachable`.
    fn unreachable<E: std::error::Error>(&self, e: WireError) -> RPCError<NodeId, BasicNode, E> {
        RPCError::Unreachable(Unreachable::new(&e))
    }
}

impl RaftNetwork<C> for TlsNetworkConnection {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>> {
        match self.rpc_call(&RpcMessage::AppendEntries(rpc)).await {
            Ok(RpcResponse::AppendEntries(r)) => Ok(r),
            Ok(other) => Err(self.unreachable(WireError(format!(
                "unexpected response variant from node {}: {:?}",
                self.target,
                std::mem::discriminant(&other),
            )))),
            Err(e) => Err(self.unreachable(e)),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, BasicNode, RaftError<NodeId>>> {
        match self.rpc_call(&RpcMessage::Vote(rpc)).await {
            Ok(RpcResponse::Vote(r)) => Ok(r),
            Ok(other) => Err(self.unreachable(WireError(format!(
                "unexpected response variant from node {}: {:?}",
                self.target,
                std::mem::discriminant(&other),
            )))),
            Err(e) => Err(self.unreachable(e)),
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<C>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, BasicNode, RaftError<NodeId, InstallSnapshotError>>,
    > {
        match self.rpc_call(&RpcMessage::InstallSnapshot(rpc)).await {
            Ok(RpcResponse::InstallSnapshot(r)) => Ok(r),
            Ok(other) => Err(self.unreachable(WireError(format!(
                "unexpected response variant from node {}: {:?}",
                self.target,
                std::mem::discriminant(&other),
            )))),
            Err(e) => Err(self.unreachable(e)),
        }
    }

    async fn full_snapshot(
        &mut self,
        _vote: Vote<NodeId>,
        _snapshot: Snapshot<C>,
        _cancel: impl std::future::Future<Output = ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<NodeId>, StreamingError<C, Fatal<NodeId>>> {
        // Snapshots are not triggered during benchmarks because entries are
        // few and no snapshot threshold is crossed.
        unreachable!("full_snapshot is not used in multi-node benchmarks")
    }
}

// ── RPC server ────────────────────────────────────────────────────────────────

/// Accept incoming TLS connections and dispatch RPCs to the local Raft node
/// until `stop_rx` signals shutdown.
pub async fn start_rpc_server(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    raft: Arc<Raft<TypeConfig>>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;

            _ = stop_rx.changed() => {
                // Shutdown requested.
                break;
            }

            result = listener.accept() => {
                let (tcp, _peer) = match result {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                let _ = tcp.set_nodelay(true);
                let acceptor = acceptor.clone();
                let raft = Arc::clone(&raft);
                tokio::spawn(async move {
                    if let Ok(mut tls) = acceptor.accept(tcp).await {
                        handle_connection(&mut tls, &raft).await;
                    }
                });
            }
        }
    }
}

/// Handle a persistent RPC connection: loop reading messages, dispatching each
/// to the local Raft node, and writing back responses until the client
/// disconnects (EOF) or an I/O error occurs.
async fn handle_connection<S>(stream: &mut S, raft: &Raft<TypeConfig>)
where
    S: AsyncReadExt + AsyncWriteExt + Unpin,
{
    const MAX_MSG_BYTES: usize = 16 * 1024 * 1024; // 16 MiB

    loop {
        // Read request length prefix.  EOF here means the client closed the
        // connection gracefully, so we break without logging an error.
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).await.is_err() {
            break;
        }
        let msg_len = u32::from_be_bytes(len_buf) as usize;

        // Guard against pathological message sizes.
        if msg_len > MAX_MSG_BYTES {
            break;
        }

        let mut data = vec![0u8; msg_len];
        if stream.read_exact(&mut data).await.is_err() {
            break;
        }

        let msg: RpcMessage = match bincode::deserialize(&data) {
            Ok(m) => m,
            Err(_) => break,
        };

        let response = match msg {
            RpcMessage::AppendEntries(req) => match raft.append_entries(req).await {
                Ok(r) => RpcResponse::AppendEntries(r),
                Err(e) => RpcResponse::Error(e.to_string()),
            },
            RpcMessage::Vote(req) => match raft.vote(req).await {
                Ok(r) => RpcResponse::Vote(r),
                Err(e) => RpcResponse::Error(e.to_string()),
            },
            RpcMessage::InstallSnapshot(req) => match raft.install_snapshot(req).await {
                Ok(r) => RpcResponse::InstallSnapshot(r),
                Err(e) => RpcResponse::Error(e.to_string()),
            },
        };

        // Write response length prefix then body.
        let resp_bytes = match bincode::serialize(&response) {
            Ok(b) => b,
            Err(_) => break,
        };
        let resp_len = (resp_bytes.len() as u32).to_be_bytes();
        if stream.write_all(&resp_len).await.is_err() {
            break;
        }
        if stream.write_all(&resp_bytes).await.is_err() {
            break;
        }
        if stream.flush().await.is_err() {
            break;
        }
    }
}

// ── tests ─────────────────────────────────────────────────────────────────────

/// Test-only DER reading for the generated certificates: the key algorithm and
/// curve come from the SubjectPublicKeyInfo field and the issuer's algorithm
/// from the Certificate's signatureAlgorithm field, never from a byte search.
/// Shared by this file's tests and the cluster test.
#[cfg(test)]
pub(crate) mod cert_der {
    /// id-ecPublicKey, 1.2.840.10045.2.1, DER-encoded OID contents.
    const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
    /// prime256v1 (secp256r1, P-256), 1.2.840.10045.3.1.7.
    const OID_P256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
    /// ecdsa-with-SHA256, 1.2.840.10045.4.3.2: what a P-256 issuer signs with.
    const OID_ECDSA_SHA256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02];

    /// One DER TLV: tag, contents and the bytes after it.
    fn tlv(der: &[u8]) -> (u8, &[u8], &[u8]) {
        assert!(der.len() >= 2, "truncated DER");
        let tag = der[0];
        let (len, hdr) = match der[1] {
            n if n < 0x80 => (n as usize, 2),
            n => {
                let k = (n & 0x7f) as usize;
                assert!((1..=4).contains(&k) && der.len() >= 2 + k, "bad DER length");
                let len = der[2..2 + k]
                    .iter()
                    .fold(0usize, |a, b| (a << 8) | *b as usize);
                (len, 2 + k)
            }
        };
        assert!(der.len() >= hdr + len, "DER value runs past its buffer");
        (tag, &der[hdr..hdr + len], &der[hdr + len..])
    }

    /// The Certificate's (TBSCertificate contents, signatureAlgorithm OID).
    fn certificate(cert: &[u8]) -> (&[u8], Vec<u8>) {
        let (tag, cert_body, _) = tlv(cert);
        assert_eq!(tag, 0x30, "Certificate is not a SEQUENCE");
        let (tag, tbs, rest) = tlv(cert_body);
        assert_eq!(tag, 0x30, "TBSCertificate is not a SEQUENCE");
        let (tag, sig_alg, _) = tlv(rest);
        assert_eq!(tag, 0x30, "signatureAlgorithm is not a SEQUENCE");
        let (tag, sig_oid, _) = tlv(sig_alg);
        assert_eq!(tag, 0x06, "signature algorithm is not an OID");
        (tbs, sig_oid.to_vec())
    }

    /// The SubjectPublicKeyInfo algorithm's (algorithm OID, parameters OID).
    fn spki_algorithm(mut tbs: &[u8]) -> (Vec<u8>, Vec<u8>) {
        // [0] version (optional), serialNumber, signature, issuer, validity,
        // subject, then subjectPublicKeyInfo.
        if tbs[0] == 0xa0 {
            tbs = tlv(tbs).2;
        }
        for _ in 0..5 {
            tbs = tlv(tbs).2;
        }
        let (tag, spki, _) = tlv(tbs);
        assert_eq!(tag, 0x30, "SubjectPublicKeyInfo is not a SEQUENCE");
        let (tag, alg, _) = tlv(spki);
        assert_eq!(tag, 0x30, "AlgorithmIdentifier is not a SEQUENCE");
        let (tag, alg_oid, rest) = tlv(alg);
        assert_eq!(tag, 0x06, "algorithm is not an OID");
        let (tag, params, _) = tlv(rest);
        assert_eq!(tag, 0x06, "EC parameters are not a named-curve OID");
        (alg_oid.to_vec(), params.to_vec())
    }

    /// The certificate's own key is an EC P-256 key and its issuer signed it
    /// with ecdsa-with-SHA256 (a P-256 issuer key).
    pub(crate) fn assert_p256(name: &str, cert: &[u8]) {
        let (tbs, sig_alg) = certificate(cert);
        let (alg, curve) = spki_algorithm(tbs);
        assert_eq!(
            alg, OID_EC_PUBLIC_KEY,
            "{name}: key is not an EC public key"
        );
        assert_eq!(curve, OID_P256, "{name}: key curve is not P-256");
        assert_eq!(
            sig_alg, OID_ECDSA_SHA256,
            "{name}: issuer signature is not ecdsa-with-SHA256"
        );
    }
}

#[cfg(test)]
mod tests {
    //! #1506: the generated CA and node certificates are ECDSA P-256 (read from
    //! the DER, not from the rcgen call), and the generated configuration
    //! completes a TLS 1.3 mutual-auth handshake over loopback.

    use super::cert_der::assert_p256;
    use super::*;
    use tokio_rustls::rustls::ProtocolVersion;

    #[test]
    fn generated_certificates_are_p256() {
        let (ca, node, _) = generate_certificates();
        assert_p256("CA", ca.der());
        assert_p256("node", node.der());
    }

    #[tokio::test]
    async fn loopback_mutual_tls13_handshake() {
        let tls = generate_tls_material();
        let acceptor = TlsAcceptor::from(tls.server_config.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept");
            let mut stream = acceptor.accept(tcp).await.expect("server handshake");
            let mut buf = [0u8; 4];
            stream.read_exact(&mut buf).await.expect("server read");
            stream.write_all(b"pong").await.expect("server write");
            stream.flush().await.expect("server flush");
            let conn = stream.get_ref().1;
            (
                buf,
                conn.protocol_version(),
                conn.peer_certificates().map(|c| c.len()).unwrap_or(0),
            )
        });

        let tcp = TcpStream::connect(addr).await.expect("connect");
        let name = ServerName::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST).into());
        let mut stream = tls
            .connector
            .connect(name, tcp)
            .await
            .expect("client handshake");
        stream.write_all(b"ping").await.expect("client write");
        stream.flush().await.expect("client flush");
        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).await.expect("client read");
        assert_eq!(&buf, b"pong");
        assert_eq!(
            stream.get_ref().1.protocol_version(),
            Some(ProtocolVersion::TLSv1_3)
        );

        let (got, server_version, client_certs) = server.await.expect("server task");
        assert_eq!(&got, b"ping");
        assert_eq!(server_version, Some(ProtocolVersion::TLSv1_3));
        assert!(client_certs > 0, "server saw no client certificate");
    }
}

#[cfg(test)]
mod drop_tests {
    //! #1565: dropping a client aborts its pending handshake task, so the
    //! socket closes at once rather than at [`HANDSHAKE_TIMEOUT`].

    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn dropping_a_client_aborts_its_pending_handshake() {
        let tls = generate_tls_material();
        // A peer that accepts TCP but never answers the TLS handshake.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr").to_string();
        let mut peers = BTreeMap::new();
        peers.insert(2, addr.clone());
        let state = Arc::new(TlsNetworkState {
            peers,
            connector: tls.connector,
        });
        let mut factory = TlsNetworkFactory { state };
        let mut conn = factory.new_client(2, &BasicNode::new(addr)).await;

        // The RPC is cancelled mid-handshake: the task stays in `connecting`.
        let rpc = conn.vote(
            VoteRequest::new(Vote::new(1, 1), None),
            RPCOption::new(Duration::from_secs(5)),
        );
        let cancelled = tokio::time::timeout(Duration::from_millis(50), rpc).await;
        assert!(cancelled.is_err(), "the RPC finished against a silent peer");
        assert!(conn.connecting.is_some(), "a cancelled RPC discarded the handshake");
        let (mut held, _) = listener.accept().await.expect("accept");

        drop(conn);

        // The aborted task drops its socket: the peer reads EOF (or a reset)
        // long before the two-second handshake timeout would close it.
        let closed = async {
            let mut buf = [0u8; 1024];
            loop {
                match held.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => continue,
                }
            }
        };
        tokio::time::timeout(Duration::from_millis(500), closed)
            .await
            .expect("the dropped client's handshake kept its socket open");
    }
}

#[cfg(test)]
mod p256_chain_tests {
    use super::cert_der::assert_p256;
    use super::*;

    /// The node certificate each side presents carries a P-256 key and is
    /// signed by a P-256 CA (ecdsa-with-SHA256), and the mutual TLS handshake
    /// the timed vote RPCs perform succeeds with it. rcgen 0.14.11 made
    /// `KeyPair::generate()` P-384, so `generate_certificates` asks for P-256
    /// by name; the etcd and Dragonboat harnesses use P-256.
    fn assert_p256_chain(certs: &[Vec<u8>], side: &str) {
        assert_eq!(certs.len(), 1, "{side}: one node certificate presented");
        assert_p256(side, &certs[0]);
    }

    #[tokio::test]
    async fn mutual_tls_handshake_uses_p256_keys() {
        let tls = generate_tls_material();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let acceptor = TlsAcceptor::from(tls.server_config.clone());

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept");
            let mut stream = acceptor.accept(tcp).await.expect("server handshake");
            let mut buf = [0u8; 1];
            stream.read_exact(&mut buf).await.expect("server read");
            stream.write_all(&buf).await.expect("server write");
            stream.flush().await.expect("server flush");
            let (_, conn) = stream.get_ref();
            conn.peer_certificates()
                .expect("server saw no client certificate")
                .iter()
                .map(|c| c.as_ref().to_vec())
                .collect::<Vec<_>>()
        });

        let tcp = TcpStream::connect(addr).await.expect("connect");
        let server_name = ServerName::try_from("localhost").expect("server name");
        let mut stream = tls
            .connector
            .connect(server_name, tcp)
            .await
            .expect("client handshake");
        stream.write_all(&[7]).await.expect("client write");
        stream.flush().await.expect("client flush");
        let mut buf = [0u8; 1];
        stream.read_exact(&mut buf).await.expect("client read");
        assert_eq!(buf, [7]);

        let server_certs: Vec<Vec<u8>> = {
            let (_, conn) = stream.get_ref();
            conn.peer_certificates()
                .expect("client saw no server certificate")
                .iter()
                .map(|c| c.as_ref().to_vec())
                .collect()
        };
        let client_certs = server.await.expect("server task");

        assert_p256_chain(&server_certs, "server");
        assert_p256_chain(&client_certs, "client");
    }
}

#[cfg(test)]
mod handshake_task_tests {
    //! #1565: a handshake held open across a cancelled RPC is finished by the
    //! next RPC on the same stream, and dropping the connection that owns a
    //! pending handshake task aborts the task.

    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tokio::sync::oneshot;

    /// A peer that accepts TCP and counts it, then holds the TLS handshake
    /// until `gate` fires (or never, if the sender is dropped unfired), then
    /// answers one RPC with `RpcResponse::Error("gated")`.
    async fn gated_peer(tls: &TlsMaterial) -> (String, Arc<AtomicUsize>, oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr").to_string();
        let acceptor = TlsAcceptor::from(tls.server_config.clone());
        let accepts = Arc::new(AtomicUsize::new(0));
        let (gate_tx, gate_rx) = oneshot::channel::<()>();
        let counted = Arc::clone(&accepts);
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept");
            counted.fetch_add(1, Ordering::SeqCst);
            // Later connections are counted, never served.
            tokio::spawn(async move {
                while let Ok((_tcp, _)) = listener.accept().await {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
            });
            if gate_rx.await.is_err() {
                return;
            }
            let mut tls = acceptor.accept(tcp).await.expect("server handshake");
            let mut len = [0u8; 4];
            tls.read_exact(&mut len).await.expect("read len");
            let mut body = vec![0u8; u32::from_be_bytes(len) as usize];
            tls.read_exact(&mut body).await.expect("read body");
            let resp = bincode::serialize(&RpcResponse::Error("gated".into())).expect("encode");
            tls.write_all(&(resp.len() as u32).to_be_bytes())
                .await
                .expect("write len");
            tls.write_all(&resp).await.expect("write body");
            tls.flush().await.expect("flush");
            // Keep the stream open until the client closes it.
            let _ = tls.read(&mut len).await;
        });
        (addr, accepts, gate_tx)
    }

    fn connection(addr: String, tls: &TlsMaterial) -> TlsNetworkConnection {
        TlsNetworkConnection {
            target: 2,
            addr,
            connector: tls.connector.clone(),
            stream: None,
            connecting: None,
        }
    }

    fn vote() -> RpcMessage {
        RpcMessage::Vote(VoteRequest::new(Vote::new(1, 1), None))
    }

    /// Cancel an RPC while the peer holds the handshake open; the task stays.
    async fn cancel_rpc_mid_handshake(conn: &mut TlsNetworkConnection) {
        let cancelled =
            tokio::time::timeout(Duration::from_millis(50), conn.rpc_call(&vote())).await;
        assert!(
            cancelled.is_err(),
            "the RPC finished while the handshake was held"
        );
        assert!(
            conn.stream.is_none(),
            "no stream before the handshake completes"
        );
        let task = conn
            .connecting
            .as_ref()
            .expect("cancelled RPC left its handshake task");
        assert!(
            !task.is_finished(),
            "handshake task ended while the peer held it"
        );
    }

    #[tokio::test]
    async fn next_rpc_takes_up_the_handshake_a_cancelled_rpc_left() {
        let tls = generate_tls_material();
        let (addr, accepts, gate) = gated_peer(&tls).await;
        let mut conn = connection(addr, &tls);

        cancel_rpc_mid_handshake(&mut conn).await;
        gate.send(()).expect("release the handshake");

        match conn
            .rpc_call(&vote())
            .await
            .expect("RPC after the handshake")
        {
            RpcResponse::Error(s) => assert_eq!(s, "gated"),
            _ => panic!("unexpected response variant"),
        }
        assert!(conn.connecting.is_none(), "handshake task taken up");
        assert!(conn.stream.is_some(), "stream cached after the RPC");
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            1,
            "the next RPC opened a second connection"
        );
    }

    #[tokio::test]
    async fn dropping_the_connection_aborts_its_pending_handshake() {
        let tls = generate_tls_material();
        let (addr, _accepts, gate) = gated_peer(&tls).await;
        let mut conn = connection(addr, &tls);

        cancel_rpc_mid_handshake(&mut conn).await;
        let task = conn
            .connecting
            .as_ref()
            .expect("pending handshake task")
            .abort_handle();
        drop(conn);

        // Well inside HANDSHAKE_TIMEOUT: only an abort ends the task this soon.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while !task.is_finished() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            task.is_finished(),
            "handshake task outlived the connection that owns it"
        );
        drop(gate);
    }
}
