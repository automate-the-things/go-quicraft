//! Multi-node OpenRaft benchmark cluster in one process over loopback TCP+TLS: prepare_cluster (untimed), start_cluster (the timed election span), setup_cluster (adds the shared warmup).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use openraft::Entry;
use openraft::EntryPayload;
use openraft::LogId;
use openraft::Membership;
use openraft::Raft;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;

use crate::sharded_disk_store::new_sharded_disk_store;
use crate::sharded_disk_store::ShardedDiskLogStore;
use crate::store::encode_kv;
use crate::store::BenchRequest;
use crate::store::MemStateMachine;
use crate::transport::generate_tls_material;
use crate::transport::start_rpc_server;
use crate::transport::TlsNetworkFactory;
use crate::transport::TlsNetworkState;
use crate::types::raft_config;
use crate::types::TypeConfig;

/// Number of proposals in the common setup warmup, before the one
/// linearizable read.
const SETUP_WARMUP_PROPOSALS: usize = 10;

// ── OpenRaftCluster ───────────────────────────────────────────────────────────

/// A running multi-node OpenRaft cluster.
///
/// Call [`shutdown`](OpenRaftCluster::shutdown) when the benchmark is done to
/// stop all RPC servers and shut down every Raft node cleanly.
pub struct OpenRaftCluster {
    /// All Raft node handles, indexed 0..n.
    pub nodes: Vec<Arc<Raft<TypeConfig>>>,
    /// Index into `nodes` of the current leader.
    pub leader_idx: usize,
    stop_txs: Vec<tokio::sync::watch::Sender<bool>>,
}

impl OpenRaftCluster {
    /// Return the leader node.
    pub fn leader(&self) -> &Raft<TypeConfig> {
        &self.nodes[self.leader_idx]
    }

    /// Shut down all RPC servers and Raft nodes.
    pub async fn shutdown(self) {
        // Signal all RPC server tasks to stop.
        for tx in &self.stop_txs {
            let _ = tx.send(true);
        }
        // Shut down each Raft node.
        for node in self.nodes {
            let _ = node.shutdown().await;
        }
    }
}

// ── PreparedCluster ───────────────────────────────────────────────────────────

/// One node's untimed infrastructure: its transport, bound listener and
/// seeded storage, ready for `Raft::new`.
struct PreparedNode {
    id: u64,
    network: TlsNetworkFactory,
    listener: TcpListener,
    log_store: ShardedDiskLogStore,
    state_machine: MemStateMachine,
}

/// Everything a cluster needs before its replicas start: TLS material,
/// listeners, transports and storage. Built by [`prepare_cluster`] outside
/// any benchmark timer and consumed by [`start_cluster`].
pub struct PreparedCluster {
    nodes: Vec<PreparedNode>,
    acceptor: TlsAcceptor,
}

// ── cluster bootstrap ─────────────────────────────────────────────────────────

/// Stand up an `n`-node cluster with 16-shard disk WAL, elect a leader,
/// run the common setup warmup, and return the cluster handle.
pub async fn setup_cluster(n: usize) -> OpenRaftCluster {
    let cluster = start_cluster(prepare_cluster(n).await).await;
    setup_warmup(cluster.leader()).await;
    cluster
}

/// Build the untimed infrastructure for an `n`-node cluster: TLS material,
/// one bound listener per node, each node's TLS network factory, and each
/// node's WAL seeded with the initial membership entry.
///
/// # Panics
///
/// Panics if any network or storage operation fails, since a broken cluster
/// cannot produce meaningful benchmark data.
pub async fn prepare_cluster(n: usize) -> PreparedCluster {
    assert!(n >= 1, "cluster size must be at least 1");

    let material = generate_tls_material();
    let acceptor = TlsAcceptor::from(Arc::clone(&material.server_config));
    let connector = material.connector;

    // ── bind listeners ────────────────────────────────────────────────────────
    // Bind all listeners before creating any Raft node so every node knows all
    // peer addresses before the first heartbeat fires.
    let mut listeners: Vec<TcpListener> = Vec::with_capacity(n);
    // NodeId is 1-based; addr_map maps NodeId -> "127.0.0.1:port".
    let mut addr_map: BTreeMap<u64, String> = BTreeMap::new();

    for i in 0..n {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("TcpListener::bind failed");
        let addr = listener
            .local_addr()
            .expect("local_addr failed")
            .to_string();
        addr_map.insert((i + 1) as u64, addr);
        listeners.push(listener);
    }

    // ── initial membership ────────────────────────────────────────────────────
    // The same entry `Raft::initialize` would append: a membership config at
    // log id (0,0)-0. Seeding it on every node, instead of calling
    // `initialize` on one, starts all nodes as followers.
    let voters: BTreeSet<u64> = (1..=n as u64).collect();
    let membership_entry = Entry::<TypeConfig> {
        log_id: LogId::default(),
        payload: EntryPayload::Membership(Membership::new(vec![voters], None)),
    };

    // ── per-node infrastructure ───────────────────────────────────────────────
    let mut nodes: Vec<PreparedNode> = Vec::with_capacity(n);
    for (i, listener) in listeners.into_iter().enumerate() {
        let id = (i + 1) as u64;

        // Peer map for this node excludes itself.
        let peers: BTreeMap<u64, String> = addr_map
            .iter()
            .filter(|(node_id, _)| **node_id != id)
            .map(|(k, v)| (*k, v.clone()))
            .collect();

        let state = Arc::new(TlsNetworkState {
            peers,
            connector: connector.clone(),
        });

        let (log_store, state_machine) = new_sharded_disk_store();
        log_store.seed(membership_entry.clone());

        nodes.push(PreparedNode {
            id,
            network: TlsNetworkFactory { state },
            listener,
            log_store,
            state_machine,
        });
    }

    PreparedCluster { nodes, acceptor }
}

/// Start every replica of a prepared cluster and wait until a leader is
/// known. This is the span the election benchmark times.
///
/// # Panics
///
/// Panics if a node fails to start or no leader is elected within the
/// timeout.
pub async fn start_cluster(prepared: PreparedCluster) -> OpenRaftCluster {
    let config = raft_config();
    let n = prepared.nodes.len();
    let mut nodes: Vec<Arc<Raft<TypeConfig>>> = Vec::with_capacity(n);
    let mut stop_txs: Vec<tokio::sync::watch::Sender<bool>> = Vec::with_capacity(n);

    for node in prepared.nodes {
        let raft = Raft::new(
            node.id,
            Arc::clone(&config),
            node.network,
            node.log_store,
            node.state_machine,
        )
        .await
        .expect("Raft::new failed");
        let raft = Arc::new(raft);

        // Spawn the RPC server for this node on its pre-bound listener.
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let rpc_raft = Arc::clone(&raft);
        let rpc_acceptor = prepared.acceptor.clone();
        let listener = node.listener;
        tokio::spawn(async move {
            start_rpc_server(listener, rpc_acceptor, rpc_raft, stop_rx).await;
        });

        nodes.push(raft);
        stop_txs.push(stop_tx);
    }

    let leader_idx = wait_for_leader(&nodes).await;

    OpenRaftCluster {
        nodes,
        leader_idx,
        stop_txs,
    }
}

/// The common setup warmup shared by every benchmark engine: exactly
/// [`SETUP_WARMUP_PROPOSALS`] proposals, then one linearizable read, before
/// any timer starts. It establishes all follower connections and warms the
/// replication and read paths. Proposals use the `warmup-%d` keys the Go
/// harnesses use.
///
/// # Panics
///
/// Panics if a warmup proposal still fails after the shared retry budget.
pub async fn setup_warmup(leader: &Raft<TypeConfig>) {
    for i in 0..SETUP_WARMUP_PROPOSALS {
        let payload = encode_kv(format!("warmup-{i}").as_bytes(), b"ok");
        warmup_write(leader, &payload).await;
    }
    // Non-fatal: OpenRaft 0.9 confirms read leadership over new connections bounded by heartbeat_interval, which can miss; no scenario reads.
    if let Err(e) = leader.ensure_linearizable().await {
        eprintln!("[openraft-bench] warmup linearizable read (non-fatal): {e}");
    }
}

/// Total attempts per warmup proposal. Mirrors `benchutil.WarmupAttempts`
/// (test/performance/benchutil/retry.go), the budget every Go harness uses,
/// so no engine's suite is discarded for a flake another would survive.
const WARMUP_ATTEMPTS: usize = 4;

/// Delay between warmup attempts. Mirrors `benchutil.WarmupBackoff`.
const WARMUP_BACKOFF: Duration = Duration::from_millis(500);

/// Propose one unmeasured warmup command with the shared retry budget:
/// up to [`WARMUP_ATTEMPTS`] attempts with [`WARMUP_BACKOFF`] between them,
/// exactly as `benchutil.Retry`, then fail with the last error.
///
/// # Panics
///
/// Panics with the last error when every attempt fails.
pub async fn warmup_write(raft: &Raft<TypeConfig>, payload: &[u8]) {
    let mut last_err = None;
    for attempt in 0..WARMUP_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(WARMUP_BACKOFF).await;
        }
        let req = BenchRequest {
            payload: payload.to_vec(),
        };
        match raft.client_write(req).await {
            Ok(_) => return,
            Err(e) => last_err = Some(e),
        }
    }
    panic!(
        "warmup write failed after {WARMUP_ATTEMPTS} attempts: {}",
        last_err.expect("at least one attempt ran"),
    );
}

// ── internal helpers ──────────────────────────────────────────────────────────

/// Leader poll interval, matching the 1 ms the Go harnesses poll at so the
/// election timer stops at the same observation granularity everywhere.
const LEADER_POLL_INTERVAL: Duration = Duration::from_millis(1);

/// Terms the cluster may spend campaigning while a leader wait has not
/// seen its condition. Progress, not time, bounds the wait (#1611): with a
/// 10-20 ms election timeout a busy shared runner can stretch elections far
/// past any fixed wall-clock limit, but a cluster that runs this many
/// elections without settling on a leader is at fault.
const ELECTION_TERM_BUDGET: u64 = 1000;

/// Hang guard only: turns a stalled runtime, where no node campaigns at all
/// and the term budget can never be spent, into a failure instead of a hung
/// job. It is not the election limit; [`ELECTION_TERM_BUDGET`] is.
const ELECTION_HANG_GUARD: Duration = Duration::from_secs(300);

/// One node's view of the cluster: its `current_leader` and `current_term`.
type NodeView = (Option<u64>, u64);

/// Snapshot every node's [`NodeView`], indexed like `nodes` (node ID i+1).
fn node_views(nodes: &[Arc<Raft<TypeConfig>>]) -> Vec<NodeView> {
    nodes
        .iter()
        .map(|n| {
            let m = n.metrics().borrow().clone();
            (m.current_leader, m.current_term)
        })
        .collect()
}

/// The index of the first node that reports itself as leader.
fn self_declared_leader(views: &[NodeView]) -> Option<usize> {
    views
        .iter()
        .enumerate()
        .find(|(i, v)| v.0 == Some((*i + 1) as u64))
        .map(|(i, _)| i)
}

/// The leader ID every node agrees on in a term of at least 1, whichever
/// node it is; `None` while any node disagrees, knows no leader, or names an
/// ID outside the cluster. The leader is not fixed in advance: an election
/// that moves leadership after the first leader was seen still ends in
/// agreement (#1611).
fn agreed_leader(views: &[NodeView]) -> Option<u64> {
    let leader = views.first()?.0?;
    if leader == 0 || leader > views.len() as u64 {
        return None;
    }
    views
        .iter()
        .all(|v| v.0 == Some(leader) && v.1 >= 1)
        .then_some(leader)
}

/// True once the highest term in `views` is more than
/// [`ELECTION_TERM_BUDGET`] past `start_term`.
fn election_budget_spent(start_term: u64, views: &[NodeView]) -> bool {
    let term = views.iter().map(|v| v.1).max().unwrap_or(0);
    term.saturating_sub(start_term) > ELECTION_TERM_BUDGET
}

/// Why a leader wait gave up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitFailure {
    /// The cluster spent [`ELECTION_TERM_BUDGET`] terms without the condition.
    TermBudget,
    /// No outcome before the hang guard: the terms did not progress enough.
    HangGuard,
}

/// The polling loop behind [`wait_for_views`]: observe the views every
/// [`LEADER_POLL_INTERVAL`] until `check` holds and return its result.
/// `start_term` is fixed by the first observation; the wait fails with
/// [`WaitFailure::TermBudget`] once the views are more than
/// [`ELECTION_TERM_BUDGET`] terms past it, and with
/// [`WaitFailure::HangGuard`] when `hang_guard` elapses first. Either failure
/// carries the last views seen. `observe` is a parameter so the tests drive
/// this loop with scripted term sequences (#1647).
async fn poll_views<T>(
    mut observe: impl FnMut() -> Vec<NodeView>,
    check: impl Fn(&[NodeView]) -> Option<T>,
    hang_guard: Duration,
) -> Result<T, (WaitFailure, Vec<NodeView>)> {
    let start_term = observe().iter().map(|v| v.1).max().unwrap_or(0);
    let fut = async {
        loop {
            let views = observe();
            if let Some(found) = check(views.as_slice()) {
                return Ok(found);
            }
            if election_budget_spent(start_term, &views) {
                return Err((WaitFailure::TermBudget, views));
            }
            tokio::time::sleep(LEADER_POLL_INTERVAL).await;
        }
    };
    let outcome = timeout(hang_guard, fut).await;
    match outcome {
        Ok(outcome) => outcome,
        Err(_) => Err((WaitFailure::HangGuard, observe())),
    }
}

/// Poll every [`LEADER_POLL_INTERVAL`] until `check` holds on the nodes'
/// views and return its result. Panics when the cluster spends
/// [`ELECTION_TERM_BUDGET`] terms without it, or at the
/// [`ELECTION_HANG_GUARD`] when nothing progresses at all.
async fn wait_for_views<T>(
    nodes: &[Arc<Raft<TypeConfig>>],
    what: &str,
    check: impl Fn(&[NodeView]) -> Option<T>,
) -> T {
    match poll_views(|| node_views(nodes), check, ELECTION_HANG_GUARD).await {
        Ok(found) => found,
        Err((WaitFailure::TermBudget, views)) => panic!(
            "{what}: not reached after {ELECTION_TERM_BUDGET} terms of elections (views {views:?})"
        ),
        Err((WaitFailure::HangGuard, views)) => panic!(
            "{what}: not reached within the {}s hang guard (views {views:?})",
            ELECTION_HANG_GUARD.as_secs(),
        ),
    }
}

/// Poll all nodes until one declares itself leader, then return its index.
/// The wait is bounded by election progress ([`ELECTION_TERM_BUDGET`]), not
/// by a wall-clock limit a busy runner can exceed (#1611).
async fn wait_for_leader(nodes: &[Arc<Raft<TypeConfig>>]) -> usize {
    wait_for_views(nodes, "cluster elects a leader", self_declared_leader).await
}

// ── tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    //! #1461: a three-node cluster elects a leader over the harness's mutual
    //! TLS with the locked rcgen, and every node serves a P-256 certificate.
    //! rcgen 0.14.11 made `KeyPair::generate()` P-384; the timed election's
    //! vote RPCs handshake inside the timer, so a P-384 key would change what
    //! OpenRaft's election results measure against the P-256 etcd and
    //! Dragonboat harnesses. #1565: an RPC cancelled while its handshake is
    //! held leaves that handshake, on the same TCP connection, to the next RPC.

    use super::*;
    use openraft::network::RPCOption;
    use openraft::network::RaftNetwork;
    use openraft::network::RaftNetworkFactory;
    use openraft::raft::VoteRequest;
    use openraft::BasicNode;
    use openraft::Vote;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use tokio::net::TcpStream;
    use tokio::sync::Notify;
    use tokio::sync::Semaphore;
    use tokio_rustls::rustls::pki_types::ServerName;

    use crate::transport::cert_der::assert_p256;

    /// #1611: leadership moved from node 1 to node 2 after the first leader
    /// was seen. The old wait fixed node 1 and could never succeed; agreement
    /// on whichever node leads now is the condition the election test proves.
    #[test]
    fn agreed_leader_follows_a_moved_leader() {
        let moved: [NodeView; 3] = [(Some(2), 3), (Some(2), 3), (Some(2), 3)];
        assert_eq!(agreed_leader(&moved), Some(2));
        assert_eq!(self_declared_leader(&moved), Some(1));
    }

    #[test]
    fn agreed_leader_refuses_partial_or_unknown_agreement() {
        // A node still follows the old leader.
        assert_eq!(
            agreed_leader(&[(Some(2), 3), (Some(1), 2), (Some(2), 3)]),
            None
        );
        // A node knows no leader.
        assert_eq!(agreed_leader(&[(Some(1), 1), (Some(1), 1), (None, 1)]), None);
        // No node knows a leader.
        assert_eq!(agreed_leader(&[(None, 4), (None, 4), (None, 4)]), None);
        // Agreement in term 0 is not an election.
        assert_eq!(agreed_leader(&[(Some(1), 0), (Some(1), 0), (Some(1), 0)]), None);
        // An ID outside the cluster, and an empty cluster.
        assert_eq!(agreed_leader(&[(Some(4), 2), (Some(4), 2), (Some(4), 2)]), None);
        assert_eq!(agreed_leader(&[(Some(0), 2), (Some(0), 2), (Some(0), 2)]), None);
        assert_eq!(agreed_leader(&[]), None);
        // A follower naming a leader is not the leader declaring itself.
        assert_eq!(self_declared_leader(&[(Some(2), 1), (None, 1), (Some(2), 1)]), None);
    }

    #[test]
    fn election_budget_is_spent_only_past_the_term_budget() {
        let at = |term: u64| -> [NodeView; 3] { [(None, 0), (None, term), (None, 0)] };
        assert!(!election_budget_spent(5, &at(5)));
        assert!(!election_budget_spent(5, &at(5 + ELECTION_TERM_BUDGET)));
        assert!(election_budget_spent(5, &at(6 + ELECTION_TERM_BUDGET)));
        // A start term above every view (no progress) is never spent.
        assert!(!election_budget_spent(9, &at(1)));
    }

    /// A scripted view source for [`poll_views`]: observation k (0-based, the
    /// first fixes `start_term`) returns `script(k)`, and `polls` counts them.
    fn scripted<'a>(
        polls: &'a std::cell::Cell<u64>,
        script: impl Fn(u64) -> Vec<NodeView> + 'a,
    ) -> impl FnMut() -> Vec<NodeView> + 'a {
        move || {
            let k = polls.get();
            polls.set(k + 1);
            script(k)
        }
    }

    /// No outcome: the condition never holds.
    fn never(_: &[NodeView]) -> Option<()> {
        None
    }

    /// Bounds a [`poll_views`] call so a broken failure path fails the test
    /// instead of hanging it.
    async fn bounded<T>(
        fut: impl std::future::Future<Output = Result<T, (WaitFailure, Vec<NodeView>)>>,
    ) -> Result<T, (WaitFailure, Vec<NodeView>)> {
        timeout(Duration::from_secs(30), fut)
            .await
            .expect("poll_views neither returned nor failed within 30 s")
    }

    /// #1647: a perpetually campaigning cluster (terms advance by 100 per
    /// poll, no leader) fails on the term budget at the first poll past it,
    /// not at the hang guard. Removing the budget check, or measuring from a
    /// start term reset on every poll, lets the wait run to the hang guard.
    #[tokio::test]
    async fn poll_views_fails_on_the_term_budget_while_terms_advance() {
        let polls = std::cell::Cell::new(0);
        let observe = scripted(&polls, |k| vec![(None, 100 * k); 3]);
        let outcome = bounded(poll_views(observe, never, Duration::from_secs(20))).await;
        let (failure, views) = outcome.expect_err("a cluster that never elects must fail");
        assert_eq!(failure, WaitFailure::TermBudget);
        // The first observation fixed start_term 0; term 1100 is the first
        // more than ELECTION_TERM_BUDGET (1000) past it, seen on poll 11.
        assert_eq!(views, vec![(None, 1100); 3]);
        assert_eq!(polls.get(), 12);
    }

    /// #1647: the budget runs from the term the wait started at, not from 0:
    /// a cluster already at term 5000 that elects within the budget succeeds.
    #[tokio::test]
    async fn poll_views_counts_the_budget_from_the_start_term() {
        let polls = std::cell::Cell::new(0);
        let observe = scripted(&polls, |k| {
            let term = 5000 + 100 * k;
            let leader = (k >= 9).then_some(1u64);
            vec![(leader, term); 3]
        });
        let outcome =
            bounded(poll_views(observe, self_declared_leader, Duration::from_secs(20))).await;
        assert_eq!(outcome.expect("elected within the term budget"), 0);
        assert_eq!(polls.get(), 10);
    }

    /// #1647: a stalled cluster (the term never moves, no leader) can never
    /// spend the term budget; the hang guard turns it into a failure.
    #[tokio::test]
    async fn poll_views_fails_at_the_hang_guard_when_terms_stand_still() {
        let polls = std::cell::Cell::new(0);
        let observe = scripted(&polls, |_| vec![(None, 7); 3]);
        let outcome = bounded(poll_views(observe, never, Duration::from_millis(50))).await;
        let (failure, views) = outcome.expect_err("a stalled cluster must fail");
        assert_eq!(failure, WaitFailure::HangGuard);
        assert_eq!(views, vec![(None, 7); 3]);
        // The loop kept polling until the guard, without spending the budget.
        assert!(polls.get() > 2, "only {} polls before the guard", polls.get());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_node_election_over_p256_mutual_tls() {
        let prepared = prepare_cluster(3).await;
        // Node 1's peer addresses and the client connector its vote RPCs use.
        let state = Arc::clone(&prepared.nodes[0].network.state);
        assert_eq!(state.peers.len(), 2, "node 1 has two peers");

        // A three-node leader needs a peer's vote, sent over mutual TLS.
        let cluster = start_cluster(prepared).await;
        // Wait for all three to agree on one leader, whichever node it is:
        // leadership can move after start_cluster saw its first leader (#1611).
        wait_for_views(&cluster.nodes, "the three nodes agree on one leader", agreed_leader).await;

        for (id, addr) in state.peers.iter() {
            // The certificate the peer presents in the handshake is P-256.
            let tcp = TcpStream::connect(addr).await.expect("connect");
            let name = ServerName::try_from("localhost").expect("server name");
            let tls = state
                .connector
                .connect(name, tcp)
                .await
                .expect("TLS handshake with a peer");
            let certs = tls
                .get_ref()
                .1
                .peer_certificates()
                .expect("peer presented no certificate");
            assert_eq!(certs.len(), 1, "node {id}: one certificate presented");
            assert_p256(&format!("node {id}"), certs[0].as_ref());
            drop(tls);

            // A vote RPC over the harness's own transport completes: the peer
            // accepted node 1's client certificate (mutual TLS).
            let mut factory = TlsNetworkFactory {
                state: Arc::clone(&state),
            };
            let mut conn = factory.new_client(*id, &BasicNode::new(addr)).await;
            let resp = conn
                .vote(
                    VoteRequest::new(Vote::new(0, 1), None),
                    RPCOption::new(Duration::from_secs(5)),
                )
                .await
                .expect("vote RPC over mutual TLS");
            assert!(!resp.vote_granted, "node {id} granted a stale term-0 vote");
        }

        // #1565: an RPC cancelled mid-handshake leaves the handshake to the
        // next RPC on the same client. A proxy in front of one peer holds the
        // handshake until the proxy has accepted the first RPC's connection and
        // that RPC has been cancelled after its 5 ms budget (the heartbeat
        // interval OpenRaft bounds replication RPCs by), so a loopback
        // handshake cannot beat the budget and hide a discarded handshake.
        let (id, addr) = state
            .peers
            .iter()
            .next()
            .map(|(i, a)| (*i, a.clone()))
            .expect("node 1 has a peer");
        let proxy = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy_addr = proxy.local_addr().expect("proxy addr").to_string();
        let accepted = Arc::new(AtomicUsize::new(0));
        // Signalled once per accepted connection, so the test cancels the
        // first RPC only after its handshake task holds a TCP connection.
        let on_accept = Arc::new(Notify::new());
        // No permits until the first RPC has been cancelled.
        let release = Arc::new(Semaphore::new(0));
        let proxy_task = {
            let accepted = Arc::clone(&accepted);
            let on_accept = Arc::clone(&on_accept);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                loop {
                    let Ok((mut inbound, _)) = proxy.accept().await else {
                        return;
                    };
                    accepted.fetch_add(1, Ordering::SeqCst);
                    on_accept.notify_one();
                    let release = Arc::clone(&release);
                    let addr = addr.clone();
                    tokio::spawn(async move {
                        let _permit = release.acquire().await.expect("release semaphore");
                        let mut outbound = TcpStream::connect(&addr).await.expect("connect peer");
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    });
                }
            })
        };

        let mut peers = BTreeMap::new();
        peers.insert(id, proxy_addr.clone());
        let mut factory = TlsNetworkFactory {
            state: Arc::new(TlsNetworkState {
                peers,
                connector: state.connector.clone(),
            }),
        };
        let mut conn = factory.new_client(id, &BasicNode::new(&proxy_addr)).await;
        let budget = Duration::from_millis(5);
        {
            let first = conn.vote(VoteRequest::new(Vote::new(0, 1), None), RPCOption::new(budget));
            tokio::pin!(first);
            // The proxy must accept the first RPC's TCP connection before the
            // RPC is cancelled: a handshake discarded before its task connected
            // would otherwise leave the only accepted connection to the second
            // RPC and pass every assertion below.
            timeout(Duration::from_secs(5), async {
                tokio::select! {
                    r = &mut first => panic!(
                        "the first RPC finished while the proxy held its handshake: {:?}",
                        r.map(|v| v.vote_granted)
                    ),
                    _ = on_accept.notified() => {}
                }
            })
            .await
            .expect("the proxy did not accept the first RPC's connection within 5 seconds");
            assert_eq!(accepted.load(Ordering::SeqCst), 1, "the first RPC opened one connection");
            // The RPC still cannot finish within its budget while the gate holds
            // the handshake; leaving this block drops (cancels) it.
            let rest = timeout(budget, &mut first).await;
            assert!(rest.is_err(), "the first RPC finished while the proxy held its handshake");
        }

        // Open the gate only once the cancellation has completed.
        release.add_permits(16);
        let resp = timeout(
            Duration::from_secs(5),
            conn.vote(
                VoteRequest::new(Vote::new(0, 1), None),
                RPCOption::new(Duration::from_secs(5)),
            ),
        )
        .await
        .expect("the second RPC did not finish within 5 seconds")
        .expect("the second RPC failed after the held handshake was released");
        assert!(!resp.vote_granted, "node {id} granted a stale term-0 vote");
        // Every connection the client opened went through the proxy's accept,
        // so one accept means the second RPC used the first RPC's handshake
        // over the original TCP connection, not a new one.
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "the cancelled RPC's handshake was discarded and a new connection opened"
        );
        drop(conn);
        proxy_task.abort();

        cluster.shutdown().await;
    }
}
