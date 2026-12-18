//! [`ServiceTransportFactory`] backed by the D2 registry in ZooKeeper.

use super::d2::{D2Cluster, D2Service, D2Uris};
use super::{ServiceTransportFactory, validate_service_name};
use crate::discovery::{EndpointSet, ServiceTransportClient};
use crate::error::{VeniceError, VeniceResult};
use crate::transport::TransportClient;
use arc_swap::ArcSwap;
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Weak};
use std::time::Duration;
use zookeeper_client as zk;

/// Settings for [`ZkD2ServiceTransportFactory`].
#[derive(Debug, Clone)]
pub struct ZkD2Config {
    /// ZooKeeper connection string, e.g. `zk-1:2181,zk-2:2181`. This is the ZooKeeper that Venice
    /// routers and servers announce into (their `zookeeper.address`).
    pub zk_address: String,
    /// Root of the D2 registry. Venice announces under `/d2`.
    pub base_path: String,
    /// ZooKeeper session timeout.
    pub session_timeout: Duration,
    /// How long to wait for a connection to a ZooKeeper server.
    pub connection_timeout: Duration,
}

impl ZkD2Config {
    /// Settings for the registry under `/d2` at `zk_address`.
    pub fn new(zk_address: impl Into<String>) -> Self {
        Self {
            zk_address: zk_address.into(),
            base_path: "/d2".to_string(),
            session_timeout: Duration::from_secs(30),
            connection_timeout: Duration::from_secs(10),
        }
    }

    /// Sets the root of the D2 registry.
    pub fn with_base_path(mut self, base_path: impl Into<String>) -> Self {
        self.base_path = base_path.into();
        self
    }

    /// Sets the ZooKeeper session timeout.
    pub fn with_session_timeout(mut self, timeout: Duration) -> Self {
        self.session_timeout = timeout;
        self
    }

    /// Sets how long to wait for a connection to a ZooKeeper server.
    pub fn with_connection_timeout(mut self, timeout: Duration) -> Self {
        self.connection_timeout = timeout;
        self
    }
}

/// [`ServiceTransportFactory`] that finds hosts in the D2 registry that Venice routers and servers
/// announce into ZooKeeper.
///
/// All transports created by one factory share a single ZooKeeper session. Each transport watches
/// its service record, its cluster's record and its cluster's host list, and switches to new hosts
/// as soon as either record changes or a host joins or leaves the list. Like rest.li, it reads a
/// host's own record when the host joins, without a watch, so a change made to that record in
/// place, such as a new weight, is seen only at the next resync, within five minutes. (rest.li's
/// announcers change a weight by withdrawing the host and announcing it again, which is seen at
/// once.) If ZooKeeper cannot be read, transports keep using the last hosts they saw; if the
/// session expires, the factory opens a new one.
///
/// # Runtimes
///
/// The factory runs its background work on its callers' Tokio runtimes:
///
/// - The ZooKeeper session's task runs on the runtime that opened the session: the one that
///   called [`connect`](Self::connect), or, once the factory has replaced a session that ended or
///   whose task stopped, the one of the read that replaced it. If that runtime stops, the session
///   stops with it, and the factory opens a new one at its next read.
/// - Each transport's watch task runs on the runtime that created the transport, until the
///   transport is dropped. It reads the service again as soon as the session ends or its task
///   stops. If the transport's own runtime stops first, the transport keeps its last hosts, so
///   create transports on a runtime that outlives them.
///
/// ```no_run
/// # async fn example() -> venice_client::VeniceResult<()> {
/// use venice_client::discovery::{ZkD2Config, ZkD2ServiceTransportFactory};
/// let discovery = ZkD2ServiceTransportFactory::connect(ZkD2Config::new("zookeeper:2181")).await?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct ZkD2ServiceTransportFactory {
    inner: Arc<Inner>,
}

struct Inner {
    config: ZkD2Config,
    base_path: String,
    session: tokio::sync::Mutex<Option<zk::Client>>,
    /// [`RESYNC_INTERVAL`], unless a test shortens it.
    resync_interval: Duration,
}

/// One read of a service: its hosts, plus watches that fire when the service record, the cluster
/// record or the host list changes, or when the session ends.
struct Snapshot {
    endpoints: EndpointSet,
    service: Option<D2Service>,
    cluster: Option<D2Cluster>,
    announced: usize,
    watches: Watches,
}

/// The service-record watch, plus the cluster-record and host-list watches once the service
/// record names a cluster.
struct Watches {
    /// The session the watches were set in.
    session: zk::SessionId,
    service: zk::OneshotWatcher,
    cluster: Option<(zk::OneshotWatcher, zk::OneshotWatcher)>,
}

impl Watches {
    async fn changed(self) -> zk::WatchedEvent {
        match self.cluster {
            None => self.service.changed().await,
            Some((record, hosts)) => tokio::select! {
                event = self.service.changed() => event,
                event = record.changed() => event,
                event = hosts.changed() => event,
            },
        }
    }
}

/// The host records one transport has read, by child node name, so that a change of the host
/// list reads only the hosts that are new.
///
/// Java: rest.li's `ZooKeeperEphemeralStore.EphemeralStoreWatcher` keeps `_childrenMap` the same
/// way (`calculateChildrenDeltaAndUpdateState`) and empties it when the host-list node is created
/// anew (`initCurrentNode`).
#[derive(Default)]
struct HostRecords {
    /// The host-list node the records were read from: its path and the zxid that created it.
    /// Child names start over in a node created anew, so records of an earlier node never apply.
    node: Option<(String, i64)>,
    by_child: HashMap<String, D2Uris>,
}

impl HostRecords {
    /// Keeps the records of `children` of the host-list node at `path` created by `czxid`, and
    /// forgets the rest.
    fn retain(&mut self, path: &str, czxid: i64, children: &[String]) {
        if self
            .node
            .as_ref()
            .is_some_and(|(node, created)| node == path && *created == czxid)
        {
            let listed: HashSet<&str> = children.iter().map(String::as_str).collect();
            self.by_child
                .retain(|child, _| listed.contains(child.as_str()));
        } else {
            *self = Self {
                node: Some((path.to_string(), czxid)),
                by_child: HashMap::new(),
            };
        }
    }
}

/// Why a read of a service failed.
enum ReadError {
    /// A request failed in a way that means the session is gone (see [`session_gone`]): reading
    /// again needs a new session.
    SessionGone(VeniceError),
    Failed(VeniceError),
}

impl From<VeniceError> for ReadError {
    fn from(error: VeniceError) -> Self {
        Self::Failed(error)
    }
}

impl From<ReadError> for VeniceError {
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::SessionGone(error) | ReadError::Failed(error) => error,
        }
    }
}

/// Reads of one service start over at most this many times when nodes appear while being read.
const READ_ATTEMPTS: usize = 5;
/// A transport reads its service again in full, every host record included, at least this often,
/// whether or not its watches fire.
const RESYNC_INTERVAL: Duration = Duration::from_secs(300);
const MIN_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

impl ZkD2ServiceTransportFactory {
    /// Connects to ZooKeeper. Fails if no session can be established.
    pub async fn connect(config: ZkD2Config) -> VeniceResult<Self> {
        let base_path = normalize_base_path(&config.base_path)?;
        let client = open_session(&config).await?;
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                base_path,
                session: tokio::sync::Mutex::new(Some(client)),
                resync_interval: RESYNC_INTERVAL,
            }),
        })
    }

    /// Like [`ServiceTransportFactory::create`], returning the concrete transport type.
    ///
    /// Fails if the service is not registered. A registered service whose cluster has no hosts yet
    /// is not an error: requests fail until hosts are announced. Hosts with an `https` URI are
    /// used only if `http_client` can send `https` requests
    /// ([`supports_https`](TransportClient::supports_https)).
    pub async fn create_transport(
        &self,
        service_name: &str,
        http_client: Arc<dyn TransportClient>,
    ) -> VeniceResult<Arc<ServiceTransportClient>> {
        validate_service_name(service_name)?;
        let https = http_client.supports_https();
        let mut hosts = HostRecords::default();
        let snapshot = self.read_service(service_name, https, &mut hosts).await?;
        let Some(service) = &snapshot.service else {
            return Err(VeniceError::ServiceDiscovery(format!(
                "service '{service_name}' is not registered under {}/services",
                self.inner.base_path
            )));
        };
        if snapshot.endpoints.is_empty() && !snapshot.endpoints.requires_tls() {
            log::warn!(
                "D2 service '{service_name}' has no usable hosts yet ({} announced; {}); requests \
                 fail until hosts appear",
                snapshot.announced,
                service.describe(snapshot.cluster.as_ref(), https)
            );
        }
        let shared = Arc::new(ArcSwap::from_pointee(snapshot.endpoints));
        let task = tokio::spawn(self.clone().keep_current(
            service_name.to_string(),
            Arc::downgrade(&shared),
            snapshot.watches,
            https,
            hosts,
        ));
        Ok(Arc::new(
            ServiceTransportClient::new(service_name, shared, http_client)
                .with_background_task(task),
        ))
    }

    /// Re-reads the service whenever one of its watches fires, until the transport is dropped
    /// (which aborts this task) or nothing holds the host list any more.
    async fn keep_current(
        self,
        service_name: String,
        target: Weak<ArcSwap<EndpointSet>>,
        watches: Watches,
        https: bool,
        mut hosts: HostRecords,
    ) {
        let mut pending = Some(watches);
        let mut backoff = MIN_BACKOFF;
        // Watch events do not move the next resync, or a host list that keeps changing would put
        // off reading again the records of hosts that stay. A resync that comes due while the
        // transport is reading or backing off runs at its next wait, and the period counts from
        // then.
        let mut resync = tokio::time::interval_at(
            tokio::time::Instant::now() + self.inner.resync_interval,
            self.inner.resync_interval,
        );
        resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            match pending.take() {
                Some(watches) => {
                    let session = watches.session;
                    // zookeeper-client panics in a watch whose session's task was dropped without
                    // ending the session, as when the runtime running that task stops, so the
                    // watches are awaited in a task of their own.
                    let mut watch = tokio::task::JoinSet::new();
                    watch.spawn(watches.changed());
                    tokio::select! {
                        joined = watch.join_next() => match joined {
                            Some(Ok(event)) => {
                                log::debug!("D2 service '{service_name}': {event:?}");
                                if event.event_type == zk::EventType::Session {
                                    log::info!(
                                        "ZooKeeper session {:?} while watching D2 service \
                                         '{service_name}'",
                                        event.session_state
                                    );
                                }
                            }
                            _ => {
                                log::warn!(
                                    "ZooKeeper session {session} stopped while watching D2 \
                                     service '{service_name}', as when the runtime that opened \
                                     it stops; opening a new one"
                                );
                                self.discard(session).await;
                            }
                        },
                        // Safety net: re-read everything, host records included, even if no
                        // watch fires, so that neither a missed event nor a host record changed
                        // in place leaves the hosts stale for longer than the resync interval.
                        // rest.li has no such re-read: its executor only delays re-setting a
                        // watch (ZooKeeperEphemeralStore.processWatch).
                        _ = resync.tick() => {
                            hosts = HostRecords::default();
                        }
                    }
                }
                None => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
            let read = self.read_service(&service_name, https, &mut hosts).await;
            let Some(shared) = target.upgrade() else {
                return;
            };
            match read {
                Ok(snapshot) => {
                    log::debug!(
                        "D2 service '{service_name}': {} hosts",
                        snapshot.endpoints.len()
                    );
                    match (&snapshot.service, &snapshot.cluster) {
                        (None, _) => {
                            log::warn!("D2 service '{service_name}' is no longer registered")
                        }
                        (Some(service), None) => log::warn!(
                            "D2 service '{service_name}' has no usable hosts: its cluster '{}' \
                             has no record under {}/clusters",
                            service.cluster_name,
                            self.inner.base_path
                        ),
                        (Some(_), Some(_)) => {}
                    }
                    shared.store(Arc::new(snapshot.endpoints));
                    pending = Some(snapshot.watches);
                    backoff = MIN_BACKOFF;
                }
                Err(e) => log::warn!(
                    "failed to refresh hosts of D2 service '{service_name}', keeping the last \
                     known hosts: {e}"
                ),
            }
        }
    }

    /// The live ZooKeeper session, opening a new one if the previous session ended.
    async fn client(&self) -> VeniceResult<zk::Client> {
        let mut session = self.inner.session.lock().await;
        if let Some(client) = session.as_ref() {
            if !client.state().is_terminated() {
                return Ok(client.clone());
            }
            log::info!(
                "ZooKeeper session {:?} ended ({:?}); opening a new one",
                client.session_id(),
                client.state()
            );
        }
        let client = open_session(&self.inner.config).await?;
        *session = Some(client.clone());
        Ok(client)
    }

    /// Forgets the session `id` if it still is the factory's, so that the next
    /// [`client`](Self::client) call opens a new one.
    async fn discard(&self, id: zk::SessionId) {
        let mut session = self.inner.session.lock().await;
        if session
            .as_ref()
            .is_some_and(|client| client.session_id() == id)
        {
            *session = None;
        }
    }

    /// Reads the service through the factory's session, opening a new session and reading again
    /// if a request shows that the session is gone.
    async fn read_service(
        &self,
        service_name: &str,
        https: bool,
        hosts: &mut HostRecords,
    ) -> VeniceResult<Snapshot> {
        let client = self.client().await?;
        match self.read(&client, service_name, https, hosts).await {
            Err(ReadError::SessionGone(error)) => {
                log::info!(
                    "ZooKeeper session {} is gone ({error}); opening a new one",
                    client.session_id()
                );
                self.discard(client.session_id()).await;
                let client = self.client().await?;
                Ok(self.read(&client, service_name, https, hosts).await?)
            }
            read => Ok(read?),
        }
    }

    /// Reads the service record, its cluster's record and its cluster's host list, and sets
    /// watches on all three.
    ///
    /// A missing service record, cluster record or host list is not an error here: it yields no
    /// hosts and a watch that fires when the node is created. `https` says whether the transport
    /// can send `https` requests (see [`D2Service::endpoints`]). Host records already in `hosts`
    /// are not read again.
    async fn read(
        &self,
        client: &zk::Client,
        service_name: &str,
        https: bool,
        hosts: &mut HostRecords,
    ) -> Result<Snapshot, ReadError> {
        for _ in 0..READ_ATTEMPTS {
            if let Some(snapshot) = self.try_read(client, service_name, https, hosts).await? {
                return Ok(snapshot);
            }
        }
        Err(VeniceError::ServiceDiscovery(format!(
            "D2 registry entries of service '{service_name}' kept appearing and disappearing \
             while being read"
        ))
        .into())
    }

    /// One attempt of [`Self::read`]. Returns `None` when a node that was missing appeared before
    /// its watch was set; the read must then start over to see it.
    async fn try_read(
        &self,
        client: &zk::Client,
        service_name: &str,
        https: bool,
        hosts: &mut HostRecords,
    ) -> Result<Option<Snapshot>, ReadError> {
        let service_path = format!("{}/services/{service_name}", self.inner.base_path);
        let (bytes, service_watch) = match client.get_and_watch_data(&service_path).await {
            Ok((bytes, _, watch)) => (bytes, watch),
            Err(zk::Error::NoNode) => {
                let watch = watch_creation(client, &service_path).await?;
                return Ok(watch.map(|watch| Snapshot {
                    endpoints: EndpointSet::default(),
                    service: None,
                    cluster: None,
                    announced: 0,
                    watches: Watches {
                        session: client.session_id(),
                        service: watch,
                        cluster: None,
                    },
                }));
            }
            Err(e) => return Err(zk_error("read", &service_path, e)),
        };
        let service = D2Service::parse(service_name, &bytes)?;

        let cluster_path = format!("{}/clusters/{}", self.inner.base_path, service.cluster_name);
        let (cluster, cluster_watch) = match client.get_and_watch_data(&cluster_path).await {
            Ok((bytes, _, watch)) => (
                Some(D2Cluster::parse(&service.cluster_name, &bytes)?),
                watch,
            ),
            Err(zk::Error::NoNode) => match watch_creation(client, &cluster_path).await? {
                Some(watch) => (None, watch),
                None => return Ok(None),
            },
            Err(e) => return Err(zk_error("read", &cluster_path, e)),
        };

        let hosts_path = format!("{}/uris/{}", self.inner.base_path, service.cluster_name);
        let (children, hosts_watch) = match client.get_and_watch_children(&hosts_path).await {
            Ok((children, stat, watch)) => {
                hosts.retain(&hosts_path, stat.czxid, &children);
                (children, watch)
            }
            Err(zk::Error::NoNode) => match watch_creation(client, &hosts_path).await? {
                Some(watch) => {
                    *hosts = HostRecords::default();
                    (Vec::new(), watch)
                }
                None => return Ok(None),
            },
            Err(e) => return Err(zk_error("list", &hosts_path, e)),
        };
        // Java: EphemeralStoreWatcher reads only the children it has not read yet, all at once
        // (ZooKeeperEphemeralStore.java:710-711, :816-820). Each request is sent when get_data is
        // called, so all of them are on their way before the first answer is awaited.
        let reads: Vec<_> = children
            .iter()
            .filter(|child| !hosts.by_child.contains_key(*child))
            .map(|child| {
                let child_path = format!("{hosts_path}/{child}");
                let read = client.get_data(&child_path);
                (child, child_path, read)
            })
            .collect();
        for (child, child_path, read) in reads {
            match read.await {
                Ok((bytes, _)) => match D2Uris::parse(&child_path, &bytes) {
                    Ok(record) => {
                        hosts.by_child.insert(child.clone(), record);
                    }
                    // Not kept, so it is read again at the next change.
                    Err(e) => log::warn!("skipping unreadable D2 host record: {e}"),
                },
                // The host went away between listing and reading; the host-list watch fires for it.
                Err(zk::Error::NoNode) => {}
                Err(e) => return Err(zk_error("read", &child_path, e)),
            }
        }
        let records: Vec<&D2Uris> = children
            .iter()
            .filter_map(|child| hosts.by_child.get(child))
            .collect();
        let announced = records.len();
        Ok(Some(Snapshot {
            endpoints: service.endpoints(cluster.as_ref(), records, https),
            announced,
            service: Some(service),
            cluster,
            watches: Watches {
                session: client.session_id(),
                service: service_watch,
                cluster: Some((cluster_watch, hosts_watch)),
            },
        }))
    }
}

/// For a node just found missing: a watch that fires when it is created. Returns `None` if the
/// node exists by now, in which case the caller must read it again.
async fn watch_creation(
    client: &zk::Client,
    path: &str,
) -> Result<Option<zk::OneshotWatcher>, ReadError> {
    match client.check_and_watch_stat(path).await {
        Ok((None, watch)) => Ok(Some(watch)),
        Ok((Some(_), _)) => Ok(None),
        Err(e) => Err(zk_error("watch", path, e)),
    }
}

async fn open_session(config: &ZkD2Config) -> VeniceResult<zk::Client> {
    zk::Client::connector()
        .with_session_timeout(config.session_timeout)
        .with_connection_timeout(config.connection_timeout)
        .connect(&config.zk_address)
        .await
        .map_err(|e| {
            VeniceError::ServiceDiscovery(format!(
                "cannot connect to ZooKeeper at '{}': {e}",
                config.zk_address
            ))
        })
}

fn normalize_base_path(base_path: &str) -> VeniceResult<String> {
    let trimmed = base_path.trim_matches('/');
    if trimmed.is_empty() || trimmed.split('/').any(str::is_empty) {
        return Err(VeniceError::ConfigError(format!(
            "invalid D2 base path '{base_path}'"
        )));
    }
    Ok(format!("/{trimmed}"))
}

fn zk_error(operation: &str, path: &str, error: zk::Error) -> ReadError {
    let gone = session_gone(&error);
    let error =
        VeniceError::ServiceDiscovery(format!("ZooKeeper {operation} of {path} failed: {error}"));
    if gone {
        ReadError::SessionGone(error)
    } else {
        ReadError::Failed(error)
    }
}

/// Whether a request failed because the session is gone for good: it expired, failed
/// authentication or was closed, or its task stopped, as when the runtime running it stops. A
/// stopped task does not end the session, which keeps reporting its last state, so requests then
/// fail with `UnexpectedError`.
fn session_gone(error: &zk::Error) -> bool {
    matches!(
        error,
        zk::Error::SessionExpired
            | zk::Error::AuthFailed
            | zk::Error::ClientClosed
            | zk::Error::UnexpectedError(_)
    )
}

impl fmt::Debug for ZkD2ServiceTransportFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZkD2ServiceTransportFactory")
            .field("zk_address", &self.inner.config.zk_address)
            .field("base_path", &self.inner.base_path)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ServiceTransportFactory for ZkD2ServiceTransportFactory {
    async fn create(
        &self,
        service_name: &str,
        http_client: Arc<dyn TransportClient>,
    ) -> VeniceResult<Arc<dyn TransportClient>> {
        let transport: Arc<dyn TransportClient> =
            self.create_transport(service_name, http_client).await?;
        Ok(transport)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::endpoints::tests::RecordingHttp;
    use crate::transport::HyperHttpClient;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    /// Tests that need a ZooKeeper server read its address from `VENICE_TEST_ZOOKEEPER` and are
    /// skipped when it is unset.
    fn zk_address() -> Option<String> {
        let _ = env_logger::builder().is_test(true).try_init();
        let address = std::env::var("VENICE_TEST_ZOOKEEPER").ok();
        if address.is_none() {
            eprintln!("VENICE_TEST_ZOOKEEPER is not set; skipping");
        }
        address
    }

    impl ZkD2ServiceTransportFactory {
        /// Shortens the time after which the factory's transports read their service again in
        /// full. Only possible before the factory creates a transport.
        fn with_resync_interval(mut self, interval: Duration) -> Self {
            Arc::get_mut(&mut self.inner)
                .expect("the factory is not shared yet")
                .resync_interval = interval;
            self
        }
    }

    /// A private D2 registry under a unique root, written the way rest.li writes it.
    struct Registry {
        client: zk::Client,
        root: String,
    }

    impl Registry {
        async fn new(address: &str) -> Self {
            // Tests run in parallel and the wall clock may tick only every microsecond, so a
            // per-process counter keeps roots distinct.
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let client = zk::Client::connect(address).await.unwrap();
            let millis = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis();
            let root = format!(
                "/venice-d2-test-{}-{millis}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            for dir in ["services", "clusters", "uris"] {
                client
                    .mkdir(&format!("{root}/{dir}"), &persistent())
                    .await
                    .unwrap();
            }
            Self { client, root }
        }

        async fn factory(&self, address: &str) -> ZkD2ServiceTransportFactory {
            let config = ZkD2Config::new(address).with_base_path(&self.root);
            ZkD2ServiceTransportFactory::connect(config).await.unwrap()
        }

        /// Writes what Venice's D2ConfigUtils writes for a service: the cluster record, unless it
        /// exists, and the service record.
        async fn register_service(&self, service: &str, cluster: &str) {
            self.register_service_with_schemes(service, cluster, &["http"])
                .await;
        }

        /// Like [`Self::register_service`], with these `prioritizedSchemes`.
        async fn register_service_with_schemes(
            &self,
            service: &str,
            cluster: &str,
            schemes: &[&str],
        ) {
            let cluster_path = format!("{}/clusters/{cluster}", self.root);
            let bytes = cluster_record(cluster, &[]);
            match self
                .client
                .create(&cluster_path, &bytes, &persistent())
                .await
            {
                Ok(_) | Err(zk::Error::NodeExists) => {}
                Err(e) => panic!("cannot create {cluster_path}: {e}"),
            }
            // Same fields and values as a service record written by D2ConfigUtils.
            let record = json!({
                "canaryConfigs": null, "canaryDistributionStrategy": null, "path": "/",
                "degraderProperties": {"degrader.minCallCount": "10"}, "backupRequests": [],
                "prioritizedSchemes": schemes, "serviceName": service, "banned": [],
                "clusterName": cluster, "loadBalancerStrategyList": ["degraderV3", "degraderV2"],
                "transportClientProperties": {"http.requestTimeout": "10000"},
                "relativeStrategyProperties": {}, "serviceMetadataProperties": {},
                "enableClusterSubsetting": false, "minClusterSubsetSize": -1
            });
            let path = format!("{}/services/{service}", self.root);
            let bytes = serde_json::to_vec(&record).unwrap();
            self.client
                .create(&path, &bytes, &persistent())
                .await
                .unwrap();
        }

        async fn unregister_service(&self, service: &str) {
            let path = format!("{}/services/{service}", self.root);
            self.client.delete(&path, None).await.unwrap();
        }

        /// Rewrites the cluster record with these hosts in its `bannedUris`, as an operator does
        /// to take hosts out of rotation.
        async fn set_cluster_bans(&self, cluster: &str, banned: &[&str]) {
            let path = format!("{}/clusters/{cluster}", self.root);
            let bytes = cluster_record(cluster, banned);
            match self.client.create(&path, &bytes, &persistent()).await {
                Ok(_) => {}
                Err(zk::Error::NodeExists) => {
                    self.client.set_data(&path, &bytes, None).await.unwrap();
                }
                Err(e) => panic!("cannot create {path}: {e}"),
            }
        }

        async fn remove_cluster(&self, cluster: &str) {
            let path = format!("{}/clusters/{cluster}", self.root);
            self.client.delete(&path, None).await.unwrap();
        }

        /// Announces a host the way rest.li's ZooKeeperAnnouncer does: an ephemeral sequential
        /// child holding both `weights` and `partitionDesc`. Returns the child's path.
        async fn announce(&self, cluster: &str, uri: &str, weight: f64) -> String {
            let dir = format!("{}/uris/{cluster}", self.root);
            self.client.mkdir(&dir, &persistent()).await.unwrap();
            let bytes = uri_record(cluster, uri, weight);
            let options = zk::CreateMode::EphemeralSequential.with_acls(zk::Acls::anyone_all());
            let prefix = format!("{dir}/ephemoral-");
            let (_, sequence) = self.client.create(&prefix, &bytes, &options).await.unwrap();
            format!("{prefix}{sequence}")
        }

        async fn withdraw(&self, child_path: &str) {
            self.client.delete(child_path, None).await.unwrap();
        }

        async fn remove(self) {
            delete_tree(&self.client, &self.root).await;
        }
    }

    /// Forwards TCP connections to ZooKeeper, so a test can cut a client off from it.
    struct Proxy {
        address: String,
        state: Arc<std::sync::Mutex<ProxyState>>,
    }

    #[derive(Default)]
    struct ProxyState {
        paused: bool,
        connections: Vec<tokio::task::JoinHandle<()>>,
    }

    impl Proxy {
        async fn start(upstream: &str) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let state = Arc::new(std::sync::Mutex::new(ProxyState::default()));
            let upstream = upstream.to_string();
            let accepted = state.clone();
            tokio::spawn(async move {
                while let Ok((mut inbound, _)) = listener.accept().await {
                    let mut state = accepted.lock().unwrap();
                    // While paused, a new connection is closed right away.
                    if state.paused {
                        continue;
                    }
                    let upstream = upstream.clone();
                    state.connections.push(tokio::spawn(async move {
                        if let Ok(mut outbound) = tokio::net::TcpStream::connect(&upstream).await {
                            let _ =
                                tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                        }
                    }));
                }
            });
            Self { address, state }
        }

        /// Closes the forwarded connections and refuses new ones until `resume`.
        fn pause(&self) {
            let mut state = self.state.lock().unwrap();
            state.paused = true;
            for connection in state.connections.drain(..) {
                connection.abort();
            }
        }

        fn resume(&self) {
            self.state.lock().unwrap().paused = false;
        }
    }

    /// Same fields and values as a cluster record written by Venice's D2ConfigUtils, apart from
    /// `bannedUris`.
    fn cluster_record(cluster: &str, banned: &[&str]) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "canaryConfigs": null, "canaryDistributionStrategy": null, "properties": {},
            "prioritizedSchemes": [], "partitionProperties": {"partitionType": "NONE"},
            "darkClusters": {}, "bannedUris": banned, "clusterName": cluster,
            "delegated": false, "sslSessionValidationStrings": []
        }))
        .unwrap()
    }

    /// A host record as rest.li's ZooKeeperAnnouncer writes it, with both `weights` and
    /// `partitionDesc`.
    fn uri_record(cluster: &str, uri: &str, weight: f64) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "weights": {uri: weight},
            "partitionDesc": {uri: {"0": {"weight": weight}}},
            "clusterName": cluster,
            "uriSpecificProperties": {}
        }))
        .unwrap()
    }

    fn persistent() -> zk::CreateOptions<'static> {
        zk::CreateMode::Persistent.with_acls(zk::Acls::anyone_all())
    }

    async fn delete_tree(client: &zk::Client, path: &str) {
        let mut stack = vec![(path.to_string(), false)];
        while let Some((node, expanded)) = stack.pop() {
            if expanded {
                let _ = client.delete(&node, None).await;
                continue;
            }
            stack.push((node.clone(), true));
            if let Ok(children) = client.list_children(&node).await {
                stack.extend(children.into_iter().map(|c| (format!("{node}/{c}"), false)));
            }
        }
    }

    fn hosts(transport: &ServiceTransportClient) -> Vec<(String, f64)> {
        transport
            .endpoints()
            .endpoints()
            .iter()
            .map(|e| (e.base_url().to_string(), e.weight()))
            .collect()
    }

    fn host(uri: &str, weight: f64) -> (String, f64) {
        (uri.to_string(), weight)
    }

    /// Waits until the transport's hosts equal `expected`, failing after 10 seconds.
    async fn wait_for_hosts(transport: &ServiceTransportClient, expected: &[(String, f64)]) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while hosts(transport) != expected {
            assert!(
                Instant::now() < deadline,
                "hosts {:?}, expected {expected:?}",
                hosts(transport)
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn transport_follows_hosts_as_they_are_announced_and_withdrawn() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        registry.register_service("svc", "svc_d2_cluster").await;
        let first = registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17001", 1.0)
            .await;
        registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17002", 2.5)
            .await;

        let factory = registry.factory(&address).await;
        let http = Arc::new(RecordingHttp::default());
        let transport = factory.create_transport("svc", http.clone()).await.unwrap();
        assert_eq!(
            hosts(&transport),
            [
                host("http://127.0.0.1:17001", 1.0),
                host("http://127.0.0.1:17002", 2.5)
            ]
        );
        transport.get("/metadata/my_store").await.unwrap();
        let url = &http.urls()[0];
        assert!(
            url.starts_with("http://127.0.0.1:1700") && url.ends_with("/metadata/my_store"),
            "{url}"
        );

        registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17003", 1.0)
            .await;
        wait_for_hosts(
            &transport,
            &[
                host("http://127.0.0.1:17001", 1.0),
                host("http://127.0.0.1:17002", 2.5),
                host("http://127.0.0.1:17003", 1.0),
            ],
        )
        .await;

        registry.withdraw(&first).await;
        wait_for_hosts(
            &transport,
            &[
                host("http://127.0.0.1:17002", 2.5),
                host("http://127.0.0.1:17003", 1.0),
            ],
        )
        .await;
        registry.remove().await;
    }

    /// As rest.li's ephemeral store watcher does, a change of the host list reads only the hosts
    /// that are new, so a host record changed in place is not read again then. Records read from
    /// a host-list node that was deleted are not reused, even under the same child names.
    #[tokio::test]
    async fn host_list_changes_read_only_new_host_records() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        registry.register_service("svc", "svc_d2_cluster").await;
        let first = registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17001", 1.0)
            .await;
        let factory = registry.factory(&address).await;
        let transport = factory
            .create_transport("svc", Arc::new(RecordingHttp::default()))
            .await
            .unwrap();

        let reweighted = uri_record("svc_d2_cluster", "http://127.0.0.1:17001", 5.0);
        registry
            .client
            .set_data(&first, &reweighted, None)
            .await
            .unwrap();
        let second = registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17002", 1.0)
            .await;
        wait_for_hosts(
            &transport,
            &[
                host("http://127.0.0.1:17001", 1.0),
                host("http://127.0.0.1:17002", 1.0),
            ],
        )
        .await;

        // In one transaction, delete the host list and create it again with a host under the
        // first host's child name.
        let dir = format!("{}/uris/svc_d2_cluster", registry.root);
        let replacement = uri_record("svc_d2_cluster", "http://127.0.0.1:17003", 1.0);
        let ephemeral = zk::CreateMode::Ephemeral.with_acls(zk::Acls::anyone_all());
        let mut multi = registry.client.new_multi_writer();
        multi.add_delete(&first, None).unwrap();
        multi.add_delete(&second, None).unwrap();
        multi.add_delete(&dir, None).unwrap();
        multi.add_create(&dir, &[], &persistent()).unwrap();
        multi.add_create(&first, &replacement, &ephemeral).unwrap();
        multi.commit().await.unwrap();
        wait_for_hosts(&transport, &[host("http://127.0.0.1:17003", 1.0)]).await;
        registry.remove().await;
    }

    /// The periodic resync reads every host record again, so a record changed in place is seen
    /// within the resync interval, also while the host list keeps changing.
    #[tokio::test]
    async fn resync_reads_every_host_record_again() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        registry.register_service("svc", "svc_d2_cluster").await;
        let first = registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17001", 1.0)
            .await;
        let factory = registry
            .factory(&address)
            .await
            .with_resync_interval(Duration::from_millis(400));
        let transport = factory
            .create_transport("svc", Arc::new(RecordingHttp::default()))
            .await
            .unwrap();

        let reweighted = uri_record("svc_d2_cluster", "http://127.0.0.1:17001", 5.0);
        registry
            .client
            .set_data(&first, &reweighted, None)
            .await
            .unwrap();
        // A second host joins and leaves every 100 ms, more often than the resync runs.
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut second = None;
        while !hosts(&transport).contains(&host("http://127.0.0.1:17001", 5.0)) {
            assert!(Instant::now() < deadline, "hosts {:?}", hosts(&transport));
            second = match second.take() {
                None => Some(
                    registry
                        .announce("svc_d2_cluster", "http://127.0.0.1:17002", 1.0)
                        .await,
                ),
                Some(child) => {
                    registry.withdraw(&child).await;
                    None
                }
            };
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        registry.remove().await;
    }

    #[tokio::test]
    async fn hosts_announced_after_the_transport_is_created_are_picked_up() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        // Registered, but the cluster's host list does not exist yet.
        registry.register_service("svc", "svc_d2_cluster").await;
        let factory = registry.factory(&address).await;
        let transport = factory
            .create_transport("svc", Arc::new(RecordingHttp::default()))
            .await
            .unwrap();
        assert!(hosts(&transport).is_empty());
        assert!(matches!(
            transport.get("/x").await,
            Err(VeniceError::ServiceDiscovery(_))
        ));

        registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17001", 1.0)
            .await;
        wait_for_hosts(&transport, &[host("http://127.0.0.1:17001", 1.0)]).await;
        assert!(transport.get("/x").await.is_ok());
        registry.remove().await;
    }

    #[tokio::test]
    async fn transport_follows_the_cluster_record() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        registry.register_service("svc", "svc_d2_cluster").await;
        for uri in ["http://127.0.0.1:17001", "http://127.0.0.1:17002"] {
            registry.announce("svc_d2_cluster", uri, 1.0).await;
        }
        let factory = registry.factory(&address).await;
        let transport = factory
            .create_transport("svc", Arc::new(RecordingHttp::default()))
            .await
            .unwrap();
        let both = [
            host("http://127.0.0.1:17001", 1.0),
            host("http://127.0.0.1:17002", 1.0),
        ];
        assert_eq!(hosts(&transport), both);

        registry
            .set_cluster_bans("svc_d2_cluster", &["http://127.0.0.1:17002"])
            .await;
        wait_for_hosts(&transport, &both[..1]).await;

        // Like rest.li, no hosts while the cluster has no record.
        registry.remove_cluster("svc_d2_cluster").await;
        wait_for_hosts(&transport, &[]).await;

        registry.set_cluster_bans("svc_d2_cluster", &[]).await;
        wait_for_hosts(&transport, &both).await;
        registry.remove().await;
    }

    /// As rest.li skips the `https` scheme when SSL is not enabled, a transport whose HTTP client
    /// cannot send `https` requests uses the service's next scheme.
    #[tokio::test]
    async fn https_hosts_are_skipped_for_an_http_client_without_tls() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        registry
            .register_service_with_schemes("svc", "svc_d2_cluster", &["https", "http"])
            .await;
        for uri in ["https://127.0.0.1:17443", "http://127.0.0.1:17001"] {
            registry.announce("svc_d2_cluster", uri, 1.0).await;
        }
        let factory = registry.factory(&address).await;
        // RecordingHttp keeps the default: it can send `https` requests.
        let any_scheme = factory
            .create_transport("svc", Arc::new(RecordingHttp::default()))
            .await
            .unwrap();
        assert_eq!(hosts(&any_scheme), [host("https://127.0.0.1:17443", 1.0)]);

        let without_tls = factory
            .create_transport("svc", Arc::new(HyperHttpClient::new_insecure()))
            .await
            .unwrap();
        assert_eq!(hosts(&without_tls), [host("http://127.0.0.1:17001", 1.0)]);
        // Also when the transport reads the service again.
        registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17002", 1.0)
            .await;
        wait_for_hosts(
            &without_tls,
            &[
                host("http://127.0.0.1:17001", 1.0),
                host("http://127.0.0.1:17002", 1.0),
            ],
        )
        .await;
        registry.remove().await;
    }

    #[tokio::test]
    async fn start_distinguishes_https_only_metadata_from_an_empty_d2_service() {
        use crate::client::AvroFastClient;
        use crate::config::ClientConfig;
        use crate::transport::HttpProtocol;
        use bytes::Bytes;
        use http_body_util::Full;
        use hyper_util::rt::TokioIo;

        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        registry.register_service("discovery", "router").await;
        registry
            .register_service_with_schemes("metadata", "server", &["https"])
            .await;
        let https_host = registry
            .announce("server", "https://127.0.0.1:17443", 1.0)
            .await;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let router_url = format!("http://{}", listener.local_addr().unwrap());
        registry.announce("router", &router_url, 1.0).await;
        let router = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let handler = hyper::service::service_fn(|request: hyper::Request<_>| async move {
                    assert_eq!(request.uri().path(), "/discover_cluster/test_store");
                    Ok::<_, std::convert::Infallible>(hyper::Response::new(Full::new(
                        Bytes::from_static(
                            br#"{"name":"test_store","cluster":"server","serverD2Service":"metadata"}"#,
                        ),
                    )))
                });
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), handler)
                        .await;
                });
            }
        });

        let factory = Arc::new(registry.factory(&address).await);
        let config = ClientConfig::test_builder()
            .cluster_discovery_d2_service("discovery")
            .service_transport_factory(factory.clone())
            .http_protocol(HttpProtocol::Http1)
            .build()
            .unwrap();
        let client = AvroFastClient::new(config.clone()).await.unwrap();
        let started = tokio::time::timeout(Duration::from_secs(5), client.start()).await;
        client.close().await.unwrap();

        registry.withdraw(&https_host).await;
        let empty = factory
            .create_transport("metadata", config.http_client.clone())
            .await
            .unwrap();
        let empty_error = empty.get("/metadata/test_store").await.unwrap_err();

        router.abort();
        registry.remove().await;
        assert!(
            matches!(&started, Ok(Err(VeniceError::ConfigError(message)))
                if message.contains("metadata") && message.contains("TLS")),
            "expected startup to report the TLS mismatch, got {started:?}"
        );
        assert!(
            matches!(&empty_error, VeniceError::ServiceDiscovery(message)
                if message.contains("no hosts available")),
            "an empty service should stay retryable: {empty_error:?}"
        );
    }

    #[tokio::test]
    async fn unregistered_service_is_an_error() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        let factory = registry.factory(&address).await;
        let error = factory
            .create_transport("missing", Arc::new(RecordingHttp::default()))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, VeniceError::ServiceDiscovery(m) if m.contains("'missing' is not registered")),
            "{error}"
        );
        registry.remove().await;
    }

    #[tokio::test]
    async fn unregistered_then_re_registered_service_recovers() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        registry.register_service("svc", "svc_d2_cluster").await;
        registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17001", 1.0)
            .await;
        let factory = registry.factory(&address).await;
        let transport = factory
            .create_transport("svc", Arc::new(RecordingHttp::default()))
            .await
            .unwrap();
        wait_for_hosts(&transport, &[host("http://127.0.0.1:17001", 1.0)]).await;

        registry.unregister_service("svc").await;
        wait_for_hosts(&transport, &[]).await;

        registry.register_service("svc", "svc_d2_cluster").await;
        wait_for_hosts(&transport, &[host("http://127.0.0.1:17001", 1.0)]).await;
        registry.remove().await;
    }

    #[tokio::test]
    async fn expired_session_is_replaced_and_watching_continues() {
        let Some(address) = zk_address() else { return };
        let registry = Registry::new(&address).await;
        registry.register_service("svc", "svc_d2_cluster").await;
        registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17001", 1.0)
            .await;
        // The factory reaches ZooKeeper through a proxy, so the test can keep it away from its
        // session.
        let proxy = Proxy::start(&address).await;
        let factory = registry.factory(&proxy.address).await;
        let transport = factory
            .create_transport("svc", Arc::new(RecordingHttp::default()))
            .await
            .unwrap();
        let old_session = factory.client().await.unwrap();

        // End the factory's session from another client: resume the session there, then close
        // it. The factory's client would reconnect to the session right away and take it back,
        // so it is cut off from ZooKeeper until the session has ended.
        proxy.pause();
        let twin = zk::Client::connector()
            .with_session(old_session.session().clone())
            .connect(&address)
            .await
            .unwrap();
        // Ephemeral nodes of a session are deleted when the session ends.
        let marker = format!("{}/session-marker", registry.root);
        let ephemeral = zk::CreateMode::Ephemeral.with_acls(zk::Acls::anyone_all());
        twin.create(&marker, b"", &ephemeral).await.unwrap();
        drop(twin);
        let deadline = Instant::now() + Duration::from_secs(10);
        while registry.client.check_stat(&marker).await.unwrap().is_some() {
            assert!(Instant::now() < deadline, "session did not end");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        proxy.resume();

        registry
            .announce("svc_d2_cluster", "http://127.0.0.1:17002", 1.0)
            .await;
        wait_for_hosts(
            &transport,
            &[
                host("http://127.0.0.1:17001", 1.0),
                host("http://127.0.0.1:17002", 1.0),
            ],
        )
        .await;
        let new_session = factory.client().await.unwrap();
        assert_ne!(new_session.session_id(), old_session.session_id());
        registry.remove().await;
    }

    /// The session's task runs on the runtime that opened it. Stopping that runtime drops the
    /// task without ending the session; transports running on another runtime, and new ones,
    /// keep working.
    #[test]
    fn session_whose_runtime_stopped_is_replaced() {
        let Some(address) = zk_address() else { return };
        let runtime = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap()
        };
        let main = runtime();
        let registry = main.block_on(async {
            let registry = Registry::new(&address).await;
            registry.register_service("svc", "svc_d2_cluster").await;
            registry
                .announce("svc_d2_cluster", "http://127.0.0.1:17001", 1.0)
                .await;
            registry
        });
        let opener = runtime();
        let factory = opener.block_on(registry.factory(&address));
        // A factory without transports finds out only from its next request.
        let idle = opener.block_on(registry.factory(&address));
        let http = Arc::new(RecordingHttp::default());
        let transport = main
            .block_on(factory.create_transport("svc", http.clone()))
            .unwrap();
        drop(opener);

        main.block_on(async {
            registry
                .announce("svc_d2_cluster", "http://127.0.0.1:17002", 1.0)
                .await;
            let both = [
                host("http://127.0.0.1:17001", 1.0),
                host("http://127.0.0.1:17002", 1.0),
            ];
            wait_for_hosts(&transport, &both).await;
            let second = idle.create_transport("svc", http).await.unwrap();
            assert_eq!(hosts(&second), both);
            registry.remove().await;
        });
    }

    #[tokio::test]
    async fn unreachable_zookeeper_fails_to_connect() {
        // Port 9 (discard) on loopback has no ZooKeeper server.
        let config = ZkD2Config::new("127.0.0.1:9")
            .with_session_timeout(Duration::from_secs(2))
            .with_connection_timeout(Duration::from_millis(500));
        let started = Instant::now();
        let error = ZkD2ServiceTransportFactory::connect(config)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, VeniceError::ServiceDiscovery(m) if m.contains("127.0.0.1:9")),
            "{error}"
        );
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn base_path_is_normalized_and_validated() {
        assert_eq!(normalize_base_path("/d2").unwrap(), "/d2");
        assert_eq!(normalize_base_path("d2/").unwrap(), "/d2");
        assert_eq!(normalize_base_path("/a/b/").unwrap(), "/a/b");
        for bad in ["", "/", "//", "/a//b"] {
            assert!(normalize_base_path(bad).is_err(), "{bad:?}");
        }
    }
}
