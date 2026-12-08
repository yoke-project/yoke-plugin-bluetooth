//! BlueZ's `obexd` over the session bus: files sent to a device, and files a device offers.
//!
//! `obexd` is a daemon of its own, beside BlueZ, on the account's *session* bus; it is started by the bus
//! the first time it is called, where it is installed. [`Obexd`] registers its agent there, so that every
//! push a device offers reaches the caller as an [`Offer`], answered through the sender the offer carries
//! with the name to store the file under, or refused when that sender is dropped.
//!
//! A transfer is followed from its first property to its end: `obexd` removes a transfer's object soon
//! after it ends, so the state each one reached is kept here, the ended ones up to [`ENDED_KEPT`].
//!
//! A Yoke unit is launched with no environment beyond its own, so without `DBUS_SESSION_BUS_ADDRESS` the
//! account's bus is looked for where systemd puts it, `/run/user/<uid>/bus`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::StreamExt;
use tokio::sync::{broadcast, mpsc, oneshot};
use zbus::Connection;
use zvariant::{OwnedObjectPath, OwnedValue};

use crate::backend::BtError;

const OBEX: &str = "org.bluez.obex";
const ROOT: &str = "/org/bluez/obex";
const CLIENT: &str = "org.bluez.obex.Client1";
const SESSION: &str = "org.bluez.obex.Session1";
const TRANSFER: &str = "org.bluez.obex.Transfer1";
const OBJECT_PUSH: &str = "org.bluez.obex.ObjectPush1";
const AGENT_MANAGER: &str = "org.bluez.obex.AgentManager1";
/// Where the agent is served on this connection.
pub const AGENT_PATH: &str = "/com/yoke/bluetooth/obex_agent";
/// How many ended transfers are kept, the newest.
pub const ENDED_KEPT: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// A device sends, this host receives.
    In,
    /// This host sends.
    Out,
}

impl Direction {
    pub fn name(self) -> &'static str {
        match self {
            Direction::In => "in",
            Direction::Out => "out",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Transfer {
    /// Its object's path under `/org/bluez/obex/`: `client/session1/transfer0`.
    pub id: String,
    pub direction: Direction,
    /// The device's address.
    pub address: String,
    /// The file's name, as the sending side gives it.
    pub name: String,
    pub size: Option<u64>,
    pub transferred: u64,
    /// `queued`, `active`, `suspended`, `complete`, `error`, or `cancelled` where this side gave it up.
    pub status: String,
    /// The file on this host: the one sent, or where `obexd` wrote the one received.
    pub filename: Option<String>,
}

impl Transfer {
    pub fn ended(&self) -> bool {
        matches!(self.status.as_str(), "complete" | "error" | "cancelled")
    }
}

/// A push a device offers. `reply` takes the name to store the file under, in `obexd`'s own directory;
/// dropped, the push is refused.
#[derive(Debug)]
pub struct Offer {
    pub transfer: String,
    pub address: String,
    pub name: String,
    pub size: Option<u64>,
    pub reply: oneshot::Sender<String>,
}

#[derive(Debug)]
pub enum Asked {
    Offer(Offer),
    /// `obexd` gave up on the offer in flight.
    Cancel,
}

#[async_trait]
pub trait ObexBackend: Send + Sync + 'static {
    /// Sends the files to the device, one after the other in one session; returns each one's transfer.
    async fn send(&self, address: &str, files: &[String]) -> Result<Vec<String>, BtError>;
    /// Gives up a transfer in flight.
    async fn cancel(&self, transfer: &str) -> Result<(), BtError>;
    /// Every transfer in flight, and the newest that ended, in the order they began.
    async fn transfers(&self) -> Result<Vec<Transfer>, BtError>;
    /// Says that something changed, without saying what: the caller reads again.
    fn subscribe(&self) -> broadcast::Receiver<()>;
}

async fn session_bus() -> zbus::Result<Connection> {
    if std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_some() {
        return Connection::session().await;
    }
    use std::os::unix::fs::MetadataExt;
    let uid = std::fs::metadata("/proc/self").map(|m| m.uid()).unwrap_or(0);
    zbus::connection::Builder::address(format!("unix:path=/run/user/{uid}/bus").as_str())?.build().await
}

fn get<T: TryFrom<OwnedValue>>(m: &HashMap<String, OwnedValue>, key: &str) -> Option<T> {
    m.get(key).and_then(|v| v.try_clone().ok()).and_then(|v| T::try_from(v).ok())
}

fn id_of(path: &str) -> String {
    path.strip_prefix(ROOT).unwrap_or(path).trim_start_matches('/').to_string()
}

fn path_of(id: &str) -> String {
    format!("{ROOT}/{id}")
}

/// What is known of the transfers: by id, and the order they were first seen in.
#[derive(Default)]
struct Book {
    known: BTreeMap<String, Transfer>,
    order: Vec<String>,
    /// The ones this side gave up: their `error` is a cancellation.
    cancelled: BTreeSet<String>,
}

impl Book {
    fn put(&mut self, t: Transfer) {
        if !self.known.contains_key(&t.id) {
            self.order.push(t.id.clone());
        }
        self.known.insert(t.id.clone(), t);
    }

    /// Sets what a property change names on a transfer known.
    fn apply(&mut self, id: &str, props: &HashMap<String, OwnedValue>) {
        let cancelled = self.cancelled.contains(id);
        let Some(t) = self.known.get_mut(id) else { return };
        if let Some(s) = get::<String>(props, "Status") {
            t.status = if s == "error" && cancelled { "cancelled".into() } else { s };
        }
        if let Some(n) = get::<u64>(props, "Transferred") {
            t.transferred = n;
        }
        if let Some(n) = get::<u64>(props, "Size") {
            t.size = Some(n);
        }
        if let Some(f) = get::<String>(props, "Filename") {
            t.filename = Some(f);
        }
    }

    /// A transfer whose object went away before it said how it ended did not complete.
    fn gone(&mut self, id: &str) {
        let cancelled = self.cancelled.contains(id);
        if let Some(t) = self.known.get_mut(id).filter(|t| !t.ended()) {
            t.status = if cancelled { "cancelled".into() } else { "error".into() };
        }
    }

    /// Drops the oldest ended beyond [`ENDED_KEPT`].
    fn trim(&mut self) {
        let ended: Vec<String> = self.order.iter().filter(|id| self.known[*id].ended()).cloned().collect();
        for id in ended.iter().take(ended.len().saturating_sub(ENDED_KEPT)) {
            self.known.remove(id);
            self.cancelled.remove(id);
        }
        self.order.retain(|id| self.known.contains_key(id));
    }

    fn list(&self) -> Vec<Transfer> {
        self.order.iter().filter_map(|id| self.known.get(id).cloned()).collect()
    }
}

pub struct Obexd {
    conn: Connection,
    book: Arc<Mutex<Book>>,
    changed: broadcast::Sender<()>,
}

/// The agent `obexd` calls about every push. Each becomes an [`Offer`]; the call waits for its answer.
struct Agent {
    conn: Connection,
    asks: mpsc::Sender<Asked>,
}

#[derive(Debug, zbus::DBusError)]
#[zbus(prefix = "org.bluez.obex.Error")]
enum AgentError {
    #[zbus(error)]
    ZBus(zbus::Error),
    Rejected(String),
}

#[zbus::interface(name = "org.bluez.obex.Agent1")]
impl Agent {
    async fn release(&self) {}

    async fn authorize_push(&self, transfer: OwnedObjectPath) -> Result<String, AgentError> {
        let t = zbus::Proxy::new(&self.conn, OBEX, transfer.as_str(), TRANSFER).await?;
        let name: String = t.get_property("Name").await.unwrap_or_default();
        let size: Option<u64> = t.get_property("Size").await.ok();
        let session: Option<OwnedObjectPath> = t.get_property("Session").await.ok();
        let address = match session {
            Some(s) => {
                let p = zbus::Proxy::new(&self.conn, OBEX, s.as_str(), SESSION).await?;
                p.get_property::<String>("Destination").await.unwrap_or_default()
            }
            None => String::new(),
        };
        let (tx, rx) = oneshot::channel();
        let offer = Offer { transfer: id_of(transfer.as_str()), address, name, size, reply: tx };
        self.asks.send(Asked::Offer(offer)).await.map_err(|_| AgentError::Rejected("nobody to ask".into()))?;
        rx.await.map_err(|_| AgentError::Rejected("not accepted".into()))
    }

    async fn cancel(&self) {
        let _ = self.asks.send(Asked::Cancel).await;
    }
}

impl Obexd {
    /// Finds `obexd` on the session bus — the bus starts it where it is installed — serves the agent and
    /// registers it, and starts following the transfers. The receiver brings the pushes offered.
    pub async fn connect() -> Result<(Arc<Obexd>, mpsc::Receiver<Asked>), BtError> {
        let conn = session_bus().await.map_err(|e| BtError::Unavailable(format!("the session bus: {e}")))?;
        let (asks, asked) = mpsc::channel(8);
        conn.object_server().at(AGENT_PATH, Agent { conn: conn.clone(), asks }).await?;
        register(&conn).await?;
        let (changed, _) = broadcast::channel(16);
        let me = Arc::new(Obexd { conn, book: Arc::new(Mutex::new(Book::default())), changed });
        me.read().await?;
        let follow = me.clone();
        tokio::spawn(async move {
            let _ = follow.listen().await;
        });
        Ok((me, asked))
    }

    /// Reads every transfer `obexd` holds, and marks as ended the ones it no longer does.
    async fn read(&self) -> Result<(), BtError> {
        let om = zbus::fdo::ObjectManagerProxy::builder(&self.conn).destination(OBEX)?.path("/")?.build().await?;
        let objects = om.get_managed_objects().await?;
        let mut sessions: HashMap<String, String> = HashMap::new();
        for (path, ifaces) in &objects {
            if let Some(s) = ifaces.iter().find(|(i, _)| i.as_str() == SESSION).map(|(_, p)| p) {
                let props: HashMap<String, OwnedValue> = s.iter().filter_map(|(k, v)| Some((k.to_string(), v.try_clone().ok()?))).collect();
                sessions.insert(path.to_string(), get(&props, "Destination").unwrap_or_default());
            }
        }
        let mut book = self.book.lock().unwrap();
        let mut present = BTreeSet::new();
        for (path, ifaces) in &objects {
            let Some(t) = ifaces.iter().find(|(i, _)| i.as_str() == TRANSFER).map(|(_, p)| p) else { continue };
            let props: HashMap<String, OwnedValue> = t.iter().filter_map(|(k, v)| Some((k.to_string(), v.try_clone().ok()?))).collect();
            let id = id_of(path.as_str());
            present.insert(id.clone());
            if book.known.contains_key(&id) {
                book.apply(&id, &props);
                continue;
            }
            let session: Option<OwnedObjectPath> = get(&props, "Session");
            let address = session.and_then(|s| sessions.get(s.as_str()).cloned()).unwrap_or_default();
            book.put(Transfer {
                direction: if id.starts_with("client/") { Direction::Out } else { Direction::In },
                address,
                name: get(&props, "Name").unwrap_or_default(),
                size: get(&props, "Size"),
                transferred: get(&props, "Transferred").unwrap_or(0),
                status: get(&props, "Status").unwrap_or_else(|| "queued".into()),
                filename: get(&props, "Filename"),
                id,
            });
        }
        let gone: Vec<String> = book.known.keys().filter(|id| !present.contains(*id)).cloned().collect();
        for id in gone {
            book.gone(&id);
        }
        book.trim();
        Ok(())
    }

    /// A transfer's property change is applied as it comes, since its object may be gone by the next read;
    /// an object added or removed is a read. A new `obexd` — started again by the bus — is given the agent.
    async fn listen(self: Arc<Self>) -> zbus::Result<()> {
        let rule = zbus::MatchRule::builder().msg_type(zbus::message::Type::Signal).sender(OBEX)?.build();
        let mut stream = zbus::MessageStream::for_match_rule(rule, &self.conn, None).await?;
        let owner = zbus::MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .interface("org.freedesktop.DBus")?
            .member("NameOwnerChanged")?
            .arg(0, OBEX)?
            .build();
        let mut owners = zbus::MessageStream::for_match_rule(owner, &self.conn, None).await?;
        loop {
            tokio::select! {
                msg = stream.next() => {
                    let Some(Ok(msg)) = msg else { break };
                    let header = msg.header();
                    let member = header.member().map(|m| m.to_string()).unwrap_or_default();
                    if member == "PropertiesChanged" {
                        let path = header.path().map(|p| p.to_string()).unwrap_or_default();
                        if let Ok((iface, props, _)) = msg.body().deserialize::<(String, HashMap<String, OwnedValue>, Vec<String>)>() {
                            if iface == TRANSFER {
                                self.book.lock().unwrap().apply(&id_of(&path), &props);
                            }
                        }
                    } else {
                        let _ = self.read().await;
                    }
                    self.ended_sessions().await;
                    let _ = self.changed.send(());
                }
                msg = owners.next() => {
                    let Some(Ok(msg)) = msg else { break };
                    if let Ok((_, _, new)) = msg.body().deserialize::<(String, String, String)>() {
                        if !new.is_empty() {
                            let _ = register(&self.conn).await;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// A session this side opened is closed once every transfer in it ended.
    async fn ended_sessions(&self) {
        let done: Vec<String> = {
            let book = self.book.lock().unwrap();
            let mut sessions: BTreeMap<String, bool> = BTreeMap::new();
            for t in book.known.values().filter(|t| t.direction == Direction::Out) {
                let Some((session, _)) = t.id.rsplit_once('/') else { continue };
                *sessions.entry(session.to_string()).or_insert(true) &= t.ended();
            }
            sessions.into_iter().filter(|(_, ended)| *ended).map(|(s, _)| s).collect()
        };
        for session in done {
            let Ok(path) = OwnedObjectPath::try_from(path_of(&session)) else { continue };
            if let Ok(c) = zbus::Proxy::new(&self.conn, OBEX, ROOT, CLIENT).await {
                // A session already closed answers with an error, which is what was wanted.
                let _ = c.call::<_, _, ()>("RemoveSession", &(&path,)).await;
            }
        }
    }
}

async fn register(conn: &Connection) -> Result<(), BtError> {
    let manager = zbus::Proxy::new(conn, OBEX, ROOT, AGENT_MANAGER).await?;
    let path = OwnedObjectPath::try_from(AGENT_PATH).map_err(|e| BtError::Bus(e.to_string()))?;
    match manager.call::<_, _, ()>("RegisterAgent", &(&path,)).await {
        Ok(()) => Ok(()),
        Err(zbus::Error::MethodError(name, _, _)) if name.as_str().ends_with("ServiceUnknown") => {
            Err(BtError::Unavailable("obexd is not installed: no org.bluez.obex on the session bus".into()))
        }
        Err(e) => match BtError::from(e) {
            // Registered already, by this connection.
            BtError::Bluez { name, .. } if name == "AlreadyExists" => Ok(()),
            BtError::Bus(m) if m.contains("AlreadyExists") => Ok(()),
            e => Err(e),
        },
    }
}

#[async_trait]
impl ObexBackend for Obexd {
    async fn send(&self, address: &str, files: &[String]) -> Result<Vec<String>, BtError> {
        let client = zbus::Proxy::new(&self.conn, OBEX, ROOT, CLIENT).await?;
        let mut args: HashMap<&str, zvariant::Value<'_>> = HashMap::new();
        args.insert("Target", zvariant::Value::from("opp"));
        let session: OwnedObjectPath = client.call("CreateSession", &(address, args)).await?;
        let push = zbus::Proxy::new(&self.conn, OBEX, session.as_str(), OBJECT_PUSH).await?;
        let mut ids = vec![];
        for file in files {
            let (transfer, props): (OwnedObjectPath, HashMap<String, OwnedValue>) = push.call("SendFile", &(file.as_str(),)).await?;
            let id = id_of(transfer.as_str());
            self.book.lock().unwrap().put(Transfer {
                id: id.clone(),
                direction: Direction::Out,
                address: address.to_string(),
                name: get(&props, "Name").unwrap_or_else(|| file.rsplit('/').next().unwrap_or_default().to_string()),
                size: get(&props, "Size"),
                transferred: get(&props, "Transferred").unwrap_or(0),
                status: get(&props, "Status").unwrap_or_else(|| "queued".into()),
                filename: Some(file.clone()),
            });
            ids.push(id);
        }
        let _ = self.changed.send(());
        Ok(ids)
    }

    async fn cancel(&self, transfer: &str) -> Result<(), BtError> {
        if !self.book.lock().unwrap().known.get(transfer).is_some_and(|t| !t.ended()) {
            return Err(BtError::NotFound(format!("no transfer {transfer} in flight")));
        }
        self.book.lock().unwrap().cancelled.insert(transfer.to_string());
        let t = zbus::Proxy::new(&self.conn, OBEX, path_of(transfer), TRANSFER).await?;
        t.call::<_, _, ()>("Cancel", &()).await?;
        Ok(())
    }

    async fn transfers(&self) -> Result<Vec<Transfer>, BtError> {
        Ok(self.book.lock().unwrap().list())
    }

    fn subscribe(&self) -> broadcast::Receiver<()> {
        self.changed.subscribe()
    }
}
