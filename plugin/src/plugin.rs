//! The bluetooth Plugin: the adapter, the devices and their pairing, as questions, commands, streams and
//! occurrences.
//!
//! - **`bluetooth.status` is a question and a stream of the same record**, with a sequence: the adapter,
//!   the devices connected, and the pairing request waiting for an answer, if one is. A client that
//!   subscribes and then asks holds the present state, and drops what the stream brings at or below the
//!   sequence it was answered with.
//! - **A pairing that needs the person is asked through the interface**: BlueZ asks the Plugin's agent for
//!   a PIN, a passkey, a confirmation or an authorization; the Plugin reports
//!   `bluetooth.pairing.request` with the request's identity and what is asked, puts it in the status,
//!   and waits for `bluetooth.pairing.answer` naming that identity. A request no one answers within
//!   [`PAIRING_WAIT`] is rejected. A code the device shows and the person types on the other side is
//!   reported as `bluetooth.pairing.display`, and needs no answer.
//! - **Discovery runs while `bluetooth.scan` flows**, and stops when it stops: a radio scanning for nobody
//!   is a battery spent for nothing.
//! - **A device states the services it offers**, each by its UUID and, where it is one a person knows —
//!   an audio sink, a headset, an input device — by a short name, which `bluetooth.connect` and
//!   `bluetooth.disconnect` take as `profile` to connect that one alone.
//! - **Files go to a device and come from one through BlueZ's `obexd`**, on the session bus: a file crosses
//!   the contract as a path on this host, never as bytes. `bluetooth.send` names the device and the files;
//!   `bluetooth.transfers` follows every transfer, in and out, while it flows. A file a device offers is
//!   asked of the person as a pairing is — `bluetooth.transfer.request`, an entry under `offers` in the
//!   status, `bluetooth.transfer.answer` — and refused when no one answers within [`OFFER_WAIT`]. A file
//!   received lands in the receiving directory, under a name of its own where one is taken: nothing is
//!   written over. Without `obexd` the rest of the Plugin works, and the status says `files: false`.
//! - **Every occurrence carries its facts as JSON in its detail**, which is what an interface client
//!   receives; the line is for the log. A PIN an answer carries is handed to BlueZ and written nowhere.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::oneshot;
use yoke_sdk::plugin::{Capability, Command, Declaration, Event, Object, Outcome, Question, Severity, Stream, Unit};

use crate::backend::{Adapter, AdapterChange, Ask, BluetoothBackend, BtError, Device, DeviceChange, Kind, Reply};
use crate::obex::{Asked, Direction, ObexBackend, Offer, Transfer};

pub const PLUGIN: &str = "com.yoke.bluetooth";
pub const SCHEMA: u32 = 1;

pub const STATUS: &str = "bluetooth.status";
pub const ADAPTERS: &str = "bluetooth.adapters";
pub const DEVICES: &str = "bluetooth.devices";
/// Every transfer in flight and the newest ended: a question, and a stream while it flows.
pub const TRANSFERS: &str = "bluetooth.transfers";
pub const QUERIES: [&str; 4] = [STATUS, ADAPTERS, DEVICES, TRANSFERS];

pub const POWER: &str = "bluetooth.power";
pub const PAIR: &str = "bluetooth.pair";
pub const CONNECT: &str = "bluetooth.connect";
pub const DISCONNECT: &str = "bluetooth.disconnect";
pub const TRUST: &str = "bluetooth.trust";
pub const FORGET: &str = "bluetooth.forget";
pub const ANSWER: &str = "bluetooth.pairing.answer";
pub const PAIR_CANCEL: &str = "bluetooth.pair.cancel";
pub const ADAPTER_SET: &str = "bluetooth.adapter.set";
pub const DEVICE_SET: &str = "bluetooth.device.set";
pub const SEND: &str = "bluetooth.send";
pub const TRANSFER_CANCEL: &str = "bluetooth.transfer.cancel";
pub const TRANSFER_ANSWER: &str = "bluetooth.transfer.answer";
pub const COMMANDS: [&str; 13] = [
    POWER, PAIR, CONNECT, DISCONNECT, TRUST, FORGET, ANSWER, PAIR_CANCEL, ADAPTER_SET, DEVICE_SET, SEND, TRANSFER_CANCEL,
    TRANSFER_ANSWER,
];

/// The devices in range that are not paired, while it flows; discovery runs as long.
pub const SCAN: &str = "bluetooth.scan";
pub const STREAMS: [&str; 4] = [STATUS, DEVICES, SCAN, TRANSFERS];

pub const CONNECTED: &str = "bluetooth.device.connected";
pub const DISCONNECTED: &str = "bluetooth.device.disconnected";
pub const PAIRING_REQUEST: &str = "bluetooth.pairing.request";
pub const PAIRING_DISPLAY: &str = "bluetooth.pairing.display";
pub const JOB_FINISHED: &str = "bluetooth.job.finished";
pub const TRANSFER_REQUEST: &str = "bluetooth.transfer.request";
pub const TRANSFER_FINISHED: &str = "bluetooth.transfer.finished";
pub const OCCURRENCES: [&str; 7] =
    [CONNECTED, DISCONNECTED, PAIRING_REQUEST, PAIRING_DISPLAY, JOB_FINISHED, TRANSFER_REQUEST, TRANSFER_FINISHED];

/// How long a command waits before it is acknowledged as accepted and still running: a pairing waits for
/// a person.
pub const COMMAND_WAIT: Duration = Duration::from_secs(25);
/// How long a pairing request waits for its answer before it is rejected.
pub const PAIRING_WAIT: Duration = Duration::from_secs(60);
/// How long a file a device offers waits for its answer before it is refused.
pub const OFFER_WAIT: Duration = Duration::from_secs(60);
/// The most files one `bluetooth.send` takes.
pub const FILES_MAX: usize = 64;

pub fn declaration() -> Declaration {
    let answer = |q: &&str| Capability { name: format!("query.{q}.answer"), governs: Object::Query(q.to_string()) };
    let accept = |c: &&str| Capability { name: format!("command.{c}.accept"), governs: Object::Command(c.to_string()) };
    let publish = |s: &&str| Capability { name: format!("stream.{s}.publish"), governs: Object::Stream(s.to_string()) };
    let report = |o: &&str| Capability { name: format!("event.{o}.report"), governs: Object::Occurrence(o.to_string()) };
    Declaration {
        id: PLUGIN.into(),
        queries: QUERIES.iter().map(|q| q.to_string()).collect(),
        commands: COMMANDS.iter().map(|c| c.to_string()).collect(),
        streams: vec![
            // A pairing request is not one a client may miss.
            Stream { id: STATUS.into(), tolerates_loss: false, tolerates_reorder: false, max_frame: 0 },
            // Each of these two is the whole picture again, so a lost one is made good by the next.
            Stream { id: DEVICES.into(), tolerates_loss: true, tolerates_reorder: false, max_frame: 0 },
            Stream { id: SCAN.into(), tolerates_loss: true, tolerates_reorder: false, max_frame: 0 },
            Stream { id: TRANSFERS.into(), tolerates_loss: true, tolerates_reorder: false, max_frame: 0 },
        ],
        occurrences: OCCURRENCES.iter().map(|o| o.to_string()).collect(),
        capabilities: QUERIES
            .iter()
            .map(answer)
            .chain(COMMANDS.iter().map(accept))
            .chain(STREAMS.iter().map(publish))
            .chain(OCCURRENCES.iter().map(report))
            .collect(),
        ..Default::default()
    }
}

#[derive(Debug)]
pub enum Error {
    Invalid(String),
    /// No pairing request, file offered or transfer of that identity waits.
    NoRequest(String),
    Bt(BtError),
}

impl From<BtError> for Error {
    fn from(e: BtError) -> Self {
        Error::Bt(e)
    }
}

pub fn code(e: &Error) -> &'static str {
    match e {
        Error::Invalid(_) => "invalid",
        Error::NoRequest(_) => "not_found",
        Error::Bt(BtError::Unavailable(_)) => "unavailable",
        Error::Bt(BtError::NotFound(_)) => "not_found",
        Error::Bt(BtError::PermissionDenied) => "permission_denied",
        Error::Bt(BtError::Bluez { name, .. }) => match name.as_str() {
            "AuthenticationFailed" | "AuthenticationRejected" | "AuthenticationCanceled" | "AuthenticationTimeout" => "auth_failed",
            "AlreadyExists" => "already_exists",
            "InProgress" => "in_progress",
            "NotReady" => "not_ready",
            "NotSupported" => "unsupported",
            _ => "backend",
        },
        Error::Bt(BtError::Bus(_)) => "backend",
    }
}

pub fn message(e: &Error) -> String {
    match e {
        Error::Invalid(m) | Error::NoRequest(m) => m.clone(),
        Error::Bt(e) => e.to_string(),
    }
}

fn input<T: DeserializeOwned>(what: &str, payload: &[u8]) -> Result<T, Error> {
    let payload = if payload.iter().all(u8::is_ascii_whitespace) { b"{}".as_slice() } else { payload };
    serde_json::from_slice(payload).map_err(|e| {
        let kind = match e.classify() {
            serde_json::error::Category::Data => "a field is missing, unknown or of the wrong type",
            _ => "it is not JSON",
        };
        Error::Invalid(format!("the payload is not what {what} takes: {kind}, at line {} column {}", e.line(), e.column()))
    })
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NoInput {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PowerInput {
    pub on: bool,
    pub adapter: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddressInput {
    pub address: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectInput {
    pub address: String,
    /// One service alone: a name of [`SERVICES`], or a UUID.
    pub profile: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdapterSetInput {
    pub adapter: Option<String>,
    pub alias: Option<String>,
    pub discoverable: Option<bool>,
    pub discoverable_timeout: Option<u32>,
    pub pairable: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceSetInput {
    pub address: String,
    pub alias: Option<String>,
    pub trusted: Option<bool>,
    pub blocked: Option<bool>,
}

/// The longest name Bluetooth carries, in bytes.
pub const ALIAS_MAX: usize = 248;
/// The longest an adapter may be made discoverable for at once: a day. 0 is as long as it is.
pub const DISCOVERABLE_MAX: u32 = 86_400;

fn alias(a: &str) -> Result<String, Error> {
    let a = a.trim();
    if a.len() > ALIAS_MAX || a.chars().any(char::is_control) {
        return Err(Error::Invalid(format!("an alias is {ALIAS_MAX} bytes at most, with no control characters")));
    }
    Ok(a.to_string())
}

/// The services a person knows, by the short name the Plugin gives them and the 16 bits of their UUID
/// on Bluetooth's base.
pub const SERVICES: [(&str, u16); 25] = [
    ("serial", 0x1101),
    ("dun", 0x1103),
    ("obex-push", 0x1105),
    ("obex-ftp", 0x1106),
    ("hsp-hs", 0x1108),
    ("a2dp-source", 0x110a),
    ("a2dp-sink", 0x110b),
    ("avrcp-target", 0x110c),
    ("a2dp", 0x110d),
    ("avrcp", 0x110e),
    ("hsp-ag", 0x1112),
    ("panu", 0x1115),
    ("nap", 0x1116),
    ("gn", 0x1117),
    ("hfp-hf", 0x111e),
    ("hfp-ag", 0x111f),
    ("hid", 0x1124),
    ("pbap", 0x112f),
    ("map", 0x1132),
    ("pnp", 0x1200),
    ("gap", 0x1800),
    ("gatt", 0x1801),
    ("device-info", 0x180a),
    ("battery", 0x180f),
    ("hog", 0x1812),
];

const BASE: &str = "-0000-1000-8000-00805f9b34fb";

/// The short name of a service, from its UUID; `None` for one of a vendor's own.
pub fn service_name(uuid: &str) -> Option<&'static str> {
    let u = uuid.to_ascii_lowercase();
    let short = u.strip_prefix("0000")?.strip_suffix(BASE)?;
    let n = u16::from_str_radix(short, 16).ok()?;
    SERVICES.iter().find(|(_, s)| *s == n).map(|(name, _)| *name)
}

/// A service's UUID, from its short name or its UUID.
fn service_uuid(profile: &str) -> Result<String, Error> {
    let p = profile.trim().to_ascii_lowercase();
    if let Some((_, n)) = SERVICES.iter().find(|(name, _)| *name == p) {
        return Ok(format!("0000{n:04x}{BASE}"));
    }
    let hex: String = p.chars().filter(|c| *c != '-').collect();
    if p.len() == 36 && hex.len() == 32 && hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Ok(p);
    }
    Err(Error::Invalid(format!("{profile} is neither a service the Plugin names nor a UUID")))
}

fn yes() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustInput {
    pub address: String,
    #[serde(default = "yes")]
    pub trusted: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnswerInput {
    pub request_id: String,
    pub accept: bool,
    /// For a request of kind `pin`.
    pub pin: Option<String>,
    /// For a request of kind `passkey`: six digits at most.
    pub passkey: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendInput {
    pub address: String,
    /// Absolute paths of files on this host.
    pub files: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransferInput {
    pub transfer_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OfferAnswerInput {
    pub request_id: String,
    pub accept: bool,
}

/// Each file to send: absolute, a regular file, and readable by the Plugin.
fn files(list: &[String]) -> Result<Vec<String>, Error> {
    if list.is_empty() || list.len() > FILES_MAX {
        return Err(Error::Invalid(format!("bluetooth.send takes 1 to {FILES_MAX} files")));
    }
    list.iter()
        .map(|f| {
            let path = Path::new(f);
            if !path.is_absolute() {
                return Err(Error::Invalid(format!("{f} is not an absolute path")));
            }
            match std::fs::metadata(path) {
                Ok(m) if m.is_file() => {}
                Ok(_) => return Err(Error::Invalid(format!("{f} is not a regular file"))),
                Err(e) => return Err(Error::Invalid(format!("{f}: {e}"))),
            }
            std::fs::File::open(path).map_err(|e| Error::Invalid(format!("{f}: {e}")))?;
            Ok(f.clone())
        })
        .collect()
}

/// The name a file offered is stored under: its last component, with no control character and no path,
/// at most 255 bytes; `received` where nothing is left.
pub fn safe_name(offered: &str) -> String {
    let last = offered.rsplit(['/', '\\']).next().unwrap_or_default();
    let mut name: String = last.chars().filter(|c| !c.is_control()).collect::<String>().trim().to_string();
    while name.len() > 255 {
        name.pop();
    }
    if name.is_empty() || name == "." || name == ".." {
        "received".into()
    } else {
        name
    }
}

/// `name`, or `stem (n).ext` with the first `n` that is not taken.
fn candidate(name: &str, n: u32) -> String {
    if n == 0 {
        return name.to_string();
    }
    match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => format!("{stem} ({n}).{ext}"),
        _ => format!("{name} ({n})"),
    }
}

/// Moves a file received into `dir` under `name`, never over a file there: a name taken gets a number.
/// The file is linked in, then its first place removed; across file systems it is copied.
pub fn deliver(from: &Path, dir: &Path, name: &str) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(dir)?;
    for n in 0..10_000 {
        let to = dir.join(candidate(name, n));
        match std::fs::hard_link(from, &to) {
            Ok(()) => {
                std::fs::remove_file(from)?;
                return Ok(to);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => match std::fs::OpenOptions::new().write(true).create_new(true).open(&to) {
                Ok(mut out) => {
                    let mut src = std::fs::File::open(from)?;
                    std::io::copy(&mut src, &mut out)?;
                    out.sync_all()?;
                    std::fs::remove_file(from)?;
                    return Ok(to);
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            },
        }
    }
    Err(std::io::Error::other(format!("every name for {name} is taken in {}", dir.display())))
}

/// The account's home: `HOME`, or the passwd entry of the account the Plugin runs as.
fn home() -> PathBuf {
    if let Some(h) = std::env::var_os("HOME") {
        return PathBuf::from(h);
    }
    use std::os::unix::fs::MetadataExt;
    let uid = std::fs::metadata("/proc/self").map(|m| m.uid()).unwrap_or(0);
    std::fs::read_to_string("/etc/passwd")
        .ok()
        .and_then(|p| {
            p.lines().find_map(|l| {
                let f: Vec<&str> = l.split(':').collect();
                (f.len() > 5 && f[2] == uid.to_string()).then(|| PathBuf::from(f[5]))
            })
        })
        .unwrap_or_else(|| PathBuf::from("/"))
}

/// The session's download directory: `XDG_DOWNLOAD_DIR`, else the one `user-dirs.dirs` names, else
/// `~/Downloads`.
pub fn downloads() -> PathBuf {
    if let Some(d) = std::env::var_os("XDG_DOWNLOAD_DIR") {
        return PathBuf::from(d);
    }
    let home = home();
    let config = std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from).unwrap_or_else(|| home.join(".config"));
    let named = std::fs::read_to_string(config.join("user-dirs.dirs")).ok().and_then(|dirs| {
        dirs.lines().find_map(|l| {
            let v = l.trim().strip_prefix("XDG_DOWNLOAD_DIR=")?.trim_matches('"');
            Some(match v.strip_prefix("$HOME") {
                Some(rest) => home.join(rest.trim_start_matches('/')),
                None => PathBuf::from(v),
            })
        })
    });
    named.unwrap_or_else(|| home.join("Downloads"))
}

/// An address, as BlueZ writes it: six pairs of hexadecimal digits, upper case.
fn address(a: &str) -> Result<String, Error> {
    let up = a.trim().to_ascii_uppercase();
    let ok = up.len() == 17
        && up.split(':').count() == 6
        && up.split(':').all(|p| p.len() == 2 && p.chars().all(|c| c.is_ascii_hexdigit()));
    if ok {
        Ok(up)
    } else {
        Err(Error::Invalid("an address is six pairs of hexadecimal digits, as AA:BB:CC:DD:EE:FF".into()))
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

pub fn adapter_json(a: &Adapter) -> Value {
    json!({
        "id": a.id, "address": a.address, "alias": a.alias, "name": a.name, "powered": a.powered,
        "discovering": a.discovering, "pairable": a.pairable, "discoverable": a.discoverable,
        "discoverable_timeout": a.discoverable_timeout,
    })
}

pub fn device_json(d: &Device) -> Value {
    let services: Vec<Value> = d.uuids.iter().map(|u| json!({ "uuid": u, "name": service_name(u) })).collect();
    json!({
        "address": d.address, "adapter": d.adapter, "alias": d.alias, "icon": d.icon, "paired": d.paired,
        "trusted": d.trusted, "blocked": d.blocked, "connected": d.connected, "rssi": d.rssi, "battery": d.battery,
        "name": d.name, "class": d.class, "address_type": d.address_type, "legacy_pairing": d.legacy_pairing,
        "tx_power": d.tx_power, "modalias": d.modalias, "services": services,
    })
}

/// A pairing request in flight.
struct Pending {
    id: String,
    address: String,
    kind: Kind,
    /// `None` for a code to show, which is not answered.
    reply: Option<oneshot::Sender<Reply>>,
}

impl Pending {
    fn json(&self, alias: Option<&str>) -> Value {
        let mut v = json!({
            "request_id": self.id, "address": self.address, "alias": alias, "kind": self.kind.name(),
            "answers": self.reply.is_some(),
        });
        match &self.kind {
            Kind::Confirm { passkey } => v["passkey"] = json!(format!("{passkey:06}")),
            Kind::DisplayPasskey { passkey, entered } => {
                v["passkey"] = json!(format!("{passkey:06}"));
                v["entered"] = json!(entered);
            }
            Kind::DisplayPin { pin } => v["pin"] = json!(pin),
            Kind::Service { uuid } => v["service"] = json!(uuid),
            _ => {}
        }
        v
    }
}

/// A file a device offers, waiting for the person.
struct Waiting {
    id: String,
    offer: Offer,
}

impl Waiting {
    fn json(&self, alias: Option<&str>) -> Value {
        json!({
            "request_id": self.id, "transfer_id": self.offer.transfer, "address": self.offer.address, "alias": alias,
            "name": self.offer.name, "size": self.offer.size,
        })
    }
}

fn transfer_json(t: &Transfer, alias: Option<&str>, delivered: Option<&String>) -> Value {
    // A file received is shown where it was delivered, never in obexd's own directory.
    let path = match t.direction {
        Direction::Out => t.filename.clone(),
        Direction::In => delivered.cloned(),
    };
    json!({
        "transfer_id": t.id, "direction": t.direction.name(), "address": t.address, "alias": alias, "name": t.name,
        "size": t.size, "transferred": t.transferred, "status": t.status, "path": path,
    })
}

#[derive(Debug, Clone)]
struct Accepted {
    name: String,
    stored: String,
}

/// Where the Plugin moves files: `obexd`, the directory it writes what it receives in, and the one the
/// files received land in.
pub struct Files {
    pub obex: Result<Arc<dyn ObexBackend>, BtError>,
    pub obex_root: PathBuf,
    pub receive_dir: PathBuf,
}

impl Files {
    pub fn none(reason: &str) -> Files {
        Files { obex: Err(BtError::Unavailable(reason.into())), obex_root: obex_root(), receive_dir: downloads() }
    }
}

/// The directory `obexd` writes what it receives in, by default: `$XDG_CACHE_HOME/obexd`, else
/// `~/.cache/obexd`.
pub fn obex_root() -> PathBuf {
    std::env::var_os("XDG_CACHE_HOME").map(PathBuf::from).unwrap_or_else(|| home().join(".cache")).join("obexd")
}

pub trait Acts {
    fn answer(&self, q: &Question, payload: Vec<u8>) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
    fn fail(&self, q: &Question, code: &str, message: &str) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
    fn ack(&self, c: &Command, outcome: Outcome, line: &str) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
    fn report(&self, occurrence: &str, severity: u8, line: &str, detail: Value) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
    fn emit(&self, stream: &str, payload: Vec<u8>) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
}

impl Acts for Unit {
    async fn answer(&self, q: &Question, payload: Vec<u8>) -> Result<(), yoke_sdk::base::Error> {
        Unit::answer(self, q, payload).await
    }
    async fn fail(&self, q: &Question, code: &str, message: &str) -> Result<(), yoke_sdk::base::Error> {
        Unit::fail(self, &q.id, code, message).await
    }
    async fn ack(&self, c: &Command, outcome: Outcome, line: &str) -> Result<(), yoke_sdk::base::Error> {
        Unit::ack(self, c, outcome, line).await
    }
    async fn report(&self, occurrence: &str, severity: u8, line: &str, detail: Value) -> Result<(), yoke_sdk::base::Error> {
        Unit::report(self, occurrence, Some(Severity::of(severity)), line, detail.to_string().into_bytes()).await
    }
    async fn emit(&self, stream: &str, payload: Vec<u8>) -> Result<(), yoke_sdk::base::Error> {
        Unit::emit(self, stream, payload).await
    }
}

struct Status {
    sequence: u64,
    body: Value,
    at: u64,
}

impl Status {
    fn record(&self) -> Value {
        let mut v = json!({ "schema": SCHEMA, "sequence": self.sequence, "at": self.at });
        if let (Some(v), Some(body)) = (v.as_object_mut(), self.body.as_object()) {
            v.extend(body.clone());
        }
        v
    }
}

pub type Backend = Result<Arc<dyn BluetoothBackend>, BtError>;

pub struct Bt {
    pub backend: Backend,
    status: Mutex<Status>,
    /// The devices connected at the last reading, by address; `None` before the first.
    connected: Mutex<Option<BTreeMap<String, String>>>,
    devices: Mutex<String>,
    scanned: Mutex<String>,
    pending: Mutex<Option<Pending>>,
    requests: AtomicU64,
    status_flows: AtomicBool,
    devices_flow: AtomicBool,
    scan_flows: AtomicBool,
    pub files: Files,
    /// The files offered, waiting for the person.
    offers: Mutex<Vec<Waiting>>,
    offered: AtomicU64,
    /// The offers accepted, by transfer: the name the person will find the file under, and the one obexd
    /// was told to write it under, in its own directory. obexd states neither for a transfer it receives.
    accepted: Mutex<BTreeMap<String, Accepted>>,
    /// The transfers whose end was reported, and where each file received was delivered.
    ended: Mutex<BTreeSet<String>>,
    delivered: Mutex<BTreeMap<String, String>>,
    transfers: Mutex<String>,
    transfers_flow: AtomicBool,
    /// Whether the transfers were read once: those ended before are not reported.
    transfers_read: AtomicBool,
}

impl Bt {
    pub fn new(backend: Backend) -> Arc<Bt> {
        Bt::with_files(backend, Files::none("obexd was not looked for"))
    }

    pub fn with_files(backend: Backend, files: Files) -> Arc<Bt> {
        Arc::new(Bt {
            backend,
            status: Mutex::new(Status { sequence: 0, body: Value::Null, at: now_ms() }),
            connected: Mutex::new(None),
            devices: Mutex::new(String::new()),
            scanned: Mutex::new(String::new()),
            pending: Mutex::new(None),
            requests: AtomicU64::new(0),
            status_flows: AtomicBool::new(false),
            devices_flow: AtomicBool::new(false),
            scan_flows: AtomicBool::new(false),
            files,
            offers: Mutex::new(vec![]),
            offered: AtomicU64::new(0),
            accepted: Mutex::new(BTreeMap::new()),
            ended: Mutex::new(BTreeSet::new()),
            delivered: Mutex::new(BTreeMap::new()),
            transfers: Mutex::new(String::new()),
            transfers_flow: AtomicBool::new(false),
            transfers_read: AtomicBool::new(false),
        })
    }

    fn obex(&self) -> Result<&dyn ObexBackend, Error> {
        match &self.files.obex {
            Ok(o) => Ok(o.as_ref()),
            Err(e) => Err(Error::Bt(BtError::Unavailable(e.to_string()))),
        }
    }

    fn bluez(&self) -> Result<&dyn BluetoothBackend, Error> {
        match &self.backend {
            Ok(b) => Ok(b.as_ref()),
            Err(e) => Err(Error::Bt(BtError::Unavailable(e.to_string()))),
        }
    }

    fn flag(&self, stream: &str) -> Option<&AtomicBool> {
        match stream {
            STATUS => Some(&self.status_flows),
            DEVICES => Some(&self.devices_flow),
            SCAN => Some(&self.scan_flows),
            TRANSFERS => Some(&self.transfers_flow),
            _ => None,
        }
    }

    pub fn scanning(&self) -> bool {
        self.scan_flows.load(Ordering::Relaxed)
    }

    /// Reads BlueZ again and says what changed: the status counted and emitted where it flows, a device
    /// connected or disconnected reported, the devices and the scan emitted where they flow and changed. The
    /// first reading counts as sequence 1 and reports nothing.
    pub async fn refresh(&self, u: &impl Acts) -> Result<(), yoke_sdk::base::Error> {
        let Ok(b) = &self.backend else { return Ok(()) };
        let (Ok(adapters), Ok(devices)) = (b.adapters().await, b.devices().await) else { return Ok(()) };
        // A code shown for a device that has since paired is shown no more.
        {
            let mut pending = self.pending.lock().unwrap();
            let done = pending.as_ref().is_some_and(|p| {
                p.reply.is_none() && devices.iter().any(|d| d.address == p.address && d.paired)
            });
            if done {
                *pending = None;
            }
        }
        let mut first = self.status(u, &adapters, &devices).await;
        first = first.and(self.connections(u, &devices).await);
        if self.devices_flow.load(Ordering::Relaxed) {
            first = first.and(self.emit_devices(u, &devices, false).await);
        }
        if self.scanning() {
            first = first.and(self.emit_scan(u, &devices, false).await);
        }
        first
    }

    async fn status(&self, u: &impl Acts, adapters: &[Adapter], devices: &[Device]) -> Result<(), yoke_sdk::base::Error> {
        let alias = |a: &str| devices.iter().find(|d| d.address == a).map(|d| d.alias.clone());
        let pairing = self.pending.lock().unwrap().as_ref().map(|p| p.json(alias(&p.address).as_deref()));
        let connected: Vec<Value> = devices
            .iter()
            .filter(|d| d.connected)
            .map(|d| json!({ "address": d.address, "alias": d.alias, "icon": d.icon, "battery": d.battery }))
            .collect();
        let adapter = adapters.first().map(|a| {
            json!({
                "id": a.id, "address": a.address, "alias": a.alias, "powered": a.powered, "discovering": a.discovering,
                "pairable": a.pairable, "discoverable": a.discoverable, "discoverable_timeout": a.discoverable_timeout,
            })
        });
        let offers: Vec<Value> = self.offers.lock().unwrap().iter().map(|w| w.json(alias(&w.offer.address).as_deref())).collect();
        let next = json!({
            "adapter": adapter, "connected": connected, "pairing": pairing, "files": self.files.obex.is_ok(), "offers": offers,
        });
        let record = {
            let mut status = self.status.lock().unwrap();
            if status.body == next {
                return Ok(());
            }
            status.body = next;
            status.sequence += 1;
            status.at = now_ms();
            status.record()
        };
        if self.status_flows.load(Ordering::Relaxed) {
            u.emit(STATUS, record.to_string().into_bytes()).await
        } else {
            Ok(())
        }
    }

    async fn connections(&self, u: &impl Acts, devices: &[Device]) -> Result<(), yoke_sdk::base::Error> {
        let now: BTreeMap<String, String> =
            devices.iter().filter(|d| d.connected).map(|d| (d.address.clone(), d.alias.clone())).collect();
        let before = self.connected.lock().unwrap().replace(now.clone());
        let Some(before) = before else { return Ok(()) };
        let mut first = Ok(());
        for (address, alias) in now.iter().filter(|(a, _)| !before.contains_key(*a)) {
            let line = format!("{alias} ({address}) connected");
            let detail = json!({ "schema": SCHEMA, "address": address, "alias": alias });
            first = first.and(u.report(CONNECTED, 10, &line, detail).await);
        }
        for (address, alias) in before.iter().filter(|(a, _)| !now.contains_key(*a)) {
            let line = format!("{alias} ({address}) disconnected");
            let detail = json!({ "schema": SCHEMA, "address": address, "alias": alias });
            first = first.and(u.report(DISCONNECTED, 10, &line, detail).await);
        }
        first
    }

    async fn emit_devices(&self, u: &impl Acts, devices: &[Device], always: bool) -> Result<(), yoke_sdk::base::Error> {
        let list: Vec<Value> = devices.iter().map(device_json).collect();
        let picture = Value::Array(list.clone()).to_string();
        {
            let mut last = self.devices.lock().unwrap();
            if !always && *last == picture {
                return Ok(());
            }
            *last = picture;
        }
        u.emit(DEVICES, json!({ "schema": SCHEMA, "at": now_ms(), "devices": list }).to_string().into_bytes()).await
    }

    /// The devices in range that are not paired: those discovery found.
    async fn emit_scan(&self, u: &impl Acts, devices: &[Device], always: bool) -> Result<(), yoke_sdk::base::Error> {
        let list: Vec<Value> = devices.iter().filter(|d| !d.paired && d.rssi.is_some()).map(device_json).collect();
        let picture = Value::Array(list.clone()).to_string();
        {
            let mut last = self.scanned.lock().unwrap();
            if !always && *last == picture {
                return Ok(());
            }
            *last = picture;
        }
        u.emit(SCAN, json!({ "schema": SCHEMA, "at": now_ms(), "devices": list }).to_string().into_bytes()).await
    }

    /// A stream was activated: it is given the present picture at once, and discovery starts where it is
    /// the scan.
    pub async fn activated(&self, u: &impl Acts, stream: &str) -> Result<(), yoke_sdk::base::Error> {
        let Some(flag) = self.flag(stream) else { return Ok(()) };
        flag.store(true, Ordering::Relaxed);
        if stream == STATUS {
            let record = self.status.lock().unwrap().record();
            return u.emit(STATUS, record.to_string().into_bytes()).await;
        }
        if stream == TRANSFERS {
            return self.emit_transfers(u, true).await;
        }
        let Ok(b) = &self.backend else { return Ok(()) };
        if stream == SCAN {
            if let Err(e) = b.start_discovery().await {
                let _ = u.emit(SCAN, json!({ "schema": SCHEMA, "at": now_ms(), "devices": [], "error": e.to_string() }).to_string().into_bytes()).await;
            }
        }
        let Ok(devices) = b.devices().await else { return Ok(()) };
        if stream == SCAN {
            self.emit_scan(u, &devices, true).await
        } else {
            self.emit_devices(u, &devices, true).await
        }
    }

    pub async fn stopped(&self, stream: &str) {
        if let Some(flag) = self.flag(stream) {
            flag.store(false, Ordering::Relaxed);
        }
        if stream == SCAN {
            if let Ok(b) = &self.backend {
                let _ = b.stop_discovery().await;
            }
        }
    }

    /// What the agent was asked. A request that needs an answer waits in the status until it is answered,
    /// cancelled or left too long; a code to show stays there until the device has paired.
    pub async fn on_ask(self: &Arc<Self>, u: &impl Acts, ask: Ask) -> Result<(), yoke_sdk::base::Error> {
        match ask {
            Ask::Cancel => {
                // Dropping the sender rejects, and BlueZ already gave up.
                self.pending.lock().unwrap().take();
            }
            Ask::Request { address, kind, reply } => {
                let id = format!("pair-{}", self.requests.fetch_add(1, Ordering::Relaxed) + 1);
                let answers = reply.is_some();
                let pending = Pending { id: id.clone(), address: address.clone(), kind: kind.clone(), reply };
                let detail = {
                    let mut d = pending.json(None);
                    d["schema"] = json!(SCHEMA);
                    d
                };
                // A new request replaces one in flight: BlueZ asks one at a time.
                *self.pending.lock().unwrap() = Some(pending);
                let (occurrence, line) = match &kind {
                    Kind::Pin => (PAIRING_REQUEST, format!("{address} asks for a PIN code ({id})")),
                    Kind::Passkey => (PAIRING_REQUEST, format!("{address} asks for the passkey it shows ({id})")),
                    Kind::Confirm { passkey } => (PAIRING_REQUEST, format!("{address}: confirm the passkey {passkey:06} ({id})")),
                    Kind::Authorize => (PAIRING_REQUEST, format!("{address} asks to pair ({id})")),
                    Kind::Service { uuid } => (PAIRING_REQUEST, format!("{address} asks to use the service {uuid} ({id})")),
                    Kind::DisplayPin { .. } => (PAIRING_DISPLAY, format!("type the PIN shown on {address}")),
                    Kind::DisplayPasskey { .. } => (PAIRING_DISPLAY, format!("type the passkey shown on {address}")),
                };
                let mut first = u.report(occurrence, 30, &line, detail).await;
                if answers {
                    let me = self.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(PAIRING_WAIT).await;
                        let mut pending = me.pending.lock().unwrap();
                        if pending.as_ref().is_some_and(|p| p.id == id) {
                            pending.take();
                        }
                    });
                }
                first = first.and(self.refresh(u).await);
                return first;
            }
        }
        self.refresh(u).await
    }

    /// Answers the request in flight. A request answered with what it did not ask for is rejected.
    fn answer_pairing(&self, i: AnswerInput) -> Result<String, Error> {
        let mut pending = self.pending.lock().unwrap();
        let Some(p) = pending.as_ref().filter(|p| p.id == i.request_id && p.reply.is_some()) else {
            return Err(Error::NoRequest(format!("no pairing request {} waits for an answer", i.request_id)));
        };
        let reply = match (&p.kind, i.accept) {
            (_, false) => None,
            (Kind::Pin, true) => match i.pin {
                Some(pin) if !pin.is_empty() && pin.len() <= 16 => Some(Reply::Pin(pin)),
                _ => return Err(Error::Invalid("a pin request is answered with a pin of 1 to 16 characters".into())),
            },
            (Kind::Passkey, true) => match i.passkey {
                Some(k) if k <= 999_999 => Some(Reply::Passkey(k)),
                _ => return Err(Error::Invalid("a passkey request is answered with a passkey of six digits".into())),
            },
            (_, true) => Some(Reply::Accept),
        };
        let p = pending.take().expect("held above");
        let (id, address) = (p.id.clone(), p.address.clone());
        match (reply, p.reply) {
            (Some(r), Some(tx)) => {
                let _ = tx.send(r);
                Ok(format!("{id} answered for {address}"))
            }
            _ => Ok(format!("{id} rejected for {address}")),
        }
    }

    /// What `obexd`'s agent was asked. A file offered waits in the status until it is answered, given up by
    /// `obexd` or left too long, and is refused then.
    pub async fn on_offer(self: &Arc<Self>, u: &impl Acts, asked: Asked) -> Result<(), yoke_sdk::base::Error> {
        let offer = match asked {
            // obexd gave up on every offer it asked: dropping their senders answers it.
            Asked::Cancel => {
                self.offers.lock().unwrap().clear();
                return self.refresh(u).await;
            }
            Asked::Offer(offer) => offer,
        };
        let id = format!("offer-{}", self.offered.fetch_add(1, Ordering::Relaxed) + 1);
        let alias = self.alias(&offer.address).await;
        let waiting = Waiting { id: id.clone(), offer };
        let mut detail = waiting.json(alias.as_deref());
        detail["schema"] = json!(SCHEMA);
        let from = match &alias {
            Some(a) => format!("{a} ({})", waiting.offer.address),
            None => waiting.offer.address.clone(),
        };
        let size = waiting.offer.size.map(|n| format!(", {n} bytes")).unwrap_or_default();
        let line = format!("{from} offers the file {}{size} ({id})", waiting.offer.name);
        self.offers.lock().unwrap().push(waiting);
        let mut first = u.report(TRANSFER_REQUEST, 30, &line, detail).await;
        let me = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(OFFER_WAIT).await;
            // Dropped, the sender refuses the push; obexd then ends the transfer, which is read again.
            me.offers.lock().unwrap().retain(|w| w.id != id);
        });
        first = first.and(self.refresh(u).await);
        first
    }

    async fn alias(&self, address: &str) -> Option<String> {
        let b = self.backend.as_ref().ok()?;
        b.devices().await.ok()?.into_iter().find(|d| d.address.eq_ignore_ascii_case(address)).map(|d| d.alias)
    }

    /// Answers a file offered: accepted, obexd is told a name of its own to write it under, and the file
    /// is delivered once it is whole.
    fn answer_offer(&self, i: OfferAnswerInput) -> Result<String, Error> {
        let waiting = {
            let mut offers = self.offers.lock().unwrap();
            let Some(at) = offers.iter().position(|w| w.id == i.request_id) else {
                return Err(Error::NoRequest(format!("no file offered as {} waits for an answer", i.request_id)));
            };
            offers.remove(at)
        };
        let Waiting { id, offer } = waiting;
        if !i.accept {
            return Ok(format!("{id}: {} refused", offer.name));
        }
        let name = safe_name(&offer.name);
        // obexd writes in its own directory under a name no other offer takes; the Plugin moves it.
        let stored = format!("yoke-{}-{}", now_ms(), name);
        self.accepted.lock().unwrap().insert(offer.transfer.clone(), Accepted { name: name.clone(), stored: stored.clone() });
        let _ = offer.reply.send(stored);
        Ok(format!("{id}: {name} accepted"))
    }

    async fn transfer_list(&self) -> Result<Vec<Value>, Error> {
        let list = self.obex()?.transfers().await?;
        let devices = match &self.backend {
            Ok(b) => b.devices().await.unwrap_or_default(),
            Err(_) => vec![],
        };
        let alias = |a: &str| devices.iter().find(|d| d.address.eq_ignore_ascii_case(a)).map(|d| d.alias.clone());
        let delivered = self.delivered.lock().unwrap();
        Ok(list.iter().map(|t| transfer_json(&self.named(t), alias(&t.address).as_deref(), delivered.get(&t.id))).collect())
    }

    /// A transfer received, with the name it was offered under: obexd does not state it.
    fn named(&self, t: &Transfer) -> Transfer {
        if !t.name.is_empty() {
            return t.clone();
        }
        let name = self.accepted.lock().unwrap().get(&t.id).map(|a| a.name.clone()).or_else(|| {
            self.offers.lock().unwrap().iter().find(|w| w.offer.transfer == t.id).map(|w| safe_name(&w.offer.name))
        });
        Transfer { name: name.unwrap_or_default(), ..t.clone() }
    }

    async fn emit_transfers(&self, u: &impl Acts, always: bool) -> Result<(), yoke_sdk::base::Error> {
        let list = match self.transfer_list().await {
            Ok(list) => list,
            Err(e) => {
                let payload = json!({ "schema": SCHEMA, "at": now_ms(), "transfers": [], "error": message(&e) });
                return u.emit(TRANSFERS, payload.to_string().into_bytes()).await;
            }
        };
        let picture = Value::Array(list.clone()).to_string();
        {
            let mut last = self.transfers.lock().unwrap();
            if !always && *last == picture {
                return Ok(());
            }
            *last = picture;
        }
        u.emit(TRANSFERS, json!({ "schema": SCHEMA, "at": now_ms(), "transfers": list }).to_string().into_bytes()).await
    }

    /// Reads the transfers again: each one that ended since is reported, a file received and whole is
    /// delivered first, and the stream is emitted where it flows. Those that ended before the first
    /// reading are not reported.
    pub async fn refresh_files(&self, u: &impl Acts) -> Result<(), yoke_sdk::base::Error> {
        let Ok(obex) = &self.files.obex else { return Ok(()) };
        let Ok(list) = obex.transfers().await else { return Ok(()) };
        let quiet = !self.transfers_read.swap(true, Ordering::Relaxed);
        let mut first = Ok(());
        for t in list.iter().filter(|t| t.ended()) {
            if !self.ended.lock().unwrap().insert(t.id.clone()) || quiet {
                continue;
            }
            first = first.and(self.finished(u, t).await);
        }
        // Forget what obexd no longer holds.
        {
            let ids: BTreeSet<&String> = list.iter().map(|t| &t.id).collect();
            self.ended.lock().unwrap().retain(|id| ids.contains(id));
            self.delivered.lock().unwrap().retain(|id, _| ids.contains(id));
            self.accepted.lock().unwrap().retain(|id, _| ids.contains(id));
        }
        if self.transfers_flow.load(Ordering::Relaxed) {
            first = first.and(self.emit_transfers(u, false).await);
        }
        first
    }

    async fn finished(&self, u: &impl Acts, t: &Transfer) -> Result<(), yoke_sdk::base::Error> {
        let t = &self.named(t);
        let accepted = self.accepted.lock().unwrap().get(&t.id).cloned();
        let mut status = t.status.clone();
        let mut trouble = None;
        if t.direction == Direction::In && status == "complete" {
            // Where obexd wrote it: what it states, else the name it was told, in its own directory.
            let written = t.filename.clone().map(PathBuf::from).or_else(|| accepted.as_ref().map(|a| self.files.obex_root.join(&a.stored)));
            match (written, &accepted) {
                (Some(from), Some(a)) => match deliver(&from, &self.files.receive_dir, &a.name) {
                    Ok(to) => {
                        self.delivered.lock().unwrap().insert(t.id.clone(), to.display().to_string());
                    }
                    Err(e) => {
                        status = "error".into();
                        trouble = Some(format!("not delivered to {}: {e}", self.files.receive_dir.display()));
                    }
                },
                _ => {
                    status = "error".into();
                    trouble = Some("the file was not one accepted here".into());
                }
            }
        }
        let alias = self.alias(&t.address).await;
        let delivered = self.delivered.lock().unwrap().get(&t.id).cloned();
        let mut detail = transfer_json(&Transfer { status: status.clone(), ..t.clone() }, alias.as_deref(), delivered.as_ref());
        detail["schema"] = json!(SCHEMA);
        if let Some(why) = &trouble {
            detail["error"] = json!(why);
        }
        let who = match &alias {
            Some(a) => format!("{a} ({})", t.address),
            None => t.address.clone(),
        };
        let (line, severity) = match (t.direction, status.as_str()) {
            (Direction::In, "complete") => (format!("{} received from {who}, in {}", t.name, delivered.unwrap_or_default()), 10),
            (Direction::Out, "complete") => (format!("{} sent to {who}", t.name), 10),
            (Direction::In, "cancelled") | (Direction::Out, "cancelled") => (format!("{} with {who}: cancelled", t.name), 30),
            (Direction::In, _) => (format!("{} from {who} not received{}", t.name, trouble.map(|w| format!(": {w}")).unwrap_or_default()), 50),
            (Direction::Out, _) => (format!("{} not sent to {who}", t.name), 50),
        };
        u.report(TRANSFER_FINISHED, severity, &line, detail).await
    }

    pub async fn answer(&self, query: &str, payload: &[u8]) -> Result<Vec<u8>, Error> {
        let _: NoInput = input(query, payload)?;
        let v = match query {
            STATUS => {
                self.bluez()?;
                self.status.lock().unwrap().record()
            }
            ADAPTERS => {
                let a = self.bluez()?.adapters().await?;
                json!({ "schema": SCHEMA, "adapters": a.iter().map(adapter_json).collect::<Vec<_>>() })
            }
            DEVICES => {
                let d = self.bluez()?.devices().await?;
                json!({ "schema": SCHEMA, "devices": d.iter().map(device_json).collect::<Vec<_>>() })
            }
            TRANSFERS => json!({ "schema": SCHEMA, "transfers": self.transfer_list().await? }),
            other => return Err(Error::Invalid(format!("{other} is not a question of {PLUGIN}"))),
        };
        Ok(v.to_string().into_bytes())
    }

    /// Carries a command out, and returns the line it is acknowledged with. No line holds a PIN.
    pub async fn act(&self, command: &str, payload: &[u8]) -> Result<String, Error> {
        match command {
            POWER => {
                let i: PowerInput = input(command, payload)?;
                let adapter = self.bluez()?.set_powered(i.adapter.as_deref(), i.on).await?;
                Ok(format!("{adapter} powered {}", if i.on { "on" } else { "off" }))
            }
            PAIR => {
                let i: AddressInput = input(command, payload)?;
                let a = address(&i.address)?;
                self.bluez()?.pair(&a).await?;
                Ok(format!("paired with {a}"))
            }
            CONNECT => {
                let i: ConnectInput = input(command, payload)?;
                let a = address(&i.address)?;
                match i.profile.as_deref().map(service_uuid).transpose()? {
                    Some(uuid) => {
                        self.bluez()?.connect_profile(&a, &uuid).await?;
                        Ok(format!("connected to {a} for {}", service_name(&uuid).unwrap_or(&uuid)))
                    }
                    None => {
                        self.bluez()?.connect(&a).await?;
                        Ok(format!("connected to {a}"))
                    }
                }
            }
            DISCONNECT => {
                let i: ConnectInput = input(command, payload)?;
                let a = address(&i.address)?;
                match i.profile.as_deref().map(service_uuid).transpose()? {
                    Some(uuid) => {
                        self.bluez()?.disconnect_profile(&a, &uuid).await?;
                        Ok(format!("disconnected from {a} for {}", service_name(&uuid).unwrap_or(&uuid)))
                    }
                    None => {
                        self.bluez()?.disconnect(&a).await?;
                        Ok(format!("disconnected from {a}"))
                    }
                }
            }
            PAIR_CANCEL => {
                let i: AddressInput = input(command, payload)?;
                let a = address(&i.address)?;
                self.bluez()?.cancel_pairing(&a).await?;
                Ok(format!("pairing with {a} cancelled"))
            }
            ADAPTER_SET => {
                let i: AdapterSetInput = input(command, payload)?;
                if i.discoverable_timeout.is_some_and(|t| t > DISCOVERABLE_MAX) {
                    return Err(Error::Invalid(format!("an adapter is discoverable for {DISCOVERABLE_MAX} s at most, or 0 for as long as it is")));
                }
                let change = AdapterChange {
                    alias: i.alias.as_deref().map(alias).transpose()?,
                    discoverable: i.discoverable,
                    discoverable_timeout: i.discoverable_timeout,
                    pairable: i.pairable,
                };
                if change == AdapterChange::default() {
                    return Err(Error::Invalid("the change names nothing to set".into()));
                }
                let adapter = self.bluez()?.set_adapter(i.adapter.as_deref(), &change).await?;
                Ok(format!("{adapter} set"))
            }
            DEVICE_SET => {
                let i: DeviceSetInput = input(command, payload)?;
                let a = address(&i.address)?;
                let change = DeviceChange { alias: i.alias.as_deref().map(alias).transpose()?, trusted: i.trusted, blocked: i.blocked };
                if change == DeviceChange::default() {
                    return Err(Error::Invalid("the change names nothing to set".into()));
                }
                self.bluez()?.set_device(&a, &change).await?;
                Ok(format!("{a} set"))
            }
            TRUST => {
                let i: TrustInput = input(command, payload)?;
                let a = address(&i.address)?;
                self.bluez()?.set_trusted(&a, i.trusted).await?;
                Ok(format!("{a} is {}trusted", if i.trusted { "" } else { "not " }))
            }
            FORGET => {
                let i: AddressInput = input(command, payload)?;
                let a = address(&i.address)?;
                self.bluez()?.forget(&a).await?;
                Ok(format!("{a} forgotten"))
            }
            ANSWER => {
                let i: AnswerInput = input(command, payload)?;
                self.answer_pairing(i)
            }
            SEND => {
                let i: SendInput = input(command, payload)?;
                let a = address(&i.address)?;
                let list = files(&i.files)?;
                let ids = self.obex()?.send(&a, &list).await?;
                let n = ids.len();
                Ok(format!("sending {n} file{} to {a}: {}", if n == 1 { "" } else { "s" }, ids.join(", ")))
            }
            TRANSFER_CANCEL => {
                let i: TransferInput = input(command, payload)?;
                self.obex()?.cancel(&i.transfer_id).await?;
                Ok(format!("{} cancelled", i.transfer_id))
            }
            TRANSFER_ANSWER => {
                let i: OfferAnswerInput = input(command, payload)?;
                self.answer_offer(i)
            }
            other => Err(Error::Invalid(format!("{other} is not a command of {PLUGIN}"))),
        }
    }
}

pub async fn handle(u: &impl Acts, event: &Event, bt: &Arc<Bt>) -> Result<(), yoke_sdk::base::Error> {
    match event {
        Event::Question(q) if QUERIES.contains(&q.r#type.as_str()) => match bt.answer(&q.r#type, &q.payload).await {
            Ok(answer) => u.answer(q, answer).await,
            Err(e) => u.fail(q, code(&e), &message(&e)).await,
        },
        Event::Command(c) if COMMANDS.contains(&c.r#type.as_str()) => {
            let job = bt.act(&c.r#type, &c.payload);
            tokio::pin!(job);
            let first = match tokio::time::timeout(COMMAND_WAIT, &mut job).await {
                Ok(Ok(line)) => u.ack(c, Outcome::Done, &line).await,
                Ok(Err(e)) => u.ack(c, Outcome::Failed, &format!("{}: {}", code(&e), message(&e))).await,
                Err(_) => {
                    let line = format!("still running after {} s: {JOB_FINISHED} says how it ends", COMMAND_WAIT.as_secs());
                    u.ack(c, Outcome::Accepted, &line).await?;
                    let (line, severity) = match job.await {
                        Ok(line) => (line, 10),
                        Err(e) => (format!("{}: {}", code(&e), message(&e)), 50),
                    };
                    let detail = json!({ "schema": SCHEMA, "command": c.r#type, "command_id": c.id });
                    u.report(JOB_FINISHED, severity, &line, detail).await
                }
            };
            // An answer changes the status: the request is no longer waiting.
            if c.r#type == ANSWER || c.r#type == TRANSFER_ANSWER {
                return first.and(bt.refresh(u).await);
            }
            first
        }
        _ => Ok(()),
    }
}
