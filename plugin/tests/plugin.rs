//! The Plugin against a BlueZ that is not there: a fake backend stands in for it — its pairing asks the
//! Plugin as BlueZ asks an agent — and a recorder for the Core.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bluetooth::backend::{Adapter, AdapterChange, Ask, BluetoothBackend, BtError, Device, DeviceChange, Kind, Reply};
use bluetooth::plugin::*;
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, oneshot};
use yoke_sdk::plugin::{Command, Event, Outcome, Question};

const HEADSET: &str = "94:02:30:00:44:11";
const KEYBOARD: &str = "AA:BB:CC:DD:EE:01";
const SECRET_PIN: &str = "735102";

fn device(address: &str, alias: &str, paired: bool, connected: bool, rssi: Option<i16>) -> Device {
    Device { address: address.into(), adapter: "hci0".into(), alias: alias.into(), paired, connected, rssi, ..Default::default() }
}

/// An adapter with a headset paired and connected, and a keyboard in range. Pairing asks what `asks`
/// says, through `agent`, as BlueZ asks an agent.
struct Fake {
    devices: Mutex<Vec<Device>>,
    discovering: Mutex<bool>,
    agent: mpsc::Sender<Ask>,
    asks: Mutex<Kind>,
    got: Mutex<Option<Reply>>,
    changed: broadcast::Sender<()>,
    /// What was asked of BlueZ beyond reading and pairing, one line each.
    did: Mutex<Vec<String>>,
}

impl Fake {
    fn new() -> (Arc<Fake>, mpsc::Receiver<Ask>) {
        let (agent, asked) = mpsc::channel(4);
        let f = Fake {
            devices: Mutex::new(vec![
                Device {
                    uuids: vec!["0000110b-0000-1000-8000-00805f9b34fb".into(), "00000000-deca-fade-deca-deafdecacaff".into()],
                    ..device(HEADSET, "Headset", true, true, None)
                },
                device(KEYBOARD, "Keyboard", false, false, Some(-60)),
            ]),
            discovering: Mutex::new(false),
            agent,
            asks: Mutex::new(Kind::Confirm { passkey: 42 }),
            got: Mutex::new(None),
            changed: broadcast::channel(4).0,
            did: Mutex::new(vec![]),
        };
        (Arc::new(f), asked)
    }
}

#[async_trait]
impl BluetoothBackend for Fake {
    async fn adapters(&self) -> Result<Vec<Adapter>, BtError> {
        Ok(vec![Adapter { id: "hci0".into(), address: "F8:89:D2:15:A2:58".into(), alias: "host".into(), powered: true, discovering: *self.discovering.lock().unwrap(), pairable: true, discoverable: false, ..Default::default() }])
    }
    async fn devices(&self) -> Result<Vec<Device>, BtError> {
        Ok(self.devices.lock().unwrap().clone())
    }
    async fn set_powered(&self, _adapter: Option<&str>, _on: bool) -> Result<String, BtError> {
        Ok("hci0".into())
    }
    async fn start_discovery(&self) -> Result<(), BtError> {
        *self.discovering.lock().unwrap() = true;
        Ok(())
    }
    async fn stop_discovery(&self) -> Result<(), BtError> {
        *self.discovering.lock().unwrap() = false;
        Ok(())
    }
    async fn pair(&self, address: &str) -> Result<(), BtError> {
        if !self.devices.lock().unwrap().iter().any(|d| d.address == address) {
            return Err(BtError::NotFound(format!("no device {address}")));
        }
        let (tx, rx) = oneshot::channel();
        let kind = self.asks.lock().unwrap().clone();
        self.agent.send(Ask::Request { address: address.into(), kind, reply: Some(tx) }).await.unwrap();
        match rx.await {
            Ok(reply) => {
                *self.got.lock().unwrap() = Some(reply);
                for d in self.devices.lock().unwrap().iter_mut().filter(|d| d.address == address) {
                    d.paired = true;
                }
                Ok(())
            }
            Err(_) => Err(BtError::Bluez { name: "AuthenticationRejected".into(), message: String::new() }),
        }
    }
    async fn connect(&self, _address: &str) -> Result<(), BtError> {
        Ok(())
    }
    async fn disconnect(&self, address: &str) -> Result<(), BtError> {
        for d in self.devices.lock().unwrap().iter_mut().filter(|d| d.address == address) {
            d.connected = false;
        }
        Ok(())
    }
    async fn set_trusted(&self, _address: &str, _trusted: bool) -> Result<(), BtError> {
        Ok(())
    }
    async fn forget(&self, _address: &str) -> Result<(), BtError> {
        Ok(())
    }
    async fn set_adapter(&self, adapter: Option<&str>, change: &AdapterChange) -> Result<String, BtError> {
        self.did.lock().unwrap().push(format!("adapter {adapter:?} {change:?}"));
        Ok(adapter.unwrap_or("hci0").into())
    }
    async fn set_device(&self, address: &str, change: &DeviceChange) -> Result<(), BtError> {
        self.did.lock().unwrap().push(format!("device {address} {change:?}"));
        Ok(())
    }
    async fn connect_profile(&self, address: &str, uuid: &str) -> Result<(), BtError> {
        self.did.lock().unwrap().push(format!("connect {address} {uuid}"));
        Ok(())
    }
    async fn disconnect_profile(&self, address: &str, uuid: &str) -> Result<(), BtError> {
        self.did.lock().unwrap().push(format!("disconnect {address} {uuid}"));
        Ok(())
    }
    async fn cancel_pairing(&self, address: &str) -> Result<(), BtError> {
        self.did.lock().unwrap().push(format!("cancel {address}"));
        Ok(())
    }
    fn subscribe(&self) -> broadcast::Receiver<()> {
        self.changed.subscribe()
    }
}

#[derive(Default)]
struct Core {
    said: Mutex<Vec<String>>,
    details: Mutex<Vec<Value>>,
}

impl Core {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.said.lock().unwrap())
    }
    fn push(&self, line: String) -> Result<(), yoke_sdk::base::Error> {
        self.said.lock().unwrap().push(line);
        Ok(())
    }
}

impl Acts for Core {
    async fn answer(&self, _q: &Question, payload: Vec<u8>) -> Result<(), yoke_sdk::base::Error> {
        self.push(format!("answer {}", String::from_utf8_lossy(&payload)))
    }
    async fn fail(&self, _q: &Question, code: &str, message: &str) -> Result<(), yoke_sdk::base::Error> {
        self.push(format!("fail {code}: {message}"))
    }
    async fn ack(&self, _c: &Command, outcome: Outcome, line: &str) -> Result<(), yoke_sdk::base::Error> {
        self.push(format!("ack {outcome:?}: {line}"))
    }
    async fn report(&self, occurrence: &str, severity: u8, line: &str, detail: Value) -> Result<(), yoke_sdk::base::Error> {
        assert!(detail.get("line").is_none(), "the line is the occurrence's own, and the detail does not repeat it: {detail}");
        self.details.lock().unwrap().push(detail);
        self.push(format!("report {occurrence} {severity}: {line}"))
    }
    async fn emit(&self, stream: &str, payload: Vec<u8>) -> Result<(), yoke_sdk::base::Error> {
        self.push(format!("emit {stream} {}", String::from_utf8_lossy(&payload)))
    }
}

fn question(r#type: &str) -> Event {
    Event::Question(Question {
        id: "q-1".into(),
        r#type: r#type.into(),
        payload: vec![],
        asker: "channel:desktop".into(),
        deadline: std::time::UNIX_EPOCH,
        chain: "0".repeat(32),
    })
}

fn command(id: &str, r#type: &str, payload: Value) -> Event {
    Event::Command(Command { id: id.into(), r#type: r#type.into(), payload: payload.to_string().into_bytes() })
}

fn json_of(line: &str, skip: usize) -> Value {
    serde_json::from_str(line.splitn(skip + 1, ' ').nth(skip).unwrap()).unwrap()
}

async fn status(core: &Core, bt: &Arc<Bt>) -> Value {
    handle(core, &question(STATUS), bt).await.unwrap();
    json_of(&core.take().pop().unwrap(), 1)
}

#[test]
fn the_manifest_kept_is_the_manifest_declared() {
    assert_eq!(declaration().manifest(), include_str!("../com.yoke.bluetooth.yaml"));
}

#[test]
fn every_object_declared_has_one_capability() {
    let d = declaration();
    assert_eq!(d.capabilities.len(), d.queries.len() + d.commands.len() + d.streams.len() + d.occurrences.len());
}

#[tokio::test]
async fn a_pairing_asks_the_person_through_the_status_and_an_occurrence_and_waits_for_the_answer() {
    let (fake, mut asked) = Fake::new();
    let core = Arc::new(Core::default());
    let bt = Bt::new(Ok(fake.clone()));
    bt.refresh(core.as_ref()).await.unwrap();
    bt.activated(core.as_ref(), STATUS).await.unwrap();
    core.take();

    // The pairing runs on its own task, as the unit runs every command: it waits for a person.
    let pairing = tokio::spawn({
        let (core, bt) = (core.clone(), bt.clone());
        async move { handle(core.as_ref(), &command("c-1", PAIR, json!({ "address": "aa:bb:cc:dd:ee:01" })), &bt).await.unwrap() }
    });
    let ask = asked.recv().await.unwrap();
    bt.on_ask(core.as_ref(), ask).await.unwrap();
    let said = core.take();
    assert_eq!(said[0], format!("report {PAIRING_REQUEST} 30: {KEYBOARD}: confirm the passkey 000042 (pair-1)"));
    let detail = core.details.lock().unwrap().pop().unwrap();
    assert_eq!((detail["request_id"].as_str(), detail["kind"].as_str(), detail["passkey"].as_str()), (Some("pair-1"), Some("confirm"), Some("000042")));
    // The request is in the status, so a client that attaches now sees it too.
    let emitted = json_of(&said[1], 2);
    assert_eq!(emitted["pairing"]["request_id"], "pair-1");
    assert_eq!(status(&core, &bt).await["pairing"]["alias"], "Keyboard");

    // An answer to another request, or of the wrong shape, leaves this one waiting.
    handle(core.as_ref(), &command("c-2", ANSWER, json!({ "request_id": "pair-9", "accept": true })), &bt).await.unwrap();
    assert_eq!(core.take()[0], "ack Failed: not_found: no pairing request pair-9 waits for an answer");

    handle(core.as_ref(), &command("c-3", ANSWER, json!({ "request_id": "pair-1", "accept": true })), &bt).await.unwrap();
    pairing.await.unwrap();
    let said = core.take();
    assert!(said.contains(&format!("ack Done: pair-1 answered for {KEYBOARD}")), "{said:?}");
    assert!(said.contains(&format!("ack Done: paired with {KEYBOARD}")), "{said:?}");
    assert_eq!(*fake.got.lock().unwrap(), Some(Reply::Accept));
    assert_eq!(status(&core, &bt).await["pairing"], Value::Null);
}

#[tokio::test]
async fn a_pin_is_handed_to_bluez_and_written_nowhere_and_a_refusal_rejects() {
    let (fake, mut asked) = Fake::new();
    *fake.asks.lock().unwrap() = Kind::Pin;
    let core = Arc::new(Core::default());
    let bt = Bt::new(Ok(fake.clone()));
    bt.refresh(core.as_ref()).await.unwrap();

    let pairing = tokio::spawn({
        let (core, bt) = (core.clone(), bt.clone());
        async move { handle(core.as_ref(), &command("c-1", PAIR, json!({ "address": KEYBOARD })), &bt).await.unwrap() }
    });
    bt.on_ask(core.as_ref(), asked.recv().await.unwrap()).await.unwrap();
    // A pin request answered with no pin is not answered.
    handle(core.as_ref(), &command("c-2", ANSWER, json!({ "request_id": "pair-1", "accept": true })), &bt).await.unwrap();
    handle(core.as_ref(), &command("c-3", ANSWER, json!({ "request_id": "pair-1", "accept": true, "pin": SECRET_PIN })), &bt).await.unwrap();
    pairing.await.unwrap();
    assert_eq!(*fake.got.lock().unwrap(), Some(Reply::Pin(SECRET_PIN.into())));
    let said = core.take();
    assert!(said.iter().any(|l| l == "ack Failed: invalid: a pin request is answered with a pin of 1 to 16 characters"), "{said:?}");
    assert!(said.iter().all(|l| !l.contains(SECRET_PIN)), "{said:?}");

    // Refused: BlueZ is told no, and the command that paired says why.
    let pairing = tokio::spawn({
        let (core, bt) = (core.clone(), bt.clone());
        async move { handle(core.as_ref(), &command("c-4", PAIR, json!({ "address": KEYBOARD })), &bt).await.unwrap() }
    });
    bt.on_ask(core.as_ref(), asked.recv().await.unwrap()).await.unwrap();
    handle(core.as_ref(), &command("c-5", ANSWER, json!({ "request_id": "pair-2", "accept": false })), &bt).await.unwrap();
    pairing.await.unwrap();
    let said = core.take();
    assert!(said.contains(&format!("ack Done: pair-2 rejected for {KEYBOARD}")), "{said:?}");
    assert!(said.contains(&"ack Failed: auth_failed: BlueZ: AuthenticationRejected".to_string()), "{said:?}");
}

#[tokio::test]
async fn bluez_cancelling_a_request_takes_it_out_of_the_status() {
    let (fake, _asked) = Fake::new();
    let core = Arc::new(Core::default());
    let bt = Bt::new(Ok(fake.clone()));
    bt.refresh(core.as_ref()).await.unwrap();
    let (tx, rx) = oneshot::channel();
    bt.on_ask(core.as_ref(), Ask::Request { address: KEYBOARD.into(), kind: Kind::Authorize, reply: Some(tx) }).await.unwrap();
    assert_eq!(status(&core, &bt).await["pairing"]["kind"], "authorize");
    bt.on_ask(core.as_ref(), Ask::Cancel).await.unwrap();
    assert_eq!(status(&core, &bt).await["pairing"], Value::Null);
    assert!(rx.await.is_err(), "the agent is answered with a rejection");
}

#[tokio::test]
async fn a_code_to_show_is_reported_and_stays_until_the_device_paired() {
    let (fake, _asked) = Fake::new();
    let core = Arc::new(Core::default());
    let bt = Bt::new(Ok(fake.clone()));
    bt.refresh(core.as_ref()).await.unwrap();
    bt.on_ask(core.as_ref(), Ask::Request { address: KEYBOARD.into(), kind: Kind::DisplayPasskey { passkey: 7, entered: 0 }, reply: None }).await.unwrap();
    assert_eq!(core.take()[0], format!("report {PAIRING_DISPLAY} 30: type the passkey shown on {KEYBOARD}"));
    let s = status(&core, &bt).await;
    assert_eq!((s["pairing"]["passkey"].as_str(), s["pairing"]["answers"].as_bool()), (Some("000007"), Some(false)));
    fake.devices.lock().unwrap()[1].paired = true;
    bt.refresh(core.as_ref()).await.unwrap();
    assert_eq!(status(&core, &bt).await["pairing"], Value::Null);
}

#[tokio::test]
async fn a_device_connecting_and_disconnecting_is_reported() {
    let (fake, _asked) = Fake::new();
    let core = Arc::new(Core::default());
    let bt = Bt::new(Ok(fake.clone()));
    bt.refresh(core.as_ref()).await.unwrap();
    assert!(core.take().is_empty(), "the first reading reports nothing");
    handle(core.as_ref(), &command("c-1", DISCONNECT, json!({ "address": HEADSET })), &bt).await.unwrap();
    bt.refresh(core.as_ref()).await.unwrap();
    assert_eq!(core.take(), vec![format!("ack Done: disconnected from {HEADSET}"), format!("report {DISCONNECTED} 10: Headset ({HEADSET}) disconnected")]);
    fake.devices.lock().unwrap()[0].connected = true;
    bt.refresh(core.as_ref()).await.unwrap();
    assert_eq!(core.take(), vec![format!("report {CONNECTED} 10: Headset ({HEADSET}) connected")]);
}

#[tokio::test]
async fn discovery_runs_while_the_scan_flows_and_shows_what_is_not_paired() {
    let (fake, _asked) = Fake::new();
    let core = Arc::new(Core::default());
    let bt = Bt::new(Ok(fake.clone()));
    bt.activated(core.as_ref(), SCAN).await.unwrap();
    assert!(*fake.discovering.lock().unwrap());
    let scan = json_of(&core.take()[0], 2);
    assert_eq!(scan["devices"].as_array().unwrap().len(), 1);
    assert_eq!(scan["devices"][0]["address"], KEYBOARD);
    bt.stopped(SCAN).await;
    assert!(!*fake.discovering.lock().unwrap());
}

#[tokio::test]
async fn an_address_is_checked_and_a_device_unknown_is_not_found() {
    let (fake, _asked) = Fake::new();
    let core = Arc::new(Core::default());
    let bt = Bt::new(Ok(fake.clone()));
    handle(core.as_ref(), &command("c-1", CONNECT, json!({ "address": "headset" })), &bt).await.unwrap();
    handle(core.as_ref(), &command("c-2", PAIR, json!({ "address": "00:00:00:00:00:00" })), &bt).await.unwrap();
    let said = core.take();
    assert!(said[0].starts_with("ack Failed: invalid: an address is six pairs"), "{said:?}");
    assert_eq!(said[1], "ack Failed: not_found: no device 00:00:00:00:00:00");
}

#[tokio::test]
async fn without_bluez_every_question_and_command_is_failed_with_the_reason() {
    let core = Core::default();
    let bt = Bt::new(Err(BtError::Unavailable("BlueZ is not on the system bus".into())));
    bt.refresh(&core).await.unwrap();
    handle(&core, &question(DEVICES), &bt).await.unwrap();
    handle(&core, &command("c-1", POWER, json!({ "on": true })), &bt).await.unwrap();
    let said = core.take();
    assert!(said[0].starts_with("fail unavailable: "), "{said:?}");
    assert!(said[1].starts_with("ack Failed: unavailable: "), "{said:?}");
}

#[tokio::test]
async fn a_device_states_its_services_by_the_names_a_person_knows() {
    let (fake, _asked) = Fake::new();
    let core = Core::default();
    let bt = Bt::new(Ok(fake.clone()));
    handle(&core, &question(DEVICES), &bt).await.unwrap();
    let answer = json_of(&core.take()[0], 1);
    let services = &answer["devices"][0]["services"];
    assert_eq!(services[0], json!({ "uuid": "0000110b-0000-1000-8000-00805f9b34fb", "name": "a2dp-sink" }));
    assert_eq!(services[1]["name"], Value::Null, "a vendor's own service has no name");
    assert_eq!(service_name("0000180F-0000-1000-8000-00805F9B34FB"), Some("battery"));
}

#[tokio::test]
async fn one_service_alone_is_connected_by_its_name_or_its_uuid() {
    let (fake, _asked) = Fake::new();
    let core = Core::default();
    let bt = Bt::new(Ok(fake.clone()));
    handle(&core, &command("c-1", CONNECT, json!({ "address": HEADSET, "profile": "a2dp-sink" })), &bt).await.unwrap();
    handle(&core, &command("c-2", DISCONNECT, json!({ "address": HEADSET, "profile": "0000111E-0000-1000-8000-00805F9B34FB" })), &bt).await.unwrap();
    handle(&core, &command("c-3", CONNECT, json!({ "address": HEADSET, "profile": "speakers" })), &bt).await.unwrap();
    let said = core.take();
    assert_eq!(said[0], format!("ack Done: connected to {HEADSET} for a2dp-sink"));
    assert_eq!(said[1], format!("ack Done: disconnected from {HEADSET} for hfp-hf"));
    assert!(said[2].starts_with("ack Failed: invalid: speakers is neither"), "{said:?}");
    assert_eq!(
        *fake.did.lock().unwrap(),
        vec![
            format!("connect {HEADSET} 0000110b-0000-1000-8000-00805f9b34fb"),
            format!("disconnect {HEADSET} 0000111e-0000-1000-8000-00805f9b34fb"),
        ]
    );
}

#[tokio::test]
async fn an_adapter_and_a_device_are_set_as_the_change_names_and_no_further() {
    let (fake, _asked) = Fake::new();
    let core = Core::default();
    let bt = Bt::new(Ok(fake.clone()));
    let set = |id: &str, t: &str, p: Value| command(id, t, p);
    handle(&core, &set("c-1", ADAPTER_SET, json!({ "alias": " desk ", "discoverable": true, "discoverable_timeout": 180 })), &bt).await.unwrap();
    handle(&core, &set("c-2", ADAPTER_SET, json!({ "discoverable_timeout": 90_000 })), &bt).await.unwrap();
    handle(&core, &set("c-3", ADAPTER_SET, json!({})), &bt).await.unwrap();
    handle(&core, &set("c-4", DEVICE_SET, json!({ "address": HEADSET, "alias": "", "blocked": true })), &bt).await.unwrap();
    handle(&core, &set("c-5", DEVICE_SET, json!({ "address": HEADSET, "alias": "a\u{7}b" })), &bt).await.unwrap();
    handle(&core, &set("c-6", PAIR_CANCEL, json!({ "address": KEYBOARD })), &bt).await.unwrap();
    let said = core.take();
    assert_eq!(said[0], "ack Done: hci0 set");
    assert!(said[1].starts_with("ack Failed: invalid: an adapter is discoverable for 86400 s at most"), "{said:?}");
    assert_eq!(said[2], "ack Failed: invalid: the change names nothing to set");
    assert_eq!(said[3], format!("ack Done: {HEADSET} set"));
    assert!(said[4].starts_with("ack Failed: invalid: an alias is 248 bytes at most"), "{said:?}");
    assert_eq!(said[5], format!("ack Done: pairing with {KEYBOARD} cancelled"));
    let did = fake.did.lock().unwrap().clone();
    assert_eq!(did[0], format!("adapter None {:?}", AdapterChange { alias: Some("desk".into()), discoverable: Some(true), discoverable_timeout: Some(180), pairable: None }));
    assert_eq!(did[1], format!("device {HEADSET} {:?}", DeviceChange { alias: Some(String::new()), trusted: None, blocked: Some(true) }));
    assert_eq!(did[2], format!("cancel {KEYBOARD}"));
    assert_eq!(did.len(), 3);
}

// Files, against an obexd that is not there either.

use bluetooth::obex::{Asked, Direction, ObexBackend, Offer, Transfer};
use std::path::{Path, PathBuf};

/// An obexd: what is sent is queued, and a test says how each transfer goes on.
#[derive(Default)]
struct FakeObex {
    transfers: Mutex<Vec<Transfer>>,
    sessions: Mutex<u32>,
    cancelled: Mutex<Vec<String>>,
}

impl FakeObex {
    fn set(&self, id: &str, status: &str, filename: Option<&Path>) {
        for t in self.transfers.lock().unwrap().iter_mut().filter(|t| t.id == id) {
            t.status = status.into();
            t.transferred = t.size.unwrap_or(0);
            if let Some(f) = filename {
                t.filename = Some(f.display().to_string());
            }
        }
    }
    fn incoming(&self, id: &str, name: &str) {
        self.transfers.lock().unwrap().push(Transfer {
            id: id.into(),
            direction: Direction::In,
            address: HEADSET.into(),
            name: name.into(),
            size: Some(5),
            transferred: 0,
            status: "queued".into(),
            filename: None,
        });
    }
}

#[async_trait]
impl ObexBackend for FakeObex {
    async fn send(&self, address: &str, files: &[String]) -> Result<Vec<String>, BtError> {
        let session = {
            let mut s = self.sessions.lock().unwrap();
            *s += 1;
            *s
        };
        let mut ids = vec![];
        for (n, f) in files.iter().enumerate() {
            let id = format!("client/session{session}/transfer{n}");
            self.transfers.lock().unwrap().push(Transfer {
                id: id.clone(),
                direction: Direction::Out,
                address: address.into(),
                name: f.rsplit('/').next().unwrap().into(),
                size: Some(5),
                transferred: 0,
                status: "queued".into(),
                filename: Some(f.clone()),
            });
            ids.push(id);
        }
        Ok(ids)
    }
    async fn cancel(&self, transfer: &str) -> Result<(), BtError> {
        if !self.transfers.lock().unwrap().iter().any(|t| t.id == transfer && !t.ended()) {
            return Err(BtError::NotFound(format!("no transfer {transfer} in flight")));
        }
        self.cancelled.lock().unwrap().push(transfer.into());
        self.set(transfer, "cancelled", None);
        Ok(())
    }
    async fn transfers(&self) -> Result<Vec<Transfer>, BtError> {
        Ok(self.transfers.lock().unwrap().clone())
    }
    fn subscribe(&self) -> broadcast::Receiver<()> {
        broadcast::channel(1).1
    }
}

/// A directory of its own for one test, empty.
fn scratch(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("yoke-bluetooth-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn with_files(name: &str) -> (Arc<Fake>, Arc<FakeObex>, Arc<Bt>, PathBuf) {
    let (fake, _asked) = Fake::new();
    let obex = Arc::new(FakeObex::default());
    let dir = scratch(name);
    let files = Files { obex: Ok(obex.clone()), obex_root: dir.clone(), receive_dir: dir.join("Downloads") };
    let bt = Bt::with_files(Ok(fake.clone()), files);
    (fake, obex, bt, dir)
}

fn offer(transfer: &str, name: &str) -> (Asked, oneshot::Receiver<String>) {
    let (tx, rx) = oneshot::channel();
    (Asked::Offer(Offer { transfer: transfer.into(), address: HEADSET.into(), name: name.into(), size: Some(5), reply: tx }), rx)
}

#[test]
fn a_name_offered_never_chooses_a_directory() {
    assert_eq!(safe_name("../../.ssh/authorized_keys"), "authorized_keys");
    assert_eq!(safe_name("C:\\Users\\me\\photo.jpg"), "photo.jpg");
    assert_eq!(safe_name("a\u{0}b\nc.txt"), "abc.txt");
    assert_eq!(safe_name(".."), "received");
    assert_eq!(safe_name(""), "received");
    assert!(safe_name(&"x".repeat(400)).len() <= 255);
}

#[tokio::test]
async fn files_are_sent_by_path_and_each_one_is_checked_first() {
    let (_fake, obex, bt, dir) = with_files("send");
    let core = Core::default();
    let file = dir.join("notes.txt");
    std::fs::write(&file, "hello").unwrap();
    let f = file.display().to_string();
    handle(&core, &command("c-1", SEND, json!({ "address": HEADSET, "files": ["notes.txt"] })), &bt).await.unwrap();
    handle(&core, &command("c-2", SEND, json!({ "address": HEADSET, "files": [dir.join("none").display().to_string()] })), &bt).await.unwrap();
    handle(&core, &command("c-3", SEND, json!({ "address": HEADSET, "files": [dir.display().to_string()] })), &bt).await.unwrap();
    handle(&core, &command("c-4", SEND, json!({ "address": HEADSET, "files": [] })), &bt).await.unwrap();
    handle(&core, &command("c-5", SEND, json!({ "address": HEADSET, "files": [f, f] })), &bt).await.unwrap();
    let said = core.take();
    assert_eq!(said[0], "ack Failed: invalid: notes.txt is not an absolute path");
    assert!(said[1].starts_with("ack Failed: invalid: ") && said[1].contains("none"), "{said:?}");
    assert!(said[2].ends_with("is not a regular file"), "{said:?}");
    assert_eq!(said[3], format!("ack Failed: invalid: bluetooth.send takes 1 to {FILES_MAX} files"));
    assert_eq!(said[4], format!("ack Done: sending 2 files to {HEADSET}: client/session1/transfer0, client/session1/transfer1"));
    assert_eq!(obex.transfers.lock().unwrap().len(), 2, "nothing was sent before every file was checked");
}

#[tokio::test]
async fn a_transfer_is_followed_on_the_stream_and_its_end_reported_once() {
    let (_fake, obex, bt, dir) = with_files("follow");
    let core = Core::default();
    let file = dir.join("notes.txt");
    std::fs::write(&file, "hello").unwrap();
    bt.refresh_files(&core).await.unwrap();
    bt.activated(&core, TRANSFERS).await.unwrap();
    assert_eq!(json_of(&core.take()[0], 2)["transfers"], json!([]));
    handle(&core, &command("c-1", SEND, json!({ "address": HEADSET, "files": [file.display().to_string()] })), &bt).await.unwrap();
    core.take();
    bt.refresh_files(&core).await.unwrap();
    let t = &json_of(&core.take()[0], 2)["transfers"][0];
    assert_eq!((t["direction"].as_str(), t["status"].as_str(), t["alias"].as_str()), (Some("out"), Some("queued"), Some("Headset")));
    assert_eq!(t["path"], file.display().to_string());

    obex.set("client/session1/transfer0", "complete", None);
    bt.refresh_files(&core).await.unwrap();
    bt.refresh_files(&core).await.unwrap();
    let said = core.take();
    assert_eq!(said[0], format!("report {TRANSFER_FINISHED} 10: notes.txt sent to Headset ({HEADSET})"));
    assert!(said[1].starts_with(&format!("emit {TRANSFERS} ")), "{said:?}");
    assert_eq!(said.len(), 2, "an end is reported once, and an unchanged list is not emitted again: {said:?}");
}

#[tokio::test]
async fn a_file_offered_asks_the_person_and_once_whole_lands_in_the_receiving_directory_over_nothing() {
    let (_fake, obex, bt, dir) = with_files("receive");
    let core = Core::default();
    bt.refresh(&core).await.unwrap();
    bt.refresh_files(&core).await.unwrap();
    obex.incoming("server/session1/transfer0", "photo.jpg");
    let (asked, reply) = offer("server/session1/transfer0", "photo.jpg");
    bt.on_offer(&core, asked).await.unwrap();
    assert_eq!(core.take()[0], format!("report {TRANSFER_REQUEST} 30: Headset ({HEADSET}) offers the file photo.jpg, 5 bytes (offer-1)"));
    let detail = core.details.lock().unwrap().pop().unwrap();
    assert_eq!((detail["request_id"].as_str(), detail["name"].as_str()), (Some("offer-1"), Some("photo.jpg")));
    let s = status(&core, &bt).await;
    assert_eq!((s["files"].as_bool(), s["offers"][0]["request_id"].as_str()), (Some(true), Some("offer-1")));

    handle(&core, &command("c-1", TRANSFER_ANSWER, json!({ "request_id": "offer-9", "accept": true })), &bt).await.unwrap();
    handle(&core, &command("c-2", TRANSFER_ANSWER, json!({ "request_id": "offer-1", "accept": true })), &bt).await.unwrap();
    let said = core.take();
    assert_eq!(said[0], "ack Failed: not_found: no file offered as offer-9 waits for an answer");
    assert_eq!(said[1], "ack Done: offer-1: photo.jpg accepted");
    let stored = reply.await.unwrap();
    assert!(stored.starts_with("yoke-") && stored.ends_with("-photo.jpg") && !stored.contains('/'), "{stored}");
    assert_eq!(status(&core, &bt).await["offers"], json!([]));

    // obexd wrote it in its own directory; a file of that name is already in the receiving one.
    let inbox = dir.join("Downloads");
    std::fs::create_dir_all(&inbox).unwrap();
    std::fs::write(inbox.join("photo.jpg"), "older").unwrap();
    let written = dir.join(&stored);
    std::fs::write(&written, "fresh").unwrap();
    obex.set("server/session1/transfer0", "complete", Some(&written));
    bt.refresh_files(&core).await.unwrap();
    let landed = inbox.join("photo (1).jpg");
    assert_eq!(core.take()[0], format!("report {TRANSFER_FINISHED} 10: photo.jpg received from Headset ({HEADSET}), in {}", landed.display()));
    assert_eq!(std::fs::read_to_string(&landed).unwrap(), "fresh");
    assert_eq!(std::fs::read_to_string(inbox.join("photo.jpg")).unwrap(), "older", "nothing is written over");
    assert!(!written.exists(), "the file left obexd's directory");
    handle(&core, &question(TRANSFERS), &bt).await.unwrap();
    assert_eq!(json_of(&core.take()[0], 1)["transfers"][0]["path"], landed.display().to_string());
}

#[tokio::test]
async fn a_file_refused_is_refused_to_obexd_and_obexd_giving_up_takes_every_offer_out() {
    let (_fake, _obex, bt, _dir) = with_files("refuse");
    let core = Core::default();
    bt.refresh(&core).await.unwrap();
    let (asked, reply) = offer("server/session1/transfer0", "a.txt");
    bt.on_offer(&core, asked).await.unwrap();
    handle(&core, &command("c-1", TRANSFER_ANSWER, json!({ "request_id": "offer-1", "accept": false })), &bt).await.unwrap();
    assert!(core.take().contains(&"ack Done: offer-1: a.txt refused".to_string()));
    assert!(reply.await.is_err(), "obexd is answered with a refusal");

    let (asked, reply) = offer("server/session2/transfer0", "b.txt");
    bt.on_offer(&core, asked).await.unwrap();
    bt.on_offer(&core, Asked::Cancel).await.unwrap();
    assert_eq!(status(&core, &bt).await["offers"], json!([]));
    assert!(reply.await.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_file_no_one_answers_is_refused() {
    let (_fake, _obex, bt, _dir) = with_files("wait");
    let core = Core::default();
    let (asked, reply) = offer("server/session1/transfer0", "a.txt");
    bt.on_offer(&core, asked).await.unwrap();
    tokio::time::sleep(OFFER_WAIT + Duration::from_secs(1)).await;
    assert!(reply.await.is_err());
    handle(&core, &command("c-1", TRANSFER_ANSWER, json!({ "request_id": "offer-1", "accept": true })), &bt).await.unwrap();
    assert_eq!(core.take().pop().unwrap(), "ack Failed: not_found: no file offered as offer-1 waits for an answer");
}

#[tokio::test]
async fn a_transfer_is_cancelled_by_its_id_and_ended_before_the_first_reading_is_not_reported() {
    let (_fake, obex, bt, _dir) = with_files("cancel");
    let core = Core::default();
    obex.incoming("server/session1/transfer0", "old.txt");
    obex.set("server/session1/transfer0", "complete", None);
    obex.incoming("server/session2/transfer0", "new.txt");
    bt.refresh_files(&core).await.unwrap();
    handle(&core, &command("c-1", TRANSFER_CANCEL, json!({ "transfer_id": "server/session2/transfer0" })), &bt).await.unwrap();
    handle(&core, &command("c-2", TRANSFER_CANCEL, json!({ "transfer_id": "server/session2/transfer0" })), &bt).await.unwrap();
    bt.refresh_files(&core).await.unwrap();
    let said = core.take();
    assert_eq!(said[0], "ack Done: server/session2/transfer0 cancelled");
    assert_eq!(said[1], "ack Failed: not_found: no transfer server/session2/transfer0 in flight");
    assert_eq!(said[2], format!("report {TRANSFER_FINISHED} 30: new.txt with Headset ({HEADSET}): cancelled"));
    assert_eq!(said.len(), 3, "old.txt ended before the Plugin looked: {said:?}");
}

#[tokio::test]
async fn without_obexd_files_fail_with_the_reason_and_the_status_says_so() {
    let (fake, _asked) = Fake::new();
    let core = Core::default();
    let bt = Bt::new(Ok(fake));
    bt.refresh(&core).await.unwrap();
    handle(&core, &command("c-1", SEND, json!({ "address": HEADSET, "files": ["/etc/hostname"] })), &bt).await.unwrap();
    handle(&core, &question(TRANSFERS), &bt).await.unwrap();
    let said = core.take();
    assert!(said[0].starts_with("ack Failed: unavailable: "), "{said:?}");
    assert!(said[1].starts_with("fail unavailable: "), "{said:?}");
    assert_eq!(status(&core, &bt).await["files"], false);
}

#[tokio::test]
async fn a_file_received_is_found_where_obexd_was_told_to_write_it_and_named_as_offered() {
    let (_fake, obex, bt, dir) = with_files("unstated");
    let core = Core::default();
    bt.refresh_files(&core).await.unwrap();
    // obexd states neither the name nor where it wrote a file it receives.
    obex.incoming("server/session1/transfer0", "");
    let (asked, reply) = offer("server/session1/transfer0", "IMG-1.jpg");
    bt.on_offer(&core, asked).await.unwrap();
    handle(&core, &question(TRANSFERS), &bt).await.unwrap();
    let said = core.take();
    assert_eq!(json_of(said.last().unwrap(), 1)["transfers"][0]["name"], "IMG-1.jpg", "{said:?}");
    handle(&core, &command("c-1", TRANSFER_ANSWER, json!({ "request_id": "offer-1", "accept": true })), &bt).await.unwrap();
    let stored = reply.await.unwrap();
    std::fs::write(dir.join(&stored), "jpeg").unwrap();
    obex.set("server/session1/transfer0", "complete", None);
    core.take();
    bt.refresh_files(&core).await.unwrap();
    let landed = dir.join("Downloads").join("IMG-1.jpg");
    assert_eq!(core.take()[0], format!("report {TRANSFER_FINISHED} 10: IMG-1.jpg received from Headset ({HEADSET}), in {}", landed.display()));
    assert_eq!(std::fs::read_to_string(landed).unwrap(), "jpeg");
}
