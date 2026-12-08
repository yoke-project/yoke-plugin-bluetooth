//! bluetooth: the host's Bluetooth, through BlueZ, as a Yoke Plugin unit.
//!
//!   bluetooth [--default-agent] [--receive-dir <dir>]
//!
//! With `--default-agent` the Plugin's agent is the host's default, and is asked about every pairing,
//! a remote device's included: for a host with no desktop of its own. Without it, it is asked only about
//! the pairings the Plugin starts, and a desktop's own agent keeps the rest.
//!
//! Files received land in `--receive-dir`, by default the session's download directory.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bluetooth::backend::{BluetoothBackend, Bluez};
use bluetooth::obex::{ObexBackend, Obexd};
use bluetooth::plugin::{declaration, downloads, handle, obex_root, Bt, Files};
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use yoke_sdk::plugin::{start, Event};

/// A discovery changes a device's signal strength many times a second; the Plugin reads again at most
/// this often.
const SETTLE: Duration = Duration::from_millis(700);
/// A transfer states its progress many times a second; the Plugin reads it again at most this often.
const MOVED: Duration = Duration::from_millis(400);

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("--manifest") {
        print!("{}", declaration().manifest());
        return;
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    let default_agent = args.iter().any(|a| a == "--default-agent");
    let receive_dir = args
        .iter()
        .position(|a| a == "--receive-dir")
        .and_then(|i| args.get(i + 1))
        .map(PathBuf::from)
        .unwrap_or_else(downloads);
    let unit = match start(&declaration()).await {
        Ok(unit) => Arc::new(unit),
        Err(err) => {
            eprintln!("bluetooth: {err}");
            std::process::exit(1);
        }
    };
    let found = Bluez::connect(default_agent).await;
    let (backend, mut asked) = match found {
        Ok((b, asked)) => (Ok(b as Arc<dyn BluetoothBackend>), Some(asked)),
        Err(e) => (Err(e), None),
    };
    let (obex, mut offered) = match Obexd::connect().await {
        Ok((o, offered)) => (Ok(o as Arc<dyn ObexBackend>), Some(offered)),
        Err(e) => (Err(e), None),
    };
    let (grade, line) = match (&backend, &obex) {
        (Ok(_), Ok(_)) => (
            0,
            format!(
                "BlueZ connected, the agent registered{}; files through obexd, received in {}",
                if default_agent { " as the default" } else { "" },
                receive_dir.display()
            ),
        ),
        // The rest works: only files are missing.
        (Ok(_), Err(e)) => (
            30,
            format!("BlueZ connected, the agent registered{}; no files: {e}", if default_agent { " as the default" } else { "" }),
        ),
        (Err(e), _) => (50, format!("no BlueZ: {e}")),
    };
    if let Err(err) = unit.health(grade, &line).await {
        eprintln!("bluetooth: {err}");
    }
    let mut said = backend.as_ref().ok().map(|b| b.subscribe());
    let mut moved = obex.as_ref().ok().map(|o| o.subscribe());
    let bt = Bt::with_files(backend, Files { obex, obex_root: obex_root(), receive_dir });
    if let Err(err) = bt.refresh(unit.as_ref()).await {
        eprintln!("bluetooth: {err}");
    }
    if let Err(err) = bt.refresh_files(unit.as_ref()).await {
        eprintln!("bluetooth: {err}");
    }
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("bluetooth listens for SIGTERM");
    loop {
        tokio::select! {
            event = unit.next() => match event {
                None | Some(Event::Ended(_)) => break,
                Some(Event::Activated(a)) => {
                    if let Err(err) = bt.activated(unit.as_ref(), &a.stream).await {
                        eprintln!("bluetooth: {err}");
                    }
                }
                Some(Event::Stopped { stream }) => bt.stopped(&stream).await,
                // Each on its own task: a pairing waits for a person, and the answer is another command.
                Some(event) => {
                    let (unit, bt) = (unit.clone(), bt.clone());
                    tokio::spawn(async move {
                        if let Err(err) = handle(unit.as_ref(), &event, &bt).await {
                            eprintln!("bluetooth: {err}");
                        }
                    });
                }
            },
            ask = async { match asked.as_mut() { Some(rx) => rx.recv().await, None => std::future::pending().await } } => match ask {
                Some(ask) => {
                    if let Err(err) = bt.on_ask(unit.as_ref(), ask).await {
                        eprintln!("bluetooth: {err}");
                    }
                }
                None => asked = None,
            },
            ev = async { match said.as_mut() { Some(rx) => rx.recv().await, None => std::future::pending().await } } => match ev {
                Ok(()) | Err(RecvError::Lagged(_)) => {
                    tokio::time::sleep(SETTLE).await;
                    if let Some(rx) = said.as_mut() {
                        while !matches!(rx.try_recv(), Err(TryRecvError::Empty | TryRecvError::Closed)) {}
                    }
                    if let Err(err) = bt.refresh(unit.as_ref()).await {
                        eprintln!("bluetooth: {err}");
                    }
                }
                Err(RecvError::Closed) => {
                    said = None;
                    let _ = unit.health(50, "BlueZ went away").await;
                }
            },
            offer = async { match offered.as_mut() { Some(rx) => rx.recv().await, None => std::future::pending().await } } => match offer {
                Some(offer) => {
                    if let Err(err) = bt.on_offer(unit.as_ref(), offer).await {
                        eprintln!("bluetooth: {err}");
                    }
                }
                None => offered = None,
            },
            ev = async { match moved.as_mut() { Some(rx) => rx.recv().await, None => std::future::pending().await } } => match ev {
                Ok(()) | Err(RecvError::Lagged(_)) => {
                    tokio::time::sleep(MOVED).await;
                    if let Some(rx) = moved.as_mut() {
                        while !matches!(rx.try_recv(), Err(TryRecvError::Empty | TryRecvError::Closed)) {}
                    }
                    if let Err(err) = bt.refresh_files(unit.as_ref()).await {
                        eprintln!("bluetooth: {err}");
                    }
                    // An offer refused or ended leaves the status.
                    if let Err(err) = bt.refresh(unit.as_ref()).await {
                        eprintln!("bluetooth: {err}");
                    }
                }
                Err(RecvError::Closed) => moved = None,
            },
            _ = term.recv() => {
                let _ = unit.close().await;
                while let Some(event) = unit.next().await {
                    if matches!(event, Event::Ended(_)) {
                        break;
                    }
                }
                break;
            }
        }
    }
    // A discovery this unit started does not outlive it.
    if bt.scanning() {
        bt.stopped(bluetooth::plugin::SCAN).await;
    }
}
