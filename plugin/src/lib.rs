//! The host's Bluetooth as a Yoke Plugin, through BlueZ.
//!
//! `backend` talks to BlueZ and serves its pairing agent, `obex` talks to its `obexd` and serves the agent
//! asked about files; neither knows anything of Yoke. `plugin` is the Plugin around them.

pub mod backend;
pub mod obex;
pub mod plugin;
