#![warn(missing_docs)]

//! The home-lab-monitor core, shared by the desktop app and the headless CLI.
//!
//! The monitor backend ports here module by module (issue #13): config,
//! store, collector, server, entry. Config, store, and collector have landed
//! (tickets #15, #16).

pub mod collector;
pub mod config;
pub mod store;
