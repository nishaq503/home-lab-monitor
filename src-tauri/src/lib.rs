#![warn(missing_docs)]

//! The home-lab-monitor core, shared by the desktop app and the headless CLI.
//!
//! The monitor backend ports here module by module (issue #13): config,
//! store, collector, server, entry. Only [`config`] has landed so far
//! (ticket #15).

pub mod config;
