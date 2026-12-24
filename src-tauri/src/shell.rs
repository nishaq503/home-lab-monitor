//! Owner/attach startup decision for the desktop shell (ticket #18,
//! spec #13 "Serving and residency").
//!
//! The configured dashboard port doubles as the instance lock: the
//! desktop shell probes it before starting any backend. A running
//! headless CLI (or any other listener) holding the port wins — the
//! shell attaches instead of colliding; a free port means the shell
//! owns the backend for this machine.

use std::io::ErrorKind;
use std::net::TcpListener;

/// Which backend the desktop shell starts: [`InstanceMode::Owner`]
/// binds and serves in-process; [`InstanceMode::Attach`] skips server
/// and poller and points the window at the running instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceMode {
    /// Port is free: this process binds, serves, and polls.
    Owner,
    /// Port is held by a running monitor: attach its URL, start nothing.
    Attach,
}

/// Probe the configured dashboard port: bind succeeds → [`InstanceMode::Owner`],
/// address in use → [`InstanceMode::Attach`]. The probe listener is dropped
/// before the caller binds for real; the race window is microseconds on a
/// single-user machine, and a stolen port in between fails the owner bind
/// loudly (same contract as [`crate::server::Server::bind`]).
///
/// # Errors
/// Propagates bind failures that are not address-in-use — e.g. an
/// unparseable host — so startup fails loudly instead of misrouting.
pub fn probe(host: &str, port: u16) -> Result<InstanceMode, std::io::Error> {
    match TcpListener::bind((host, port)) {
        Ok(listener) => {
            drop(listener);
            Ok(InstanceMode::Owner)
        }
        Err(e) if e.kind() == ErrorKind::AddrInUse => Ok(InstanceMode::Attach),
        Err(e) => Err(e),
    }
}

/// URL the dashboard window loads. Wildcard bind addresses become
/// loopback — the window is always on this machine — and IPv6 literals
/// get brackets; real hosts pass through unchanged.
pub fn window_url(host: &str, port: u16) -> String {
    let authority = match host {
        "0.0.0.0" => "127.0.0.1".to_string(),
        "::" => "[::1]".to_string(),
        h if h.contains(':') => format!("[{h}]"),
        h => h.to_string(),
    };
    format!("http://{authority}:{port}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn probe_reports_attach_when_port_is_held() {
        let holder = TcpListener::bind("127.0.0.1:0").expect("hold a port");
        let port = holder.local_addr().expect("holder addr").port();
        assert_eq!(
            probe("127.0.0.1", port).expect("probe"),
            InstanceMode::Attach
        );
    }

    #[test]
    fn probe_reports_owner_when_port_is_free() {
        // Ephemeral-port race: any socket creation on the machine can
        // take the port in the window between the drop and the probe —
        // retry over fresh ephemeral ports (bounded) instead of
        // flaking (#57 review).
        for _ in 0..5 {
            let holder = TcpListener::bind("127.0.0.1:0").expect("hold a port");
            let port = holder.local_addr().expect("holder addr").port();
            drop(holder);
            if probe("127.0.0.1", port).expect("probe") == InstanceMode::Owner {
                return;
            }
        }
        panic!("the ephemeral port was stolen five runs in a row");
    }

    #[test]
    fn window_url_maps_wildcard_hosts_to_loopback() {
        assert_eq!(window_url("0.0.0.0", 8090), "http://127.0.0.1:8090");
        assert_eq!(window_url("::", 8090), "http://[::1]:8090");
    }

    #[test]
    fn window_url_passes_real_hosts_through() {
        assert_eq!(window_url("127.0.0.1", 8090), "http://127.0.0.1:8090");
        assert_eq!(window_url("localhost", 8090), "http://localhost:8090");
        assert_eq!(window_url("::1", 8090), "http://[::1]:8090");
        assert_eq!(window_url("192.168.1.5", 8090), "http://192.168.1.5:8090");
    }
}
