use std::io::ErrorKind;
use std::net::TcpListener;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceMode {
    Owner,

    Attach,
}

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
