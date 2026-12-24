use std::io;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const ETXTBSY: i32 = 26;
const ATTEMPTS: usize = 3;
const BACKOFF: Duration = Duration::from_millis(1);

pub(crate) fn spawn_with_etxtbsy_retry(program: &Path, args: &[&str]) -> io::Result<Child> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match Command::new(program).args(args).spawn() {
            Err(e) if e.raw_os_error() == Some(ETXTBSY) && attempt < ATTEMPTS => {
                std::thread::sleep(BACKOFF);
            }
            outcome => return outcome,
        }
    }
}

pub(crate) fn warm_script(script: &Path) {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match Command::new(script)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            Ok(mut child) => {
                let _ = child.wait();
                return;
            }
            Err(e) if e.raw_os_error() == Some(ETXTBSY) && attempt < ATTEMPTS => {
                std::thread::sleep(BACKOFF);
            }
            Err(e) => panic!("warm exec of {}: {e}", script.display()),
        }
    }
}
