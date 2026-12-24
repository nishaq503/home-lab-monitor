//! Test-only helpers shared across modules — the parallel-load flake
//! family from the #57 review (write-then-exec fixtures on a loaded
//! machine). Compiled only under `cargo test`.

use std::io;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// Linux `ETXTBSY` ("Text file busy"): exec of a just-written script
/// can transiently fail while the kernel still holds the inode from
/// the write.
const ETXTBSY: i32 = 26;
const ATTEMPTS: usize = 3;
const BACKOFF: Duration = Duration::from_millis(1);

/// Spawn `program` with `args`, retrying the ETXTBSY class with a
/// short backoff.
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

/// Warm a just-written script: exec it once with null stdio — the
/// script's own I/O is irrelevant, the execve is the point — and reap,
/// retrying the ETXTBSY class, so the real exec (which rides production
/// code) lands after the busy window.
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
