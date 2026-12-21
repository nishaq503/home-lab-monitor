Unsigned builds, published on GitHub Releases only. The first launch of the
app triggers an OS security dialog on every platform — the steps below are
expected, not a sign of a broken download.

### Windows (x64)

Run the NSIS installer. It installs per-user — no admin rights needed. When
SmartScreen blocks the first launch: **More info** → **Run anyway**.

### macOS (Apple Silicon, arm64)

Open the `.dmg` and drag the app to Applications. On macOS 15+ the first
launch is blocked: **System Settings → Privacy & Security → Open Anyway**.

### Linux

Install the `.deb` (apt) or `.rpm` (dnf): the packages declare the WebKitGTK
dependencies, so apt/dnf pull the right runtime libraries. The bare
`.tar.gz` (x86_64) runs the binary without a package manager.

### Verify downloads

Every release attaches a `SHA256SUMS.txt` covering all artifacts:

```sh
sha256sum -c SHA256SUMS.txt
```
