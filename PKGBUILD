# shellcheck shell=bash
# shellcheck disable=SC2034,SC2154
# Build from this checkout with `makepkg -si` (issue #21).
# pkgver is single-sourced from the Cargo manifest, like the release tags.
pkgname=home-lab-monitor
pkgver=$(grep -m1 '^version' "$startdir/src-tauri/Cargo.toml" | cut -d'"' -f2)
pkgrel=1
pkgdesc="Resident tray monitor for Basalt home-lab LLM servers"
arch=(x86_64 aarch64)
url="https://github.com/nishaq503/home-lab-monitor"
license=(MIT)
depends=(gcc-libs glibc webkit2gtk-4.1 libayatana-appindicator hicolor-icon-theme)
makedepends=(cargo pkgconf)
# makepkg's lto option injects -flto into CFLAGS/LDFLAGS; aws-lc-sys's
# bundled AWS-LC C crypto then fails to link (undefined aws_lc_* symbols,
# same signature as the ring issue). Per the Rust package guidelines:
# disable lto for cross-language C crates — the binary keeps Rust's own LTO.
options=(!lto)
# The checkout is the source: nothing to download, build() runs against
# $startdir (the directory holding this PKGBUILD).
source=()

prepare() {
	export RUSTUP_TOOLCHAIN=stable
	cd "$startdir/src-tauri" || exit 1
	cargo fetch --locked --target "$(rustc -vV | sed -n 's/^host: //p')"
}

build() {
	export RUSTUP_TOOLCHAIN=stable
	export CARGO_TARGET_DIR=target
	cd "$startdir/src-tauri" || exit 1
	cargo build --release --locked
}

package() {
	install -Dm755 "$startdir/src-tauri/target/release/$pkgname" \
		"$pkgdir/usr/bin/$pkgname"
	local size
	for size in 16 24 32 48 64 128 256 512; do
		install -Dm644 "$startdir/packaging/icons/${size}x${size}.png" \
			"$pkgdir/usr/share/icons/hicolor/${size}x${size}/apps/$pkgname.png"
	done
	install -Dm644 "$startdir/packaging/icons/icon.svg" \
		"$pkgdir/usr/share/icons/hicolor/scalable/apps/$pkgname.svg"
	install -Dm644 "$startdir/LICENSE" \
		"$pkgdir/usr/share/licenses/$pkgname/LICENSE"
	install -dm755 "$pkgdir/usr/share/applications"
	cat >"$pkgdir/usr/share/applications/$pkgname.desktop" <<EOF
[Desktop Entry]
Type=Application
Name=$pkgname
Comment=$pkgdesc
Exec=/usr/bin/$pkgname
Icon=$pkgname
Terminal=false
Categories=System;
EOF
}
