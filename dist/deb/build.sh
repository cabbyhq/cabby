#!/bin/sh
# Run in the pinned Debian builder, with the package on stdout.
set -eu
version=$1
arch=$2
case "${CABBY_DEB_EMAIL:-}" in
  cabby@example.invalid) ;;
  *@cabbyhq.com)
    printf '%s\n' "$CABBY_DEB_EMAIL" | grep -Eq '^[a-zA-Z0-9._+-]+@cabbyhq\.com$' || {
      echo "invalid CABBY_DEB_EMAIL" >&2
      exit 1
    }
    [ "$(printf '%s\n' "$CABBY_DEB_EMAIL" | wc -l)" -eq 1 ] || {
      echo "invalid CABBY_DEB_EMAIL" >&2
      exit 1
    }
    ;;
  *)
    echo "CABBY_DEB_EMAIL must be a cabbyhq.com address or cabby@example.invalid" >&2
    exit 1
    ;;
esac
pkg=/tmp/cabby
install -d "$pkg/DEBIAN"
install -m 0755 /deb/postinst /deb/prerm /deb/postrm "$pkg/DEBIAN/"
install -Dm 0755 /bin-dist/cabby /bin-dist/cabby-healthcheck -t "$pkg/usr/bin"
install -Dm 0644 /deb/cabby.service "$pkg/lib/systemd/system/cabby.service"
install -d -m 0750 "$pkg/etc/cabby"
install -m 0600 /deb/cabby.toml "$pkg/etc/cabby/"
install -Dm 0644 /notices/LICENSE "$pkg/usr/share/doc/cabby/copyright"
install -m 0644 /notices/THIRD_PARTY_LICENSES.md "$pkg/usr/share/doc/cabby/"
echo /etc/cabby/cabby.toml >"$pkg/DEBIAN/conffiles"
cat >"$pkg/DEBIAN/control" <<CONTROL
Package: cabby
Version: $version
Architecture: $arch
Section: net
Priority: optional
Maintainer: Cabby <$CABBY_DEB_EMAIL>
Depends: libc6 (>= 2.28)
Recommends: systemd (>= 252)
Homepage: https://cabbyhq.com
Description: Real-time WebSocket server compatible with AnyCable clients
 Cabby is a real-time server for Action Cable, Pusher, Server-Sent Events and
 Durable Streams, with optional SQLite, Redis, PostgreSQL and NATS brokers.
CONTROL
# Normalize even files older than the commit. dpkg-deb also uses the epoch
# for the ar headers and the control and data archives.
find "$pkg" -exec touch -d "@$SOURCE_DATE_EPOCH" {} +
dpkg-deb --root-owner-group -Zgzip --build "$pkg" /tmp/cabby.deb >&2
cat /tmp/cabby.deb
