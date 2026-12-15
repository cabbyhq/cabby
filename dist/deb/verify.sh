#!/bin/bash
# Run in a fresh debian:12 container of the package's architecture.
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq --error-on=any
apt-get install -y -qq --no-install-recommends systemd >/dev/null
dpkg -i /cabby.deb
unit=/lib/systemd/system/cabby.service
config=/etc/cabby/cabby.toml
check_mode() {
  local got
  got=$(stat -c '%a %u:%g' "$1")
  [ "$got" = "$2 0:0" ] || { echo "$1: unexpected mode or ownership: $got" >&2; exit 1; }
}
check_mode /usr/bin/cabby 755
check_mode /usr/bin/cabby-healthcheck 755
check_mode "$unit" 644
check_mode /etc/cabby 750
check_mode "$config" 600
dpkg-query -W -f='${Conffiles}\n' cabby | grep -F " $config "
systemd-analyze verify --recursive-errors=yes "$unit"
for setting in DynamicUser=yes StateDirectory=cabby StateDirectoryMode=0700 \
  UMask=0077 RestartSec=2s TimeoutStopSec=45s NoNewPrivileges=yes \
  ProtectSystem=strict ProtectHome=yes PrivateTmp=yes PrivateDevices=yes \
  ProtectKernelTunables=yes ProtectKernelModules=yes ProtectKernelLogs=yes \
  ProtectControlGroups=yes ProtectClock=yes ProtectHostname=yes \
  RestrictNamespaces=yes RestrictRealtime=yes RestrictSUIDSGID=yes \
  LockPersonality=yes MemoryDenyWriteExecute=yes SystemCallArchitectures=native \
  CapabilityBoundingSet= AmbientCapabilities=; do
  grep -Fxq "$setting" "$unit" || { echo "missing $setting" >&2; exit 1; }
done
grep -Fxq 'RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX' "$unit" || {
  echo "missing RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX" >&2
  exit 1
}
[ "$(cabby --version)" = "$1" ]

# Docker has no systemd as PID 1. Reproduce StateDirectory and LoadCredential
# for an unprivileged uid, substituting systemd's credential directory in ExecStart.
grep -Fx "LoadCredential=cabby.toml:$config" "$unit"
credentials=/run/credentials/cabby.service
install -d -o 61184 -g 61184 -m 0700 /var/lib/cabby "$credentials"
install -o 61184 -g 61184 -m 0400 "$config" "$credentials/cabby.toml"
read -r -a command <<<"$(sed -n 's/^ExecStart=//p' "$unit")"
setpriv --reuid=61184 --regid=61184 --clear-groups --no-new-privs \
  "${command[@]//%d/$credentials}" &
pid=$!
for _ in {1..30}; do
  kill -0 "$pid"
  cabby-healthcheck 2>/dev/null && break
  sleep 1
done
cabby-healthcheck
test -s /var/lib/cabby/cabby.db
[ "$(stat -c '%a' /var/lib/cabby/cabby.db)" = 600 ]
kill -TERM "$pid"
wait "$pid"
echo "cabby-healthcheck passed; server stopped"

echo '# retain on remove' >>"$config"
dpkg -r cabby
for file in /usr/bin/cabby /usr/bin/cabby-healthcheck "$unit" /usr/share/doc/cabby; do
  test ! -e "$file"
done
grep -Fx '# retain on remove' "$config"
check_mode "$config" 600
dpkg -P cabby
test ! -e /etc/cabby
if dpkg-query -W cabby 2>/dev/null; then exit 1; fi
# State belongs to the operator, including after a purge.
test -s /var/lib/cabby/cabby.db
