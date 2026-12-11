#!/usr/bin/env bash
set -euo pipefail

VERSION="1.26.12"
ARCHIVE="go${VERSION}.linux-amd64.tar.gz"
SHA256="625e6b3f7170876645a980a9c5813c1bba8b3182ba2d06f002b8dcbb599b9f1f"
PREFIX="/usr/local/go${VERSION}"

if [[ "$(id -u)" -ne 0 ]]; then
  echo "run as root" >&2
  exit 1
fi

tmp="$(mktemp -d /tmp/go-install.XXXXXX)"
trap 'find "$tmp" -depth -delete' EXIT

curl -fL --retry 3 --connect-timeout 15 \
  "https://go.dev/dl/${ARCHIVE}" \
  -o "$tmp/$ARCHIVE"
printf '%s  %s\n' "$SHA256" "$tmp/$ARCHIVE" | sha256sum -c -

install -d -m 0755 "$PREFIX"
tar -C "$PREFIX" --strip-components=1 -xzf "$tmp/$ARCHIVE"
ln -sfn "$PREFIX/bin/go" /usr/local/bin/go
ln -sfn "$PREFIX/bin/gofmt" /usr/local/bin/gofmt
printf 'export PATH=%s/bin:$PATH\n' "$PREFIX" >/etc/profile.d/go1.26.sh
chmod 0644 /etc/profile.d/go1.26.sh
/usr/local/bin/go version
