#!/bin/sh
set -eu
name=rpt-advanced-asl-gateway
package=$1
test "$(dpkg-deb -f "$package" Package)" = "$name"
test "$(dpkg-deb -f "$package" Version)" = "$(dpkg-parsechangelog -S Version)"
test "$(dpkg-deb -f "$package" Architecture)" = "$(dpkg --print-architecture)"
deps=$(dpkg-deb -f "$package" Depends)
for dependency in \
    'librptadv-jitter-adapter1 (>= 0.1.0~alpha30-1)' \
    'librptadv-iax2-client2 (>= 0.1.0~alpha17)' \
    'librptadv-codec-g7111 (>= 0.1.0~alpha2)' \
    'librptadv-codec-pcm1 (>= 0.1.0~alpha2)' \
    'librptadv-codec-gsm1 (>= 0.1.0~alpha2)' \
    'librptadv-codec-speex1 (>= 0.1.0~alpha2)' \
    'librptadv-codec-opus1 (>= 0.1.0~alpha2)' \
    'librptadv-codec-ffmpeg1 (>= 0.1.0~alpha2)' \
    'librptadv-codec-bcg7291 (>= 0.1.0~alpha2)' \
    'librptadv-codec-ilbc1 (>= 0.1.0~alpha2)' \
    'librptadv-codec-spandsp1 (>= 0.1.0~alpha2)' \
    'librptadv-codec-dialogic1 (>= 0.1.0~alpha2)'; do
    printf '%s\n' "$deps" | grep -Fq "$dependency"
done
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
dpkg-deb -x "$package" "$stage"
sh tests/installed.sh "$stage"
printf "packaged gateway worker ELF: "; sha256sum "$stage/usr/libexec/$name"
readelf -n "$stage/usr/libexec/$name" | grep "Build ID:"
case " ${DEB_BUILD_OPTIONS:-} " in
    *' nocheck '*) ;;
    *) ASL_WORKER_UNDER_TEST="$stage/usr/libexec/$name" cargo test --locked --test worker -- --test-threads=1 ;;
esac
