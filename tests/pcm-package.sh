#!/bin/sh
set -eu
runtime=$1
dev=$2
runtime_name=librptadv-gateway-pcm1
dev_name=librptadv-gateway-pcm-dev
version=$(dpkg-parsechangelog -S Version)
arch=$(dpkg --print-architecture)
multiarch=$(dpkg-architecture -qDEB_HOST_MULTIARCH)
for package in "$runtime" "$dev"; do
    test "$(dpkg-deb -f "$package" Version)" = "$version"
    test "$(dpkg-deb -f "$package" Architecture)" = "$arch"
done
test "$(dpkg-deb -f "$runtime" Package)" = "$runtime_name"
test "$(dpkg-deb -f "$dev" Package)" = "$dev_name"
dpkg-deb -f "$dev" Depends | grep -Fq "$runtime_name (= $version)"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
dpkg-deb -x "$runtime" "$stage/runtime"
dpkg-deb -x "$dev" "$stage/dev"
test -f "$stage/dev/usr/include/rptadv_gateway_pcm_v1.h"
test "$(readlink "$stage/dev/usr/lib/$multiarch/librptadv_gateway_pcm.so")" = librptadv_gateway_pcm.so.1
test ! -e "$stage/runtime/usr/include"
lib="$stage/runtime/usr/lib/$multiarch/librptadv_gateway_pcm.so.1"
printf "packaged gateway PCM ELF: "; sha256sum "$lib"
readelf -n "$lib" | grep "Build ID:"
sh tests/pcm-sdk.sh "$lib" "$stage/dev/usr/include"
case " ${DEB_BUILD_OPTIONS:-} " in
    *' nocheck '*) ;;
    *)
        RPTADV_GATEWAY_PCM_DSO="$lib" cargo test --locked -p rptadv-gateway-pcm \
            sdk::tests::loads_provider_and_exchanges_pcm_with_linked_worker -- --ignored --exact
        RPTADV_GATEWAY_PCM_DSO="$lib" RPTADV_GATEWAY_PCM_INCLUDE="$stage/dev/usr/include" \
            cargo test --locked -p rptadv-gateway-pcm-sdk \
            common_provider_acceptance::exact_common_provider_lease_and_bidirectional_pcm_survive_owner_split_without_fallback \
            -- --exact --nocapture
        RPTADV_GATEWAY_PCM_DSO="$lib" RPTADV_GATEWAY_PCM_INCLUDE="$stage/dev/usr/include" \
        RPTADV_GATEWAY_PCM_LEGACY_DSO="${RPTADV_GATEWAY_PCM_PACKAGE_LEGACY_DSO:-}" \
            cargo test --locked -p rptadv-gateway-pcm-sdk --test route_negative \
            timed_native_slots_keep_pcm_and_original_receive_clock_together \
            -- --exact --nocapture ;;
esac
