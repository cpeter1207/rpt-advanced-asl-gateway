#!/bin/sh
# A package may supply the worker and its inactive units only.
set -eu
root=$1
name=rpt-advanced-asl-gateway
multiarch=$(dpkg-architecture -qDEB_HOST_MULTIARCH)
unit=$root/usr/lib/systemd/system/$name
for role in gateway dial register; do
    service=$root/usr/lib/systemd/system/rpt-advanced-asl-$role@.service
    grep -Fx 'Type=notify' "$service"
    grep -Fx 'NotifyAccess=main' "$service"
    grep -Fx 'TimeoutStartSec=75s' "$service"
    grep -Fx 'WatchdogSec=20s' "$service"
    grep -Fx 'TimeoutAbortSec=2s' "$service"
    grep -Fx 'TimeoutStopSec=3s' "$service"
done
test -x "$root/usr/libexec/$name"
test -f "$unit.socket"
test -f "$unit@.service"
grep -Fx "ExecStart=/usr/libexec/$name rpt-advanced /usr/lib/$multiarch/rpt_advanced" "$unit@.service"
grep -Fx 'StandardInput=socket' "$unit@.service"
grep -Fx 'DynamicUser=yes' "$unit@.service"
grep -Fx 'Accept=yes' "$unit.socket"
grep -Fx 'SocketUser=rpt-advanced' "$unit.socket"
grep -Fx 'SocketMode=0600' "$unit.socket"
grep -Fx 'MaxConnections=1' "$unit.socket"
if grep -Eq '^\[Install\]|^(Wants|Requires|PartOf|Conflicts|BindsTo)=' "$unit"*; then exit 1; fi
for capability in dial register; do
    worker=$root/usr/lib/systemd/system/rpt-advanced-asl-$capability
    test -f "$worker.socket"
    test -f "$worker@.service"
    grep -Fx "ListenStream=/run/rpt-advanced-asl-$capability.sock" "$worker.socket"
    grep -Fx 'Accept=yes' "$worker.socket"
    grep -Fx 'SocketUser=rpt-advanced' "$worker.socket"
    grep -Fx 'SocketMode=0600' "$worker.socket"
    grep -Fx 'MaxConnections=16' "$worker.socket"
    grep -Fx "ExecStart=/usr/libexec/$name rpt-advanced /usr/lib/$multiarch/rpt_advanced --$capability-only" "$worker@.service"
    grep -Fx 'DynamicUser=yes' "$worker@.service"
    grep -Fx 'CapabilityBoundingSet=' "$worker@.service"
    grep -Fx 'NoNewPrivileges=yes' "$worker@.service"
    grep -Fx 'PrivateDevices=yes' "$worker@.service"
    grep -Fx 'StandardInput=socket' "$worker@.service"
    if grep -Eq '^\[Install\]|^(Wants|Requires|PartOf|Conflicts|BindsTo)=' "$worker"*; then exit 1; fi
done
test ! -e "$root/etc"
test -z "$(find "$root" -name '*.so' -o -name '*.so.[0-9]*' -o -name rpt-advanced.service)"
if "$root/usr/libexec/$name" </dev/null; then exit 1; fi
