#!/bin/sh
set -eu

library=$1
if ! test -r "$library"; then
    printf 'Missing gateway PCM shared library: %s\n' "$library" >&2
    exit 1
fi

readelf --dynamic "$library" | grep -F 'Library soname: [librptadv_gateway_pcm.so.1]'
readelf --dyn-syms --wide "$library" | awk '
$4 == "FUNC" && $5 == "GLOBAL" && $7 != "UND" && $8 == "rptadv_gateway_pcm_v1" {found=1}
END {exit !found}'

# Compile the exact public header, including the staged development package's copy.
include=${2:-rust/gateway-pcm/include}
"${CC:-cc}" -std=c11 -Wall -Wextra -Werror -x c -fsyntax-only \
    "$include/rptadv_gateway_pcm_v1.h"
