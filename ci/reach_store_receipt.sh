#!/usr/bin/env bash
# reach_store_receipt.sh -- the one parser of the ci/reach_store_fetch.sh receipt (CHAOS-15338).
#
#   ci/reach_store_receipt.sh RECEIPT
#
# RECEIPT is the stdout of a ci/reach_store_fetch.sh run that exited 0. It prints the store commit only when RECEIPT is
# exactly one line "reach-store <40 lowercase hex> <decimal run id>"; any other text (a missing run id, a second line, an
# extra field, another tag) prints nothing and exits 3, which every caller treats as a miss. Exit 2: usage error.
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "usage: reach_store_receipt.sh RECEIPT" >&2
  exit 2
fi
receipt_re='^reach-store ([0-9a-f]{40}) [1-9][0-9]*$'
if [[ "$1" =~ ${receipt_re} ]]; then
  printf '%s\n' "${BASH_REMATCH[1]}"
  exit 0
fi
echo "reach-store: a malformed receipt; the caller takes the miss" >&2
exit 3
