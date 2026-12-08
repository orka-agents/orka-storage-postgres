#!/usr/bin/env bash
# Fails when a pull request changes, deletes or renames a schema file that its
# base already has, or changes or removes an entry of releasedSchemaFiles in
# internal/pgstore/migrate_test.go. Datasets record the digest of every
# migration applied to them, so a released file never changes: a change is a
# new file with the next number.
#
# Usage: .github/scripts/check-released-schema.sh <base ref>, in a clone that has
# the base ref (fetch-depth: 0).
set -euo pipefail

base_ref="${1:?usage: check-released-schema.sh <base ref>}"
schema_dir=internal/pgstore/schema
test_file=internal/pgstore/migrate_test.go

base="$(git merge-base "${base_ref}" HEAD)"
failed=0

changed="$(git diff --name-status --no-renames "${base}" HEAD -- "${schema_dir}/*.sql" | grep -v '^A' || true)"
if [ -n "${changed}" ]; then
  echo "error: schema files that ${base_ref} already has were changed, deleted or renamed (D is a deletion or the old name of a rename, M a change):"
  echo "${changed}"
  failed=1
fi

entries() {
  sed -nE 's/^[[:space:]]*"([0-9]{4}_[A-Za-z0-9_]+\.sql)":[[:space:]]*"([0-9a-f]{64})",$/\1 \2/p' | sort
}
if git cat-file -e "${base}:${test_file}" 2>/dev/null; then
  released="$(git show "${base}:${test_file}" | entries)"
  declared="$(git show "${base}:${test_file}" | grep -cE '^[[:space:]]*"[0-9]{4}_[^"]*\.sql":' || true)"
  parsed="$(printf '%s\n' "${released}" | grep -c . || true)"
  if [ "${parsed}" = 0 ] || [ "${parsed}" != "${declared}" ]; then
    echo "error: ${test_file} at ${base_ref} declares ${declared} releasedSchemaFiles entries but this script can read ${parsed}; update the script with the new layout"
    exit 1
  fi
  lost="$(comm -23 <(printf '%s\n' "${released}") <(entries <"${test_file}"))"
  if [ -n "${lost}" ]; then
    echo "error: entries of releasedSchemaFiles in ${test_file} that ${base_ref} has were changed or removed:"
    echo "${lost}"
    failed=1
  fi
fi

if [ "${failed}" = 1 ]; then
  echo "A released migration never changes. Add a new file with the next number instead."
  exit 1
fi
echo "No released schema file or digest changed."
