#!/usr/bin/env bash
# Tests check-released-schema.sh against a small repository with two released
# schema files and a releasedSchemaFiles map: a new migration and a realigned
# map pass; a changed, deleted or renamed file, a changed or removed digest, and
# a map the script can't read fail.
#
# Usage: .github/scripts/test-check-released-schema.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work="$(mktemp -d "${TMPDIR:-/tmp}/test-released-schema.XXXXXX")"
failed=0
digest_a="$(printf 'a%.0s' $(seq 64))"
digest_b="$(printf 'b%.0s' $(seq 64))"

git_in() { git -C "${work}/repo" -c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false "$@"; }

new_repo() {
  local note="${MAP_NOTE:-}" second="${MAP_NOTE:-}"
  [ -z "${MAP_NOTE_FIRST_ONLY:-}" ] || second=""
  rm -rf "${work}/repo"
  mkdir -p "${work}/repo/internal/pgstore/schema" "${work}/repo/.github/scripts"
  git init -q -b main "${work}/repo"
  echo 'create table a ();' >"${work}/repo/internal/pgstore/schema/0001_a.sql"
  echo 'create table b ();' >"${work}/repo/internal/pgstore/schema/0002_b.sql"
  cat >"${work}/repo/internal/pgstore/migrate_test.go" <<EOF
package pgstore_test

var releasedSchemaFiles = map[string]string{
	"0001_a.sql": "${digest_a}",${note}
	"0002_b.sql": "${digest_b}",${second}
}
EOF
  cp "${here}/check-released-schema.sh" "${work}/repo/.github/scripts/"
  git_in add .
  git_in commit -q -m base
  git_in update-ref refs/remotes/origin/main HEAD
  git_in switch -q -c pr
}

# run_case <name> <want exit> <want text> <command in the repository>
run_case() {
  local name="$1" want_exit="$2" want_text="$3" change="$4" output code=0
  new_repo
  (cd "${work}/repo" && eval "${change}")
  git_in add -A
  git_in commit -q --allow-empty -m change
  output="$(cd "${work}/repo" && bash .github/scripts/check-released-schema.sh origin/main 2>&1)" || code=$?
  if [ "${code}" != "${want_exit}" ] || ! grep -qF -- "${want_text}" <<<"${output}"; then
    echo "FAIL ${name}: exit ${code} (want ${want_exit}), want '${want_text}':"
    tail -4 <<<"${output}" | sed 's/^/  /'
    failed=1
    return
  fi
  echo "PASS ${name}"
}

run_case "nothing changed" 0 "No released schema file" ':'
run_case "a new migration and a realigned map" 0 "No released schema file" \
  'echo "select 1;" >internal/pgstore/schema/0003_c_longer_name.sql
   sed -i "s|\"0001_a.sql\": |\"0001_a.sql\":      |; /^}/i\\\t\"0003_c_longer_name.sql\": \"0000000000000000000000000000000000000000000000000000000000000000\"," internal/pgstore/migrate_test.go'
run_case "a changed migration" 1 "M	internal/pgstore/schema/0001_a.sql" 'echo "-- x" >>internal/pgstore/schema/0001_a.sql'
run_case "a deleted migration" 1 "D	internal/pgstore/schema/0002_b.sql" 'rm internal/pgstore/schema/0002_b.sql'
run_case "a renamed migration" 1 "D	internal/pgstore/schema/0001_a.sql" 'mv internal/pgstore/schema/0001_a.sql internal/pgstore/schema/0001_x.sql'
run_case "a changed digest" 1 "0001_a.sql ${digest_a}" "sed -i \"s|${digest_a:0:60}aaaa|${digest_a:0:60}cccc|\" internal/pgstore/migrate_test.go"
run_case "a removed digest entry" 1 "0002_b.sql ${digest_b}" 'sed -i "/0002_b.sql/d" internal/pgstore/migrate_test.go'
MAP_NOTE=" // released" run_case "a map the script can't read" 1 "declares 2 releasedSchemaFiles entries but this script can read 0" ':'
MAP_NOTE=" // released" MAP_NOTE_FIRST_ONLY=1 run_case "a map it can read only in part" 1 "declares 2 releasedSchemaFiles entries but this script can read 1" ':'

exit "${failed}"
