#!/usr/bin/env bash
# Tests scripts/ci-plan.sh in a small repository of its own.
set -euo pipefail

plan=$(cd "$(dirname "$0")/.." && pwd)/ci-plan.sh
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@example.com GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@example.com

git init --quiet --bare --initial-branch=main "$dir/origin"
git -C "$dir/origin" config uploadpack.allowAnySHA1InWant true
git clone --quiet "$dir/origin" "$dir/work" 2>/dev/null
cd "$dir/work"
git checkout --quiet -B main
git commit --quiet --allow-empty --message start

# commit BRANCH PATH...: a new commit on BRANCH that changes PATH...
commit() {
  git checkout --quiet "$1"
  shift
  local path
  for path; do
    mkdir -p "$(dirname "$path")"
    echo "$RANDOM$RANDOM" >> "$path"
    git add "$path"
  done
  git commit --quiet --message "$*"
  git rev-parse HEAD
}
first=$(commit main src/lib.rs README.md docs/a.md docs/b.sh deep/NOTES.md)
git push --quiet origin main
branch() {
  git checkout --quiet --detach
  git branch --quiet --force "$1" "${2:-main}"
}
# merged HEAD BASE: checks out what GitHub checks out for a pull request.
merged() {
  git checkout --quiet --detach "$2"
  git merge --quiet --no-ff --message merge "$1"
}

failed=0
# expect NAME "COMPILE TESTS IMAGE" VAR=VALUE...: what ci-plan.sh says.
expect() {
  local name=$1 want=$2 got
  shift 2
  got=$(env -i PATH="$PATH" MAIN=main SERVER_URL=https://github.com REF_NAME=x "$@" bash "$plan" 2>"$dir/log" |
    cut -d= -f2 | xargs) || got="exit $?"
  if [ "$got" != "$want" ]; then
    echo "FAIL: $name: want $want, got $got" >&2
    cat "$dir/log" >&2
    failed=1
  fi
}
pull=(EVENT=pull_request SAME_REPO=true "BASE_SHA=$first")
# What GitHub calls the head: the second parent of what is checked out.
head() { echo "HEAD_SHA=$(git rev-parse HEAD^2)"; }

branch code; commit code src/lib.rs > /dev/null
branch text; commit text README.md docs/a.md docs/b.sh > /dev/null
branch develop code

merged code main
pull+=("$(head)")
expect "into develop" "true false false" "${pull[@]}" DRAFT=false BASE_REF=develop HEAD_REF=code
expect "a draft into develop" "true false false" "${pull[@]}" DRAFT=true BASE_REF=develop HEAD_REF=code
expect "a draft into main" "true false false" "${pull[@]}" DRAFT=true BASE_REF=main HEAD_REF=code
expect "straight into main" "false true true" "${pull[@]}" DRAFT=false BASE_REF=main HEAD_REF=code
expect "develop into main" "false false false" "${pull[@]}" DRAFT=false BASE_REF=main HEAD_REF=develop
expect "a fork's develop into main" "false true true" "${pull[@]}" DRAFT=false BASE_REF=main HEAD_REF=develop SAME_REPO=false
expect "a base that is gone" "true false false" "${pull[@]}" DRAFT=false BASE_REF=develop HEAD_REF=code \
  BASE_SHA=1111111111111111111111111111111111111111
expect "a manual run" "false true true" EVENT=workflow_dispatch
expect "no event" "exit 1"

merged text main
pull+=("$(head)")
expect "documentation into develop" "false false false" "${pull[@]}" DRAFT=false BASE_REF=develop HEAD_REF=text
expect "documentation into main" "false true false" "${pull[@]}" DRAFT=false BASE_REF=main HEAD_REF=text

git checkout --quiet develop
expect "a push to develop" "false true true" EVENT=push REF_NAME=develop
branch develop text
git checkout --quiet develop
expect "documentation on develop" "false true false" EVENT=push REF_NAME=develop
branch develop code
commit develop README.md > /dev/null
expect "documentation on top of code on develop" "false true true" EVENT=push REF_NAME=develop

# main has something that develop lacks.
branch fix
fix=$(commit fix src/fix.rs)
merged develop fix
pull+=("$(head)")
expect "develop into a newer main" "false true true" "${pull[@]}" "BASE_SHA=$fix" DRAFT=false BASE_REF=main HEAD_REF=develop

# develop's own head checked out as it is. A merge has the files of its second
# parent too.
branch side develop; commit side src/side.rs > /dev/null
merged side develop
expect "develop into main, not merged" "false true true" "${pull[@]}" "BASE_SHA=$fix" DRAFT=false BASE_REF=main \
  HEAD_REF=develop "HEAD_SHA=$(git rev-parse HEAD)"

git checkout --quiet main
expect "develop at main's commit" "false false false" EVENT=push REF_NAME=develop

git checkout --quiet code
expect "a push to main on GitHub" "false false false" EVENT=push REF_NAME=main "BEFORE=$first"
expect "a push to main on Forgejo" "false true true" EVENT=push REF_NAME=main "BEFORE=$first" SERVER_URL=https://git.example.com
git checkout --quiet text
expect "documentation on main on Forgejo" "false true false" EVENT=push REF_NAME=main "BEFORE=$first" SERVER_URL=https://git.example.com
git checkout --quiet code
expect "a master branch" "false false false" EVENT=push REF_NAME=master MAIN=master "BEFORE=$first"

# image WANT NAME BASE..., with HEAD as it is.
image() {
  local got
  got=$(bash "$plan" image "${@:3}" 2>/dev/null)
  if [ "$got" != "image=$1" ]; then
    echo "FAIL: publishing, $2: want $1, got $got" >&2
    failed=1
  fi
}
image true "code" "$first"
image true "a tag" ""
image true "a new branch" 0000000000000000000000000000000000000000
image true "a base that is gone" 1111111111111111111111111111111111111111
image true "nothing changed" "$(git rev-parse HEAD)"
git checkout --quiet text
image false "documentation" "$first"
image true "code since one of two commits" "$first" "$(git rev-parse code)"
image false "documentation since both" "$first" "$first"
image true "nothing named"
branch deep; commit deep deep/NOTES.md > /dev/null
image true "a Markdown file further down" "$first"
branch moved; git checkout --quiet moved; git mv src/lib.rs docs/lib.rs; git commit --quiet --message moved
image true "code moved into docs" "$first"

# latest WANT NAME, with HEAD as it is and main as it is at the origin.
latest() {
  local got
  got=$(MAIN=main bash "$plan" latest 2>/dev/null) || got="exit $?"
  if [ "$got" != "$1" ]; then
    echo "FAIL: latest, $2: want $1, got $got" >&2
    failed=1
  fi
}
# The commits by name first: what is fetched cuts main's history off.
old=$(git rev-parse main)
text=$(commit main README.md)
git push --quiet origin main
git checkout --quiet "$text"
latest latest=true "the tip of main"
git checkout --quiet "$old"
latest latest=true "only documentation is newer"
code=$(commit main src/lib.rs)
commit main README.md > /dev/null
git push --quiet origin main
git checkout --quiet "$code"
latest latest=true "the newest code"
git checkout --quiet "$text"
latest latest=false "newer code on main"

# version WANT VERSION NAME, with HEAD as it is and the tags at the origin.
version() {
  local got=0
  bash "$plan" version "$2" 2>/dev/null || got=$?
  if [ "$got" != "$1" ]; then
    echo "FAIL: version, $3: want $1, got $got" >&2
    failed=1
  fi
}
version 1 1.0.0 "no such tag"
git tag v1.0.0; git tag --annotate --message release v1.1.0; git tag v1.1.0-rc
git push --quiet origin v1.0.0 v1.1.0 v1.1.0-rc
version 0 1.0.0 "a tag at this commit"
version 0 1.1.0 "an annotated tag"
version 1 1.1 "the beginning of a tag"
git push --quiet origin "+$code:refs/tags/v1.0.0"
version 1 1.0.0 "a tag that was moved"
git tag --force --annotate --message release v1.1.0 "$code" > /dev/null
git push --quiet --force origin v1.1.0
version 1 1.1.0 "an annotated tag that was moved"

git remote set-url origin "$dir/gone"
latest "exit 128" "main cannot be read"
version 128 1.0.0 "the tags cannot be read"

exit "$failed"
