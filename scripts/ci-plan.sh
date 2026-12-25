#!/usr/bin/env bash
# Decides how much of the CI a change needs. Prints compile=, tests= and
# image= with true or false, for $GITHUB_OUTPUT.
#
# The tests and the images run where changes come together, on `develop`, and
# not again for each pull request on its way there:
#
#   a push to develop                     tests, image; nothing when it only
#                                         brings develop to main's own commit
#   a pull request into develop           compile
#   a draft                               compile
#   a pull request straight into main     tests, image
#   develop into main                     nothing, when main has nothing that
#                                         develop lacks: develop's own run has
#                                         tested the same files, and it shows
#                                         on the pull request. Otherwise as
#                                         any other into main
#   a push to main                        nothing on GitHub, where publish.yml
#                                         builds and tests that commit. On
#                                         Forgejo tests, image
#   anything else, such as a manual run   tests, image
#
# A change that touches only documentation, which is a Markdown file at the top
# of the repository and anything under docs/, needs no compile and no image.
# develop is compared with main for that and not with the push before, whose
# run may have been stopped by this one. Whatever cannot be compared counts as
# code.
#
#   scripts/ci-plan.sh              reads the variables below
#   scripts/ci-plan.sh image BASE...
#                                   prints only image=, for publish.yml: whether
#                                   anything but documentation changed since
#                                   one of the commits
#   MAIN=main scripts/ci-plan.sh latest
#                                   prints only latest=, for publish.yml: false
#                                   when MAIN has newer code than HEAD, whose
#                                   own run names the image, so that a slow run
#                                   does not put an old image back
#   scripts/ci-plan.sh version 1.2.3
#                                   for publish.yml: fails unless the tag v1.2.3
#                                   is at HEAD, so that a version names one
#                                   commit's image, whichever run is last
set -euo pipefail

none=0000000000000000000000000000000000000000 # What GitHub sends for a new branch.

# Whether something other than documentation differs between commit $1 and $2.
code_since() {
  local base=$1 head=${2:-HEAD} all other
  if [ -z "$base" ] || [ "$base" = "$none" ]; then
    echo "no commit to compare with" >&2
    return 0
  fi
  if ! git cat-file -e "$base^{commit}" 2>/dev/null && ! git fetch --quiet --depth=1 origin "$base"; then
    echo "$base cannot be fetched" >&2
    return 0
  fi
  # --no-renames, so that a file moved into docs/ still counts where it was.
  all=$(git diff --no-renames --name-only "$base" "$head")
  other=$(git diff --no-renames --name-only "$base" "$head" -- . ':(exclude,glob)*.md' ':(exclude)docs')
  printf '%s\n' "changed:" "${all:-nothing}" >&2
  [ -z "$all" ] || [ -n "$other" ]
}

if [ "${1:-}" = image ]; then
  shift
  for base in "${@:-}"; do
    if code_since "$base"; then echo image=true; exit 0; fi
  done
  echo image=false
  exit 0
fi

if [ "${1:-}" = latest ]; then
  git fetch --quiet --depth=1 origin "refs/heads/${MAIN:?}"
  tip=$(git rev-parse FETCH_HEAD)
  if [ "$tip" != "$(git rev-parse HEAD)" ] && code_since HEAD "$tip"; then
    echo latest=false
  else
    echo latest=true
  fi
  exit 0
fi

if [ "${1:-}" = version ]; then
  tag=refs/tags/v${2:?}
  # An annotated tag is an object of its own; ^{} is the commit it is for.
  refs=$(git ls-remote origin "$tag" "$tag^{}")
  commit=$(printf '%s\n' "$refs" | sort -k2 | tail -n 1 | cut -f1)
  if [ "$commit" != "$(git rev-parse HEAD)" ]; then
    echo "v$2 is ${commit:-no tag}, and not this commit, whose image cannot have that name" >&2
    exit 1
  fi
  exit 0
fi

: "${EVENT:?}" "${REF_NAME:?}" "${SERVER_URL:?}" "${MAIN:?}"

compile=false tests=false image=false base=
full() { tests=true image=true; }
case "$EVENT" in
  push)
    if [ "$REF_NAME" = "$MAIN" ]; then
      if [ "$SERVER_URL" != https://github.com ]; then
        full
        base=${BEFORE:-}
      fi
    else
      base=$(git ls-remote origin "refs/heads/$MAIN" | cut -f1)
      if [ "$base" = "$(git rev-parse HEAD)" ]; then
        echo "this is $MAIN's own commit, tested on its way there" >&2
      else
        full
      fi
    fi
    ;;
  pull_request)
    : "${DRAFT:?}" "${BASE_REF:?}" "${BASE_SHA:?}" "${HEAD_REF:?}" "${HEAD_SHA:?}" "${SAME_REPO:?}"
    base=$BASE_SHA
    if [ "$DRAFT" = true ] || [ "$BASE_REF" != "$MAIN" ]; then
      compile=true
    # On GitHub HEAD is the pull request merged into main, and its second
    # parent the commit that was pushed. Where it is that commit itself,
    # nothing is known about main.
    elif [ "$HEAD_REF" = develop ] && [ "$SAME_REPO" = true ] &&
      [ "$(git rev-parse --quiet --verify HEAD^2)" = "$HEAD_SHA" ] && git diff --quiet HEAD^2 HEAD; then
      echo "develop's own run has tested these files" >&2
    else
      full
    fi
    ;;
  *) full ;;
esac

if [ "$compile$image" != falsefalse ] && ! code_since "$base"; then
  compile=false image=false
fi
printf '%s\n' "compile=$compile" "tests=$tests" "image=$image"
