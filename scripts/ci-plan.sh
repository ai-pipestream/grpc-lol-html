#!/usr/bin/env bash
# Decides how much of the CI a change needs. Prints compile=, tests= and
# image= with true or false, for $GITHUB_OUTPUT.
#
# The tests and the images run where changes come together, on `develop`, and
# not again for each pull request on its way there:
#
#   a push to develop                     tests, image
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
#   scripts/ci-plan.sh image BASE   prints only image=, for publish.yml: whether
#                                   anything but documentation changed since
#                                   the commit BASE
set -euo pipefail

none=0000000000000000000000000000000000000000 # What GitHub sends for a new branch.

# Whether something other than documentation differs between commit $1 and HEAD.
code_since() {
  local base=$1 all other
  if [ -z "$base" ] || [ "$base" = "$none" ]; then
    echo "no commit to compare with" >&2
    return 0
  fi
  if ! git cat-file -e "$base^{commit}" 2>/dev/null && ! git fetch --quiet --depth=1 origin "$base"; then
    echo "$base cannot be fetched" >&2
    return 0
  fi
  # --no-renames, so that a file moved into docs/ still counts where it was.
  all=$(git diff --no-renames --name-only "$base" HEAD)
  other=$(git diff --no-renames --name-only "$base" HEAD -- . ':(exclude,glob)*.md' ':(exclude)docs')
  printf '%s\n' "changed:" "${all:-nothing}" >&2
  [ -z "$all" ] || [ -n "$other" ]
}

if [ "${1:-}" = image ]; then
  if code_since "${2:-}"; then echo image=true; else echo image=false; fi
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
      full
      base=$(git ls-remote origin "refs/heads/$MAIN" | cut -f1)
    fi
    ;;
  pull_request)
    : "${DRAFT:?}" "${BASE_REF:?}" "${BASE_SHA:?}" "${HEAD_REF:?}" "${SAME_REPO:?}"
    base=$BASE_SHA
    if [ "$DRAFT" = true ] || [ "$BASE_REF" != "$MAIN" ]; then
      compile=true
    # HEAD is the pull request merged into main, and its second parent the
    # commit that was pushed.
    elif [ "$HEAD_REF" = develop ] && [ "$SAME_REPO" = true ] && git diff --quiet HEAD^2 HEAD; then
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
