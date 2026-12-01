#!/usr/bin/env bash
# Nightly full CI and promotion, from cron (see agent.md Rule 4):
#
#   0 0 * * *  $HOME/github/rudis/scripts/ci_nightly.sh
#
# Every push goes to the `staging` branch, after the per-commit checks
# (ci_local.sh --pre-push). Once a night this runs the full local CI
# (ci_local.sh: the release and coverage e2e lanes and the Redis TCL suites)
# on origin/staging's tip, and if it passes and GitHub's CI workflow passed
# on the same commit, fast-forwards `main` to it. So main only ever holds
# commits that passed everything, and the continuous soak (which follows
# main) runs only those. A commit that already passed is not run again.
#
# Results, in $HOME/ci-nightly/:
#   latest         one line: date, sha, PASSED / FAILED, promoted or why not
#   <date>-<sha>.log
#   FAILED-<sha>   present while that commit's nightly run is red: the
#                  first thing to look at the next morning (removed by the
#                  next passing night)
set -uo pipefail

OUT="$HOME/ci-nightly"
REPO="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$OUT"
# cron's environment is bare.
export PATH="$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
say() { echo "$(date -Is) $*" > "$OUT/latest"; }

git -C "$REPO" fetch -q origin main staging || { say "fetch failed"; exit 1; }
sha="$(git -C "$REPO" rev-parse origin/staging)"
short="${sha:0:7}"
if [ "$sha" = "$(git -C "$REPO" rev-parse origin/main)" ]; then
    exit 0 # nothing new
fi
log="$OUT/$(date +%F)-$short.log"
if ! grep -q " $short PASSED" "$OUT/latest" 2>/dev/null; then
    if ! "$REPO/scripts/ci_local.sh" "$sha" > "$log" 2>&1 \
        || ! "$REPO/scripts/ci_local.sh" --perf-ab origin/main "$sha" >> "$log" 2>&1; then
        say "$short FAILED (local full CI / perf A/B) $log"
        tail -40 "$log" > "$OUT/FAILED-$short"
        exit 1
    fi
    rm -f "$OUT"/FAILED-*
fi

# GitHub's CI workflow on the same commit: wait for it (it may still run).
gh_state() {
    (cd "$REPO" && gh run list --workflow CI --commit "$sha" --json status,conclusion \
        -q '.[0] | "\(.status) \(.conclusion)"' 2>/dev/null)
}
for _ in $(seq 120); do
    state="$(gh_state)"
    case "$state" in
        "completed success") break ;;
        completed*) say "$short PASSED locally; GitHub CI $state: not promoted"; exit 1 ;;
    esac
    sleep 60
done
if [ "$state" != "completed success" ]; then
    say "$short PASSED locally; GitHub CI not done after 2 h ($state): not promoted"
    exit 1
fi
# Fast-forward only: git refuses if main isn't an ancestor of the commit.
if git -C "$REPO" push -q origin "$sha:main"; then
    say "$short PASSED, promoted to main $log"
else
    say "$short PASSED but the push to main was refused (not a fast-forward?)"
    exit 1
fi
