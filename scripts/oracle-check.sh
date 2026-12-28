#!/usr/bin/env bash
# Regenerate every upstream fixture against an upstream Baileys checkout, in a
# scratch copy, and report which generators fail and which fixtures change.
# Nothing in this repository is modified.
#
#   scripts/oracle-check.sh <upstream-src-root> [work-dir]
#
# <upstream-src-root> is the directory holding upstream's `src/` and `WAProto/`:
# the checkout itself up to 7.0.x, `packages/baileys` from 7.1.0 on. Install its
# dependencies first (`pnpm install --ignore-scripts`) when it has a
# `node_modules`; generators otherwise use `.cache/fixture-tools`.
#
# Known differences that are not upstream changes are listed in known() below
# and reported separately. Against the tree of scripts/oracle-tree.sh, which has
# the changes ported early, most of them go away.
set -euo pipefail

upstream=$(cd "${1:?usage: $0 <upstream-src-root> [work-dir]}" && pwd)
repo=$(cd "$(dirname "$0")/.." && pwd)
work=${2:-$(mktemp -d "${TMPDIR:-/tmp}/oracle-check.XXXXXX")}
mkdir -p "$work/tmp" "$work/tests" "$work/src/wam"

# Why a fixture differs from a clean regeneration without an upstream change.
known() {
  case "$1" in
    direct.json | media_processors.json) echo "random keys on every run" ;;
    hosted.json) echo "random keys on every run; needs a built 7.3.1 checkout (scripts/generate-hosted-fixtures.mjs, track 1)" ;;
    migration.json) echo "needs a built 7.3.1 checkout (scripts/generate-migration-fixtures.mjs, track 1); its records come from direct.json, so it changes with it" ;;
    small_batch.json) echo "random keys and message secrets on every run; needs a built 7.3.1 checkout (scripts/generate-small-batch-fixtures.mjs)" ;;
    channels.json) echo "needs a built 7.3.1 checkout (scripts/generate-channel-fixtures.mjs); the send cases run its socket with the newsletter socket stubbed" ;;
    calls.json) echo "generated from 7.1.1 (rows 5 and 6, ported early); differs against older releases" ;;
    utilities.json) echo "WA version and poll versions of 7.2.1 (rows 1 and 19, ported early); differs against older releases" ;;
    retry.json) echo "generated from 7.2.3 (7.2.2 row 2 and 7.2.3 row 8, ported early); the generator needs restoreRetryCount and markRetrySuccess's chat" ;;
    retry_requests.json) echo "generated from 7.2.3's messages-recv.ts in the tree of scripts/oracle-tree.sh (7.2.2 rows 2 and 3, 7.2.3 row 7, ported early); differs against older releases" ;;
    connection.json) echo "generated from 7.2.2's socket.ts, messages-recv.ts and companion-reg-client-utils.ts in a 7.0.2 tree without its DARWIN entry (rows 4, 7 and 8, ported early); differs against older releases" ;;
    media.json) echo "generated from a 7.0.2 tree with 7.2.2's change to messages-media.ts (row 6, ported early); differs against older releases" ;;
    proto_json.json) echo "generated with 7.0.2's codec from our schema, which has 7.2.2's types" ;;
    app_state_codec.json | incoming_receipts.json | notification-handlers.json)
      echo "generated from a 7.0.2 tree with 7.2.2's functions (7.2.1 rows 10-12, 14, 15, 18 and 22, ported early); differs against older releases" ;;
    notifications.json)
      echo "generated from the tree of scripts/oracle-tree.sh, with 7.2.2's functions and 7.2.3's number changes (7.2.1 rows 10-12, 14, 15, 18 and 22, 7.2.3 row 10); differs against older releases" ;;
    event_buffer.json) echo "generated from 7.2.4's event buffer, which the tree of scripts/oracle-tree.sh copies (7.2.3 rows 13 and 14, 7.2.4 row 7); differs against older releases" ;;
    scheduled_messages.json) echo "generated from 7.2.4's scheduled-messages.ts, which the tree of scripts/oracle-tree.sh copies (row 7); the file does not exist before 7.2.4" ;;
    phone_protocol.json)
      echo "generated from the tree of scripts/oracle-tree.sh, with 7.2.4's event buffer and 7.2.3's placeholder restore (7.2.3 rows 13 and 14); differs against older releases" ;;
    dispatch.json)
      echo "generated from the tree of scripts/oracle-tree.sh, with 7.2.3's shouldIgnoreJid for messages (row 9); differs against older releases" ;;
    incoming_messages.json)
      echo "generated from the tree of scripts/oracle-tree.sh, with 7.2.3's disappearing timers and placeholder guards (rows 7 and 12) and 7.2.4's unschedule as revoke (row 7); differs against older releases" ;;
    messages.json)
      echo "generated from the tree of scripts/oracle-tree.sh, with 7.2.3's usernames (row 11) but not 7.1.0's broadcast addressing; differs against older releases" ;;
    relay.json) echo "generated from the tree of scripts/oracle-tree.sh (7.2.1 rows 13, 19, 20 and 22; 7.2.4 row 9's sticker_pack stanza type); differs against older releases" ;;
    relay-stanza.json)
      echo "generated from a 7.0.2 tree with 7.2.1's changes (rows 13, 19, 20 and 22, ported early); differs against older releases" ;;
    media_content.json | media_field_clearing.json | media_metadata.json | media_preparation.json)
      echo "generated from the tree of scripts/oracle-tree.sh (7.2.1 row 21, ported early); differs against older releases" ;;
    usync.json) echo "generated from 7.2.4 (row 4: the USync username parser reads bytes); differs against older releases" ;;
    username.json | media_types.json) echo "generated from 7.2.4 (rows 4-6 and 9); the code does not exist before 7.2.4" ;;
    communities.json | group_effects.json | groups.json | newsletters.json)
      echo "generated from a 7.0.2 tree with 7.2.1's changes (rows 16 and 17, ported early); differs against older releases" ;;
    app_state_notifications.json) echo "generated from 7.2.1 (row 4, ported early); differs against older releases" ;;
    message_generation.json) echo "generated from our schema and a 7.0.2 tree with 7.2.1's rows 19 and 20 (ported early); upstream 7.0.x has pollResultSnapshotMessageV3 at 114, not 115" ;;
    receipts.json | offline.json)
      echo "generated from 7.2.3 (rows 1, 3 and 6, ported early); differs against older releases" ;;
    chat_operations.json | startup.json)
      echo "generated from 7.2.4 (7.2.3 row 6, 7.2.4 row 2: blocklist.set); differs against older releases" ;;
    media_message_retry.json | media_message_download.json)
      echo "generated from the tree of scripts/oracle-tree.sh, with 7.2.4's re-upload check, interactive header media and sticker-pack download (rows 1, 3 and 9); differs against older releases" ;;
    *) return 1 ;;
  esac
}

cp -R "$repo/tests/fixtures" "$work/tests/"
cp -R "$repo/proto" "$repo/scripts" "$work/"
cp "$repo/src/wam/constants.rs" "$work/src/wam/" 2>/dev/null || true
ln -sfn "$repo/.cache" "$work/.cache"
ln -sfn "$repo/target" "$work/target"
# Packages upstream imports by name (protococktail from 7.1.0) resolve from the
# generators' temporary files, which live under $work/tmp.
if [ -d "$upstream/node_modules" ]; then ln -sfn "$upstream/node_modules" "$work/node_modules"; fi

cd "$work"
ok=0 failed=0
for script in scripts/generate-*.mjs; do
  name=$(basename "$script" .mjs)
  if TMPDIR="$work/tmp" node "$script" "$upstream" >"$work/$name.log" 2>&1; then
    ok=$((ok + 1))
  else
    failed=$((failed + 1))
    reason=$(grep -v '^ *at \|new Error' "$work/$name.log" | grep -m1 -iE 'error' | sed 's/imported from.*//' | cut -c1-140 || true)
    echo "FAIL  $name: $reason"
  fi
done

echo
echo "generators: $ok ran, $failed failed"
echo
for fixture in tests/fixtures/*.json; do
  base=$(basename "$fixture")
  if ! cmp -s "$fixture" "$repo/$fixture"; then
    if why=$(known "$base"); then
      echo "known    $base ($why)"
    else
      echo "CHANGED  $base"
    fi
  fi
done
echo
echo "work dir: $work (logs and regenerated fixtures; delete when done)"
