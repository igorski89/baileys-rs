#!/usr/bin/env bash
# Build the upstream tree that fixtures of early ports come from: 7.0.2, plus
# the later changes this repository has taken (scripts/oracle/ported.patch), with
# a codec generated from our own schema.
#
#   scripts/oracle-tree.sh <Baileys git checkout or bare clone> <new directory>
#   node scripts/generate-<name>-fixtures.mjs <new directory>
#
# Needs the tags v7.0.2, v7.2.2, v7.2.3, v7.2.4, v7.3.0 and v7.3.1, and network access for protobufjs-cli.
# When a port takes another upstream change, apply it to the tree, regenerate,
# and refresh the patch: diff -ruN between v7.0.2's src (as a/) and the tree's
# (as b/), without __tests__ and the files copied from v7.2.2 to v7.3.1 below.
# The change that 7.2.2 made to messages-media.ts for ranged downloads is not in
# the patch, so media.json is not regenerated from this tree.
set -euo pipefail
git_dir=${1:?usage: $0 <Baileys git> <new directory>}
out=${2:?usage: $0 <Baileys git> <new directory>}
repo=$(cd "$(dirname "$0")/.." && pwd)
[ ! -e "$out" ] || { echo "$out already exists" >&2; exit 1; }
mkdir -p "$out"
out=$(cd "$out" && pwd)

git -C "$git_dir" archive v7.0.2 src WAProto | tar x -C "$out"
(cd "$out/src" && patch -p1 -s --no-backup-if-mismatch <"$repo/scripts/oracle/ported.patch")
new=packages/baileys/src
# The audio and video readers as of 7.3.0 (row 21 of UPSTREAM_7.3.0_TRIAGE.md:
# audio types read from the file, more durations), with the media helpers that
# call them (getAudioDuration, getAudioMimetype, getVideoMetadata) and the test
# helpers that build their input files. The rest of messages-media-730.ts isn't
# used.
git -C "$git_dir" show "v7.3.0:$new/Utils/audio-duration.ts" >"$out/src/Utils/audio-duration.ts"
git -C "$git_dir" show "v7.3.0:$new/Utils/messages-media.ts" >"$out/src/Utils/messages-media-730.ts"
# The event buffer as a whole: 7.2.3's rows 13 and 14, 7.2.4's scheduled
# message reveal (row 7 of UPSTREAM_7.2.4_TRIAGE.md), and 7.3.0's merged group
# and contact updates (row 10 of UPSTREAM_7.3.0_TRIAGE.md, its only change there).
git -C "$git_dir" show "v7.3.0:$new/Utils/event-buffer.ts" >"$out/src/Utils/event-buffer.ts"
# 7.2.4's scheduled message helpers (row 7), a new file.
git -C "$git_dir" show "v7.2.4:$new/Utils/scheduled-messages.ts" >"$out/src/Utils/scheduled-messages.ts"
# 7.3.1's add-on crypto (a new file; the baileys-core import is stubbed by the
# generators), and its process-message.ts for the legacy decryptPollVote and
# decryptEventResponse wrappers over it. The rest of process-message-731.ts isn't
# used.
git -C "$git_dir" show "v7.3.1:$new/Utils/message-secret-crypto.ts" >"$out/src/Utils/message-secret-crypto.ts"
git -C "$git_dir" show "v7.3.1:$new/Utils/process-message.ts" >"$out/src/Utils/process-message-731.ts"
# 7.3.1's message-secret store (a new file), and its add-on helpers for the
# getMessageSecret and toMessageSecretBytes it imports; getRevokedMessageKey is
# sliced from process-message-731.ts. generate-message-addon-fixtures.mjs runs all
# of message-addon-731.ts, and cleanMessage from process-message-731.ts.
git -C "$git_dir" show "v7.3.1:$new/Utils/message-secret-store.ts" >"$out/src/Utils/message-secret-store.ts"
git -C "$git_dir" show "v7.3.1:$new/Utils/message-addon.ts" >"$out/src/Utils/message-addon-731.ts"
# 7.3.1's group history receive helpers (track 3, a new file), with the
# proto-wire helpers it imports, and the jid utilities and messages.ts it is
# run against; generate-group-history-fixtures.mjs slices what it needs.
git -C "$git_dir" show "v7.3.1:$new/Utils/group-history.ts" >"$out/src/Utils/group-history-731.ts"
git -C "$git_dir" show "v7.3.1:$new/Utils/proto-wire.ts" >"$out/src/Utils/proto-wire.ts"
git -C "$git_dir" show "v7.3.1:$new/WABinary/jid-utils.ts" >"$out/src/WABinary/jid-utils-731.ts"
git -C "$git_dir" show "v7.3.1:$new/Utils/messages.ts" >"$out/src/Utils/messages-731.ts"
for helper in audio mp4; do
  git -C "$git_dir" show "v7.3.0:$new/__tests__/TestUtils/$helper.ts" >"$out/src/__tests__/TestUtils/$helper.ts"
done

cp "$repo/proto/WAProto.proto" "$out/WAProto/WAProto.proto"
cd "$out/WAProto"
npx --yes --package protobufjs@7.5.6 --package protobufjs-cli@1.1.3 -- \
  pbjs -t static-module --no-beautify -w es6 --no-bundle --no-delimited --no-verify --no-comments \
  -o index.js WAProto.proto
node fix-imports.js
echo "built $out"
