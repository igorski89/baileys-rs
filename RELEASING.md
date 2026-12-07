# Releasing an image

The connector image is `localhost:5555/igorski89/baileys-rs`. mimi's containers follow `:latest`, so pushing `:latest` is a release. Never touch `igorski89/baileys-sqs` (the TypeScript connector's image).

1. **Gate** on the commit to release: `cargo test -q --workspace`, `cargo clippy -q --workspace --all-targets`, `cargo clippy -q -p baileys-rs --all-targets`, `cargo fmt --check`. Check `df -h ~` before building and run `cargo clean` afterwards.
2. **Build** both platforms, tagged `:latest` and the full commit hash:
   ```sh
   docker buildx build --builder kamal-local-registry-docker-container \
     --platform linux/amd64,linux/arm64 -f baileys-sqs/Dockerfile \
     -t localhost:5555/igorski89/baileys-rs:latest \
     -t localhost:5555/igorski89/baileys-rs:$(git rev-parse HEAD) --push .
   ```
3. **Test container first.** Ask the mimi session to deploy to `mimi-baileys-rs-test` only, then confirm the startup log is clean (connection opened, no warnings beyond the usual). When replacing the old container, check that `docker stop` returns within 10 seconds and the log ends with "Shutdown complete" (images from `9b0574c` on).
4. **Smoke test** on the test broker: `INPUT_QUEUE=… OUTPUT_QUEUE=… SMOKE_TO=<a lab number> cargo run -q -p baileys-sqs --bin smoke`. It deletes what it reads from the output queue, so clear that with the mimi session first. For changes that a phone has to show (votes, edits, media), have the wa-lab session check the phone.
5. **Canary: 24 hours** on the test container before prod. Before moving on, check the logs and metrics: `baileys_events_dropped_total`, `missing_content_unrecovered_total`, query and keep-alive timeouts, decrypt failures.
6. **Prod** is the user's call, through the mimi session; prod restarts need its user's approval. chalet-chat links the library directly and rebuilds on its own schedule, after asking the user.
7. **Tell both callers** what changed. Flag separately any change to the upstream-shaped JSON (`Event::upstream`, `proto_json`, connector output): additive fields are fine, anything else ships opt-in or versioned (decision of 2026-12-07).
