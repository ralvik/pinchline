## Summary

Describe what changed and why.

## Data-Plane & Safety Checklist

- [ ] No behavior drift from `docs/architecture.md` (or the doc is updated in the same PR)
- [ ] Streaming remains pull-based with no added channels or detached tasks
- [ ] No `std::sync::Mutex` / `RwLock` held across `.await`, and no blocking work on async workers
- [ ] Buffers remain bounded and no secrets, headers, prompts, or PII are logged
- [ ] New runtime errors are typed `thiserror` variants (no bare `unwrap()`, `todo!()`, or `unimplemented!()`)
- [ ] Tests added/updated for the changed behavior

## Verification

- [ ] `./scripts/verify-rust.sh` passes with zero warnings
- [ ] Chaos suite run if streaming, buffering, slow-reader, or health code changed (`cargo test --test chaos --test chaos_slow_reader --test chaos_rss --test chaos_zombie`)
- [ ] Linux container verification run if `#[cfg(target_os = "linux")]` code changed (or note why not)
