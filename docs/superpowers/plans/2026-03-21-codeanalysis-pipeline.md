# Code Analysis Pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a code analysis pipeline that reads 4 serde_json source files, distributes to analyzer agents, detects patterns, and synthesizes an architecture report — proving ZeptoRT handles large payloads, variable fan-out, and multi-phase aggregation.

**Architecture:** Same as research pipeline. Test harness pre-spawns all agents, passes Pids via setup message. Coordinator reads files synchronously from bundled test fixtures. 4 analyzers fan out in parallel, then sequential pattern detection and synthesis.

**Tech Stack:** Rust, ZeptoRT (StepBehavior, EffectRequest), OpenAI GPT-4o-mini, bundled serde_json fixtures.

**Spec:** `docs/plans/2026-03-21-codeanalysis-pipeline-design.md`

---

## File Structure

| File | Action | Purpose |
|------|--------|---------|
| `src/daemon/behaviors/codeanalysis/mod.rs` | Create | Module exports |
| `src/daemon/behaviors/codeanalysis/analyzer.rs` | Create | FileAnalyzer — summarize one file via LLM |
| `src/daemon/behaviors/codeanalysis/pattern.rs` | Create | PatternDetector — identify patterns from summaries |
| `src/daemon/behaviors/codeanalysis/synthesizer.rs` | Create | Synthesizer — produce final report |
| `src/daemon/behaviors/codeanalysis/coordinator.rs` | Create | AnalysisCoordinator — read files, distribute, collect |
| `src/daemon/behaviors/mod.rs` | Modify | Add `pub mod codeanalysis;` |
| `tests/fixtures/serde_json/*.rs` | Create | 4 bundled source files |
| `tests/codeanalysis_pipeline.rs` | Create | Clean run with real LLM (`#[ignore]`) |
| `tests/codeanalysis_resilience.rs` | Create | Mock tests: partial failure, large payloads |

---

### Task 0: Bundle test fixtures

**Files:**
- Create: `tests/fixtures/serde_json/lib.rs`
- Create: `tests/fixtures/serde_json/error.rs`
- Create: `tests/fixtures/serde_json/map.rs`
- Create: `tests/fixtures/serde_json/value_mod.rs`

- [ ] **Step 1: Download 4 serde_json source files**

```bash
cd /Users/dr.noranizaahmad/ios/zeptort
mkdir -p tests/fixtures/serde_json

# Clone serde_json temporarily to extract files
git clone --depth 1 https://github.com/serde-rs/json.git /tmp/serde_json_fixture
cp /tmp/serde_json_fixture/src/lib.rs tests/fixtures/serde_json/lib.rs
cp /tmp/serde_json_fixture/src/error.rs tests/fixtures/serde_json/error.rs
cp /tmp/serde_json_fixture/src/map.rs tests/fixtures/serde_json/map.rs
cp /tmp/serde_json_fixture/src/value/mod.rs tests/fixtures/serde_json/value_mod.rs
rm -rf /tmp/serde_json_fixture
```

- [ ] **Step 2: Verify file sizes are reasonable**

```bash
wc -l tests/fixtures/serde_json/*.rs
```

If any file > 500 lines, truncate to first 300 lines to keep within token budget.

- [ ] **Step 3: Commit**

```bash
git add tests/fixtures/
git commit -m "chore(codeanalysis): bundle serde_json fixture files for analysis tests"
```

---

### Task 1: FileAnalyzer, PatternDetector, Synthesizer (3 stateless behaviors)

**Files:**
- Create: `src/daemon/behaviors/codeanalysis/mod.rs`
- Create: `src/daemon/behaviors/codeanalysis/analyzer.rs`
- Create: `src/daemon/behaviors/codeanalysis/pattern.rs`
- Create: `src/daemon/behaviors/codeanalysis/synthesizer.rs`
- Modify: `src/daemon/behaviors/mod.rs`

All three follow the WorkerBehavior/AggregatorBehavior pattern exactly: receive text, call LLM, send result back, return Continue (stay alive).

- [ ] **Step 1: Create module structure**

`codeanalysis/mod.rs`:
```rust
pub mod analyzer;
pub mod pattern;
pub mod synthesizer;
pub mod coordinator;
```

Add `pub mod codeanalysis;` to `src/daemon/behaviors/mod.rs`. Create empty `coordinator.rs` placeholder.

- [ ] **Step 2: Implement FileAnalyzer + tests (2 unit tests)**

Same as WorkerBehavior. Constructor: `new(coordinator_pid: Pid)`. System prompt: "Analyze this Rust source file. Summarize: purpose, key types/traits, public API, internal patterns, dependencies."

- [ ] **Step 3: Implement PatternDetector + tests (2 unit tests)**

Same pattern. Prompt: "Given these module summaries from a Rust crate, identify: architectural patterns, error handling strategy, key abstractions, module dependencies, design decisions."

- [ ] **Step 4: Implement Synthesizer + tests (2 unit tests)**

Same pattern. Prompt: "Produce a concise architecture report for this Rust crate. Include: overview, module map, key patterns, strengths, areas for improvement."

- [ ] **Step 5: Run tests, verify pass**

Run: `cargo test --lib -p zeptort -- codeanalysis -v`
Expected: 6 tests pass

- [ ] **Step 6: Commit**

```bash
git add src/daemon/behaviors/codeanalysis/ src/daemon/behaviors/mod.rs
git commit -m "feat(codeanalysis): add FileAnalyzer, PatternDetector, Synthesizer behaviors"
```

---

### Task 2: AnalysisCoordinator

**Files:**
- Create: `src/daemon/behaviors/codeanalysis/coordinator.rs`

4-state machine: Init → WaitingSummaries → WaitingPatterns → WaitingReport → Done

**Review fixes applied:**
- No `DistributingFiles` state — file content is passed via setup message as `Vec<(name, content)>`. Coordinator distributes during Init → WaitingSummaries transition in one `handle()` call.
- No filesystem I/O in the coordinator — test harness reads files and passes content in setup. This makes unit tests deterministic (no path issues).
- `set_trap_exit` must be called from test harness via `rt.engine_mut().set_trap_exit(coord, true)`, not from inside the behavior.

- [ ] **Step 1: Write failing tests**

5 tests:
- `test_coordinator_distributes_file_contents` — setup message with files array → sends content to each analyzer, transitions to WaitingSummaries
- `test_coordinator_collects_summaries` — 4 summaries → sends to pattern detector
- `test_coordinator_handles_patterns_and_synthesizes` — patterns → sends to synthesizer
- `test_coordinator_completes_on_report` — report → Done(Normal)
- `test_coordinator_handles_analyzer_crash` — 1 crash → partial report from 3 summaries (requires trap_exit set externally)

- [ ] **Step 2: Implement AnalysisCoordinator**

Constructor: `new(analyzer_pids: Vec<Pid>, pattern_pid: Pid, synthesizer_pid: Pid)`

Setup message format:
```json
{
  "type": "setup",
  "analyzer_pids": [1, 2, 3, 4],
  "pattern_pid": 5,
  "synthesizer_pid": 6,
  "files": [
    {"name": "lib.rs", "content": "// file content..."},
    {"name": "error.rs", "content": "// file content..."}
  ]
}
```

On setup message: parse pids, extract files, distribute content to analyzers (one message per analyzer with `{"file": name, "content": content}`), transition to WaitingSummaries.

NOTE: `trap_exit` for crash handling must be set by test harness: `rt.engine_mut().set_trap_exit(coord, true)`. Not available on TurnContext.

snapshot/restore: save collected summaries count.

- [ ] **Step 3: Run tests, verify pass**

Run: `cargo test --lib -p zeptort -- codeanalysis::coordinator::tests -v`
Expected: 5 tests pass

- [ ] **Step 4: Commit**

```bash
git add src/daemon/behaviors/codeanalysis/coordinator.rs
git commit -m "feat(codeanalysis): add AnalysisCoordinator — file distribution, 3-phase aggregation"
```

---

### Task 3: Mock resilience tests

**Files:**
- Create: `tests/codeanalysis_resilience.rs`

3 tests:
- `test_analyzer_crash_partial_report` — kill 1 analyzer, 3 summaries → report
- `test_budget_exhaustion_partial` — tight budget, 1-2 analyzers complete
- `test_large_payload_delivery` — send 10KB+ content, verify delivery works

- [ ] **Step 1: Write tests**

Helper: `setup_analysis_pipeline(rt, fixtures_dir)` — spawns all agents, setup message.

- [ ] **Step 2: Run tests**

Run: `cargo test --test codeanalysis_resilience -v`
Expected: 3 tests pass

- [ ] **Step 3: Commit**

```bash
git add tests/codeanalysis_resilience.rs
git commit -m "feat(codeanalysis): add resilience tests — crash, budget, large payload"
```

---

### Task 4: Integration test (real LLM)

**Files:**
- Create: `tests/codeanalysis_pipeline.rs`

`#[ignore]` — requires `OPENAI_API_KEY`.

- [ ] **Step 1: Write integration test**

- Reads fixture files from `tests/fixtures/serde_json/`
- Spawns full pipeline
- Tick loop with sleep
- Asserts: coordinator completes, report produced, no violations

- [ ] **Step 2: Commit**

```bash
git add tests/codeanalysis_pipeline.rs
git commit -m "feat(codeanalysis): add integration test — real LLM analysis of serde_json"
```

---

### Task 5: Run with real LLM

- [ ] **Step 1: Run**

```bash
export OPENAI_API_KEY="your-key"
cargo test --test codeanalysis_pipeline -- --ignored --nocapture
```

- [ ] **Step 2: Fix issues and commit**

```bash
git add -A && git commit -m "fix(codeanalysis): adjustments from first real LLM run"
```

---

## Summary

| Task | What | Tests |
|------|------|-------|
| 0 | Bundle serde_json fixtures | 0 (just files) |
| 1 | FileAnalyzer, PatternDetector, Synthesizer | 6 unit tests |
| 2 | AnalysisCoordinator | 5 unit tests |
| 3 | Mock resilience tests | 3 integration tests |
| 4 | Integration test (real LLM) | 1 test (`#[ignore]`) |
| 5 | Real LLM run | Manual verification |

**Total new tests:** 15 (11 unit + 3 mock + 1 ignored)
**Total new files:** 10 (4 behaviors + mod.rs + 4 fixtures + 2 test files)
