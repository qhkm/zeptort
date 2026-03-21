# Code Analysis Pipeline — Design Spec

**Date:** 2026-03-21
**Goal:** Prove ZeptoRT handles large message payloads, variable fan-out, and multi-phase aggregation with real LLM calls.

---

## Overview

A multi-agent pipeline that analyzes 5-8 core files from the `serde_json` crate: reads file contents, distributes to analyzer agents for per-file summaries, detects cross-cutting patterns, and synthesizes a final architecture report.

**Target codebase:** `serde_json` — well-known, focused, verifiable output.

---

## Pipeline Architecture

```
Coordinator reads files from disk
       |
       v
+----------------+
| Coordinator    |  ← Reads files, distributes to analyzers
+-------+--------+
        | sends file contents (large payloads)
        v
+----------+ +----------+ +----------+
|Analyzer 1| |Analyzer 2| |Analyzer N|
| de.rs    | | ser.rs   | | map.rs   |
+----+-----+ +----+-----+ +----+-----+
     |             |             |
     | Each: GPT-4o-mini (summarize module)
     +-------------+-------------+
                   |
                   v
          +--------+--------+
          | PatternDetector  |  ← GPT-4o-mini: identify patterns
          +--------+--------+
                   |
                   v
          +--------+--------+
          |   Synthesizer    |  ← GPT-4o-mini: final report
          +--------+--------+
                   |
                   v
          Architecture report
```

## Agent Behaviors

### AnalysisCoordinator

**States:** Init → DistributingFiles → WaitingSummaries → WaitingPatterns → WaitingReport → Done

**Flow:**
1. Receives config message with: target directory path, file list, analyzer/pattern/synthesizer Pids
2. Reads file contents from disk using `std::fs::read_to_string`
3. Sends each file (name + content) to an analyzer agent
4. Collects summaries from all analyzers
5. Sends all summaries to PatternDetector
6. Receives patterns, sends summaries + patterns to Synthesizer
7. Receives final report, exits normally

**Key design:** File reading happens in the coordinator's `handle()` method (synchronous Rust I/O, not an effect). This is acceptable because reading local files is fast and deterministic — no need for the effect/journal system.

### FileAnalyzer

**Stateless.** Receives file name + content, calls LLM to produce summary, sends back.

**Prompt:** "Analyze this Rust source file. Summarize: purpose, key types/traits, public API, internal patterns, dependencies. File: {name}\n\n```rust\n{content}\n```"

### PatternDetector

**Stateless.** Receives all file summaries, calls LLM to identify patterns.

**Prompt:** "Given these module summaries from a Rust crate, identify: architectural patterns, error handling strategy, key abstractions, module dependencies, design decisions."

### Synthesizer

**Stateless.** Receives summaries + patterns, produces final report.

**Prompt:** "Produce a concise architecture report for this Rust crate. Include: overview, module map, key patterns, strengths, areas for improvement."

---

## Target Files (serde_json)

The coordinator reads these files from bundled test fixtures. Only small files are included — `de.rs` and `ser.rs` are 60-80KB each and would blow the token budget.

| File | Purpose | Approx size |
|------|---------|-------------|
| `src/lib.rs` | Crate root, public API | ~2KB |
| `src/error.rs` | Error types | ~5KB |
| `src/map.rs` | Map type for JSON objects | ~8KB |
| `src/value/mod.rs` | The `Value` enum | ~10KB |

4 files, ~25KB total. At ~250 tokens/KB that's ~6K tokens input per analyzer call, well within GPT-4o-mini's 128K context and the budget gate.

**Source:** Bundle as test fixtures in `tests/fixtures/serde_json/`. Avoids network dependency, deterministic, version-pinned. Copy from a local serde_json checkout or download the specific files.

---

## Provider Configuration

All agents use OpenAI GPT-4o-mini.

---

## Budget Strategy

**Clean run:** `with_budget_gate(Some(200_000), Some(1_000_000))` — 200k tokens, $1.00. 6 analyzer calls + 1 pattern + 1 synthesis = 8 LLM calls. Large input (file contents) but GPT-4o-mini is cheap.

**Budget test:** `with_budget_gate(Some(10_000), Some(100_000))` — should fail after 1-2 analyzers.

---

## File Structure

```
src/daemon/behaviors/codeanalysis/
  mod.rs
  coordinator.rs
  analyzer.rs
  pattern.rs
  synthesizer.rs

tests/
  fixtures/serde_json/     # Bundled source files (4 small files)
    lib.rs
    error.rs
    map.rs
    value_mod.rs
  codeanalysis_pipeline.rs    # Clean run (real LLM, #[ignore])
  codeanalysis_resilience.rs  # Mock tests: large payloads, partial failure
```

---

## What This Exercises That Previous Pipelines Didn't

- **Large message payloads** — file contents are several KB each, testing mailbox capacity
- **Variable fan-out** — number of analyzers matches file count (6), not hardcoded
- **Synchronous file I/O in behavior** — coordinator reads files without effect system
- **Two aggregation phases** — summaries → patterns → synthesis (3-stage pipeline)
- **Test fixtures** — bundled source files for deterministic testing

---

## Success Criteria

### Phase 1 — Clean run
- 4 files analyzed, each produces a module summary
- PatternDetector identifies cross-cutting patterns
- Synthesizer produces coherent architecture report
- Report mentions key serde_json concepts (Value enum, Map, Error types)
- All agents exit normally
- Total runtime under 2 minutes

### Phase 2 — Failure resilience
- One analyzer crashes → partial report from remaining 3 summaries
- Budget exhaustion → partial report from completed analyzers
- 10KB file content delivered without mailbox issues

### Not in scope
- Actual file-reading effects (coordinator reads synchronously)
- Source code modification suggestions
- Multi-crate analysis
- Git history analysis

---

## Orchestration Model

Same as research pipeline: test harness pre-spawns all agents (coordinator, N analyzers, pattern detector, synthesizer), passes Pids to coordinator via a setup JSON message. Coordinator uses `ctx.send_text(pid, content)` to distribute file contents.

## Prerequisites / Runtime gaps

None. All required features exist:
- Kernel mailbox uses unbounded `VecDeque` per lane — no per-message size limit
- Variable process count via external spawning (4 analyzers for 4 files)
- Multi-phase aggregation via coordinator state machine
- Synchronous file I/O in `handle()` is safe (scheduler tick loop is sync, not async)
