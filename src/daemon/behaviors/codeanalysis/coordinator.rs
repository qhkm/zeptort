use crate::core::behavior::{BehaviorMeta, StepBehavior};
use crate::core::message::{Envelope, EnvelopePayload, Payload, Signal};
use crate::core::step_result::StepResult;
use crate::core::turn_context::TurnContext;
use crate::error::Reason;
use crate::pid::Pid;

/// State machine phases for the code-analysis coordinator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AnalysisState {
    Init,
    WaitingSummaries,
    WaitingPatterns,
    WaitingReport,
    Done,
}

/// Orchestrates a code-analysis pipeline: distributes source files to
/// analyzer processes, collects summaries, forwards them to a pattern
/// detector, then sends summaries + patterns to a synthesizer for the
/// final architecture report.
///
/// State machine: Init -> WaitingSummaries -> WaitingPatterns -> WaitingReport -> Done
///
/// **No filesystem I/O** — file contents arrive via the setup message.
pub struct AnalysisCoordinator {
    pub(crate) analyzer_pids: Vec<Pid>,
    pub(crate) pattern_pid: Pid,
    pub(crate) synthesizer_pid: Pid,
    pub(crate) state: AnalysisState,
    pub(crate) summaries: Vec<String>,
    pub(crate) summaries_collected: usize,
    pub(crate) analyzers_expected: usize,
    pub(crate) patterns: String,
}

impl AnalysisCoordinator {
    pub fn new() -> Self {
        Self {
            analyzer_pids: Vec::new(),
            pattern_pid: Pid::from_raw(0),
            synthesizer_pid: Pid::from_raw(0),
            state: AnalysisState::Init,
            summaries: Vec::new(),
            summaries_collected: 0,
            analyzers_expected: 0,
            patterns: String::new(),
        }
    }
}

impl StepBehavior for AnalysisCoordinator {
    fn init(&mut self, _checkpoint: Option<Vec<u8>>) -> StepResult {
        StepResult::Continue
    }

    fn handle(&mut self, msg: Envelope, ctx: &mut TurnContext) -> StepResult {
        match self.state {
            AnalysisState::Init => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    // Try to parse as setup JSON.
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(text) {
                        if val.get("type").and_then(|t| t.as_str()) == Some("setup") {
                            // Extract analyzer_pids.
                            if let Some(pids) = val.get("analyzer_pids").and_then(|v| v.as_array())
                            {
                                self.analyzer_pids = pids
                                    .iter()
                                    .filter_map(|v| v.as_u64())
                                    .map(Pid::from_raw)
                                    .collect();
                            }

                            // Extract pattern_pid.
                            if let Some(pid) = val.get("pattern_pid").and_then(|v| v.as_u64()) {
                                self.pattern_pid = Pid::from_raw(pid);
                            }

                            // Extract synthesizer_pid.
                            if let Some(pid) = val.get("synthesizer_pid").and_then(|v| v.as_u64())
                            {
                                self.synthesizer_pid = Pid::from_raw(pid);
                            }

                            // Extract files and distribute to analyzers.
                            let files = val
                                .get("files")
                                .and_then(|v| v.as_array())
                                .cloned()
                                .unwrap_or_default();

                            // Number of files we can actually analyze is bounded by
                            // available analyzers.
                            let distributable =
                                std::cmp::min(files.len(), self.analyzer_pids.len());
                            self.analyzers_expected = distributable;

                            for (i, file_val) in files.iter().enumerate().take(distributable) {
                                let name = file_val
                                    .get("name")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("unknown");
                                let content = file_val
                                    .get("content")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("");
                                let payload = serde_json::json!({
                                    "file": name,
                                    "content": content,
                                });
                                ctx.send_text(self.analyzer_pids[i], payload.to_string());
                            }

                            self.state = AnalysisState::WaitingSummaries;
                            return StepResult::Continue;
                        }
                    }

                    // Not a setup message in Init — ignore.
                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            AnalysisState::WaitingSummaries => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    self.summaries.push(text.clone());
                    self.summaries_collected += 1;

                    if self.summaries_collected >= self.analyzers_expected {
                        // Build combined summaries and send to pattern detector.
                        let combined = serde_json::json!(self.summaries).to_string();
                        ctx.send_text(self.pattern_pid, combined);
                        self.state = AnalysisState::WaitingPatterns;
                    }
                    StepResult::Continue
                }
                EnvelopePayload::Signal(Signal::ExitLinked(_pid, _reason)) => {
                    self.analyzers_expected = self.analyzers_expected.saturating_sub(1);

                    if self.summaries_collected >= self.analyzers_expected
                        && self.summaries_collected >= 2
                    {
                        // Enough summaries to proceed.
                        let combined = serde_json::json!(self.summaries).to_string();
                        ctx.send_text(self.pattern_pid, combined);
                        self.state = AnalysisState::WaitingPatterns;
                    } else if self.analyzers_expected < 2 {
                        self.state = AnalysisState::Done;
                        return StepResult::Done(Reason::Custom(
                            "insufficient summaries".to_string(),
                        ));
                    }
                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            AnalysisState::WaitingPatterns => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    self.patterns = text.clone();

                    // Build final input: summaries + patterns.
                    let input = serde_json::json!({
                        "summaries": self.summaries,
                        "patterns": self.patterns,
                    })
                    .to_string();
                    ctx.send_text(self.synthesizer_pid, input);
                    self.state = AnalysisState::WaitingReport;
                    StepResult::Continue
                }
                _ => StepResult::Continue,
            },

            AnalysisState::WaitingReport => match &msg.payload {
                EnvelopePayload::User(Payload::Text(text)) => {
                    tracing::info!(
                        "coordinator received final report ({} bytes)",
                        text.len()
                    );
                    self.state = AnalysisState::Done;
                    StepResult::Done(Reason::Normal)
                }
                _ => StepResult::Continue,
            },

            AnalysisState::Done => StepResult::Continue,
        }
    }

    fn terminate(&mut self, _reason: &Reason) {}

    fn snapshot(&self) -> Option<Vec<u8>> {
        let snap = serde_json::json!({
            "summaries": self.summaries,
            "summaries_collected": self.summaries_collected,
            "analyzers_expected": self.analyzers_expected,
            "patterns": self.patterns,
        });
        serde_json::to_vec(&snap).ok()
    }

    fn restore(&mut self, state: &[u8]) -> Result<(), String> {
        let val: serde_json::Value =
            serde_json::from_slice(state).map_err(|e| e.to_string())?;
        if let Some(arr) = val.get("summaries").and_then(|v| v.as_array()) {
            self.summaries = arr
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
        }
        if let Some(n) = val.get("summaries_collected").and_then(|v| v.as_u64()) {
            self.summaries_collected = n as usize;
        }
        if let Some(n) = val.get("analyzers_expected").and_then(|v| v.as_u64()) {
            self.analyzers_expected = n as usize;
        }
        if let Some(s) = val.get("patterns").and_then(|v| v.as_str()) {
            self.patterns = s.to_string();
        }
        self.state = AnalysisState::WaitingSummaries;
        Ok(())
    }

    fn meta(&self) -> Option<BehaviorMeta> {
        Some(BehaviorMeta {
            module: "codeanalysis::coordinator".to_string(),
            version: "1.0.0".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::turn_context::TurnIntent;
    use crate::pid::Pid;

    fn make_setup_json(
        analyzer_pids: &[u64],
        pattern_pid: u64,
        synthesizer_pid: u64,
        files: &[(&str, &str)],
    ) -> String {
        let file_objs: Vec<serde_json::Value> = files
            .iter()
            .map(|(name, content)| {
                serde_json::json!({ "name": name, "content": content })
            })
            .collect();
        serde_json::json!({
            "type": "setup",
            "analyzer_pids": analyzer_pids,
            "pattern_pid": pattern_pid,
            "synthesizer_pid": synthesizer_pid,
            "files": file_objs,
        })
        .to_string()
    }

    #[test]
    fn test_coordinator_distributes_file_contents() {
        let mut coord = AnalysisCoordinator::new();
        coord.init(None);

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        let setup = make_setup_json(
            &[10, 11, 12, 13],
            20,
            30,
            &[
                ("lib.rs", "pub mod core;"),
                ("error.rs", "pub enum Error {}"),
                ("pid.rs", "pub struct Pid(u64);"),
                ("main.rs", "fn main() {}"),
            ],
        );

        let msg = Envelope::text(self_pid, &setup);
        let result = coord.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue after setup, got {:?}",
            result
        );
        assert_eq!(coord.state, AnalysisState::WaitingSummaries);
        assert_eq!(coord.analyzers_expected, 4);
        assert_eq!(coord.analyzer_pids.len(), 4);

        // Should have sent 4 messages (one per file/analyzer).
        assert_eq!(ctx.intent_count(), 4);
        let intents = ctx.take_intents();
        for intent in &intents {
            match intent {
                TurnIntent::SendMessage(env) => {
                    if let EnvelopePayload::User(Payload::Text(text)) = &env.payload {
                        let val: serde_json::Value = serde_json::from_str(text).unwrap();
                        assert!(val.get("file").is_some(), "missing 'file' field");
                        assert!(val.get("content").is_some(), "missing 'content' field");
                    } else {
                        panic!("expected text payload in file distribution");
                    }
                }
                other => panic!("expected SendMessage, got {:?}", other),
            }
        }
    }

    #[test]
    fn test_coordinator_collects_summaries() {
        let mut coord = AnalysisCoordinator::new();
        coord.analyzer_pids = vec![
            Pid::from_raw(10),
            Pid::from_raw(11),
            Pid::from_raw(12),
            Pid::from_raw(13),
        ];
        coord.pattern_pid = Pid::from_raw(20);
        coord.synthesizer_pid = Pid::from_raw(30);
        coord.analyzers_expected = 4;
        coord.state = AnalysisState::WaitingSummaries;

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // Send 4 summaries.
        for i in 0u64..4 {
            let analyzer_pid = Pid::from_raw(10 + i);
            let msg = Envelope::text(self_pid, format!("Summary of module {}", i))
                .with_from(analyzer_pid);
            let result = coord.handle(msg, &mut ctx);
            assert!(
                matches!(result, StepResult::Continue),
                "expected Continue, got {:?}",
                result
            );
        }

        // After 4th summary, state should be WaitingPatterns.
        assert_eq!(coord.state, AnalysisState::WaitingPatterns);
        assert_eq!(coord.summaries_collected, 4);
        assert_eq!(coord.summaries.len(), 4);

        // Should have emitted 1 intent (send combined summaries to pattern detector).
        assert_eq!(ctx.intent_count(), 1);
        let intents = ctx.take_intents();
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, Pid::from_raw(20)); // pattern_pid
            }
            other => panic!("expected SendMessage to pattern detector, got {:?}", other),
        }
    }

    #[test]
    fn test_coordinator_handles_patterns() {
        let mut coord = AnalysisCoordinator::new();
        coord.pattern_pid = Pid::from_raw(20);
        coord.synthesizer_pid = Pid::from_raw(30);
        coord.state = AnalysisState::WaitingPatterns;
        coord.summaries = vec!["summary1".to_string(), "summary2".to_string()];

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        let msg = Envelope::text(self_pid, "Detected patterns: error handling, actor model")
            .with_from(Pid::from_raw(20));
        let result = coord.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue, got {:?}",
            result
        );
        assert_eq!(coord.state, AnalysisState::WaitingReport);
        assert_eq!(
            coord.patterns,
            "Detected patterns: error handling, actor model"
        );

        // Should have sent combined input to synthesizer.
        assert_eq!(ctx.intent_count(), 1);
        let intents = ctx.take_intents();
        match &intents[0] {
            TurnIntent::SendMessage(env) => {
                assert_eq!(env.to, Pid::from_raw(30)); // synthesizer_pid
                if let EnvelopePayload::User(Payload::Text(text)) = &env.payload {
                    let val: serde_json::Value = serde_json::from_str(text).unwrap();
                    assert!(val.get("summaries").is_some());
                    assert!(val.get("patterns").is_some());
                } else {
                    panic!("expected text payload to synthesizer");
                }
            }
            other => panic!("expected SendMessage to synthesizer, got {:?}", other),
        }
    }

    #[test]
    fn test_coordinator_completes_on_report() {
        let mut coord = AnalysisCoordinator::new();
        coord.state = AnalysisState::WaitingReport;

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        let msg = Envelope::text(self_pid, "Final architecture report: ...")
            .with_from(Pid::from_raw(30));
        let result = coord.handle(msg, &mut ctx);

        assert!(
            matches!(result, StepResult::Done(Reason::Normal)),
            "expected Done(Normal), got {:?}",
            result
        );
        assert_eq!(coord.state, AnalysisState::Done);
    }

    #[test]
    fn test_coordinator_handles_analyzer_crash() {
        let mut coord = AnalysisCoordinator::new();
        coord.analyzer_pids = vec![
            Pid::from_raw(10),
            Pid::from_raw(11),
            Pid::from_raw(12),
            Pid::from_raw(13),
        ];
        coord.pattern_pid = Pid::from_raw(20);
        coord.synthesizer_pid = Pid::from_raw(30);
        coord.analyzers_expected = 4;
        coord.state = AnalysisState::WaitingSummaries;
        // Two summaries already collected.
        coord.summaries_collected = 2;
        coord.summaries = vec!["summary1".to_string(), "summary2".to_string()];

        let self_pid = Pid::from_raw(1);
        let mut ctx = TurnContext::new(self_pid);

        // First crash: 4 -> 3 expected. 2 collected < 3, so stay in WaitingSummaries.
        let crashed_pid = Pid::from_raw(12);
        let signal = Signal::ExitLinked(crashed_pid, Reason::Custom("crashed".to_string()));
        let msg = Envelope::signal(self_pid, signal);
        let result = coord.handle(msg, &mut ctx);
        assert!(
            matches!(result, StepResult::Continue),
            "expected Continue, got {:?}",
            result
        );
        assert_eq!(coord.analyzers_expected, 3);
        assert_eq!(coord.state, AnalysisState::WaitingSummaries);

        // Second crash: 3 -> 2 expected. 2 collected >= 2, proceed to patterns.
        let crashed_pid2 = Pid::from_raw(13);
        let signal2 = Signal::ExitLinked(crashed_pid2, Reason::Custom("crashed".to_string()));
        let msg2 = Envelope::signal(self_pid, signal2);
        let result2 = coord.handle(msg2, &mut ctx);
        assert!(
            matches!(result2, StepResult::Continue),
            "expected Continue, got {:?}",
            result2
        );
        assert_eq!(coord.analyzers_expected, 2);
        assert_eq!(coord.state, AnalysisState::WaitingPatterns);

        // Should have sent combined summaries to pattern detector.
        assert!(ctx.intent_count() > 0, "expected send to pattern detector");
    }
}
