// src/competition.rs
//
// Competition state machine.
//
// Life-cycle per district:
//   [Idle] → Incoming alert → [Active] → AllClear → [Finished] → next alert → [Active] ...
//
// Each round holds:
//   - 5 scrambles per WCA event (shared by all competitors in the district)
//   - Per-competitor results: 5 attempt times per event → Ao5 score
//
// Leaderboard is per-event, sorted by Ao5.

use std::collections::HashMap;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use std::sync::Arc;
use uuid::Uuid;

use crate::districts::District;
use crate::scramble::{generate_round_scrambles, RoundScrambles, calculate_ao5, SCRAMBLES_PER_EVENT};

// ────────────────────────────────────────────────────────────
// Data types
// ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum CompStatus {
    Idle,
    Active,
    Finished,
}

/// One competitor's results for a single WCA event within a round.
/// They submit one attempt at a time (1 through 5).
/// Ao5 is calculated once all 5 are in.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventResult {
    pub event_id:  String,
    /// Times in ms per attempt, index 0 = attempt 1
    pub times_ms:  Vec<u64>,
    /// Per-attempt DNF flags
    pub dnf_flags: Vec<bool>,
    /// Some(ms) once all 5 attempts are submitted, None until then
    pub ao5_ms:    Option<u64>,
}

impl EventResult {
    pub fn new(event_id: &str) -> Self {
        Self {
            event_id:  event_id.to_string(),
            times_ms:  Vec::with_capacity(SCRAMBLES_PER_EVENT),
            dnf_flags: Vec::with_capacity(SCRAMBLES_PER_EVENT),
            ao5_ms:    None,
        }
    }

    /// Add one attempt. Returns true if this was the 5th (Ao5 now available).
    pub fn add_attempt(&mut self, time_ms: u64, dnf: bool) -> bool {
        self.times_ms.push(time_ms);
        self.dnf_flags.push(dnf);

        if self.times_ms.len() == SCRAMBLES_PER_EVENT {
            // For Ao5: DNF counts as a very large time
            let effective: Vec<u64> = self.times_ms.iter().zip(self.dnf_flags.iter())
                .map(|(&t, &d)| if d { u64::MAX / 2 } else { t })
                .collect();
            self.ao5_ms = calculate_ao5(&effective);
            return true;
        }
        false
    }

    pub fn is_complete(&self) -> bool {
        self.times_ms.len() >= SCRAMBLES_PER_EVENT
    }
}

/// One competitor's full result set across all events in a round.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompetitorResult {
    pub id:              Uuid,
    pub competitor_id:   String,
    pub competitor_name: String,
    /// Keyed by WCA event ID
    pub events:          HashMap<String, EventResult>,
    pub registered_at:   DateTime<Utc>,
}

impl CompetitorResult {
    pub fn new(competitor_id: String, competitor_name: String) -> Self {
        Self {
            id:              Uuid::new_v4(),
            competitor_id,
            competitor_name,
            events:          HashMap::new(),
            registered_at:   Utc::now(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Round {
    pub id:           Uuid,
    pub round_number: u32,
    /// 5 scrambles per event, generated when round opens
    pub scrambles:    RoundScrambles,
    pub status:       CompStatus,
    pub started_at:   Option<DateTime<Utc>>,
    pub finished_at:  Option<DateTime<Utc>>,
    /// All competitors and their results, keyed by WCA ID
    pub results:      HashMap<String, CompetitorResult>,
    pub triggered_by: String,
}

impl Round {
    /// Leaderboard for a specific event, sorted by Ao5 (best first).
    /// Competitors who haven't finished all 5 attempts are excluded.
    pub fn leaderboard_for_event(&self, event_id: &str) -> Vec<serde_json::Value> {
        let mut entries: Vec<(&CompetitorResult, u64)> = self.results.values()
            .filter_map(|r| {
                r.events.get(event_id)
                    .and_then(|e| e.ao5_ms)
                    .map(|ao5| (r, ao5))
            })
            .collect();

        entries.sort_by_key(|(_, ao5)| *ao5);

        entries.into_iter().enumerate().map(|(i, (r, ao5))| serde_json::json!({
            "rank":            i + 1,
            "competitor_id":   r.competitor_id,
            "competitor_name": r.competitor_name,
            "ao5_ms":          ao5,
            "attempts":        r.events[event_id].times_ms,
            "dnf_flags":       r.events[event_id].dnf_flags,
        })).collect()
    }

    /// Full leaderboard across all events.
    pub fn full_leaderboard(&self) -> serde_json::Value {
        let event_ids: Vec<String> = self.scrambles.keys().cloned().collect();
        let mut board = serde_json::Map::new();
        for event_id in &event_ids {
            board.insert(event_id.clone(), serde_json::json!(self.leaderboard_for_event(event_id)));
        }
        serde_json::Value::Object(board)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DistrictState {
    pub district:      District,
    pub current_round: Option<Round>,
    pub total_comps:   u32,
}

impl DistrictState {
    pub fn new(district: District) -> Self {
        Self { district, current_round: None, total_comps: 0 }
    }

    pub fn status(&self) -> CompStatus {
        self.current_round.as_ref()
            .map(|r| r.status.clone())
            .unwrap_or(CompStatus::Idle)
    }
}

// ────────────────────────────────────────────────────────────
// CompetitionManager
// ────────────────────────────────────────────────────────────

pub type SharedState = Arc<RwLock<CompetitionManager>>;

pub struct CompetitionManager {
    pub districts: HashMap<String, DistrictState>,
    pub event_tx:  tokio::sync::broadcast::Sender<StateChangeEvent>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StateChangeEvent {
    pub district:   String,
    pub event_type: String,
    pub payload:    serde_json::Value,
}

impl CompetitionManager {
    pub fn new() -> (Self, tokio::sync::broadcast::Receiver<StateChangeEvent>) {
        let (tx, rx) = tokio::sync::broadcast::channel(256);
        let mut districts = HashMap::new();
        for d in [District::Merkaz, District::Darom, District::Tsafon] {
            districts.insert(d.to_string(), DistrictState::new(d));
        }
        (CompetitionManager { districts, event_tx: tx }, rx)
    }

    /// Open a new competition round for a district.
    /// Generates 5 scrambles for every WCA event.
    pub async fn open_competition(&mut self, district_key: &str, oref_id: &str) {
        let state = match self.districts.get_mut(district_key) {
            Some(s) => s,
            None => return,
        };

        if state.status() == CompStatus::Active {
            tracing::info!("District {} already active, skipping open", district_key);
            return;
        }

        let round_number = state.total_comps + 1;

        tracing::info!("Generating scrambles for district {} round {}...", district_key, round_number);
        let scrambles = generate_round_scrambles().await;
        tracing::info!("Scrambles ready — {} events", scrambles.len());

        // Build a summary of scrambles to broadcast (just the move strings)
        let scramble_summary: HashMap<String, Vec<String>> = scrambles.iter()
            .map(|(event_id, es)| {
                (event_id.clone(), es.scrambles.iter().map(|s| s.moves.clone()).collect())
            })
            .collect();

        let round = Round {
            id:           Uuid::new_v4(),
            round_number,
            scrambles,
            status:       CompStatus::Active,
            started_at:   Some(Utc::now()),
            finished_at:  None,
            results:      HashMap::new(),
            triggered_by: oref_id.to_string(),
        };

        let round_id = round.id;
        state.current_round = Some(round);
        state.total_comps += 1;

        let _ = self.event_tx.send(StateChangeEvent {
            district:   district_key.to_string(),
            event_type: "comp_opened".to_string(),
            payload:    serde_json::json!({
                "round_id":     round_id,
                "round_number": round_number,
                "scrambles":    scramble_summary,
                "oref_id":      oref_id,
            }),
        });
    }

    /// Close the current round, publish results.
    pub fn close_competition(&mut self, district_key: &str) {
        let state = match self.districts.get_mut(district_key) {
            Some(s) => s,
            None => return,
        };

        let round = match state.current_round.take() {
            Some(mut r) => {
                r.status = CompStatus::Finished;
                r.finished_at = Some(Utc::now());
                r
            }
            None => {
                tracing::warn!("AllClear for {} but no active round", district_key);
                return;
            }
        };

        tracing::info!("Closing round {} for {} — {} competitors", round.round_number, district_key, round.results.len());

        let leaderboard = round.full_leaderboard();
        let round_id = round.id;
        let round_number = round.round_number;

        let _ = self.event_tx.send(StateChangeEvent {
            district:   district_key.to_string(),
            event_type: "comp_finished".to_string(),
            payload:    serde_json::json!({
                "round_id":     round_id,
                "round_number": round_number,
                "leaderboard":  leaderboard,
            }),
        });
    }

    /// Submit a single attempt for one event.
    /// Competitors submit attempt by attempt (1→2→3→4→5) per event.
    pub fn submit_attempt(
        &mut self,
        district_key: &str,
        competitor_id: String,
        competitor_name: String,
        event_id: String,
        time_ms: u64,
        dnf: bool,
    ) -> std::result::Result<AttemptResult, &'static str> {
        let state = self.districts.get_mut(district_key).ok_or("Unknown district")?;
        let round = state.current_round.as_mut().ok_or("No active round")?;
        if round.status != CompStatus::Active { return Err("Round is not active"); }

        // Validate event exists in this round's scramble set
        if !round.scrambles.contains_key(&event_id) {
            return Err("Unknown event");
        }

        // Get or create competitor entry
        let competitor = round.results
            .entry(competitor_id.clone())
            .or_insert_with(|| CompetitorResult::new(competitor_id.clone(), competitor_name.clone()));

        // Get or create event result for this competitor
        let event_result = competitor.events
            .entry(event_id.clone())
            .or_insert_with(|| EventResult::new(&event_id));

        if event_result.is_complete() {
            return Err("All 5 attempts already submitted for this event");
        }

        let attempt_number = event_result.times_ms.len() + 1;
        let is_final = event_result.add_attempt(time_ms, dnf);
        let ao5 = event_result.ao5_ms;

        let _ = self.event_tx.send(StateChangeEvent {
            district:   district_key.to_string(),
            event_type: "attempt_submitted".to_string(),
            payload:    serde_json::json!({
                "competitor_id":   competitor_id,
                "competitor_name": competitor_name,
                "event_id":        event_id,
                "attempt_number":  attempt_number,
                "time_ms":         time_ms,
                "dnf":             dnf,
                "ao5_ms":          ao5,
                "event_complete":  is_final,
            }),
        });

        Ok(AttemptResult { attempt_number, ao5_ms: ao5, event_complete: is_final })
    }
}

#[derive(Debug, Serialize)]
pub struct AttemptResult {
    pub attempt_number: usize,
    /// Some once all 5 attempts are in
    pub ao5_ms:         Option<u64>,
    pub event_complete: bool,
}
