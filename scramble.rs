// src/scramble.rs
//
// Generates a set of 5 scrambles per WCA event for each competition round.
// Every competitor in a district gets the same set — they do all 5, and
// their score is their Ao5 (average of 5, dropping best and worst).
//
// Scramble source priority:
//   1. scramble-web-api HTTP sidecar (set SCRAMBLE_API_URL=http://localhost:2020)
//   2. Built-in fallback per event (random-move, adequate for unofficial comps)

use tracing::{info, warn};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub const SCRAMBLES_PER_EVENT: usize = 5;

// ────────────────────────────────────────────────────────────
// All WCA events
// ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct WcaEvent {
    pub id:   &'static str,
    pub name: &'static str,
}

pub const ALL_WCA_EVENTS: &[WcaEvent] = &[
    WcaEvent { id: "222",    name: "2x2x2" },
    WcaEvent { id: "333",    name: "3x3x3" },
    WcaEvent { id: "444",    name: "4x4x4" },
    WcaEvent { id: "555",    name: "5x5x5" },
    WcaEvent { id: "666",    name: "6x6x6" },
    WcaEvent { id: "777",    name: "7x7x7" },
    WcaEvent { id: "333bf",  name: "3x3x3 Blindfolded" },
    WcaEvent { id: "333fm",  name: "3x3x3 Fewest Moves" },
    WcaEvent { id: "333oh",  name: "3x3x3 One-Handed" },
    WcaEvent { id: "clock",  name: "Clock" },
    WcaEvent { id: "minx",   name: "Megaminx" },
    WcaEvent { id: "pyram",  name: "Pyraminx" },
    WcaEvent { id: "skewb",  name: "Skewb" },
    WcaEvent { id: "sq1",    name: "Square-1" },
    WcaEvent { id: "444bf",  name: "4x4x4 Blindfolded" },
    WcaEvent { id: "555bf",  name: "5x5x5 Blindfolded" },
    WcaEvent { id: "333mbf", name: "3x3x3 Multi-Blind" },
];

// ────────────────────────────────────────────────────────────
// Data types
// ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Scramble {
    pub moves:   String,
    /// Attempt number 1–5
    pub attempt: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventScrambles {
    pub event_id:   String,
    pub event_name: String,
    /// Always exactly SCRAMBLES_PER_EVENT (5) scrambles
    pub scrambles:  Vec<Scramble>,
    pub source:     ScrambleSource,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ScrambleSource {
    ScrambleWebApi,
    Fallback,
}

/// Full set of scrambles for a round — one EventScrambles per WCA event
pub type RoundScrambles = HashMap<String, EventScrambles>;

// ────────────────────────────────────────────────────────────
// Ao5 scoring
// ────────────────────────────────────────────────────────────

/// Average of 5: drop best and worst, average the middle 3.
/// Returns None if fewer than 5 results provided.
pub fn calculate_ao5(times_ms: &[u64]) -> Option<u64> {
    if times_ms.len() < SCRAMBLES_PER_EVENT {
        return None;
    }
    let mut sorted = times_ms[..5].to_vec();
    sorted.sort_unstable();
    let middle: u64 = sorted[1..4].iter().sum();
    Some(middle / 3)
}

// ────────────────────────────────────────────────────────────
// Generation
// ────────────────────────────────────────────────────────────

/// Generate 5 scrambles for every WCA event.
/// Called once when a competition round opens for a district.
pub async fn generate_round_scrambles() -> RoundScrambles {
    let mut map = HashMap::new();
    for event in ALL_WCA_EVENTS {
        map.insert(event.id.to_string(), generate_event_scrambles(event).await);
    }
    map
}

async fn generate_event_scrambles(event: &WcaEvent) -> EventScrambles {
    if let Ok(url) = std::env::var("SCRAMBLE_API_URL") {
        match fetch_from_web_api(&url, event.id, SCRAMBLES_PER_EVENT).await {
            Ok(moves_list) => {
                info!("Got {} scrambles for {} from scramble-web-api", moves_list.len(), event.id);
                return EventScrambles {
                    event_id:   event.id.to_string(),
                    event_name: event.name.to_string(),
                    scrambles:  moves_list.into_iter().enumerate()
                                    .map(|(i, m)| Scramble { moves: m, attempt: i + 1 })
                                    .collect(),
                    source: ScrambleSource::ScrambleWebApi,
                };
            }
            Err(e) => warn!("scramble-web-api failed for {}: {} — using fallback", event.id, e),
        }
    }

    EventScrambles {
        event_id:   event.id.to_string(),
        event_name: event.name.to_string(),
        scrambles:  (1..=SCRAMBLES_PER_EVENT)
                        .map(|i| Scramble { moves: fallback_scramble(event.id), attempt: i })
                        .collect(),
        source: ScrambleSource::Fallback,
    }
}

async fn fetch_from_web_api(base_url: &str, event_id: &str, count: usize) -> anyhow::Result<Vec<String>> {
    let url = format!("{}/scramble?event={}&count={}", base_url, event_id, count);
    let resp = reqwest::get(&url).await?;
    if !resp.status().is_success() {
        return Err(anyhow::anyhow!("scramble-web-api returned {}", resp.status()));
    }
    let scrambles: Vec<String> = resp.json().await?;
    if scrambles.len() != count {
        return Err(anyhow::anyhow!("Expected {} scrambles, got {}", count, scrambles.len()));
    }
    Ok(scrambles)
}

// ────────────────────────────────────────────────────────────
// Fallback scramblers — one move set per event family
// ────────────────────────────────────────────────────────────

fn fallback_scramble(event_id: &str) -> String {
    match event_id {
        "222"                            => random_moves(MOVES_2X2,    11),
        "333" | "333oh" | "333bf"
        | "333fm" | "333mbf"             => random_moves(MOVES_3X3,    20),
        "444" | "444bf"                  => random_moves(MOVES_4X4,    40),
        "555" | "555bf"                  => random_moves(MOVES_5X5,    60),
        "666"                            => random_moves(MOVES_6X6,    80),
        "777"                            => random_moves(MOVES_7X7,   100),
        "pyram"                          => random_moves(MOVES_PYRAM,  11),
        "skewb"                          => random_moves(MOVES_SKEWB,  11),
        "minx"                           => random_moves(MOVES_MINX,   70),
        "clock"                          => random_moves(MOVES_CLOCK,  12),
        "sq1"                            => random_moves(MOVES_SQ1,    11),
        _                                => random_moves(MOVES_3X3,    20),
    }
}

const MOVES_2X2:   &[&str] = &["U","U'","U2","F","F'","F2","R","R'","R2"];
const MOVES_3X3:   &[&str] = &["U","U'","U2","D","D'","D2","L","L'","L2","R","R'","R2","F","F'","F2","B","B'","B2"];
const MOVES_4X4:   &[&str] = &["U","U'","U2","Uw","Uw'","Uw2","D","D'","D2","L","L'","L2","Lw","Lw'","Lw2","R","R'","R2","F","F'","F2","Fw","Fw'","Fw2","B","B'","B2"];
const MOVES_5X5:   &[&str] = &["U","U'","U2","Uw","Uw'","Uw2","3Uw","3Uw'","3Uw2","D","D'","D2","L","L'","L2","Lw","Lw'","Lw2","3Lw","3Lw'","3Lw2","R","R'","R2","F","F'","F2","Fw","Fw'","Fw2","B","B'","B2"];
const MOVES_6X6:   &[&str] = &["U","U'","U2","Uw","Uw'","Uw2","3Uw","3Uw'","3Uw2","D","D'","D2","Dw","Dw'","Dw2","L","L'","L2","Lw","Lw'","Lw2","R","R'","R2","Rw","Rw'","Rw2","F","F'","F2","Fw","Fw'","Fw2","B","B'","B2"];
const MOVES_7X7:   &[&str] = &["U","U'","U2","Uw","Uw'","Uw2","3Uw","3Uw'","3Uw2","D","D'","D2","Dw","Dw'","Dw2","3Dw","3Dw'","3Dw2","L","L'","L2","Lw","Lw'","Lw2","3Lw","3Lw'","3Lw2","R","R'","R2","Rw","Rw'","Rw2","3Rw","3Rw'","3Rw2","F","F'","F2","Fw","Fw'","Fw2","B","B'","B2"];
const MOVES_PYRAM: &[&str] = &["U","U'","L","L'","R","R'","B","B'","u","u'","l","l'","r","r'","b","b'"];
const MOVES_SKEWB: &[&str] = &["U","U'","R","R'","L","L'","B","B'","F","F'"];
const MOVES_MINX:  &[&str] = &["U","U'","D","D'","L","L'","R","R'","F","F'","BL","BL'","BR","BR'"];
const MOVES_CLOCK: &[&str] = &["UR","UL","DR","DL","U","R","D","L","ALL","+","-"];
const MOVES_SQ1:   &[&str] = &["(1,0)","(2,0)","(3,0)","(4,0)","(5,0)","(6,0)","(-1,0)","(-2,0)","(-3,0)","(-4,0)","(-5,0)","(-6,0)","(0,1)","(0,2)","(0,3)","(0,4)","(0,5)","(0,6)","(0,-1)","(0,-2)","(0,-3)","(0,-4)","(0,-5)","(0,-6)","/"];

fn random_moves(move_set: &[&str], length: usize) -> String {
    let mut rng = xorshift_seed();
    let mut moves = Vec::with_capacity(length);
    let mut last_face = "";
    for _ in 0..length {
        for _ in 0..20 {
            let m = move_set[xorshift_next(&mut rng) % move_set.len()];
            let face = m.split(|c: char| !c.is_alphabetic()).next().unwrap_or(m);
            if face != last_face {
                last_face = face;
                moves.push(m);
                break;
            }
        }
    }
    moves.join(" ")
}

fn xorshift_seed() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().subsec_nanos() as u64
        ^ 0x9e3779b97f4a7c15
}

fn xorshift_next(state: &mut u64) -> usize {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    (x & 0x7fff) as usize
}
