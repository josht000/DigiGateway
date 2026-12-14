//! Dump every feed-status event in a gateway recording with millisecond
//! timestamps so upstream stability/instability windows can be reconstructed.
//!
//! Usage: dump-statuses <file.jsonl.zst>

use digitrade_gateway::recording::read_recording;
use digitrade_gateway::upstream::MarketEvent;

fn main() {
    let path = std::env::args()
        .nth(1)
        .expect("usage: dump-statuses <file.jsonl.zst>");
    let events = read_recording(path.as_ref()).unwrap_or_else(|e| panic!("{e}"));
    for event in &events {
        if let MarketEvent::Status {
            feed,
            state,
            detail,
            ts_recv,
        } = event
        {
            println!("{ts_recv} {feed} {state:?} {detail}");
        }
    }
}
