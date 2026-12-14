use digitrade_gateway::recording::read_recording;
use digitrade_gateway::upstream::MarketEvent;

fn event_time(event: &MarketEvent) -> i64 {
    match event {
        MarketEvent::Clock { ts_ms, .. } => *ts_ms,
        MarketEvent::Trade { ts_recv, .. }
        | MarketEvent::Quote { ts_recv, .. }
        | MarketEvent::Depth { ts_recv, .. }
        | MarketEvent::Status { ts_recv, .. } => *ts_recv,
    }
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .expect("usage: inspect-recording <file.jsonl.zst>");
    let events = read_recording(path.as_ref()).unwrap_or_else(|e| panic!("{e}"));
    let mut counts = std::collections::BTreeMap::<&str, usize>::new();
    let mut symbols = std::collections::BTreeSet::new();
    for event in &events {
        let kind = match event {
            MarketEvent::Clock { .. } => "clock",
            MarketEvent::Trade { symbol, .. } => {
                symbols.insert(symbol.clone());
                "trade"
            }
            MarketEvent::Quote { symbol, .. } => {
                symbols.insert(symbol.clone());
                "quote"
            }
            MarketEvent::Depth { symbol, .. } => {
                symbols.insert(symbol.clone());
                "depth"
            }
            MarketEvent::Status { .. } => "status",
        };
        *counts.entry(kind).or_insert(0) += 1;
    }
    println!(
        "events={} first={} last={} span_ms={} counts={counts:?} symbols={symbols:?}",
        events.len(),
        events.first().map(event_time).unwrap_or_default(),
        events.last().map(event_time).unwrap_or_default(),
        events.last().map(event_time).unwrap_or_default()
            - events.first().map(event_time).unwrap_or_default()
    );
}
