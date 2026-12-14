use digitrade_gateway::recording::{ReplayControl, read_recording, replay_file};
use digitrade_gateway::upstream::MarketEvent;
use std::path::PathBuf;

#[test]
fn committed_crypto_sample_decodes_and_contains_live_trade_quote_clock() {
    let events = read_recording(&PathBuf::from("recordings/sample-crypto.jsonl.zst")).unwrap();
    assert!(events.len() > 100);
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MarketEvent::Trade { symbol, .. } if symbol == "BTC/USD"))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MarketEvent::Quote { symbol, .. } if symbol == "BTC/USD"))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MarketEvent::Clock { .. }))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MarketEvent::Status { .. }))
    );
}

#[tokio::test]
async fn replayer_preserves_event_order_and_original_timestamps() {
    let control = ReplayControl::new(10.0);
    let (tx, mut rx) = tokio::sync::mpsc::channel(512);
    let path = PathBuf::from("recordings/sample-crypto.jsonl.zst");
    let expected = read_recording(&path).unwrap();
    let task = tokio::spawn(replay_file(path, control, tx, false));
    for expected_event in expected.iter().take(20) {
        let actual = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&actual, expected_event);
    }
    task.abort();
}

#[test]
fn committed_crypto_sample_converts_to_valid_scanningserver_replay() {
    let events = read_recording(&PathBuf::from("recordings/sample-crypto.jsonl.zst")).unwrap();
    let conversion =
        digitrade_gateway::replay_interop::convert_events(&events, &["30s".into(), "1m".into()])
            .unwrap();
    digitrade_gateway::replay_interop::validate_scanning_lines(&conversion.lines).unwrap();
    assert!(conversion.stats.output_lines > 100);
    assert!(
        conversion
            .lines
            .iter()
            .any(|line| line["subject"] == "md.trade.BTC-USD")
    );
    assert!(
        conversion
            .lines
            .iter()
            .any(|line| line["subject"] == "md.quote.BTC-USD")
    );
    assert!(
        conversion
            .lines
            .iter()
            .any(|line| line["subject"] == "md.status")
    );
}
