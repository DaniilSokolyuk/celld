// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

use celld_logic::schedule::WebSocketCloseScanner;

/// A node that stops lets the frame on its way end, and says its close there.
#[test]
fn a_scanner_finds_the_end_of_the_frame_on_its_way() {
    // A text of 3 bytes, a binary message of 200, and an empty text.
    let mut stream = vec![0x81, 3, b'a', b'b', b'c', 0x82, 126, 0, 200];
    stream.extend([0x88; 200]);
    stream.extend([0x81, 0]);
    let ends = [5, 209, 211];
    for start in 0..stream.len() {
        let mut scanner = WebSocketCloseScanner::default();
        scanner.observe(&stream[..start]);
        let end = ends.iter().find(|end| **end > start).unwrap();
        let found = scanner.observe_frame_end(&stream[start..]);
        assert_eq!(found, Some(end - start), "from {start}");
        assert!(scanner.can_append_close());
    }
    let mut scanner = WebSocketCloseScanner::default();
    assert_eq!(scanner.observe_frame_end(&stream[..4]), None);
    // No close can follow the close of the owner.
    let mut scanner = WebSocketCloseScanner::default();
    assert_eq!(scanner.observe_frame_end(&[0x88, 0, 0x81, 0]), None);
}
