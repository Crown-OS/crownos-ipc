use std::os::unix::net::UnixStream;

use crownos_ipc::{ConnLimits, Connection, Kind};

#[test]
fn one_slot_inbox_resumes_a_pipeline_in_order() -> Result<(), Box<dyn std::error::Error>> {
    let (producer, consumer) = UnixStream::pair()?;
    let mut sender = Connection::from_stream(producer, ConnLimits::default())?;
    let mut receiver = Connection::from_stream(
        consumer,
        ConnLimits {
            max_inbox: 1,
            ..ConnLimits::default()
        },
    )?;
    for id in 1..=3 {
        sender.send(Kind::Request, 42, id, b"query", vec![])?;
    }
    sender.handle_writable()?;

    for id in 1..=3 {
        assert!(receiver.interest().read);
        assert_eq!(receiver.handle_readable()?, 1);
        assert!(!receiver.interest().read);
        let message = receiver.next_message().ok_or("missing request")?;
        assert_eq!(message.req_id, id);
        assert_eq!(message.payload, b"query");
    }
    assert_eq!(receiver.handle_readable()?, 0);
    Ok(())
}

#[test]
fn mixed_payloads_cross_read_boundaries_without_losing_a_frame()
-> Result<(), Box<dyn std::error::Error>> {
    let (producer, consumer) = UnixStream::pair()?;
    let mut sender = Connection::from_stream(producer, ConnLimits::default())?;
    let mut receiver = Connection::from_stream(
        consumer,
        ConnLimits {
            max_inbox: 2,
            ..ConnLimits::default()
        },
    )?;
    let large = vec![0x5a; 70_001];
    sender.send(Kind::Request, 42, 1, &large, vec![])?;
    sender.send(Kind::Request, 42, 2, b"", vec![])?;
    sender.send(Kind::Request, 42, 3, b"tail", vec![])?;
    for _ in 0..64 {
        sender.handle_writable()?;
        if receiver.handle_readable()? == 2 && !sender.interest().write {
            break;
        }
    }
    assert!(!receiver.interest().read);
    let first = receiver.next_message().ok_or("missing large frame")?;
    assert_eq!(first.payload.len(), large.len());
    assert!(first.payload == large);
    assert_eq!(receiver.handle_readable()?, 2);
    let empty = receiver.next_message().ok_or("missing empty frame")?;
    assert_eq!(empty.req_id, 2);
    assert!(empty.payload.is_empty());
    let tail = receiver.next_message().ok_or("missing tail")?;
    assert_eq!(tail.payload, b"tail");
    Ok(())
}
