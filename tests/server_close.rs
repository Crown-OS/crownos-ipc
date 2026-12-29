//! A client can send its last messages and exit before the server writes to it.

#[path = "server_close/restart.rs"]
mod restart;
mod support;

use std::sync::mpsc;
use std::time::Duration;

use crownos_ipc::{
    Client, Error, Limits, Message, PeerId, RemoteError, Server, ServiceBuilder, blocking,
};
use support::{TestDirectory, test_directory};

crownos_ipc::protocol! {
    pub mod transfer: "transfer" {
        fn snapshot() -> Vec<u8>;
        notify progress(value: u32);
        event Changed { value: u32 };
    }
}

const VALUES: [u32; 5] = [1, 123, 456, 78_901, 0];
const DEADLINE: Duration = Duration::from_secs(3);

#[derive(Default)]
struct Recorder(Vec<u32>);

impl transfer::Handler for Recorder {
    fn snapshot(&mut self) -> Result<Vec<u8>, RemoteError> {
        Err(RemoteError::handler("the tests reply to snapshot directly"))
    }

    fn progress(&mut self, value: u32) {
        self.0.push(value);
    }
}

fn bind(limits: Limits) -> Result<(TestDirectory, Server), Error> {
    let directory = test_directory("server-close");
    let server = ServiceBuilder::new(transfer::SERVICE)
        .directory(&*directory)
        .limits(limits)
        .build()?;
    Ok((directory, server))
}

fn send_values_and_exit(mut client: Client) -> Result<(), Error> {
    for value in VALUES {
        client.notify::<transfer::progress>(&transfer::progress { value }, vec![])?;
    }
    Ok(())
}

fn with_final_messages(
    check: impl FnOnce(&mut Server, PeerId) -> Result<(), Error>,
) -> Result<(), Error> {
    let (directory, mut server) = bind(Limits::default())?;
    let client = Client::connect_in(&directory, transfer::SERVICE)?;
    let peer = server.accept()?.ok_or(Error::Disconnected)?;
    send_values_and_exit(client)?;
    server.handle_readable(peer)?;
    assert!(
        server
            .peer_interest(peer)
            .is_some_and(|io| !io.read && !io.write)
    );

    let mut delivered = Recorder::default();
    let first = server.next_request(peer).ok_or(Error::Disconnected)?;
    transfer::dispatch(&mut delivered, &mut server, peer, first)?;
    check(&mut server, peer)?;
    while let Some(message) = server.next_request(peer) {
        transfer::dispatch(&mut delivered, &mut server, peer, message)?;
    }
    assert_eq!(delivered.0, VALUES);
    assert!(server.reap(peer));
    assert!(server.peer_interest(peer).is_none());
    Ok(())
}

#[test]
fn reap_waits_for_the_last_queued_message() -> Result<(), Error> {
    with_final_messages(|server, peer| {
        assert!(!server.reap(peer));
        Ok(())
    })
}

#[test]
fn repeated_readiness_after_eof_keeps_the_remaining_messages() -> Result<(), Error> {
    with_final_messages(|server, peer| server.handle_readable(peer))
}

#[test]
fn failed_emit_keeps_the_final_messages_of_an_exited_subscriber() -> Result<(), Error> {
    let mut limits = Limits::default();
    limits.conn.max_inbox = 2;
    let (directory, mut server) = bind(limits)?;
    let mut subscribe = || -> Result<(Client, PeerId), Error> {
        let mut client = Client::connect_in(&directory, transfer::SERVICE)?;
        let subscription = client.subscribe::<transfer::Changed>()?;
        let peer = server.accept()?.ok_or(Error::Disconnected)?;
        server.handle_readable(peer)?;
        assert!(server.next_request(peer).is_none());
        client.wait(subscription, Some(DEADLINE))?;
        Ok((client, peer))
    };
    let (exiting, exited_peer) = subscribe()?;
    let (mut remaining, _) = subscribe()?;
    send_values_and_exit(exiting)?;

    server.emit(&transfer::Changed { value: 7 })?;

    remaining.handle_readable()?;
    let event = remaining.next_event::<transfer::Changed>();
    assert_eq!(event.map(|changed| changed.value), Some(7));
    assert!(matches!(
        server.reply(exited_peer, 1, &[], vec![]),
        Err(Error::Disconnected)
    ));
    assert!(
        server
            .peer_interest(exited_peer)
            .is_some_and(|interest| interest.read && !interest.write)
    );
    let mut delivered = Recorder::default();
    for _ in VALUES {
        server.handle_readable(exited_peer)?;
        while let Some(message) = server.next_request(exited_peer) {
            transfer::dispatch(&mut delivered, &mut server, exited_peer, message)?;
        }
        if server.reap(exited_peer) {
            break;
        }
    }
    assert_eq!(delivered.0, VALUES);
    assert!(server.peer_interest(exited_peer).is_none());
    Ok(())
}

/// A stalled serve loop must not block the test process.
fn within_deadline(
    scenario: impl FnOnce() -> Result<(), Error> + Send + 'static,
) -> Result<(), Error> {
    let (finished, outcome) = mpsc::channel();
    std::thread::spawn(move || finished.send(scenario()));
    outcome
        .recv_timeout(DEADLINE)
        .unwrap_or(Err(Error::Timeout))
}

fn reply_that_stays_queued(
    server: &mut Server,
    peer: PeerId,
    message: &Message,
) -> Result<(), Error> {
    let socket = server.peer_fd(peer).ok_or(Error::Disconnected)?;
    rustix::net::sockopt::set_socket_send_buffer_size(socket, 4096)
        .map_err(std::io::Error::from)?;
    let snapshot = postcard::to_stdvec(&vec![0u8; 65_536])?;
    server.reply(peer, message.req_id, &snapshot, vec![])?;
    assert!(
        server
            .peer_interest(peer)
            .is_some_and(|interest| interest.write)
    );
    Ok(())
}

fn exit_with_a_queued_reply(outbox_slots: usize, reads_first: bool) -> Result<(), Error> {
    let mut limits = Limits::default();
    limits.conn.max_outbox_frames = outbox_slots;
    limits.conn.max_inbox = 1;
    let (directory, mut server) = bind(limits)?;
    let mut client = Client::connect_in(&directory, transfer::SERVICE)?;
    let _pending = client.start_request::<transfer::snapshot>(&transfer::snapshot {}, vec![])?;
    let mut exiting = Some(client);
    let mut delivered = Recorder::default();
    blocking::serve(&mut server, |server, peer, message| {
        if let Some(mut client) = exiting.take() {
            reply_that_stays_queued(server, peer, &message)?;
            if reads_first {
                client.handle_readable()?;
            }
            send_values_and_exit(client)?;
        } else {
            transfer::dispatch(&mut delivered, server, peer, message)?;
        }
        Ok(delivered.0.len() < VALUES.len())
    })?;
    assert_eq!(delivered.0, VALUES);
    Ok(())
}

#[test]
fn blocking_serve_dispatches_the_final_messages_after_a_failed_pending_reply() -> Result<(), Error>
{
    for outbox_slots in [1, 2] {
        for reads_first in [false, true] {
            within_deadline(move || exit_with_a_queued_reply(outbox_slots, reads_first))?;
        }
    }
    Ok(())
}

#[test]
fn blocking_serve_returns_a_failed_reply_that_dispatch_propagates() -> Result<(), Error> {
    within_deadline(|| {
        let (directory, mut server) = bind(Limits::default())?;
        let mut client = Client::connect_in(&directory, transfer::SERVICE)?;
        let _pending =
            client.start_request::<transfer::snapshot>(&transfer::snapshot {}, vec![])?;
        drop(client);
        let served = blocking::serve(&mut server, |server, peer, message| {
            server.reply(peer, message.req_id, &[], vec![])?;
            Ok(true)
        });
        assert!(matches!(served, Err(Error::Disconnected)));
        Ok(())
    })
}
