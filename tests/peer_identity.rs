//! Who a server sees: the caller in a `PeerHandler`, the sender check of
//! `verify_sender_per_frame`, and peers dropped on revocation.

use std::io::Read as _;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};

use crownos_ipc::{Caller, Error, PeerId, RemoteError, Server, ServiceBuilder};

mod support;

use support::TestDirectory;

const SERVICE: &str = "peertest";
const CHILD_SOCKET_DIRECTORY: &str = "CROWNOS_IPC_TEST_CHILD_DIRECTORY";

crownos_ipc::protocol! {
    pub mod peertest: "peertest" {
        fn whoami() -> (u32, i32);
        notify mark(value: u32);
        notify hand_over() fds(file);
        event Revealed { secret: u32 };
    }

    pub mod events_only: "eventsonly" {
        event Tick { count: u32 };
    }
}

#[derive(Default)]
struct Recorder {
    callers: Vec<(PeerId, u32, i32)>,
    marks: Vec<u32>,
}

impl peertest::PeerHandler for Recorder {
    fn whoami(&mut self, caller: Caller<'_>) -> Result<(u32, i32), RemoteError> {
        self.callers
            .push((caller.peer, caller.credentials.uid, caller.credentials.pid));
        Ok((caller.credentials.uid, caller.credentials.pid))
    }

    fn mark(&mut self, caller: Caller<'_>, value: u32) {
        self.callers
            .push((caller.peer, caller.credentials.uid, caller.credentials.pid));
        self.marks.push(value);
    }

    fn hand_over(&mut self, _caller: Caller<'_>, _file: OwnedFd) {}
}

fn test_directory() -> TestDirectory {
    support::test_directory("peer")
}

fn server(directory: &Path, verify_sender_per_frame: bool) -> Result<Server, Error> {
    ServiceBuilder::new(SERVICE)
        .directory(directory)
        .verify_sender_per_frame(verify_sender_per_frame)
        .build()
}

/// A server that checks each sender, or `None` on a kernel without pidfs,
/// where the check cannot run and the test is skipped.
fn verifying_server(directory: &Path) -> Result<Option<Server>, Error> {
    match server(directory, true) {
        Ok(server) => Ok(Some(server)),
        Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::Unsupported => {
            eprintln!("skipped: the kernel has no pidfs");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// Reads whatever arrived for `peer` and hands it to `recorder`.
fn pump(server: &mut Server, peer: PeerId, recorder: &mut Recorder) -> Result<(), Error> {
    server.handle_readable(peer)?;
    while let Some(message) = server.next_request(peer) {
        peertest::dispatch_with_peer(recorder, server, peer, message)?;
    }
    Ok(())
}

fn accept(server: &mut Server) -> Result<PeerId, Error> {
    server
        .accept()?
        .ok_or(Error::Malformed("no pending connection"))
}

#[test]
fn a_peer_handler_sees_the_kernel_credentials_of_its_caller() -> Result<(), Error> {
    let directory = test_directory();
    let mut server = server(&directory, false)?;
    let mut client = peertest::Client::connect_in(&directory)?;
    let peer = accept(&mut server)?;
    let pending = client.whoami()?;
    let mut recorder = Recorder::default();
    pump(&mut server, peer, &mut recorder)?;

    let own = (rustix_uid(), std::process::id() as i32);
    assert_eq!(recorder.callers, [(peer, own.0, own.1)]);
    client.handle_readable()?;
    assert_eq!(client.take(&pending)?, Some(own));
    Ok(())
}

#[test]
fn a_verified_peer_may_write_before_the_server_accepts() -> Result<(), Error> {
    let directory = test_directory();
    let Some(mut server) = verifying_server(&directory)? else {
        return Ok(());
    };
    let mut client = peertest::Client::connect_in(&directory)?;
    client.mark(1)?;
    let peer = accept(&mut server)?;
    client.mark(2)?;
    let mut recorder = Recorder::default();
    pump(&mut server, peer, &mut recorder)?;
    assert_eq!(recorder.marks, [1, 2]);
    Ok(())
}

#[test]
fn bytes_from_a_child_that_inherited_the_socket_drop_the_peer() -> Result<(), Error> {
    let directory = test_directory();
    let Some(mut server) = verifying_server(&directory)? else {
        return Ok(());
    };
    let mut client = peertest::Client::connect_in(&directory)?;
    let peer = accept(&mut server)?;
    client.mark(1)?;
    let mut recorder = Recorder::default();
    pump(&mut server, peer, &mut recorder)?;
    assert_eq!(recorder.marks, [1]);

    let inherited = rustix::io::dup(&*client).map_err(std::io::Error::from)?;
    let status = Command::new("sh")
        .args(["-c", "printf 'forged bytes from another process'"])
        .stdin(Stdio::null())
        .stdout(Stdio::from(inherited))
        .status()?;
    assert!(status.success());

    assert!(matches!(
        pump(&mut server, peer, &mut recorder),
        Err(Error::Malformed("bytes from a process other than the peer"))
    ));
    assert!(server.credentials(peer).is_none(), "the peer is gone");
    assert_eq!(recorder.marks, [1]);
    Ok(())
}

/// Runs only as the child of `a_peer_that_sends_and_exits_is_still_heard`.
#[test]
fn child_sends_one_mark_and_exits() -> Result<(), Error> {
    let Some(directory) = std::env::var_os(CHILD_SOCKET_DIRECTORY) else {
        return Ok(());
    };
    let mut client = peertest::Client::connect_in(Path::new(&directory))?;
    client.mark(7)?;
    Ok(())
}

#[test]
fn a_peer_that_sends_and_exits_is_still_heard() -> Result<(), Error> {
    let directory = test_directory();
    let Some(mut server) = verifying_server(&directory)? else {
        return Ok(());
    };
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "child_sends_one_mark_and_exits",
            "--test-threads=1",
        ])
        .env(CHILD_SOCKET_DIRECTORY, &directory)
        .stdout(Stdio::null())
        .status()?;
    assert!(status.success());

    let peer = accept(&mut server)?;
    let mut recorder = Recorder::default();
    pump(&mut server, peer, &mut recorder)?;
    assert_eq!(recorder.marks, [7]);
    Ok(())
}

#[test]
fn a_revoked_peer_is_disconnected_and_gets_no_more_events() -> Result<(), Error> {
    let directory = test_directory();
    let mut server = server(&directory, false)?;
    let mut revoked = peertest::Client::connect_in(&directory)?;
    let revoked_peer = accept(&mut server)?;
    let mut kept = peertest::Client::connect_in(&directory)?;
    let kept_peer = accept(&mut server)?;
    for (client, peer) in [(&mut revoked, revoked_peer), (&mut kept, kept_peer)] {
        let pending = client.subscribe::<peertest::Revealed>()?;
        server.handle_readable(peer)?;
        while server.next_request(peer).is_some() {}
        client.handle_readable()?;
        client.take(&pending)?;
    }

    let dropped = server.drop_peers_where(|caller| caller.peer == revoked_peer);
    assert_eq!(dropped, [revoked_peer]);
    server.emit(&peertest::Revealed { secret: 42 })?;

    kept.handle_readable()?;
    assert!(matches!(
        kept.next_event(),
        Some(peertest::Event::Revealed(peertest::Revealed { secret: 42 }))
    ));
    let mut rest = Vec::new();
    let mut stream = UnixStream::from(rustix::io::dup(&*revoked).map_err(std::io::Error::from)?);
    stream.read_to_end(&mut rest)?;
    assert!(
        rest.is_empty(),
        "the revoked peer only sees the end of the stream"
    );
    Ok(())
}

#[test]
fn emit_where_reaches_only_the_allowed_subscribers() -> Result<(), Error> {
    let directory = test_directory();
    let mut server = server(&directory, false)?;
    let mut allowed = peertest::Client::connect_in(&directory)?;
    let allowed_peer = accept(&mut server)?;
    let mut refused = peertest::Client::connect_in(&directory)?;
    let refused_peer = accept(&mut server)?;
    for (client, peer) in [(&mut allowed, allowed_peer), (&mut refused, refused_peer)] {
        let pending = client.subscribe::<peertest::Revealed>()?;
        server.handle_readable(peer)?;
        while server.next_request(peer).is_some() {}
        client.handle_readable()?;
        client.take(&pending)?;
    }

    server.emit_where(&peertest::Revealed { secret: 1 }, |caller| {
        caller.peer == allowed_peer
    })?;
    allowed.handle_readable()?;
    refused.handle_readable()?;
    assert!(allowed.next_event().is_some());
    assert!(refused.next_event().is_none());
    Ok(())
}

fn rustix_uid() -> u32 {
    rustix::process::geteuid().as_raw()
}
