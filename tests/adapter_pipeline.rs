#![cfg(any(feature = "calloop", feature = "smol"))]

mod support;

use std::path::Path;
use std::time::Duration;

use crownos_ipc::{Client, Error, Limits, Message, PeerId, Server, ServiceBuilder};
use support::test_directory;

crownos_ipc::protocol! {
    pub mod pipeline: "pipeline" {
        notify progress(value: u32);
    }
}

const VALUES: [u32; 5] = [1, 123, 456, 78_901, 0];
const DEADLINE: Duration = Duration::from_secs(3);

crownos_ipc::protocol! {
    pub mod transfer: "transfer" {
        fn snapshot() -> Vec<u8>;
    }
}

struct ClosingClient {
    sender: Option<Client>,
    delivered: Recorder,
}

impl ClosingClient {
    fn start(directory: &Path) -> Result<(Server, Self), Error> {
        let mut limits = Limits::default();
        limits.conn.max_outbox_frames = 1;
        limits.conn.max_inbox = 1;
        let server = ServiceBuilder::new("transfer")
            .directory(directory)
            .limits(limits)
            .build()?;
        let mut client = Client::connect_in(directory, "transfer")?;
        let _pending =
            client.start_request::<transfer::snapshot>(&transfer::snapshot {}, vec![])?;
        Ok((
            server,
            Self {
                sender: Some(client),
                delivered: Recorder::default(),
            },
        ))
    }

    fn dispatch(
        &mut self,
        server: &mut Server,
        peer: PeerId,
        message: Message,
    ) -> Result<(), Error> {
        let Some(mut client) = self.sender.take() else {
            return pipeline::dispatch(&mut self.delivered, server, peer, message);
        };
        let socket = server.peer_fd(peer).ok_or(Error::Disconnected)?;
        rustix::net::sockopt::set_socket_send_buffer_size(socket, 4096)
            .map_err(std::io::Error::from)?;
        server.reply(
            peer,
            message.req_id,
            &postcard::to_stdvec(&vec![0u8; 65536])?,
            vec![],
        )?;
        assert!(
            server
                .peer_interest(peer)
                .is_some_and(|io| io.write && !io.read)
        );
        for value in VALUES {
            client.notify::<pipeline::progress>(&pipeline::progress { value }, vec![])?;
        }
        Ok(())
    }
}

#[cfg(feature = "calloop")]
#[test]
fn calloop_drains_final_updates_after_a_blocked_reply() -> Result<(), Box<dyn std::error::Error>> {
    let directory = test_directory("close-call");
    let (server, mut client) = ClosingClient::start(&directory)?;
    let mut events = calloop::EventLoop::<ClosingClient>::try_new()?;
    let _service = crownos_ipc::adapter::calloop::CalloopService::insert(
        &events.handle(),
        server,
        ClosingClient::dispatch,
    )?;
    let start = std::time::Instant::now();
    while client.delivered.0.len() < VALUES.len() && start.elapsed() < DEADLINE {
        events.dispatch(DEADLINE.saturating_sub(start.elapsed()), &mut client)?;
    }
    assert_eq!(client.delivered.0, VALUES);
    Ok(())
}

#[cfg(feature = "smol")]
#[test]
fn smol_drains_final_updates_after_a_blocked_reply() -> Result<(), Error> {
    use futures_lite::future::{block_on, race};

    let directory = test_directory("close-smol");
    let (mut server, mut client) = ClosingClient::start(&directory)?;
    let serving = crownos_ipc::adapter::smol::serve(&mut server, |server, peer, message| {
        client.dispatch(server, peer, message)?;
        Ok(client.delivered.0.len() < VALUES.len())
    });
    block_on(race(serving, async {
        async_io::Timer::after(DEADLINE).await;
        Err(Error::Timeout)
    }))?;
    assert_eq!(client.delivered.0, VALUES);
    Ok(())
}

#[derive(Default)]
struct Recorder(Vec<u32>);

impl pipeline::Handler for Recorder {
    fn progress(&mut self, value: u32) {
        self.0.push(value);
    }
}

fn queued_updates(directory: &Path) -> Result<(Server, Client), Error> {
    let mut limits = Limits::default();
    limits.conn.max_inbox = 1;
    let server = ServiceBuilder::new("pipeline")
        .directory(directory)
        .limits(limits)
        .build()?;
    let mut client = Client::connect_in(directory, "pipeline")?;
    for value in VALUES {
        client.notify::<pipeline::progress>(&pipeline::progress { value }, vec![])?;
    }
    Ok((server, client))
}

#[cfg(feature = "calloop")]
#[test]
fn calloop_dispatches_one_slot_batches_without_a_new_write()
-> Result<(), Box<dyn std::error::Error>> {
    use crownos_ipc::adapter::calloop::CalloopService;

    let directory = test_directory("calloop");
    let (server, _client) = queued_updates(&directory)?;
    let mut events = calloop::EventLoop::<Recorder>::try_new()?;
    let _service = CalloopService::insert(&events.handle(), server, pipeline::dispatch)?;
    let mut recorder = Recorder::default();
    let start = std::time::Instant::now();
    while recorder.0.len() < VALUES.len() && start.elapsed() < DEADLINE {
        events.dispatch(DEADLINE.saturating_sub(start.elapsed()), &mut recorder)?;
    }
    assert_eq!(recorder.0, VALUES);
    Ok(())
}

#[cfg(feature = "smol")]
#[test]
fn smol_dispatches_one_slot_batches_without_a_new_write() -> Result<(), Error> {
    use crownos_ipc::adapter::smol::serve;
    use futures_lite::future::{block_on, race};

    let directory = test_directory("smol");
    let (mut server, _client) = queued_updates(&directory)?;
    let mut recorder = Recorder::default();
    let serving = serve(&mut server, |server, peer, message| {
        pipeline::dispatch(&mut recorder, server, peer, message)?;
        Ok(recorder.0.len() < VALUES.len())
    });
    block_on(race(serving, async {
        async_io::Timer::after(DEADLINE).await;
        Err(Error::Timeout)
    }))?;
    assert_eq!(recorder.0, VALUES);
    Ok(())
}
