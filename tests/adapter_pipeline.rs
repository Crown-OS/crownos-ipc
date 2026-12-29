#![cfg(any(feature = "calloop", feature = "smol"))]

mod support;

use std::path::Path;
use std::time::Duration;

use crownos_ipc::{Client, Error, Limits, Server, ServiceBuilder};
use support::test_directory;

crownos_ipc::protocol! {
    pub mod pipeline: "pipeline" {
        notify progress(value: u32);
    }
}

const VALUES: [u32; 5] = [1, 123, 456, 78_901, 0];
const DEADLINE: Duration = Duration::from_secs(3);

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
