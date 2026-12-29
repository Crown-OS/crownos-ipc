#![cfg(feature = "tokio")]

mod support;

use support::{TestDirectory, test_directory};

use crownos_ipc::adapter::tokio::{AsyncClient, serve, serve_with_outbox};
use crownos_ipc::{RemoteError, ServiceBuilder};

crownos_ipc::protocol! {
    pub mod tokproto: "toktest" {
        fn double(x: u64) -> u64;
        notify stop();
        event Tick { n: u32 };
    }
}

struct H {
    stop: bool,
}

impl tokproto::Handler for H {
    fn double(&mut self, x: u64) -> Result<u64, RemoteError> {
        Ok(x * 2)
    }
    fn stop(&mut self) {
        self.stop = true;
    }
}

fn test_dir() -> TestDirectory {
    test_directory("tok")
}

#[tokio::test]
async fn buffered_events_resume_without_a_second_write() -> Result<(), Box<dyn std::error::Error>> {
    use crownos_ipc::{Client, ConnLimits, Connection, EventMsg, Kind};
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;

    let (encoder, mut output) = UnixStream::pair()?;
    let limits = ConnLimits::default();
    let mut sender = Connection::from_stream(encoder, limits)?;
    let data = postcard::to_stdvec(&tokproto::Tick { n: 7 })?;
    sender.send(Kind::Event, tokproto::Tick::SELECTOR, 0, &data, vec![])?;
    sender.handle_writable()?;
    drop(sender);
    let mut event = Vec::new();
    output.read_to_end(&mut event)?;

    let (mut producer, consumer) = UnixStream::pair()?;
    let mut client = AsyncClient::new(Client::from_stream(consumer)?)?;
    let count = limits.max_inbox + 1;
    producer.write_all(&event.repeat(count))?;
    let receive = async {
        for _ in 0..count {
            assert_eq!(client.next_event::<tokproto::Tick>().await?.n, 7);
        }
        Ok::<_, crownos_ipc::Error>(())
    };
    tokio::time::timeout(std::time::Duration::from_secs(3), receive).await??;
    Ok(())
}

#[tokio::test]
async fn a_single_readiness_edge_drains_a_pipeline_with_one_inbox_slot()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = test_dir();
    let mut limits = crownos_ipc::Limits::default();
    limits.conn.max_inbox = 1;
    let mut server = ServiceBuilder::new("toktest")
        .directory(&directory)
        .limits(limits)
        .build()?;
    let mut client = crownos_ipc::Client::connect_in(&directory, "toktest")?;
    let mut pending = Vec::new();
    for value in 1..=3 {
        pending.push(
            client.start_request::<tokproto::double>(&tokproto::double { x: value }, vec![])?,
        );
    }

    let mut handler = H { stop: false };
    let mut received = 0;
    let serving = serve(&mut server, |server, peer, request| {
        tokproto::dispatch(&mut handler, server, peer, request)?;
        received += 1;
        Ok(received < pending.len())
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), serving).await??;
    client.handle_readable()?;
    for (request, expected) in pending.iter().zip([2, 4, 6]) {
        assert_eq!(client.take(request)?, Some(expected));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_call_and_events() {
    let dir = test_dir();
    let mut server = ServiceBuilder::new("toktest")
        .directory(&dir)
        .build()
        .expect("bind");
    let server_task = tokio::spawn(async move {
        let mut h = H { stop: false };
        serve(&mut server, |srv, peer, msg| {
            let selector = msg.selector;
            tokproto::dispatch(&mut h, srv, peer, msg)?;
            if selector == <tokproto::double as crownos_ipc::MethodMsg>::SELECTOR {
                srv.emit(&tokproto::Tick { n: 1 })?;
            }
            Ok(!h.stop)
        })
        .await
        .expect("serve");
    });

    let mut client = AsyncClient::connect_in(&dir, "toktest").expect("connect");
    client
        .subscribe::<tokproto::Tick>()
        .await
        .expect("subscribe");

    let doubled = client
        .call::<tokproto::double>(&tokproto::double { x: 21 }, vec![])
        .await
        .expect("call");
    assert_eq!(doubled, 42);

    let tick = client.next_event::<tokproto::Tick>().await.expect("event");
    assert_eq!(tick, tokproto::Tick { n: 1 });

    client
        .notify::<tokproto::stop>(&tokproto::stop {}, vec![])
        .await
        .expect("stop");
    tokio::time::timeout(std::time::Duration::from_secs(5), server_task)
        .await
        .expect("server did not stop")
        .expect("server task");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_concurrent_clients() {
    let dir = test_dir();
    let mut server = ServiceBuilder::new("toktest")
        .directory(&dir)
        .build()
        .expect("bind");
    let server_task = tokio::spawn(async move {
        let mut h = H { stop: false };
        serve(&mut server, |srv, peer, msg| {
            tokproto::dispatch(&mut h, srv, peer, msg)?;
            Ok(!h.stop)
        })
        .await
        .expect("serve");
    });

    let mut tasks = Vec::new();
    for i in 0..8u64 {
        let dir = dir.clone();
        tasks.push(tokio::spawn(async move {
            let mut c = AsyncClient::connect_in(&dir, "toktest").expect("connect");
            let r = c
                .call::<tokproto::double>(&tokproto::double { x: i }, vec![])
                .await
                .expect("call");
            assert_eq!(r, i * 2);
        }));
    }
    for t in tasks {
        t.await.expect("client task");
    }

    let mut c = AsyncClient::connect_in(&dir, "toktest").expect("connect");
    c.notify::<tokproto::stop>(&tokproto::stop {}, vec![])
        .await
        .expect("stop");
    tokio::time::timeout(std::time::Duration::from_secs(5), server_task)
        .await
        .expect("server did not stop")
        .expect("server task");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_outbox_events_reach_subscribers_unprompted() {
    let dir = test_dir();
    let mut server = ServiceBuilder::new("toktest")
        .directory(&dir)
        .build()
        .expect("bind");
    let (ticks, mut outbox) = tokio::sync::mpsc::unbounded_channel::<u32>();
    let server_task = tokio::spawn(async move {
        let mut h = H { stop: false };
        serve_with_outbox(
            &mut server,
            |srv, peer, msg| {
                tokproto::dispatch(&mut h, srv, peer, msg)?;
                Ok(!h.stop)
            },
            |cx| outbox.poll_recv(cx),
            |srv, n| {
                srv.emit(&tokproto::Tick { n }).expect("emit");
            },
        )
        .await
        .expect("serve");
    });

    let mut client = AsyncClient::connect_in(&dir, "toktest").expect("connect");
    client
        .subscribe::<tokproto::Tick>()
        .await
        .expect("subscribe");
    ticks.send(7).expect("send");

    let tick = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        client.next_event::<tokproto::Tick>(),
    )
    .await
    .expect("no event")
    .expect("event");
    assert_eq!(tick, tokproto::Tick { n: 7 });

    client
        .notify::<tokproto::stop>(&tokproto::stop {}, vec![])
        .await
        .expect("stop");
    tokio::time::timeout(std::time::Duration::from_secs(5), server_task)
        .await
        .expect("server did not stop")
        .expect("server task");
}
