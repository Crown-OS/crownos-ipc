#![cfg(feature = "tokio")]

mod support;

use std::io;
use std::time::Duration;

use crownos_ipc::adapter::tokio::serve;
use crownos_ipc::{Client, Error, MethodMsg, ServiceBuilder};
use rustix::net::{Shutdown, shutdown, sockopt};

crownos_ipc::protocol! {
    pub mod stream: "stream" {
        fn snapshot() -> Vec<u8>;
        notify finish();
    }
}

#[tokio::test]
async fn final_notification_survives_simultaneous_read_and_write_readiness()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = support::test_directory("eof");
    let mut server = ServiceBuilder::new("stream")
        .directory(&directory)
        .build()?;
    let mut client = Client::connect_in(&directory, "stream")?;
    let _pending = client.start_request::<stream::snapshot>(&stream::snapshot {}, vec![])?;
    let blocked = tokio::sync::Notify::new();
    let mut finished = false;
    let serving = serve(&mut server, |server, peer, message| {
        if message.selector == stream::finish::SELECTOR {
            finished = true;
            return Ok(false);
        }
        assert_eq!(message.selector, stream::snapshot::SELECTOR);
        let socket = server.peer_fd(peer).ok_or(Error::Disconnected)?;
        sockopt::set_socket_send_buffer_size(socket, 4096).map_err(io::Error::from)?;
        let snapshot = postcard::to_stdvec(&vec![0u8; 65536])?;
        server.reply(peer, message.req_id, &snapshot, vec![])?;
        assert!(
            server
                .peer_interest(peer)
                .is_some_and(|io| io.read && io.write)
        );
        blocked.notify_one();
        Ok(true)
    });
    let finishing = async {
        blocked.notified().await;
        client.handle_readable()?;
        client.notify::<stream::finish>(&stream::finish {}, vec![])?;
        shutdown(&client, Shutdown::Write).map_err(io::Error::from)?;
        Ok::<_, Error>(())
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::try_join!(serving, finishing)
    })
    .await??;
    assert!(finished);
    Ok(())
}
