use super::{
    Client, Error, Limits, Message, PeerId, Recorder, Server, VALUES, bind, blocking, transfer,
    within_deadline,
};

type Dispatch<'a> = dyn FnMut(&mut Server, PeerId, Message) -> Result<bool, Error> + 'a;

fn resume(
    mut serve: impl FnMut(&mut Server, &mut Dispatch<'_>) -> Result<(), Error>,
) -> Result<(), Error> {
    for disconnect in [false, true] {
        let (directory, mut server) = bind(Limits::default())?;
        let mut client = Client::connect_in(&directory, transfer::SERVICE)?;
        for value in VALUES {
            client.notify::<transfer::progress>(&transfer::progress { value }, vec![])?;
        }
        let live = (!disconnect).then_some(client);
        let mut delivered = Recorder::default();
        serve(&mut server, &mut |server, peer, message| {
            transfer::dispatch(&mut delivered, server, peer, message)?;
            Ok(false)
        })?;
        assert_eq!(delivered.0, &VALUES[..1]);

        let failure = serve(&mut server, &mut |server, peer, message| {
            transfer::dispatch(&mut delivered, server, peer, message)?;
            Err(Error::Backpressure)
        });
        assert!(matches!(failure, Err(Error::Backpressure)));
        assert_eq!(delivered.0, &VALUES[..2]);

        serve(&mut server, &mut |server, peer, message| {
            transfer::dispatch(&mut delivered, server, peer, message)?;
            Ok(delivered.0.len() < VALUES.len())
        })?;
        assert_eq!(delivered.0, VALUES);

        if let Some(mut client) = live {
            client.notify::<transfer::progress>(&transfer::progress { value: 99 }, vec![])?;
            serve(&mut server, &mut |server, peer, message| {
                transfer::dispatch(&mut delivered, server, peer, message)?;
                Ok(false)
            })?;
            assert_eq!(&delivered.0[VALUES.len()..], &[99]);
        }
    }
    Ok(())
}

#[test]
fn blocking_serve_resumes_pending_and_new_messages() -> Result<(), Error> {
    within_deadline(|| resume(|server, dispatch| blocking::serve(server, dispatch)))
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_serve_resumes_pending_and_new_messages() -> Result<(), Error> {
    within_deadline(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()?;
        resume(|server, dispatch| {
            runtime.block_on(crownos_ipc::adapter::tokio::serve(server, dispatch))
        })
    })
}

#[cfg(feature = "smol")]
#[test]
fn smol_serve_resumes_pending_and_new_messages() -> Result<(), Error> {
    within_deadline(|| {
        resume(|server, dispatch| {
            async_io::block_on(crownos_ipc::adapter::smol::serve(server, dispatch))
        })
    })
}
