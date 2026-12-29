use std::collections::{HashMap, HashSet};
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixListener;
use std::path::PathBuf;

use crate::caller::Caller;
use crate::conn::{ConnLimits, Connection, Interest, Message};
use crate::cred::{Authorizer, Credentials};
use crate::error::{Error, RemoteError};
use crate::frame::Kind;
use crate::pidfd::{ProcessIdentity, enable_pidfd_passing};
use crate::proto::EventMsg;
use crate::socket;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub conn: ConnLimits,
    pub max_conns_per_uid: usize,
    pub max_subscriptions: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            conn: ConnLimits::default(),
            max_conns_per_uid: 32,
            max_subscriptions: 64,
        }
    }
}

/// Generation-tagged handle to a connected peer; stale ids are rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PeerId {
    index: u32,
    generation: u32,
}

struct Peer {
    conn: Connection,
    cred: Credentials,
    subs: HashSet<u64>,
}

struct Slot {
    generation: u32,
    peer: Option<Peer>,
}

#[must_use = "a ServiceBuilder does nothing until build()"]
pub struct ServiceBuilder {
    service: String,
    directory: Option<PathBuf>,
    authorizer: Authorizer,
    limits: Limits,
    socket_mode: u32,
    verify_sender_per_frame: bool,
}

impl ServiceBuilder {
    pub fn new(service: impl Into<String>) -> Self {
        Self {
            service: service.into(),
            directory: None,
            authorizer: Authorizer::default(),
            limits: Limits::default(),
            socket_mode: 0o600,
            verify_sender_per_frame: false,
        }
    }

    /// Override the socket directory (defaults to `$XDG_RUNTIME_DIR/crownos`).
    pub fn directory(mut self, dir: impl Into<PathBuf>) -> Self {
        self.directory = Some(dir.into());
        self
    }

    pub fn authorizer(mut self, authorizer: Authorizer) -> Self {
        self.authorizer = authorizer;
        self
    }

    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Set the socket file mode (default `0o600`). A system service binds under
    /// `/run/crownos` with `0o666` and [`Authorizer::AnyUser`], and authorizes
    /// each request and notify through [`Server::credentials`] in its dispatch closure.
    ///
    /// `build()` creates a missing directory with mode 0700. The directory must exist
    /// with mode 0755 before `build()`, or no other user can reach the socket.
    /// Has no effect with [`ServiceBuilder::build_with_listener`].
    ///
    /// Every local user then gets the full [`Limits`] budget before the handler sees
    /// a request. Set [`ServiceBuilder::limits`] low for such a service.
    pub fn socket_mode(mut self, mode: u32) -> Self {
        self.socket_mode = mode;
        self
    }

    /// Check the sender of every read against the process that connected
    /// (off by default). The kernel attaches the sender's pidfd to each read
    /// (`SO_PASSPIDFD`, Linux 6.5 and later). When a different process
    /// writes to the socket, for example a child that inherited it, or when
    /// the kernel attaches no pidfd, the server drops the peer.
    ///
    /// Use this when the identity of the connecting process authorizes the
    /// requests. `build` fails on a kernel without `SO_PASSPIDFD` or pidfs
    /// (Linux 6.9 or later), because only pidfs pidfds can be compared.
    pub fn verify_sender_per_frame(mut self, verify: bool) -> Self {
        self.verify_sender_per_frame = verify;
        self
    }

    pub fn build(self) -> Result<Server, Error> {
        let dir = match &self.directory {
            Some(d) => {
                socket::ensure_dir(d)?;
                d.clone()
            }
            None => socket::socket_dir()?,
        };
        let listener = socket::bind_service(&dir, &self.service, self.socket_mode)?;
        Server::from_parts(listener, self)
    }

    /// Build on a listener the caller already owns — e.g. one received via
    /// systemd socket activation (`LISTEN_FDS`). The listener is switched to
    /// non-blocking mode.
    pub fn build_with_listener(self, listener: UnixListener) -> Result<Server, Error> {
        listener.set_nonblocking(true)?;
        Server::from_parts(listener, self)
    }
}

/// A bound service: accepts peers, authenticates them via `SO_PEERCRED`,
/// enforces per-uid and subscription limits, and routes frames. Deliberately
/// single-owner (`&mut self` everywhere) so any event loop can drive it.
pub struct Server {
    listener: UnixListener,
    service: String,
    authorizer: Authorizer,
    limits: Limits,
    slots: Vec<Slot>,
    uid_counts: HashMap<u32, usize>,
    verify_sender_per_frame: bool,
}

impl AsFd for Server {
    /// The *listener* fd — register it for readability to drive [`Server::accept`].
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.listener.as_fd()
    }
}

impl Server {
    fn from_parts(listener: UnixListener, builder: ServiceBuilder) -> Result<Self, Error> {
        if builder.verify_sender_per_frame {
            ProcessIdentity::of_this_process()?;
            enable_pidfd_passing(listener.as_fd())?;
        }
        Ok(Self {
            listener,
            service: builder.service,
            authorizer: builder.authorizer,
            limits: builder.limits,
            slots: Vec::new(),
            uid_counts: HashMap::new(),
            verify_sender_per_frame: builder.verify_sender_per_frame,
        })
    }

    /// The process that connected, for [`Connection::accept_only_from`].
    /// `None` refuses the peer: without a pidfd no read can be checked.
    fn connecting_process(
        &self,
        stream: &std::os::unix::net::UnixStream,
        cred: &Credentials,
    ) -> Option<ProcessIdentity> {
        let pidfd = cred.pidfd.as_ref()?;
        let identity =
            enable_pidfd_passing(stream.as_fd()).and_then(|()| ProcessIdentity::of(pidfd));
        match identity {
            Ok(identity) => Some(identity),
            Err(e) => {
                log::warn!(
                    "{}: cannot check the senders of pid {}: {e}",
                    self.service,
                    cred.pid
                );
                None
            }
        }
    }

    pub fn service(&self) -> &str {
        &self.service
    }

    /// Accept one authorized peer. `Ok(None)` when no connection is pending.
    /// Unauthorized or over-limit peers are closed silently and the next
    /// pending connection is tried.
    pub fn accept(&mut self) -> Result<Option<PeerId>, Error> {
        loop {
            let stream = match self.listener.accept() {
                Ok((stream, _)) => stream,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(Error::Io(e)),
            };
            let cred = match Credentials::from_socket(&stream) {
                Ok(c) => c,
                Err(e) => {
                    log::warn!("{}: failed to read peer credentials: {e}", self.service);
                    continue;
                }
            };
            if !self.authorizer.allows(&cred) {
                log::warn!(
                    "{}: rejected peer uid {} pid {}",
                    self.service,
                    cred.uid,
                    cred.pid
                );
                continue;
            }
            let count = self.uid_counts.get(&cred.uid).copied().unwrap_or(0);
            if count >= self.limits.max_conns_per_uid {
                log::warn!("{}: uid {} exceeded connection cap", self.service, cred.uid);
                continue;
            }
            let expected_sender = if self.verify_sender_per_frame {
                let Some(identity) = self.connecting_process(&stream, &cred) else {
                    continue;
                };
                Some(identity)
            } else {
                None
            };
            let mut conn = Connection::from_stream(stream, self.limits.conn)?;
            if let Some(identity) = expected_sender {
                conn.accept_only_from(identity);
            }
            *self.uid_counts.entry(cred.uid).or_insert(0) += 1;
            let peer = Peer {
                conn,
                cred,
                subs: HashSet::new(),
            };
            let index = match self.slots.iter().position(|s| s.peer.is_none()) {
                Some(i) => {
                    self.slots[i].peer = Some(peer);
                    i
                }
                None => {
                    self.slots.push(Slot {
                        generation: 0,
                        peer: Some(peer),
                    });
                    self.slots.len() - 1
                }
            };
            return Ok(Some(PeerId {
                index: index as u32,
                generation: self.slots[index].generation,
            }));
        }
    }

    fn peer(&self, id: PeerId) -> Option<&Peer> {
        self.slots
            .get(id.index as usize)
            .filter(|s| s.generation == id.generation)
            .and_then(|s| s.peer.as_ref())
    }

    fn peer_mut(&mut self, id: PeerId) -> Option<&mut Peer> {
        self.slots
            .get_mut(id.index as usize)
            .filter(|s| s.generation == id.generation)
            .and_then(|s| s.peer.as_mut())
    }

    pub fn peer_ids(&self) -> Vec<PeerId> {
        self.slots
            .iter()
            .enumerate()
            .filter(|(_, s)| s.peer.is_some())
            .map(|(i, s)| PeerId {
                index: i as u32,
                generation: s.generation,
            })
            .collect()
    }

    pub fn peer_fd(&self, id: PeerId) -> Option<BorrowedFd<'_>> {
        self.peer(id).map(|p| p.conn.as_fd())
    }

    pub fn peer_interest(&self, id: PeerId) -> Option<Interest> {
        self.peer(id).map(|p| p.conn.interest())
    }

    pub fn credentials(&self, id: PeerId) -> Option<&Credentials> {
        self.peer(id).map(|p| &p.cred)
    }

    /// Pump inbound data for one peer. On any error the peer is removed and
    /// the error returned — the caller only needs to deregister its source.
    ///
    /// Drain [`Server::next_request`] after each call. After EOF, repeated
    /// readiness events leave queued messages available for dispatch.
    pub fn handle_readable(&mut self, id: PeerId) -> Result<(), Error> {
        let Some(peer) = self.peer_mut(id) else {
            return Err(Error::Disconnected);
        };
        if peer.conn.is_closed() && peer.conn.has_messages() {
            return Ok(());
        }
        match peer.conn.handle_readable() {
            Ok(_) => Ok(()),
            Err(e) => {
                self.drop_peer(id);
                Err(e)
            }
        }
    }

    /// Flush queued replies and events. On an error the peer is removed, as
    /// with [`Server::handle_readable`].
    ///
    /// `Ok` does not mean that the client received the data. When the client
    /// no longer reads, the queue is discarded and the peer stays registered,
    /// because its last messages can still be in the socket. Continue to pump
    /// the peer until [`Server::reap`] removes it.
    pub fn handle_writable(&mut self, id: PeerId) -> Result<(), Error> {
        match self.flush_peer(id) {
            Err(Error::Disconnected) if self.peer(id).is_some() => Ok(()),
            result => result,
        }
    }

    fn flush_peer(&mut self, id: PeerId) -> Result<(), Error> {
        let Some(peer) = self.peer_mut(id) else {
            return Err(Error::Disconnected);
        };
        let result = peer.conn.flush_server_outbox();
        if !matches!(result, Ok(()) | Err(Error::Disconnected)) {
            self.drop_peer(id);
        }
        result
    }

    /// Next application request (`Request` or `Notify`) from a peer.
    /// Subscription bookkeeping frames are consumed internally; any frame a
    /// client must not send (`Reply`, `Event`, ...) poisons the connection.
    pub fn next_request(&mut self, id: PeerId) -> Option<Message> {
        loop {
            let max_subs = self.limits.max_subscriptions;
            let peer = self.peer_mut(id)?;
            let msg = peer.conn.next_message()?;
            let response = match msg.kind {
                Kind::Request | Kind::Notify => return Some(msg),
                Kind::Subscribe => {
                    if peer.subs.len() >= max_subs {
                        let err = RemoteError::new(RemoteError::LIMIT, "subscription cap reached");
                        self.reply_err(id, msg.req_id, &err)
                    } else {
                        peer.subs.insert(msg.selector);
                        self.reply(id, msg.req_id, &[], vec![])
                    }
                }
                Kind::Unsubscribe => {
                    peer.subs.remove(&msg.selector);
                    self.reply(id, msg.req_id, &[], vec![])
                }
                Kind::Reply | Kind::Error | Kind::Event => {
                    log::warn!("{}: peer sent server-only frame; dropping it", self.service);
                    self.drop_peer(id);
                    return None;
                }
            };
            if !matches!(response, Ok(()) | Err(Error::Disconnected)) {
                return None;
            }
        }
    }

    pub(crate) fn dispatch_queued(
        &mut self,
        id: PeerId,
        dispatch: &mut impl FnMut(&mut Server, PeerId, Message) -> Result<bool, Error>,
    ) -> Result<bool, Error> {
        while let Some(message) = self.next_request(id) {
            if !dispatch(self, id, message)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // The last serve loop can stop after a single request. Messages already
    // in the inbox do not generate another socket readiness event.
    pub(crate) fn resume(
        &mut self,
        dispatch: &mut impl FnMut(&mut Server, PeerId, Message) -> Result<bool, Error>,
        mut watch: impl FnMut(PeerId, BorrowedFd<'_>) -> Result<(), Error>,
    ) -> Result<bool, Error> {
        for id in self.peer_ids() {
            if !self.dispatch_queued(id, dispatch)? {
                return Ok(false);
            }
            if !self.reap(id)
                && let Some(fd) = self.peer_fd(id)
            {
                watch(id, fd)?;
            }
        }
        Ok(true)
    }

    /// True if the peer reached EOF and everything it sent has been drained;
    /// the peer is removed. Call after exhausting [`Server::next_request`].
    pub fn reap(&mut self, id: PeerId) -> bool {
        let Some(peer) = self.peer(id) else {
            return true;
        };
        if peer.conn.is_closed() && !peer.conn.has_messages() {
            self.drop_peer(id);
            true
        } else {
            false
        }
    }

    /// Queue the reply to request `req_id` and flush what the socket accepts.
    ///
    /// `Ok` does not mean that the client received the reply.
    /// [`Error::Disconnected`] means that the client no longer reads or
    /// the peer is already removed. While
    /// [`Server::peer_interest`] returns `Some`, the last messages of the
    /// client can still arrive. Keep the event source, and pump the peer until
    /// [`Server::reap`] removes it.
    ///
    /// The serve loops of this crate stop when `dispatch` returns an error.
    /// Do not use `?` on this result there, or one client that exits early
    /// stops the service for all clients.
    pub fn reply(
        &mut self,
        id: PeerId,
        req_id: u32,
        payload: &[u8],
        fds: Vec<OwnedFd>,
    ) -> Result<(), Error> {
        self.send_to(id, Kind::Reply, 0, req_id, payload, fds)
    }

    /// Answer request `req_id` with an application error. The result has the
    /// same meaning as for [`Server::reply`].
    pub fn reply_err(&mut self, id: PeerId, req_id: u32, err: &RemoteError) -> Result<(), Error> {
        let payload = postcard::to_stdvec(err)?;
        self.send_to(id, Kind::Error, 0, req_id, &payload, vec![])
    }

    fn send_to(
        &mut self,
        id: PeerId,
        kind: Kind,
        selector: u64,
        req_id: u32,
        payload: &[u8],
        fds: Vec<OwnedFd>,
    ) -> Result<(), Error> {
        let Some(peer) = self.peer_mut(id) else {
            return Err(Error::Disconnected);
        };
        peer.conn.send(kind, selector, req_id, payload, fds)?;
        // opportunistic flush keeps latency low without extra interest churn
        self.flush_peer(id)
    }

    /// Broadcast an event to every subscribed peer. Slow peers with a full
    /// outbox lose the event (events are lossy under pushback by design).
    /// A subscriber that no longer reads is not an error. It stays registered
    /// until its last messages are drained.
    pub fn emit<E: EventMsg>(&mut self, event: &E) -> Result<(), Error> {
        self.emit_where(event, |_| true)
    }

    /// [`Server::emit`] to the subscribed peers `allowed` accepts, for example
    /// only the callers whose grant includes the event.
    pub fn emit_where<E: EventMsg>(
        &mut self,
        event: &E,
        mut allowed: impl FnMut(Caller<'_>) -> bool,
    ) -> Result<(), Error> {
        let payload = postcard::to_stdvec(event)?;
        for id in self.peer_ids() {
            let subscribed = self.peer(id).is_some_and(|p| {
                p.subs.contains(&E::SELECTOR)
                    && allowed(Caller {
                        peer: id,
                        credentials: &p.cred,
                    })
            });
            if !subscribed {
                continue;
            }
            match self.send_to(id, Kind::Event, E::SELECTOR, 0, &payload, vec![]) {
                Ok(()) => {}
                Err(Error::Backpressure) => {
                    log::warn!("{}: dropping event for slow peer", self.service);
                }
                Err(_) => {}
            }
        }
        Ok(())
    }

    /// Disconnect every peer `revoked` selects, for example when the grant
    /// of its application is withdrawn. Returns the dropped peers, so the
    /// caller can forget its own state for them.
    pub fn drop_peers_where(&mut self, mut revoked: impl FnMut(Caller<'_>) -> bool) -> Vec<PeerId> {
        let dropped: Vec<PeerId> = self
            .peer_ids()
            .into_iter()
            .filter(|&id| {
                self.peer(id).is_some_and(|p| {
                    revoked(Caller {
                        peer: id,
                        credentials: &p.cred,
                    })
                })
            })
            .collect();
        for &id in &dropped {
            self.drop_peer(id);
        }
        dropped
    }

    /// Disconnect a peer at once and forget its subscriptions. The socket is
    /// shut down, so the client sees the end of the stream even while an
    /// event loop still holds a copy of its descriptor.
    pub fn drop_peer(&mut self, id: PeerId) {
        let Some(slot) = self.slots.get_mut(id.index as usize) else {
            return;
        };
        if slot.generation != id.generation {
            return;
        }
        if let Some(mut peer) = slot.peer.take() {
            peer.conn.poison();
            slot.generation = slot.generation.wrapping_add(1);
            if let Some(count) = self.uid_counts.get_mut(&peer.cred.uid) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.uid_counts.remove(&peer.cred.uid);
                }
            }
        }
    }
}
