//! Line-protocol TCP listeners and graceful OS/channel shutdown tokens.

use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc as tmpsc, oneshot};

use crate::client::{self, AuthPolicy, Cmd, Reply};

const MAX_CLIENT_CONNS: usize = 1024;
const MAX_ADMIN_CONNS: usize = 64;

async fn os_shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

pub(crate) struct ShutdownSignal(tokio::sync::watch::Sender<bool>);

impl ShutdownSignal {
    pub(crate) fn trigger(&self) {
        let _ = self.0.send(true);
    }
}

#[derive(Clone)]
pub(crate) struct ShutdownToken(Option<tokio::sync::watch::Receiver<bool>>);

impl ShutdownToken {
    pub(crate) fn os_only() -> Self {
        Self(None)
    }

    pub(crate) async fn wait(&mut self) {
        match &mut self.0 {
            Some(rx) => {
                tokio::select! {
                    _ = os_shutdown_signal() => {}
                    _ = rx.wait_for(|&done| done) => {}
                }
            }
            None => os_shutdown_signal().await,
        }
    }
}

pub(crate) fn shutdown_channel() -> (ShutdownSignal, ShutdownToken) {
    let (tx, rx) = tokio::sync::watch::channel(false);
    (ShutdownSignal(tx), ShutdownToken(Some(rx)))
}

pub(crate) async fn serve_line_listeners<E>(
    client_listener: TcpListener,
    admin_listener: Option<TcpListener>,
    events: tmpsc::Sender<E>,
    admin_token: Option<String>,
    mut shutdown: ShutdownToken,
) where
    E: From<(Cmd, oneshot::Sender<Reply>)> + Send + 'static,
{
    let cap = Arc::new(Semaphore::new(MAX_CLIENT_CONNS));
    let admin_cap = Arc::new(Semaphore::new(MAX_ADMIN_CONNS));
    let client_policy = if admin_listener.is_some() {
        AuthPolicy::public_client(None)
    } else {
        AuthPolicy::public_client(admin_token.clone())
    };
    let admin_handle = admin_listener.map(|admin_listener| {
        let admin_events = events.clone();
        let admin_policy = AuthPolicy::admin(admin_token);
        tokio::spawn(async move {
            loop {
                let s = match admin_listener.accept().await {
                    Ok((s, _)) => s,
                    Err(err) => {
                        eprintln!("admin listener accept error: {err}");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                };
                let Ok(permit) = admin_cap.clone().try_acquire_owned() else {
                    drop(s);
                    continue;
                };
                let _ = s.set_nodelay(true);
                let (r, w) = s.into_split();
                let ev = admin_events.clone();
                let pol = admin_policy.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    client::serve_line_with_policy(r, w, ev, pol).await;
                });
            }
        })
    });
    let wait = shutdown.wait();
    tokio::pin!(wait);
    loop {
        tokio::select! {
            biased;
            _ = &mut wait => break,
            res = client_listener.accept() => {
                let s = match res {
                    Ok((s, _)) => s,
                    Err(err) => {
                        eprintln!("client listener accept error: {err}");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                };
                let Ok(permit) = cap.clone().try_acquire_owned() else {
                    drop(s);
                    continue;
                };
                let _ = s.set_nodelay(true);
                let (r, w) = s.into_split();
                let ev = events.clone();
                let pol = client_policy.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    client::serve_line_with_policy(r, w, ev, pol).await;
                });
            }
        }
    }
    if let Some(h) = admin_handle {
        h.abort();
    }
}
