//! Own one inactive-by-default ASL listener and its optional HTTPS registrar.
//! A listener grant alone never authorizes a peer or opens a PCM endpoint.
mod dial;
mod group;
mod inbound;
mod selection;
mod sideband;

use nix::unistd::User;
use rpt_advanced_asl_gateway::{
    iax::{
        Network,
        managed::{Listeners, NoEndpoint},
    },
    registration::drain_resolver,
};
use rptadv_station_ipc::Channel;
use selection::{Action, Grant, Role, Selection};
use serde_json::{Value, json};
use std::{
    env,
    os::{fd::AsFd, unix::net::UnixStream},
    path::Path,
    process::ExitCode,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use uuid::Uuid;

type Control = Channel<8192>;
const EXCHANGE: Duration = Duration::from_secs(1);
const RENEWAL: Duration = Duration::from_secs(15);

/// Send from the control task itself. A stalled or stopped worker must
/// never have a separate timer still claiming progress on its behalf.
fn watchdog(starting: bool) -> std::io::Result<()> {
    use std::os::{
        linux::net::SocketAddrExt,
        unix::{
            ffi::OsStrExt,
            net::{SocketAddr, UnixDatagram},
        },
    };
    let Some(path) = env::var_os("NOTIFY_SOCKET") else {
        return Ok(());
    };
    let target = match path.as_bytes().strip_prefix(b"@") {
        Some(name) => SocketAddr::from_abstract_name(name)?,
        None => SocketAddr::from_pathname(path)?,
    };
    let message: &[u8] = if starting {
        b"READY=1\nWATCHDOG=1"
    } else {
        b"WATCHDOG=1"
    };
    let socket = UnixDatagram::unbound()?;
    socket.set_nonblocking(true)?;
    socket.send_to_addr(message, &target)?;
    Ok(())
}

// A poll of the UDP listener alone is never a heartbeat. Bound the
// notification rate even when a station is accepting many short calls.
fn progress(last: &mut Option<Instant>) {
    if last.is_none_or(|time| time.elapsed() >= Duration::from_secs(1)) {
        // PID 1 owns the deadline. A missed ping must not discard a station reply.
        let _ = watchdog(false);
        *last = Some(Instant::now());
    }
}

// The single driver remains available while a listener is inside the
// synchronous IAX authorization callback. Shared calls use independent pumps.
#[tokio::main(flavor = "multi_thread", worker_threads = 1)]
async fn main() -> ExitCode {
    if tokio::task::LocalSet::new()
        .run_until(run())
        .await
        .is_some()
    {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Inherit a single authenticated systemd connection. The service alone
/// selects the station UID and adapter directory.
async fn run() -> Option<()> {
    let mut args = env::args_os().skip(1);
    let uid = User::from_name(args.next()?.to_str()?).ok()??.uid.as_raw();
    let directory = args.next()?;
    let role = match (args.next(), args.next()) {
        (None, None) => Role::Listener,
        (Some(flag), None) if flag == "--dial-only" => Role::Dial,
        (Some(flag), None) if flag == "--register-only" => Role::Registration,
        _ => return None,
    };
    let socket = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned().ok()?);
    socket.set_nonblocking(true).ok()?;
    let stream = tokio::net::UnixStream::from_std(socket).ok()?;
    let (mut control, mut selection) = timeout(EXCHANGE, authorize(stream, uid, role))
        .await
        .ok()??;
    let ticket = selection.authority.map(|row| row.generation);
    reply(
        &mut control,
        json!({"grant":selection.grant,"state":"prepared"}),
    )
    .await?;
    watchdog(true).ok()?;
    let action = timeout(RENEWAL, command(&mut control, &selection.grant))
        .await
        .ok()??;
    let receipt = match action {
        Action::Withdraw => {
            if let Some(ticket) = ticket {
                selection.listeners.reverse(ticket).ok()?;
            }
            Some(withdrawn(&selection.grant))
        }
        Action::Activate if role == Role::Registration => {
            register(&mut control, &mut selection).await
        }
        Action::Activate => activate(&mut control, &mut selection, Path::new(&directory)).await,
        _ => return None,
    };
    // Fence late results immediately. The credential-free system lookup
    // cannot hold the UDP socket or an unbounded worker during withdrawal.
    // Retirement has its own bounded wait. Always release the selected resources.
    let _ = watchdog(false);
    timeout(Duration::from_secs(16), withdraw(selection))
        .await
        .ok()?;
    reply(&mut control, receipt?).await
}

async fn authorize(
    stream: tokio::net::UnixStream,
    uid: u32,
    role: Role,
) -> Option<(Control, Selection)> {
    let mut control = Control::negotiate(stream, uid).await.ok()?;
    let worker = Uuid::new_v4();
    let mut hello = json!({"worker":worker});
    match role {
        Role::Listener => {}
        Role::Dial => hello["role"] = json!("dial"),
        Role::Registration => hello["role"] = json!("registration"),
    }
    control.send(&hello).await.ok()?;
    let frame = control.receive_bytes().await.ok()?;
    let selection = Selection::decode(&frame, worker, role)?;
    Some((control, selection))
}

async fn reply(control: &mut Control, state: Value) -> Option<()> {
    timeout(EXCHANGE, control.send(&state)).await.ok()?.ok()
}

async fn command(control: &mut Control, grant: &Grant) -> Option<Action> {
    grant.command(&control.receive_bytes().await.ok()?)
}

fn withdrawn(grant: &Grant) -> Value {
    json!({"grant":grant,"state":"withdrawn"})
}

/// Release every server before its executor, including failed provider setup.
async fn activate(
    control: &mut Control,
    selection: &mut Selection,
    directory: &Path,
) -> Option<Value> {
    // SAFETY: systemd selects the trusted multiarch adapter path.
    let network = unsafe { Network::load(directory) }.ok()?;
    let ticket = selection.authority.map(|row| row.generation);
    let mut listeners = std::mem::take(&mut selection.listeners);
    if selection.dial_only {
        // Reuse codec and identity validation, but never bind the account port.
        listeners.reverse(ticket?).ok()?;
    } else if let Some(ticket) = ticket {
        if listeners
            .apply(ticket, network.client(), |s| network.enable_listener(s))
            .is_err()
        {
            listeners.reverse(ticket).ok()?;
            return None;
        }
        listeners.publish(ticket).ok()?;
        listeners.finish(ticket).ok()?;
        if let Some(owner) = &mut selection.registrar {
            owner.start().ok()?;
        }
    }
    let mut calls = dial::Calls::default();
    let result = lease(control, selection, &mut listeners, &network, &mut calls).await;
    calls.stop().await;
    result
}

async fn active(control: &mut Control, selection: &Selection) -> Option<()> {
    reply(
        control,
        json!({"grant":selection.grant,"state":"active",
        "registration":selection.registration()}),
    )
    .await
}

/// One credential and one attempt, independent of the UDP listener cohort.
/// No network adapter or codec is loaded for this role.
async fn register(control: &mut Control, selection: &mut Selection) -> Option<Value> {
    selection.registrar.as_mut()?.start().ok()?;
    let mut last = None;
    loop {
        active(control, selection).await?;
        progress(&mut last);
        match timeout(RENEWAL, command(control, &selection.grant))
            .await
            .ok()??
        {
            Action::Observe => {}
            Action::Withdraw => return Some(withdrawn(&selection.grant)),
            _ => return None,
        }
    }
}

async fn lease(
    control: &mut Control,
    selection: &mut Selection,
    listeners: &mut Listeners,
    network: &Network,
    calls: &mut dial::Calls,
) -> Option<Value> {
    let mut report = true;
    let mut last = None;
    loop {
        if report {
            active(control, selection).await?;
        }
        progress(&mut last);
        let action = timeout(RENEWAL, observe(control, &selection.grant, listeners))
            .await
            .ok()??;
        progress(&mut last);
        report = match action {
            Action::Withdraw => return Some(withdrawn(&selection.grant)),
            Action::Activate => return None,
            Action::Observe => true,
            Action::Transition(update) => {
                let (ticket, state) = selection
                    .group
                    .as_mut()?
                    .transition(listeners, network, update)?;
                reply(
                    control,
                    json!({"grant":selection.grant,"state":state,"ticket":ticket}),
                )
                .await?;
                false
            }
            Action::Playout(edit) => {
                calls.playout(control, selection, edit).await?;
                false
            }
            Action::Dial(request) => {
                calls
                    .start(control, network, selection, request, None)
                    .await?;
                false
            }
            Action::Listen(request) => {
                calls
                    .start(control, network, selection, request, Some(listeners))
                    .await?;
                false
            }
        };
    }
}

/// Pin one receive across bounded listener turns. A partial frame neither
/// loses its length prefix nor extends the lease.
async fn observe(
    control: &mut Control,
    grant: &Grant,
    listeners: &mut Listeners,
) -> Option<Action> {
    let mut tick = interval(Duration::from_millis(5));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let read = command(control, grant);
    tokio::pin!(read);
    loop {
        tokio::select! {
            biased;
            action=&mut read=>return action,
            _=tick.tick()=>{
                let now=SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
                listeners.poll(now as u32,&mut NoEndpoint).ok()?;
            }
        }
    }
}

/// A terminal response is possible only when the exact registration and
/// outstanding system lookup have both retired.
async fn withdraw(mut selection: Selection) {
    if let Some(mut owner) = selection.registrar.take() {
        wait_for_retirement(|| owner.withdraw()).await;
    }
    wait_for_retirement(drain_resolver).await;
}

async fn wait_for_retirement(mut done: impl FnMut() -> bool) {
    while !done() {
        sleep(Duration::from_millis(5)).await;
    }
}

#[cfg(test)]
#[tokio::test]
async fn retirement_waits_for_native_completion() {
    let mut polls = 0;
    wait_for_retirement(|| {
        polls += 1;
        polls == 2
    })
    .await;
    assert_eq!(polls, 2);
}
