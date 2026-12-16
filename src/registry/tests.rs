//! Original playout tests plus a simulated station's authenticated PCM attachment.
use super::*;
use rptadv_gateway_pcm::now_ns;
use std::{ffi::c_void, num::NonZeroU16, ptr};
use tokio::net::UnixStream;

fn grant() -> Grant {
    Grant {
        station: Uuid::from_bytes([1; 16]),
        worker: Uuid::from_bytes([2; 16]),
        endpoint: Uuid::from_bytes([3; 16]),
        generation: 4,
        downlink: 11,
        uplink: 21,
        rate: 8000,
        expires: now_ns() + 5_000_000_000,
    }
}

#[test]
fn an_attached_peer_keeps_its_last_accepted_playout_delay_on_refusal() {
    unsafe extern "C" fn set_delays(_: *mut c_void, _: u32, initial: u32, _: u32) -> i32 {
        if initial == 70 { -1 } else { 0 }
    }

    let authority = Authority {
        station: [1; 16],
        account: [2; 16],
        wire: NonZeroU64::new(716701).unwrap(),
        port: NonZeroU16::new(4569).unwrap(),
        generation: NonZeroU64::MIN,
    };
    let initial = Delays::new(20, 40, 100).unwrap();
    let accepted = Delays::new(20, 50, 100).unwrap();
    let rejected = Delays::new(20, 70, 100).unwrap();
    let rows = |delays| Rows::from([(authority.station, Row { authority, delays })]);
    let (owner, control) = crate::iax::playout::Owner::new(set_delays);
    let step = || {
        // SAFETY: the fixture setter does not access the opaque peer pointer.
        unsafe { owner.step(ptr::null_mut()) }
    };
    let id = NonZeroU64::MIN;
    let mut registry = PeerRegistry::default();
    registry.entries.insert(
        id,
        Entry {
            authority,
            delays: initial,
            phase: Attachment::Attached,
            control,
            queued: None,
        },
    );
    registry.fence(&BTreeSet::from([authority.station]));

    assert_eq!(registry.adjust(&rows(accepted), false), Ok(false));
    assert_eq!(registry.adjust(&rows(accepted), false), Ok(false));
    assert_eq!(registry.entries[&id].delays, initial);
    step();
    assert_eq!(registry.adjust(&rows(accepted), false), Ok(true));
    assert_eq!(registry.entries[&id].delays, accepted);

    for (reversing, target, expected) in [
        (false, rejected, Err(())),
        (true, rejected, Err(())),
        (true, accepted, Ok(true)),
    ] {
        assert_eq!(registry.adjust(&rows(rejected), false), Ok(false));
        step();
        assert_eq!(registry.adjust(&rows(target), reversing), expected);
        assert_eq!(registry.entries[&id].delays, accepted);
        assert!(registry.entries[&id].queued.is_none());
    }
}

#[test]
fn peer_update_waits_for_an_in_flight_attach_and_retired_wrapper_destruction() {
    unsafe extern "C" fn setter(_: *mut c_void, _: u32, _: u32, _: u32) -> i32 {
        0
    }
    let shared = Registry::new(grant().station, grant().worker);
    let authority = Authority {
        station: [1; 16],
        account: [2; 16],
        wire: NonZeroU64::new(716701).unwrap(),
        port: NonZeroU16::new(4569).unwrap(),
        generation: NonZeroU64::MIN,
    };
    let delays = Delays::new(20, 40, 100).unwrap();
    let selected = Rows::from([(authority.station, Row { authority, delays })]);
    let (media_owner, control) = crate::iax::playout::Owner::new(setter);
    let (_prepared_owner, prepared_control) = crate::iax::playout::Owner::new(setter);
    let id = NonZeroU64::MIN;
    let member = Member {
        id,
        shared: shared.clone(),
    };
    let prepared = Member {
        id: NonZeroU64::new(2).unwrap(),
        shared: shared.clone(),
    };
    {
        let mut state = shared.lock();
        state.published = selected.clone();
        state.ingress = true;
        for (peer, control) in [(id, control), (prepared.id, prepared_control)] {
            state.peers.entries.insert(
                peer,
                Entry {
                    authority,
                    delays,
                    phase: Attachment::Prepared,
                    control,
                    queued: None,
                },
            );
        }
    }
    assert!(shared.lock().peers.drained(&Rows::new()));
    let registration = member.attaching().unwrap();
    assert_eq!(
        shared.confirm(Some(selected[&authority.station]), false),
        Ok(false)
    );
    assert!(prepared.attaching().is_none());
    shared.lock().peers.released();
    assert!(member.attaching().is_none());
    let mut adjusted = selected.clone();
    adjusted.get_mut(&authority.station).unwrap().delays = Delays::new(20, 50, 100).unwrap();
    {
        let mut state = shared.lock();
        state.peers.fence(&BTreeSet::from([authority.station]));
        assert_eq!(state.peers.adjust(&selected, false), Ok(false));
        assert!(state.peers.entries[&prepared.id].phase == Attachment::Prepared);
        assert_eq!(state.peers.adjust(&adjusted, false), Ok(false));
        assert!(state.peers.entries[&prepared.id].phase == Attachment::Retiring);
        assert!(!state.peers.drained(&adjusted));
    }
    drop(prepared);
    registration.completed(true);
    let row = selected[&authority.station];
    assert_eq!(shared.edit(row), Ok(true));
    let mut wrong = row;
    wrong.authority.account = [99; 16];
    assert_eq!(shared.edit(wrong), Err(IaxError::Operation));
    shared
        .lock()
        .peers
        .fence(&BTreeSet::from([authority.station]));
    assert_eq!(shared.lock().peers.adjust(&selected, true), Ok(true));
    assert!(
        shared.lock().peers.drained(&selected),
        "a permitted retained peer may keep carrying audio"
    );
    registration.retiring();
    assert_eq!(shared.edit(row), Err(IaxError::Operation));
    assert_eq!(shared.lock().peers.adjust(&selected, true), Ok(true));
    assert!(
        !shared.lock().peers.drained(&selected),
        "the same authority is selected but the ACL-retired wrapper is still owned"
    );
    drop(media_owner);
    drop(member);
    assert!(shared.lock().peers.drained(&selected));
    registration.retiring();
    assert!(shared.lock().peers.entries.is_empty());
    assert_eq!(shared.edit(row), Err(IaxError::Operation));
}
#[tokio::test]
async fn account_membership_must_still_match_when_the_station_grants_media() {
    unsafe extern "C" fn setter(_: *mut std::ffi::c_void, _: u32, _: u32, _: u32) -> i32 {
        0
    }
    let g = grant();
    let registry = Registry::new(g.station, g.worker);
    let authority = Authority {
        station: [4; 16],
        account: [5; 16],
        wire: NonZeroU64::MIN,
        port: NonZeroU16::MIN,
        generation: NonZeroU64::MIN,
    };
    let delays = Delays::new(20, 40, 100).unwrap();
    let selected = Row { authority, delays };
    let prepare = || {
        let (owner, control) = crate::iax::playout::Owner::new(setter);
        (
            owner,
            Member::publish(&registry, authority, delays, control),
        )
    };
    assert!(prepare().1.is_none());
    assert_eq!(registry.confirm(Some(selected), false), Ok(true));
    for mismatched in ["station", "worker", "nonce"] {
        let (_owner, member) = prepare();
        let (station, fd) = UnixStream::pair().unwrap();
        let mut other = g.clone();
        match mismatched {
            "station" => other.station = Uuid::nil(),
            "worker" => other.worker = Uuid::nil(),
            _ => other.endpoint = Uuid::from_bytes([9; 16]),
        }
        let _offer = g.offer(&station).unwrap();
        assert!(member.unwrap().attach(&fd, other).await.is_err());
        assert!(registry.lock().peers.entries.is_empty());
    }
    let (_owner, member) = prepare();
    let (station, fd) = UnixStream::pair().unwrap();
    let offer = g.offer(&station).unwrap();
    let (endpoint, audio) = member.unwrap().attach(&fd, g).await.unwrap();
    let (station_task, _station_audio) = offer.confirm().unwrap();
    assert_eq!(registry.confirm(None, false), Ok(false));
    assert!(prepare().1.is_none());
    drop(station_task);
    assert_eq!(
        endpoint.run().await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert!(!audio.active(now_ns()));
    assert_eq!(registry.confirm(None, false), Ok(true));
    assert!(registry.lock().peers.entries.is_empty());
}
