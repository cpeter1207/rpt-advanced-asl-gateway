//! A station grant authenticates a listener selection, never an endpoint.
use super::*;
use rpt_advanced_asl_gateway::registration::RegistrarState;
use serde_json::json;

fn grant() -> Grant {
    Grant {
        worker: Uuid::new_v4(),
        station: Uuid::new_v4(),
        request_id: Uuid::new_v4(),
        scope: Scope::Account {
            port_id: Uuid::new_v4(),
            account_id: Uuid::new_v4(),
            generation: NonZeroU64::MIN,
        },
    }
}

#[test]
fn validate_every_private_and_public_field_before_binding() {
    let grant = grant();
    let request = json!({"op":"prepare","grant":grant,"account":{
        "node":716701,"port":4569,"codecs":["ulaw"],
        "registrar":{"url":"https://registrar.invalid/","interval_s":60,
          "record_version":Uuid::new_v4(),"credential_b64":STANDARD.encode("fixture only")}
    }});
    let prepare = |request: &serde_json::Value| {
        Selection::decode(
            &serde_json::to_vec(request).unwrap(),
            grant.worker,
            Role::Listener,
        )
    };
    let mut prepared = prepare(&request).unwrap();
    assert_eq!(prepared.listeners.basis(), None);
    assert_eq!(
        prepared.registrar.take().unwrap().state(),
        RegistrarState::Dormant
    );
    for (field, value) in [
        ("/op", json!("live")),
        ("/grant", json!([])),
        ("/account", json!([])),
        ("/grant/worker", json!(Uuid::nil())),
        ("/grant/station", json!(Uuid::nil())),
        ("/grant/request_id", json!(Uuid::nil())),
        ("/grant/port_id", json!(Uuid::nil())),
        ("/grant/account_id", json!(Uuid::nil())),
        ("/grant/generation", json!(0)),
        ("/account/port", json!(0)),
        ("/account/node", json!(0)),
        ("/account/codecs", json!([])),
        ("/account/registrar", json!([])),
        ("/account/registrar/url", json!("http://example.invalid/")),
        (
            "/account/registrar/url",
            json!("https://user:password@example.invalid/"),
        ),
        (
            "/account/registrar/url",
            json!("https://:password@example.invalid/"),
        ),
        ("/account/registrar/interval_s", json!(29)),
        ("/account/registrar/record_version", json!(Uuid::nil())),
        ("/account/registrar/credential_b64", json!("")),
        ("/account/registrar/credential_b64", json!("!")),
        (
            "/account/registrar/credential_b64",
            json!(STANDARD.encode([0xff])),
        ),
        (
            "/account/registrar/credential_b64",
            json!(STANDARD.encode([0u8; 4097])),
        ),
    ] {
        let mut bad = request.clone();
        *bad.pointer_mut(field).unwrap() = value;
        assert!(prepare(&bad).is_none(), "{field}");
    }
    for bytes in [
        br#"[]"#.as_slice(),
        br#"{"op":"prepare","op":"prepare"}"#,
        br#"{"account":{}}"#,
    ] {
        assert!(Selection::decode(bytes, grant.worker, Role::Listener).is_none());
    }
}

#[test]
fn an_endpoint_command_requires_an_object() {
    let grant = grant();
    let bytes = serde_json::to_vec(&json!({"op":{"dial":[]},"grant":grant})).unwrap();
    assert!(grant.command(&bytes).is_none());
}

#[test]
fn both_asl_profiles_decode_for_group_listen_and_supervised_dial() {
    let group = Grant {
        scope: Scope::Group {
            listener_id: Uuid::new_v4(),
        },
        ..grant()
    };
    let account = grant();
    for (profile, radio) in [("asl-v1", false), ("asl-radio-ingress-v1", true)] {
        let text: crate::sideband::Profile = serde_json::from_value(json!(profile)).unwrap();
        assert_eq!(text.radio_ingress(), radio);
        assert_eq!(serde_json::to_value(text).unwrap(), profile);
        let expires = rptadv_gateway_pcm::now_ns() + 4_000_000_000;
        let listen = json!({"grant":group, "op":{"listen":{
            "endpoint":Uuid::new_v4(), "sequence":1, "expires":expires,
            "ticket":1, "events":"asl-v2", "lease":"shared", "text":profile
        }}});
        assert!(matches!(
            group.command(&serde_json::to_vec(&listen).unwrap()),
            Some(Action::Listen(_))
        ));
        let dial = json!({"grant":account, "op":{"dial":{
            "endpoint":Uuid::new_v4(), "sequence":1, "expires":expires,
            "destination":"716799", "address":"127.0.0.1:4569",
            "jitter_ms":[20, 40, 100], "events":"asl-v2", "lease":"supervised", "text":profile
        }}});
        assert!(matches!(
            account.command(&serde_json::to_vec(&dial).unwrap()),
            Some(Action::Dial(_))
        ));
    }
}
