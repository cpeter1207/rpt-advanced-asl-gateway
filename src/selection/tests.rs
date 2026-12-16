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
