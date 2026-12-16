//! The original reversible port transaction over an authenticated listener.
use super::*;

pub(super) fn open() -> (Child, UnixStream, Value) {
    let (worker, mut control, grant) = negotiate();
    let grant = json!({"station":grant["station"],"worker":grant["worker"],
        "request_id":grant["request_id"],"listener_id":Uuid::new_v4()});
    command(&mut control, json!({"grant":grant,"op":"prepare_group"}));
    assert_eq!(
        receive(&mut control),
        json!({"grant":grant,"state":"prepared"})
    );
    command(&mut control, json!({"grant":grant,"op":"activate"}));
    assert_eq!(
        receive(&mut control),
        json!({"grant":grant,"state":"active","registration":"off"})
    );
    (worker, control, grant)
}

pub(super) fn row(node: u64, port: u16) -> Value {
    json!({"node":node,"port":port,"account_id":Uuid::new_v4(),"generation":1,
           "jitter_ms":[20,40,100],"codecs":{"":["ulaw"],"716799":["ulaw","opus"]}})
}

pub(super) fn apply(ticket: u64, basis: u64, rows: Value) -> Value {
    json!({"phase":"apply","ticket":ticket,"basis":basis,"rows":rows})
}

pub(super) fn phase(name: &str, ticket: u64) -> Value {
    json!({"phase":name,"ticket":ticket})
}

pub(super) fn step(control: &mut UnixStream, grant: &Value, update: Value, state: &str) {
    command(control, json!({"grant":grant,"op":{"transition":update}}));
    assert_eq!(
        receive(control),
        json!({"grant":grant,"ticket":update["ticket"],"state":state})
    );
}

#[test]
fn group_reverses_a_partial_apply_and_a_published_membership() {
    let (worker, mut control, grant) = open();
    let first = UdpSocket::bind("0.0.0.0:0").unwrap();
    let original = first.local_addr().unwrap();
    let second = UdpSocket::bind("0.0.0.0:0").unwrap();
    let conflict = second.local_addr().unwrap();
    let a = Uuid::new_v4().to_string();
    let b = Uuid::new_v4().to_string();
    let mut incumbent = row(716701, original.port());
    incumbent["codecs"] = json!({});
    let pair = json!({(a.clone()):incumbent,(b.clone()):row(716702,original.port())});
    drop(first);
    step(&mut control, &grant, apply(1, 0, pair.clone()), "applied");
    assert!(UdpSocket::bind(original).is_err());
    step(&mut control, &grant, phase("publish", 1), "published");
    step(&mut control, &grant, phase("finish", 1), "finished");
    let changed = json!({(a.clone()):incumbent,(b.clone()):row(716702,conflict.port())});
    step(
        &mut control,
        &grant,
        apply(2, 1, changed.clone()),
        "refused",
    );
    step(&mut control, &grant, phase("reverse", 2), "reversed");
    drop(second);
    step(&mut control, &grant, apply(3, 1, changed), "applied");
    step(&mut control, &grant, phase("publish", 3), "published");
    assert!(UdpSocket::bind(conflict).is_err());
    step(&mut control, &grant, phase("reverse", 3), "reversed");
    drop(UdpSocket::bind(conflict).unwrap());
    step(&mut control, &grant, apply(4, 1, json!({})), "applied");
    step(&mut control, &grant, phase("publish", 4), "published");
    assert!(UdpSocket::bind(original).is_err());
    step(&mut control, &grant, phase("finish", 4), "finished");
    drop(UdpSocket::bind(original).unwrap());
    command(&mut control, json!({"grant":grant,"op":"withdraw"}));
    assert_eq!(
        receive(&mut control),
        json!({"grant":grant,"state":"withdrawn"})
    );
    finish(worker, true);
}

#[test]
fn group_fences_stale_malformed_or_unscoped_transitions() {
    let key = Uuid::new_v4().to_string();
    for case in [
        "account",
        "dial",
        "stale",
        "future",
        "publish",
        "reverse",
        "finish",
        "array",
        "rows",
        "long",
        "empty",
        "finite",
        "identity",
        "duplicate",
        "jitter",
        "remote",
        "codecs",
        "nested",
        "unsupported",
        "prepared",
        "again",
    ] {
        let (worker, mut control, grant) = if case == "account" {
            dial::start("ulaw")
        } else {
            open()
        };
        if case == "finite" {
            let ask = json!({"endpoint":Uuid::new_v4(),"sequence":1,"expires":rptadv_gateway_pcm::now_ns()+5_000_000_000u64,"ticket":1});
            command(&mut control, json!({"grant":grant,"op":{"listen":ask}}));
            finish(worker, false);
            continue;
        }
        if case == "dial" {
            command(
                &mut control,
                dial::request(&grant, "127.0.0.1:1".parse().unwrap()),
            );
            finish(worker, false);
            continue;
        }
        let mut rows = json!({(key.clone()):row(716702,12345)});
        let update = match case {
            "stale" => apply(1, 9, rows),
            "future" | "publish" | "reverse" | "finish" | "again" | "prepared" => {
                step(&mut control, &grant, apply(1, 0, json!({})), "applied");
                match case {
                    "future" => phase("publish", 2),
                    "publish" => {
                        step(&mut control, &grant, phase("publish", 1), "published");
                        phase("publish", 1)
                    }
                    "reverse" => phase("reverse", 2),
                    "finish" => phase("finish", 1),
                    "again" => apply(2, 0, json!({})),
                    _ => {
                        let ask = json!({"endpoint":Uuid::new_v4(),"sequence":1,"lease":"shared","events":"asl-v2","expires":rptadv_gateway_pcm::now_ns()+5_000_000_000u64,"ticket":1});
                        command(&mut control, json!({"grant":grant,"op":{"listen":ask}}));
                        finish(worker, false);
                        continue;
                    }
                }
            }
            "array" => json!([]),
            _ => {
                match case {
                    "rows" => rows = json!([]),
                    "long" => rows[key.as_str()]["codecs"]["8".repeat(64)] = json!(["ulaw"]),
                    "empty" => rows[key.as_str()]["codecs"][""] = json!([""]),
                    "identity" => rows[key.as_str()]["account_id"] = json!(Uuid::nil()),
                    "duplicate" => rows[Uuid::new_v4().to_string()] = row(716702, 12345),
                    "jitter" => rows[key.as_str()]["jitter_ms"] = json!([40, 20, 100]),
                    "remote" => rows[key.as_str()]["codecs"]["nonnumeric"] = json!(["ulaw"]),
                    "codecs" => rows[key.as_str()]["codecs"][""] = json!([]),
                    "nested" => rows[key.as_str()] = json!([]),
                    "unsupported" => rows[key.as_str()]["registrar"] = json!({}),
                    _ => {}
                }
                apply(1, 0, rows)
            }
        };
        command(
            &mut control,
            json!({"grant":grant,"op":{"transition":update}}),
        );
        finish(worker, false);
    }
}

#[test]
fn group_listener_grant_never_authorizes_an_account_or_a_dial() {
    for mode in ["dial", "op", "nil", "credentials", "fields", "ok"] {
        let (worker, mut control, base) = negotiate_with_role(if mode == "dial" {
            &["--dial-only"]
        } else {
            &[]
        });
        let mut request = json!({"op":"prepare_group","grant":{"worker":base["worker"],"station":base["station"],"request_id":base["request_id"],"listener_id":Uuid::new_v4()}});
        match mode {
            "op" => request["op"] = json!("prepare"),
            "nil" => request["grant"]["listener_id"] = json!(Uuid::nil()),
            "credentials" => request["account"] = prepare(&base, 4569)["account"].take(),
            "fields" => request["grant"]["port_id"] = json!(Uuid::new_v4()),
            _ => {}
        }
        command(&mut control, request.clone());
        if mode == "ok" {
            assert_eq!(receive(&mut control)["state"], "prepared");
            command(
                &mut control,
                json!({"op":"withdraw","grant":request["grant"]}),
            );
            assert_eq!(receive(&mut control)["state"], "withdrawn");
        }
        finish(worker, mode == "ok");
    }
}
