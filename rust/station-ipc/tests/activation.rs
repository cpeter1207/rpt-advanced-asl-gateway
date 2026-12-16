use rptadv_station_ipc::Activations;
use std::time::Duration;

#[test]
fn station_reconnect_budget_includes_initial_activation_and_all_new_attempts() {
    let start = tokio::time::Instant::now();
    let mut budget = Activations::default();
    for second in 0..5 {
        let now = start + Duration::from_secs(second);
        assert_eq!(budget.earliest(now), now);
        budget.record(now);
    }
    assert_eq!(
        budget.earliest(start + Duration::from_secs(10)),
        start + Duration::from_secs(61)
    );
    budget.record(start + Duration::from_secs(61));
    assert_eq!(
        budget.earliest(start + Duration::from_secs(61)),
        start + Duration::from_secs(62)
    );
    assert_eq!(
        budget.earliest(start + Duration::from_secs(80)),
        start + Duration::from_secs(80)
    );
}
