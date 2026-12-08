use super::*;

#[test]
fn summary_requests_asked_at_one_time_of_the_system_clock_get_ids_apart() {
    let base = ModelRequestId("mreq_run_3_0".to_owned());
    let at = UNIX_EPOCH + Duration::from_nanos(0x2a);
    let ids = [
        summary_request_id(&base, at),
        background_request_id(&base, at),
        summary_request_id(&base, at),
    ];
    assert_eq!(
        ids,
        [
            ModelRequestId("mreq_run_3_0_s0_2a".to_owned()),
            ModelRequestId("mreq_run_3_0_b1_2a".to_owned()),
            ModelRequestId("mreq_run_3_0_s2_2a".to_owned()),
        ]
    );
}
