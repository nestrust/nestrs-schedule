use schedule::{CronExpression, CronJob};

#[test]
fn accepts_the_templates_published_midnight_and_six_field_cron() {
    let midnight = CronExpression::EVERY_DAY_AT_MIDNIGHT.as_str();
    assert_eq!(midnight, "0 0 * * *");
    assert!(
        CronJob::new(midnight).is_ok(),
        "Nest 6.0.0 accepts five fields with implicit second 0"
    );
    assert!(CronJob::new("0 0 1 * * *").is_ok());
    assert!(CronJob::new(CronExpression::EVERY_SECOND.as_str()).is_ok());
}
