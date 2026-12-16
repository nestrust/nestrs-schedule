//! Port map for upstream `lib/scheduler.registry.ts`.
#![allow(non_snake_case)]

use crate::enums::SchedulerType;
use crate::schedule_messages::{DUPLICATE_SCHEDULER, NO_SCHEDULER_FOUND};
use cron::Schedule;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::{borrow::Cow, collections::HashMap};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub struct ScheduleError {
    pub message: String,
}

pub type ScheduleResult<T> = Result<T, ScheduleError>;

/// Node cron accepts Unix five-field schedules by defaulting seconds to 0.
pub(crate) fn parse_cron_schedule(expression: &str) -> ScheduleResult<Schedule> {
    let trimmed = expression.trim();
    let normalized = if trimmed.split_whitespace().count() == 5 {
        Cow::Owned(format!("0 {trimmed}"))
    } else {
        Cow::Borrowed(trimmed)
    };
    Schedule::from_str(normalized.as_ref())
        .map_err(|err| ScheduleError::new(format!("Invalid cron expression ({expression}): {err}")))
}

impl ScheduleError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CronJob {
    pub cron_time: String,
    pub started: bool,
    pub disabled: bool,
    pub initial_delay: Option<u64>,
}

impl CronJob {
    pub fn new(cron_time: impl Into<String>) -> ScheduleResult<Self> {
        let cron_time = cron_time.into();
        parse_cron_schedule(&cron_time)?;
        Ok(Self {
            cron_time,
            started: false,
            disabled: false,
            initial_delay: None,
        })
    }

    pub fn start(&mut self) {
        if !self.disabled {
            self.started = true;
        }
    }

    pub fn stop(&mut self) {
        self.started = false;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntervalRef {
    pub timeout: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeoutRef {
    pub timeout: u64,
}

#[derive(Debug, Default, Clone)]
pub struct SchedulerRegistry {
    cron_jobs: HashMap<String, CronJob>,
    timeouts: HashMap<String, TimeoutRef>,
    intervals: HashMap<String, IntervalRef>,
}

impl SchedulerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn doesExist(&self, scheduler_type: SchedulerType, name: &str) -> bool {
        match scheduler_type {
            SchedulerType::CRON => self.cron_jobs.contains_key(name),
            SchedulerType::TIMEOUT => self.timeouts.contains_key(name),
            SchedulerType::INTERVAL => self.intervals.contains_key(name),
        }
    }

    pub fn does_exist(&self, scheduler_type: SchedulerType, name: &str) -> bool {
        self.doesExist(scheduler_type, name)
    }

    pub fn getCronJob(&self, name: &str) -> ScheduleResult<&CronJob> {
        self.cron_jobs
            .get(name)
            .ok_or_else(|| ScheduleError::new(NO_SCHEDULER_FOUND("Cron Job", Some(name))))
    }

    pub(crate) fn getCronJobMut(&mut self, name: &str) -> ScheduleResult<&mut CronJob> {
        self.cron_jobs
            .get_mut(name)
            .ok_or_else(|| ScheduleError::new(NO_SCHEDULER_FOUND("Cron Job", Some(name))))
    }

    pub fn getInterval(&self, name: &str) -> ScheduleResult<&IntervalRef> {
        self.intervals
            .get(name)
            .ok_or_else(|| ScheduleError::new(NO_SCHEDULER_FOUND("Interval", Some(name))))
    }

    pub fn getTimeout(&self, name: &str) -> ScheduleResult<&TimeoutRef> {
        self.timeouts
            .get(name)
            .ok_or_else(|| ScheduleError::new(NO_SCHEDULER_FOUND("Timeout", Some(name))))
    }

    pub fn addCronJob(&mut self, name: impl Into<String>, job: CronJob) -> ScheduleResult<()> {
        let name = name.into();
        if self.cron_jobs.contains_key(&name) {
            return Err(ScheduleError::new(DUPLICATE_SCHEDULER("Cron Job", &name)));
        }
        self.cron_jobs.insert(name, job);
        Ok(())
    }

    pub fn addInterval(
        &mut self,
        name: impl Into<String>,
        interval_id: IntervalRef,
    ) -> ScheduleResult<()> {
        let name = name.into();
        if self.intervals.contains_key(&name) {
            return Err(ScheduleError::new(DUPLICATE_SCHEDULER("Interval", &name)));
        }
        self.intervals.insert(name, interval_id);
        Ok(())
    }

    pub fn addTimeout(
        &mut self,
        name: impl Into<String>,
        timeout_id: TimeoutRef,
    ) -> ScheduleResult<()> {
        let name = name.into();
        if self.timeouts.contains_key(&name) {
            return Err(ScheduleError::new(DUPLICATE_SCHEDULER("Timeout", &name)));
        }
        self.timeouts.insert(name, timeout_id);
        Ok(())
    }

    pub fn getCronJobs(&self) -> &HashMap<String, CronJob> {
        &self.cron_jobs
    }

    pub fn deleteCronJob(&mut self, name: &str) -> ScheduleResult<CronJob> {
        let mut cron_job = self.getCronJob(name)?.clone();
        cron_job.stop();
        self.cron_jobs
            .remove(name)
            .ok_or_else(|| ScheduleError::new(NO_SCHEDULER_FOUND("Cron Job", Some(name))))
    }

    pub fn getIntervals(&self) -> Vec<String> {
        self.intervals.keys().cloned().collect()
    }

    pub fn deleteInterval(&mut self, name: &str) -> ScheduleResult<IntervalRef> {
        self.intervals
            .remove(name)
            .ok_or_else(|| ScheduleError::new(NO_SCHEDULER_FOUND("Interval", Some(name))))
    }

    pub fn getTimeouts(&self) -> Vec<String> {
        self.timeouts.keys().cloned().collect()
    }

    pub fn deleteTimeout(&mut self, name: &str) -> ScheduleResult<TimeoutRef> {
        self.timeouts
            .remove(name)
            .ok_or_else(|| ScheduleError::new(NO_SCHEDULER_FOUND("Timeout", Some(name))))
    }
}

#[cfg(test)]
mod template_tests {
    use super::*;
    use crate::CronExpression;

    // Oracle: @nestjs/schedule 6.0.0 CronExpression + cron 4.3.0,
    // evaluated from 2026-12-16T23:59:58Z in UTC.
    #[test]
    fn template_cron_next_occurrences_match_node_in_utc() {
        let from = "2026-12-16T23:59:58Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap();
        for (expression, expected) in [
            (
                CronExpression::EVERY_SECOND.as_str(),
                "2026-12-16T23:59:59Z",
            ),
            ("0 0 1 * * *", "2026-12-17T01:00:00Z"),
            (
                CronExpression::EVERY_DAY_AT_MIDNIGHT.as_str(),
                "2026-12-17T00:00:00Z",
            ),
        ] {
            let parsed = parse_cron_schedule(expression).unwrap();
            let actual = parsed
                .after(&from.with_timezone(&chrono_tz::UTC))
                .next()
                .unwrap()
                .to_utc();
            assert_eq!(
                actual,
                expected.parse::<chrono::DateTime<chrono::Utc>>().unwrap(),
                "{expression}"
            );
        }
    }

    #[test]
    fn preserves_explicit_seconds_and_year_and_rejects_invalid_inputs() {
        assert!(parse_cron_schedule("1 2 3 4 5 *").is_ok());
        assert!(parse_cron_schedule("0 0 0 1 1 * 2027").is_ok());
        assert!(parse_cron_schedule("0 0 * *").is_err());
        assert!(parse_cron_schedule("60 0 * * *").is_err());
    }
}
