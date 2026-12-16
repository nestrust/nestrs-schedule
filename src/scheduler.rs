use crate::{
    CronJob, IntervalRef, SchedulerRegistry, TimeoutRef, scheduler_registry::parse_cron_schedule,
};
use crate::{
    CronOptions, ScheduleModuleOptions, decorators::ScheduleMetadata, enums::SchedulerType,
};
use nest_core::{
    discovery::{DiscoveryOptions, DiscoveryService},
    injector::instance_wrapper::Instance,
};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::task::JoinHandle;

#[doc(hidden)]
pub struct ScheduleRegistration {
    pub owner: fn() -> std::any::TypeId,
    pub bind: fn(Instance, &Scheduler, ScheduleModuleOptions, usize) -> Result<(), String>,
}
inventory::collect!(ScheduleRegistration);

#[derive(Default)]
pub struct Scheduler {
    state: Mutex<SchedulerState>,
}

#[derive(Default)]
struct SchedulerState {
    registry: Arc<Mutex<SchedulerRegistry>>,
    tasks: HashMap<String, (Kind, JoinHandle<()>)>,
    closed: bool,
}

#[derive(Clone, Copy)]
enum Kind {
    Interval,
    Timeout,
    Cron,
}

impl Scheduler {
    pub(crate) fn discover(
        &self,
        discovery: &DiscoveryService,
        options: ScheduleModuleOptions,
    ) -> Result<(), String> {
        let providers = discovery.tryGetProviders(DiscoveryOptions::All, None)?;
        let controllers = discovery.tryGetControllers(DiscoveryOptions::All, None)?;
        let registrations: Vec<_> = inventory::iter::<ScheduleRegistration>
            .into_iter()
            .collect();
        for (index, wrapper) in providers.into_iter().chain(controllers).enumerate() {
            if wrapper.isAlias() || !wrapper.isDependencyTreeStatic() {
                continue;
            }
            if let Some(instance) = wrapper.instance() {
                for registration in &registrations {
                    if (registration.owner)() == instance.as_ref().type_id() {
                        (registration.bind)(instance.clone(), self, options, index)?;
                    }
                }
            }
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn register_discovered<F, Fut>(
        &self,
        name: &str,
        metadata: ScheduleMetadata,
        options: ScheduleModuleOptions,
        work: F,
    ) -> Result<(), String>
    where
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let name = metadata.scheduler_name.as_deref().unwrap_or(name);
        match metadata.scheduler_type {
            SchedulerType::CRON if options.cron_jobs => {
                if let Some(cron) = metadata.cron {
                    self.cron_with_options(name, &cron.cron_time, cron.options, work)?;
                }
            }
            SchedulerType::INTERVAL if options.intervals => {
                if let Some(ms) = metadata.interval_timeout {
                    self.interval(name, Duration::from_millis(ms.max(1)), work)?;
                }
            }
            SchedulerType::TIMEOUT if options.timeouts => {
                if let Some(ms) = metadata.timeout {
                    self.timeout(name, Duration::from_millis(ms), async move { work().await })?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn with_registry(registry: Arc<Mutex<SchedulerRegistry>>) -> Self {
        Self {
            state: Mutex::new(SchedulerState {
                registry,
                ..Default::default()
            }),
        }
    }

    pub fn interval<F, Fut>(&self, name: &str, period: Duration, work: F) -> Result<(), String>
    where
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        if period.is_zero() {
            return Err("schedule interval must be positive".into());
        }
        let mut state = self.reserve(name)?;
        state
            .registry
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .addInterval(
                name,
                IntervalRef {
                    timeout: millis(period),
                },
            )
            .map_err(|error| error.to_string())?;
        let task = tokio::spawn(async move {
            let mut timer = tokio::time::interval(period);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            timer.tick().await;
            loop {
                timer.tick().await;
                work().await;
            }
        });
        state.tasks.insert(name.into(), (Kind::Interval, task));
        Ok(())
    }

    pub fn timeout<Fut>(&self, name: &str, delay: Duration, work: Fut) -> Result<(), String>
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut state = self.reserve(name)?;
        state
            .registry
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .addTimeout(
                name,
                TimeoutRef {
                    timeout: millis(delay),
                },
            )
            .map_err(|error| error.to_string())?;
        let task = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            work.await;
        });
        state.tasks.insert(name.into(), (Kind::Timeout, task));
        Ok(())
    }

    pub fn cron<F, Fut>(&self, name: &str, expression: &str, work: F) -> Result<(), String>
    where
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.cron_with_options(
            name,
            expression,
            CronOptions {
                wait_for_completion: Some(true),
                ..Default::default()
            },
            work,
        )
    }

    pub fn cron_with_options<F, Fut>(
        &self,
        name: &str,
        expression: &str,
        options: CronOptions,
        work: F,
    ) -> Result<(), String>
    where
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        use chrono::FixedOffset;
        if options.time_zone.is_some() && options.utc_offset.is_some() {
            return Err("cron time_zone and utc_offset are mutually exclusive".into());
        }
        let zone = options
            .time_zone
            .as_deref()
            .map(str::parse::<chrono_tz::Tz>)
            .transpose()
            .map_err(|error| error.to_string())?;
        let offset = options
            .utc_offset
            .map(|minutes| {
                minutes
                    .checked_mul(60)
                    .and_then(FixedOffset::east_opt)
                    .ok_or("invalid cron UTC offset")
            })
            .transpose()?;
        let mut state = self.reserve(name)?;
        let schedule = parse_cron_schedule(expression).map_err(|err| err.to_string())?;
        let mut job = CronJob::new(expression).map_err(|err| err.to_string())?;
        job.disabled = options.disabled.unwrap_or(false);
        job.initial_delay = options.initial_delay;
        if !job.disabled && job.initial_delay.is_none_or(|delay| delay == 0) {
            job.start();
        }
        let disabled = job.disabled;
        state
            .registry
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .addCronJob(name, job)
            .map_err(|err| err.to_string())?;
        if !disabled {
            let registry = state.registry.clone();
            let job_name = name.to_owned();
            let task = tokio::spawn(async move {
                if let Some(delay) = options.initial_delay.filter(|delay| *delay > 0) {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    let mut registry = registry.lock().unwrap_or_else(|error| error.into_inner());
                    if let Ok(job) = registry.getCronJobMut(&job_name) {
                        job.start();
                    }
                }
                let mut cursor = chrono::Utc::now();
                let mut running = tokio::task::JoinSet::new();
                loop {
                    let next = match (zone, offset) {
                        (Some(zone), _) => schedule
                            .after(&cursor.with_timezone(&zone))
                            .next()
                            .map(|next| next.to_utc()),
                        (None, Some(offset)) => schedule
                            .after(&cursor.with_timezone(&offset))
                            .next()
                            .map(|next| next.to_utc()),
                        (None, None) => schedule
                            .after(&cursor.with_timezone(&chrono::Local))
                            .next()
                            .map(|next| next.to_utc()),
                    };
                    let Some(next) = next else { break };
                    let now = chrono::Utc::now();
                    let lateness = (now - next).to_std().unwrap_or_default();
                    if lateness > Duration::from_millis(options.threshold.unwrap_or(250)) {
                        cursor = now;
                        continue;
                    }
                    let delay = (next - now).to_std().unwrap_or_default();
                    let timer = tokio::time::sleep(delay);
                    tokio::pin!(timer);
                    loop {
                        tokio::select! {
                            _ = &mut timer => break,
                            _ = running.join_next(), if !running.is_empty() => {}
                        }
                    }
                    while running.try_join_next().is_some() {}
                    if !options.wait_for_completion.unwrap_or(false) || running.is_empty() {
                        running.spawn(work());
                    }
                    cursor = next;
                }
                while running.join_next().await.is_some() {}
            });
            state.tasks.insert(name.into(), (Kind::Cron, task));
        }
        Ok(())
    }

    fn reserve(&self, name: &str) -> Result<std::sync::MutexGuard<'_, SchedulerState>, String> {
        tokio::runtime::Handle::try_current().map_err(|err| err.to_string())?;
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.closed || name.is_empty() || state.tasks.contains_key(name) {
            return Err("scheduler closed or job name already registered".into());
        }
        Ok(state)
    }

    pub async fn stop(&self, name: &str) -> bool {
        let task = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            let Some((kind, task)) = state.tasks.remove(name) else {
                return state
                    .registry
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .deleteCronJob(name)
                    .is_ok();
            };
            match kind {
                Kind::Interval => {
                    let _ = state
                        .registry
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .deleteInterval(name);
                }
                Kind::Timeout => {
                    let _ = state
                        .registry
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .deleteTimeout(name);
                }
                Kind::Cron => {
                    let _ = state
                        .registry
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .deleteCronJob(name);
                }
            }
            task.abort();
            task
        };
        let _ = task.await;
        true
    }

    pub async fn shutdown(&self) {
        let tasks = {
            let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
            state.closed = true;
            *state
                .registry
                .lock()
                .unwrap_or_else(|error| error.into_inner()) = SchedulerRegistry::new();
            std::mem::take(&mut state.tasks)
        };
        for (_, task) in tasks.values() {
            task.abort();
        }
        for (_, task) in tasks.into_values() {
            let _ = task.await;
        }
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
