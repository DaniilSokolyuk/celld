// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Process services that an engine incarnation can observe.
//!
//! Production installs one service set. A deterministic domain installs one
//! set per simulated node, so co-hosted incarnations do not share counters or
//! host measurements.

use crate::ownership_store::LiveLoad;
use std::sync::{Arc, Mutex, OnceLock};

/// One resource observation shared by pressure decisions and node leases.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostMetricsSample {
    pub cpu_percent_x100: u64,
    pub rss_bytes: u64,
    pub in_use_bytes: u64,
    pub cgroup_working_set_bytes: Option<u64>,
    pub cgroup_current_bytes: Option<u64>,
    pub cgroup_unreclaimable_bytes: Option<u64>,
    pub open_fds: u64,
    pub fd_limit: u64,
}

impl HostMetricsSample {
    /// The memory of the node that the kernel cannot take back at once.
    pub fn used_bytes(&self) -> u64 {
        self.load(0).used_bytes()
    }

    /// What the pressure rules read of this sample.
    pub(crate) fn load(&self, resident_cells: usize) -> celld_logic::pressure::Load {
        celld_logic::pressure::Load {
            resident_cells,
            rss_bytes: self.rss_bytes,
            in_use_bytes: self.in_use_bytes,
            cgroup_working_set_bytes: self.cgroup_working_set_bytes,
            cgroup_current_bytes: self.cgroup_current_bytes,
            cgroup_unreclaimable_bytes: self.cgroup_unreclaimable_bytes,
            // Containers run in sibling cgroups, so the sample omits their
            // memory; add what they reserve on this node.
            container_reserved_bytes: crate::container::reserved_memory_bytes(),
            grown_bytes: 0,
        }
    }
}

enum MetricsBackend {
    Production(Mutex<ProcessLoadSampler>),
    #[cfg(celld_internal_tests)]
    Scripted(Mutex<HostMetricsSample>),
}

/// All process-like services owned by one execution domain.
pub struct HostServices {
    domain: OnceLock<crate::asyncrt::DomainToken>,
    node_load: OnceLock<Arc<LiveLoad>>,
    wake_entry: crate::js::WakeEntryService,
    websockets: crate::js::WebSocketService,
    http_streams: Arc<crate::js::HttpStreamService>,
    metrics: MetricsBackend,
    #[cfg(all(test, celld_internal_tests))]
    handoff_transport: Mutex<Option<Arc<dyn crate::actor::HandoffTransportForTest>>>,
}

impl HostServices {
    pub(crate) fn production() -> Self {
        Self {
            domain: OnceLock::new(),
            node_load: OnceLock::new(),
            wake_entry: crate::js::WakeEntryService::default(),
            websockets: crate::js::WebSocketService::default(),
            http_streams: Arc::new(crate::js::HttpStreamService::default()),
            metrics: MetricsBackend::Production(Mutex::new(ProcessLoadSampler::default())),
            #[cfg(all(test, celld_internal_tests))]
            handoff_transport: Mutex::new(None),
        }
    }

    #[cfg(celld_internal_tests)]
    pub fn scripted() -> Self {
        Self {
            domain: OnceLock::new(),
            node_load: OnceLock::new(),
            wake_entry: crate::js::WakeEntryService::default(),
            websockets: crate::js::WebSocketService::default(),
            http_streams: Arc::new(crate::js::HttpStreamService::default()),
            metrics: MetricsBackend::Scripted(Mutex::new(HostMetricsSample::default())),
            #[cfg(all(test, celld_internal_tests))]
            handoff_transport: Mutex::new(None),
        }
    }

    pub fn set_node_load(&self, load: Arc<LiveLoad>) {
        let _ = self.node_load.set(load);
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn set_handoff_transport_for_test(
        &self,
        transport: Arc<dyn crate::actor::HandoffTransportForTest>,
    ) {
        let mut slot = self.handoff_transport.lock().unwrap();
        assert!(slot.is_none(), "the handoff transport is already installed");
        *slot = Some(transport);
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn handoff_transport_for_test(
        &self,
    ) -> Option<Arc<dyn crate::actor::HandoffTransportForTest>> {
        self.handoff_transport.lock().unwrap().clone()
    }

    pub(crate) fn bind_domain(&self, domain: crate::asyncrt::DomainToken) {
        if let Err(candidate) = self.domain.set(domain) {
            assert!(
                self.domain
                    .get()
                    .is_some_and(|bound| bound.same_owner(&candidate)),
                "HostServices cannot belong to more than one execution domain"
            );
        }
        self.http_streams.bind_domain(
            self.domain
                .get()
                .expect("a HostServices domain was just installed")
                .clone(),
        );
    }

    pub(crate) fn domain_token(&self) -> Option<crate::asyncrt::DomainToken> {
        self.domain.get().cloned()
    }

    pub fn node_load(&self) -> Option<Arc<LiveLoad>> {
        self.node_load.get().cloned()
    }

    pub(crate) fn wake_entry(&self) -> &crate::js::WakeEntryService {
        &self.wake_entry
    }

    pub(crate) fn websockets(&self) -> &crate::js::WebSocketService {
        &self.websockets
    }

    pub(crate) fn http_streams(&self) -> Arc<crate::js::HttpStreamService> {
        if let Some(domain) = self.domain_token() {
            self.http_streams.bind_domain(domain);
        }
        self.http_streams.clone()
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn quarantine_http_streams(&self) {
        self.http_streams.quarantine();
    }

    #[cfg(all(test, celld_internal_tests))]
    pub(crate) fn close_http_streams(&self) {
        self.http_streams.close();
    }

    /// Collect off the core so filesystem reads cannot delay a lease.
    #[allow(clippy::disallowed_methods)] // `/proc` is host telemetry, not node storage.
    pub fn sample_metrics(&self) -> HostMetricsSample {
        match &self.metrics {
            MetricsBackend::Production(sampler) => {
                let mut sampler = sampler.lock().unwrap();
                let memory = crate::memory::sample();
                #[cfg(target_os = "linux")]
                let open_fds = std::fs::read_dir("/proc/self/fd")
                    .map(|entries| entries.count() as u64)
                    .unwrap_or_default();
                #[cfg(not(target_os = "linux"))]
                let open_fds = 0;

                #[cfg(unix)]
                let fd_limit = {
                    let mut limit = libc::rlimit {
                        rlim_cur: 0,
                        rlim_max: 0,
                    };
                    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0 {
                        limit.rlim_cur
                    } else {
                        0
                    }
                };
                #[cfg(not(unix))]
                let fd_limit = 0;

                HostMetricsSample {
                    cpu_percent_x100: sampler.sample_cpu_percent_x100(),
                    rss_bytes: memory.rss_bytes,
                    in_use_bytes: memory.in_use_bytes,
                    cgroup_working_set_bytes: memory.cgroup_working_set_bytes,
                    cgroup_current_bytes: memory.cgroup_current_bytes,
                    cgroup_unreclaimable_bytes: memory.cgroup_unreclaimable_bytes,
                    open_fds,
                    fd_limit,
                }
            }
            #[cfg(celld_internal_tests)]
            MetricsBackend::Scripted(sample) => *sample.lock().unwrap(),
        }
    }

    /// Whether the memory ran out of room for one more cell since the sample
    /// `before`, which still had it. The core then needs a new sample at once: a
    /// burst fills the reserve of a small container within half a second. It
    /// blocks.
    pub fn memory_ran_out(
        &self,
        pressure: celld_logic::pressure::PressureConfig,
        before: HostMetricsSample,
    ) -> bool {
        #[cfg(celld_internal_tests)]
        if matches!(&self.metrics, MetricsBackend::Scripted(_)) {
            return false;
        }
        let Some(now) = crate::memory::sample_cgroup() else {
            return false;
        };
        let now = HostMetricsSample {
            cgroup_working_set_bytes: now.cgroup_working_set_bytes,
            cgroup_current_bytes: now.cgroup_current_bytes,
            cgroup_unreclaimable_bytes: now.cgroup_unreclaimable_bytes,
            ..HostMetricsSample::default()
        };
        crate::dead_buffers::note_used(now.used_bytes());
        crate::node_room::note_used(now.used_bytes());
        pressure.ran_out(before.load(0), now.load(0))
    }

    /// A sample for the core, which refuses and evicts cells by it. If this one
    /// would do either, the free pages of the allocators go back first and the
    /// second measurement counts. `before` is the sample that the core had last.
    /// It blocks.
    pub fn sample_to_decide(
        &self,
        pressure: celld_logic::pressure::PressureConfig,
        before: Option<HostMetricsSample>,
    ) -> HostMetricsSample {
        let sample = self.sample_metrics();
        crate::dead_buffers::note_used(sample.used_bytes());
        crate::node_room::note_used(sample.used_bytes());
        let shedding = (self.node_load())
            .is_some_and(|load| load.pressured.load(std::sync::atomic::Ordering::Relaxed));
        let load = sample.load(0).since(before.map(|before| before.load(0)));
        if !pressure.closes(load, shedding) {
            return sample;
        }
        let Some(kept_bytes) = crate::memory::give_back_free_pages() else {
            return sample;
        };
        let memory = crate::memory::sample();
        tracing::debug!(
            event = "allocator_purged",
            kept_bytes,
            used_before = load.used_bytes(),
            rss_bytes = memory.rss_bytes,
            "gave the free pages of the allocators back before a decision on memory"
        );
        HostMetricsSample {
            rss_bytes: memory.rss_bytes,
            in_use_bytes: memory.in_use_bytes,
            cgroup_working_set_bytes: memory.cgroup_working_set_bytes,
            cgroup_current_bytes: memory.cgroup_current_bytes,
            cgroup_unreclaimable_bytes: memory.cgroup_unreclaimable_bytes,
            ..sample
        }
    }

    #[cfg(celld_internal_tests)]
    pub fn set_scripted_metrics(&self, sample: HostMetricsSample) {
        let MetricsBackend::Scripted(current) = &self.metrics else {
            panic!("scripted metrics require a simulation HostServices instance");
        };
        *current.lock().unwrap() = sample;
    }
}

#[derive(Default)]
struct ProcessLoadSampler {
    previous_cpu_ticks: Option<u64>,
    previous_sample: Option<std::time::Instant>,
}

impl ProcessLoadSampler {
    // This is the production metrics arm. A simulation HostServices returns a
    // scripted sample and never calls this host-clock sampler.
    #[allow(clippy::disallowed_methods)]
    fn sample_cpu_percent_x100(&mut self) -> u64 {
        let Some(ticks) = process_cpu_ticks() else {
            return 0;
        };
        let now = std::time::Instant::now();
        let value = match (self.previous_cpu_ticks, self.previous_sample) {
            (Some(previous_ticks), Some(previous_sample)) => {
                let elapsed = previous_sample.elapsed().as_secs_f64();
                let ticks_per_second = clock_ticks_per_second() as f64;
                if elapsed > 0.0 && ticks_per_second > 0.0 {
                    (((ticks.saturating_sub(previous_ticks)) as f64 / ticks_per_second / elapsed)
                        * 10_000.0) as u64
                } else {
                    0
                }
            }
            _ => 0,
        };
        self.previous_cpu_ticks = Some(ticks);
        self.previous_sample = Some(now);
        value
    }
}

#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // `/proc` is host telemetry, not node storage.
fn process_cpu_ticks() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields = stat
        .get(stat.rfind(')')? + 2..)?
        .split_whitespace()
        .collect::<Vec<_>>();
    Some(fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?)
}

#[cfg(not(target_os = "linux"))]
fn process_cpu_ticks() -> Option<u64> {
    None
}

#[cfg(unix)]
fn clock_ticks_per_second() -> u64 {
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    u64::try_from(ticks)
        .ok()
        .filter(|ticks| *ticks > 0)
        .unwrap_or(100)
}

#[cfg(not(unix))]
fn clock_ticks_per_second() -> u64 {
    100
}
