//! Work-stealing scheduler for efficient actor execution.
//!
//! Implements a multi-worker scheduler with work stealing for load balancing.

use parking_lot::{Mutex, RwLock};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

#[cfg(test)]
use crate::executor::NullExecutor;
use crate::executor::{ActorExecutor, ExecutionResult};
use crate::policy::ResourcePolicy;
use crate::queue::{create_local_queue, PriorityQueue, Task, WorkQueue, WorkStealer};
#[cfg(feature = "serde")]
use crate::rpc::RpcClient;
use crate::supervisor::ResourceMonitor;
use crate::Error;
use crate::{ActorId, ActorRegistry, ActorState, MailboxConfig, Message, MessagePayload, Priority};

/// Type alias for worker stealer entry (worker_id, stealer)
type WorkerStealer = (usize, crossbeam_deque::Stealer<Task>);

/// Shared stealer registry for work stealing between workers.
#[derive(Clone)]
pub struct StealerRegistry {
    stealers: Arc<RwLock<Vec<WorkerStealer>>>,
    version: Arc<AtomicU64>,
}

impl StealerRegistry {
    /// Create an empty stealer registry.
    pub fn new() -> Self {
        Self {
            stealers: Arc::new(RwLock::new(Vec::new())),
            version: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Register a worker's stealer under the given worker ID.
    pub fn add_stealer(&self, worker_id: usize, stealer: crossbeam_deque::Stealer<Task>) {
        let mut stealers = self.stealers.write();
        stealers.push((worker_id, stealer));
        self.version.fetch_add(1, Ordering::Release);
    }

    /// Get stealers for all workers except `exclude_worker_id`.
    pub fn get_stealers(&self, exclude_worker_id: usize) -> Vec<crossbeam_deque::Stealer<Task>> {
        let stealers = self.stealers.read();
        stealers
            .iter()
            .filter(|(id, _)| *id != exclude_worker_id)
            .map(|(_, s)| s.clone())
            .collect()
    }

    /// Get the registry version (bumped on every `add_stealer`).
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }
}

impl Default for StealerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Configuration for the actor scheduler.
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Number of worker threads (0 = auto-detect)
    pub workers: usize,
    /// Mailbox configuration
    pub mailbox_config: MailboxConfig,
    /// Enable priority scheduling
    pub priority_scheduling: bool,
    /// Maximum steal batch size
    pub max_steal_batch: usize,
    /// Idle sleep duration in microseconds
    pub idle_sleep_us: u64,
    /// Stealer refresh interval (in iterations)
    pub stealer_refresh_interval: u32,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            workers: 0,
            mailbox_config: MailboxConfig::default(),
            priority_scheduling: true,
            max_steal_batch: 32,
            idle_sleep_us: 100,
            stealer_refresh_interval: 1000,
        }
    }
}

impl SchedulerConfig {
    /// Create a new scheduler config.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the number of workers.
    pub fn workers(mut self, workers: usize) -> Self {
        self.workers = workers;
        self
    }

    /// Get the effective number of workers.
    pub fn effective_workers(&self) -> usize {
        if self.workers == 0 {
            thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(4)
        } else {
            self.workers
        }
    }
}

/// Per-worker statistics.
///
/// Cache-line isolation: `WorkerStats` instances live in separate `Arc`
/// allocations, but an `Arc` allocation is a 16-byte header plus these three
/// 8-byte counters (~40 bytes). The allocator typically places consecutive
/// allocations 48 bytes apart, so worker *i*'s counters and worker *i+1*'s
/// counters can share a 64-byte cache line even though no field is
/// logically shared. Every message processed does three `fetch_add`s on
/// this struct by the owning worker, so a shared line would ping-pong
/// between workers on every message (false sharing). `repr(align(64))`
/// pins the counters to their own line per instance. Each instance has a
/// single writer (the owning worker); `stats()` readers tolerate the
/// slightly larger footprint.
///
/// Documented exception (CL-A / CL-9) for the three fields below: inside
/// one instance they are all written by the same thread (the owning
/// worker), so separating them would add footprint without removing a
/// cross-thread invalidation. The cross-worker case is already closed by
/// the allocation-level alignment above (CL-5).
#[derive(Debug, Default)]
#[repr(align(64))]
struct WorkerStats {
    /// Tasks processed by this worker
    processed: AtomicU64,
    /// Tasks stolen by this worker
    stolen: AtomicU64,
    /// Number of batch tasks processed by this worker
    batches_processed: AtomicU64,
}

/// Work-stealing actor scheduler.
pub struct ActorScheduler {
    /// Configuration
    config: SchedulerConfig,
    /// Global work queue
    global_queue: Arc<WorkQueue>,
    /// Priority queue for high-priority tasks
    priority_queue: Arc<PriorityQueue>,
    /// Actor registry
    registry: Arc<ActorRegistry>,
    /// Shared stealer registry
    stealer_registry: StealerRegistry,
    /// Worker thread handles
    worker_handles: Mutex<Vec<JoinHandle<()>>>,
    /// Running flag
    ///
    /// Documented exception (CL-A): this field is an `Arc` handle, never
    /// written after construction. The `AtomicBool` the workers poll lives
    /// in the `Arc`'s own heap allocation, not next to `total_actors`; the
    /// checker only sees the type name. No in-struct false sharing exists.
    running: Arc<AtomicBool>,
    /// Total actors spawned (the only mutable atomic in this struct)
    total_actors: AtomicU64,
    /// Per-worker statistics
    worker_stats: Vec<Arc<WorkerStats>>,
    /// Optional executor for WASM execution
    executor: Option<Arc<dyn ActorExecutor>>,
    /// Optional admission-control policy (spawns and message sends).
    ///
    /// Hook point replacing the upstream `QuotaEnforcer` dependency: install a
    /// custom policy via [`ActorScheduler::with_resource_policy`] to enforce
    /// actor-count limits, message rates, or per-tenant budgets. See
    /// [`crate::policy::ResourcePolicy`].
    resource_policy: Option<Arc<dyn ResourcePolicy>>,
    /// Optional degradation controller for graceful admission control.
    /// `Arc<dyn ResourceMonitor>` is the monitor; the `f64` is the
    /// `elevated_batch_factor` passed to `DegradationController`.
    degradation: Option<(Arc<dyn ResourceMonitor>, f64)>,
}

impl ActorScheduler {
    /// Create a new actor scheduler.
    pub fn new(config: SchedulerConfig) -> Self {
        Self::with_options(config, None, None)
    }

    /// Create a new scheduler with an executor.
    pub fn with_executor(config: SchedulerConfig, executor: Arc<dyn ActorExecutor>) -> Self {
        Self::with_options(config, Some(executor), None)
    }

    /// Create a new scheduler with an executor and a resource policy.
    ///
    /// The policy gates actor spawns and message sends; see
    /// [`crate::policy::ResourcePolicy`] for the (cheap, non-blocking)
    /// contract.
    pub fn with_resource_policy(
        config: SchedulerConfig,
        executor: Arc<dyn ActorExecutor>,
        resource_policy: Arc<dyn ResourcePolicy>,
    ) -> Self {
        Self::with_options(config, Some(executor), Some(resource_policy))
    }

    /// Create a new scheduler with optional executor and optional resource policy.
    fn with_options(
        config: SchedulerConfig,
        executor: Option<Arc<dyn ActorExecutor>>,
        resource_policy: Option<Arc<dyn ResourcePolicy>>,
    ) -> Self {
        let worker_count = config.effective_workers();
        let worker_stats: Vec<_> = (0..worker_count)
            .map(|_| Arc::new(WorkerStats::default()))
            .collect();

        // Honor the configured mailbox capacity: the registry creates a
        // mailbox per actor, so it must see `config.mailbox_config`.
        // (`ActorRegistry::new()` silently fell back to the 10_000-message
        // default, making `SchedulerConfig::mailbox_config` a dead knob.)
        let registry = Arc::new(ActorRegistry::with_mailbox_config(
            config.mailbox_config.clone(),
        ));

        Self {
            config,
            global_queue: Arc::new(WorkQueue::new()),
            priority_queue: Arc::new(PriorityQueue::new()),
            registry,
            stealer_registry: StealerRegistry::new(),
            worker_handles: Mutex::new(Vec::new()),
            running: Arc::new(AtomicBool::new(false)),
            total_actors: AtomicU64::new(0),
            worker_stats,
            executor,
            resource_policy,
            degradation: None,
        }
    }

    /// Set the executor for WASM execution.
    pub fn set_executor(&mut self, executor: Arc<dyn ActorExecutor>) {
        self.executor = Some(executor);
    }

    /// Set the degradation controller for OS-level admission control.
    ///
    /// When set, `spawn_named` will check resource pressure before creating a
    /// new actor. `Critical` pressure returns an error; `Elevated` logs a
    /// debug message but allows the spawn.
    pub fn set_degradation_with_monitor(
        &mut self,
        monitor: Arc<dyn ResourceMonitor>,
        elevated_batch_factor: f64,
    ) {
        self.degradation = Some((monitor, elevated_batch_factor));
    }

    /// Start the scheduler.
    pub fn start(&self) -> Result<(), Error> {
        if self.running.swap(true, Ordering::SeqCst) {
            return Ok(());
        }

        let mut handles = self.worker_handles.lock();

        for (id, stats) in self.worker_stats.iter().enumerate() {
            let (worker, stealer) = create_local_queue();
            self.stealer_registry.add_stealer(id, stealer);

            let global_queue = self.global_queue.clone();
            let priority_queue = self.priority_queue.clone();
            let registry = self.registry.clone();
            let config = self.config.clone();
            let running_flag = self.running.clone();
            let stats = stats.clone();
            let stealer_registry = self.stealer_registry.clone();
            let executor = self.executor.clone();

            let handle = thread::Builder::new()
                .name(format!("actor-kit-worker-{}", id))
                .spawn(move || {
                    Self::worker_loop(
                        id,
                        worker,
                        global_queue,
                        priority_queue,
                        registry,
                        config,
                        running_flag,
                        stats,
                        stealer_registry,
                        executor.as_ref(),
                    );
                });

            match handle {
                Ok(h) => handles.push(h),
                Err(e) => {
                    tracing::error!("Failed to spawn worker thread {}: {}", id, e);
                    return Err(Error::internal(format!(
                        "Failed to spawn worker thread {}: {}",
                        id, e
                    )));
                }
            }
        }

        Ok(())
    }

    /// Stop the scheduler.
    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);

        let mut handles = self.worker_handles.lock();
        for handle in handles.drain(..) {
            let _ = handle.join();
        }
    }

    /// Spawn a new actor.
    pub fn spawn(&self) -> crate::Result<ActorId> {
        self.spawn_named(None)
    }

    /// Spawn a new actor with a name.
    pub fn spawn_named(&self, name: Option<String>) -> crate::Result<ActorId> {
        self.check_degradation()?;

        if let Some(ref policy) = self.resource_policy {
            policy.admit_actor()?;
        }
        let id = ActorId::new();
        self.registry.register_named(id, name)?;
        self.total_actors.fetch_add(1, Ordering::Relaxed);
        Ok(id)
    }

    /// Check the degradation controller before spawning.
    ///
    /// Returns `Err` on `Reject`; logs a warning on `Throttle` but allows the spawn.
    fn check_degradation(&self) -> crate::Result<()> {
        let (monitor, _) = match &self.degradation {
            Some(d) => d,
            None => return Ok(()),
        };

        match monitor.current_pressure() {
            crate::supervisor::PressureLevel::Normal => Ok(()),
            crate::supervisor::PressureLevel::Elevated => {
                tracing::debug!("actor spawn throttled due to elevated resource pressure");
                Ok(())
            }
            crate::supervisor::PressureLevel::Critical => {
                tracing::warn!("actor spawn rejected due to critical resource pressure");
                Err(Error::resource_exhausted(
                    "system resources critically low; actor spawn rejected",
                ))
            }
        }
    }

    /// Kill an actor.
    pub fn kill(&self, id: &ActorId) -> crate::Result<()> {
        self.registry.set_state(id, ActorState::Stopped)?;
        if let Some(m) = self.registry.get_mailbox(id) {
            m.clear()
        }
        self.registry.unregister(id)?;
        if let Some(ref policy) = self.resource_policy {
            policy.release_actor();
        }
        Ok(())
    }

    /// Set an actor to running state.
    pub fn set_actor_running(&self, id: &ActorId) -> crate::Result<()> {
        self.registry.set_state(id, ActorState::Running)
    }

    /// Set an actor state.
    pub fn set_actor_state(&self, id: &ActorId, state: ActorState) -> crate::Result<()> {
        self.registry.set_state(id, state)
    }

    /// Send a message to an actor.
    pub async fn send(&self, target: ActorId, message: Message) -> crate::Result<()> {
        if let Some(ref policy) = self.resource_policy {
            policy.admit_message(1)?;
        }

        let mailbox = self
            .registry
            .get_mailbox(&target)
            .ok_or_else(|| Error::actor(format!("actor {:?} not found", target)))?;

        let state = self.registry.get_state(&target);
        match state {
            Some(ActorState::Stopped) | Some(ActorState::Failed) => {
                return Err(Error::actor(format!("actor {:?} is not running", target)));
            }
            Some(ActorState::Suspended) => {
                // Message queued but actor won't process until resumed
            }
            _ => {}
        }

        let priority = message.priority;

        // Clone once for mailbox, move original into task.
        // Previous implementation cloned twice (mailbox + task).
        mailbox.send(message.clone()).await?;

        let task = Task {
            actor_id: target,
            message, // moved, not cloned
            priority,
            additional_messages: Vec::new(),
        };

        if self.config.priority_scheduling && task.priority >= Priority::High {
            self.priority_queue.push(task);
        } else {
            self.global_queue.push(task);
        }

        Ok(())
    }

    /// Send a batch of messages to an actor in a single queue operation.
    ///
    /// This is more efficient than calling `send` in a loop because it performs
    /// one quota/rate-limit check and pushes a single `Task` to the work-stealing
    /// queue for the entire batch.
    pub async fn send_batch(&self, target: ActorId, messages: Vec<Message>) -> crate::Result<()> {
        if messages.is_empty() {
            return Ok(());
        }

        if let Some(ref policy) = self.resource_policy {
            policy.admit_message(messages.len())?;
        }

        let mailbox = self
            .registry
            .get_mailbox(&target)
            .ok_or_else(|| Error::actor(format!("actor {:?} not found", target)))?;

        let state = self.registry.get_state(&target);
        match state {
            Some(ActorState::Stopped) | Some(ActorState::Failed) => {
                return Err(Error::actor(format!("actor {:?} is not running", target)));
            }
            Some(ActorState::Suspended) => {}
            _ => {}
        }

        let max_priority = messages
            .iter()
            .map(|m| m.priority)
            .max()
            .unwrap_or(Priority::Normal);

        for msg in &messages {
            mailbox.send(msg.clone()).await?;
        }

        let mut messages_into_iter = messages.into_iter();
        let first = match messages_into_iter.next() {
            Some(msg) => msg,
            None => return Ok(()),
        };
        let additional: Vec<Message> = messages_into_iter.collect();

        let task = Task {
            actor_id: target,
            message: first,
            priority: max_priority,
            additional_messages: additional,
        };

        if self.config.priority_scheduling && task.priority >= Priority::High {
            self.priority_queue.push(task);
        } else {
            self.global_queue.push(task);
        }

        Ok(())
    }

    /// Try to send a message (non-blocking).
    pub fn try_send(&self, target: ActorId, message: Message) -> crate::Result<()> {
        let mailbox = self
            .registry
            .get_mailbox(&target)
            .ok_or_else(|| Error::actor(format!("actor {:?} not found", target)))?;

        let priority = message.priority;

        // Clone once for mailbox, move original into task.
        mailbox.try_send(message.clone()).map_err(|(_, e)| e)?;

        let task = Task {
            actor_id: target,
            message, // moved, not cloned
            priority,
            additional_messages: Vec::new(),
        };

        if self.config.priority_scheduling && task.priority >= Priority::High {
            self.priority_queue.push(task);
        } else {
            self.global_queue.push(task);
        }

        Ok(())
    }

    /// Get the actor registry.
    pub fn registry(&self) -> &Arc<ActorRegistry> {
        &self.registry
    }

    /// Get scheduler statistics.
    pub fn stats(&self) -> SchedulerStats {
        let mut worker_stats = Vec::new();
        let mut total_processed = 0u64;
        let mut total_stolen = 0u64;
        let mut total_batches = 0u64;

        for (id, stats) in self.worker_stats.iter().enumerate() {
            let processed = stats.processed.load(Ordering::Relaxed);
            let stolen = stats.stolen.load(Ordering::Relaxed);
            let batches = stats.batches_processed.load(Ordering::Relaxed);

            total_processed += processed;
            total_stolen += stolen;
            total_batches += batches;

            worker_stats.push(WorkerStatsInfo {
                id,
                processed,
                stolen,
                batches_processed: batches,
            });
        }

        SchedulerStats {
            running: self.running.load(Ordering::Relaxed),
            total_actors: self.total_actors.load(Ordering::Relaxed),
            active_actors: self.registry.stats().running,
            total_messages_processed: total_processed,
            total_batches_processed: total_batches,
            total_stolen,
            worker_count: self.worker_stats.len(),
            workers: worker_stats,
        }
    }

    /// Get an RPC client for making typed RPC calls to actors.
    #[cfg(feature = "serde")]
    pub fn rpc_client(self: &Arc<Self>) -> RpcClient {
        RpcClient::new(self.clone())
    }

    #[allow(clippy::too_many_arguments)]
    fn worker_loop(
        worker_id: usize,
        worker: crossbeam_deque::Worker<Task>,
        global_queue: Arc<WorkQueue>,
        priority_queue: Arc<PriorityQueue>,
        registry: Arc<ActorRegistry>,
        config: SchedulerConfig,
        running: Arc<AtomicBool>,
        stats: Arc<WorkerStats>,
        stealer_registry: StealerRegistry,
        executor: Option<&Arc<dyn ActorExecutor>>,
    ) {
        let mut stealer = WorkStealer::new(Vec::new());
        let mut last_version = 0u64;
        let mut iteration = 0u32;

        let mut consecutive_empty = 0u32;

        while running.load(Ordering::Acquire) {
            iteration = iteration.wrapping_add(1);

            // `0` would panic on `% 0`: clamp to "refresh every iteration".
            // (Pinned by `knob_stealer_refresh_interval_zero_does_not_kill_workers`.)
            if iteration % config.stealer_refresh_interval.max(1) == 0 {
                let current_version = stealer_registry.version();
                if current_version != last_version {
                    let stealers = stealer_registry.get_stealers(worker_id);
                    stealer = WorkStealer::new(stealers);
                    last_version = current_version;
                }
            }

            // Try priority queue first
            if let Some(task) = priority_queue.pop() {
                Self::process_task_safe(&registry, task, &stats, executor);
                consecutive_empty = 0;
                continue;
            }

            // Try local queue
            if let Some(task) = worker.pop() {
                Self::process_task_safe(&registry, task, &stats, executor);
                consecutive_empty = 0;
                continue;
            }

            // Try global queue
            if let Some(task) = global_queue.steal_global() {
                Self::process_task_safe(&registry, task, &stats, executor);
                consecutive_empty = 0;
                continue;
            }

            // Try stealing from other workers
            if let Some(task) = stealer.steal() {
                stats.stolen.fetch_add(1, Ordering::Relaxed);
                Self::process_task_safe(&registry, task, &stats, executor);
                consecutive_empty = 0;
                continue;
            }

            // Steal batch from other workers
            let stolen = stealer.steal_batch(&worker, config.max_steal_batch);
            if stolen > 0 {
                stats.stolen.fetch_add(stolen as u64, Ordering::Relaxed);
                continue;
            }

            // No work found, back off
            consecutive_empty += 1;
            if consecutive_empty > 100 {
                std::thread::sleep(std::time::Duration::from_micros(config.idle_sleep_us));
            } else if consecutive_empty > 10 {
                std::hint::spin_loop();
            }
        }
    }

    /// Process a task with panic protection.
    ///
    /// Wraps `process_task` in `catch_unwind` so that a panic in the executor
    /// or handler does not kill the worker thread. On panic, the actor is marked
    /// as `Failed` and its mailbox is drained to prevent further processing of
    /// messages by the panicked actor.
    fn process_task_safe(
        registry: &ActorRegistry,
        task: Task,
        stats: &WorkerStats,
        executor: Option<&Arc<dyn ActorExecutor>>,
    ) {
        let actor_id = task.actor_id;
        let batch_size = 1 + task.additional_messages.len();
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            Self::process_task(registry, task, stats, executor);
        }));

        if let Err(panic_payload) = result {
            if batch_size > 1 {
                stats.batches_processed.fetch_add(1, Ordering::Relaxed);
            }
            tracing::error!(
                actor_id = ?actor_id,
                batch_size,
                "worker panicked while processing task; marking actor as Failed and draining mailbox"
            );
            let _ = registry.set_state(&actor_id, ActorState::Failed);
            if let Some(mailbox) = registry.get_mailbox(&actor_id) {
                mailbox.clear();
            }
            if let Some(s) = panic_payload.downcast_ref::<&str>() {
                tracing::error!(panic_message = %s, "panic details");
            } else if let Some(s) = panic_payload.downcast_ref::<String>() {
                tracing::error!(panic_message = %s, "panic details");
            }
        }
    }

    /// Deterministic-simulation seam (feature `sim`).
    ///
    /// Runs one task through the *real* processing pipeline
    /// ([`Self::process_task_safe`] → panic containment → state transitions →
    /// mailbox slot release) against the real registry and mailboxes — without
    /// worker threads. The sim owns task selection and calls this exactly once
    /// per scheduling decision; this is the only place the simulation touches
    /// production execution code.
    ///
    /// Returns the number of messages the runtime counted as processed.
    #[cfg(feature = "sim")]
    pub(crate) fn sim_process_task(
        registry: &ActorRegistry,
        task: Task,
        executor: Option<&Arc<dyn ActorExecutor>>,
    ) -> u64 {
        let stats = WorkerStats::default();
        Self::process_task_safe(registry, task, &stats, executor);
        stats.processed.load(Ordering::Relaxed)
    }

    fn process_task(
        registry: &ActorRegistry,
        mut task: Task,
        stats: &WorkerStats,
        executor: Option<&Arc<dyn ActorExecutor>>,
    ) {
        if task.additional_messages.is_empty() {
            // Fast path: single message
            Self::process_single_message(registry, task.actor_id, &task.message, stats, executor);
        } else {
            // Batch path: process primary message, then additional ones
            stats.batches_processed.fetch_add(1, Ordering::Relaxed);

            Self::process_single_message(registry, task.actor_id, &task.message, stats, executor);

            // Early exit if the actor failed during the first message
            if matches!(
                registry.get_state(&task.actor_id),
                Some(ActorState::Failed) | Some(ActorState::Stopped)
            ) {
                return;
            }

            for message in task.additional_messages.drain(..) {
                Self::process_single_message(registry, task.actor_id, &message, stats, executor);

                // Stop processing remaining batch if actor is no longer viable
                if matches!(
                    registry.get_state(&task.actor_id),
                    Some(ActorState::Failed) | Some(ActorState::Stopped)
                ) {
                    break;
                }
            }
        }
    }

    fn process_single_message(
        registry: &ActorRegistry,
        actor_id: ActorId,
        message: &Message,
        stats: &WorkerStats,
        executor: Option<&Arc<dyn ActorExecutor>>,
    ) {
        let actor_state = registry.get_state(&actor_id);

        match actor_state {
            Some(ActorState::Running) | Some(ActorState::Creating) => {
                let should_count = if let Some(exec) = executor {
                    match exec.execute(&actor_id, message) {
                        ExecutionResult::Success { .. } => {
                            if matches!(message.payload, MessagePayload::Start) {
                                let _ = registry.set_state(&actor_id, ActorState::Running);
                            } else if matches!(message.payload, MessagePayload::Stop) {
                                let _ = registry.set_state(&actor_id, ActorState::Stopped);
                            }
                            true
                        }
                        ExecutionResult::FuelExhausted { .. } => {
                            let _ = registry.set_state(&actor_id, ActorState::Failed);
                            if let Some(mailbox) = registry.get_mailbox(&actor_id) {
                                mailbox.clear();
                            }
                            false
                        }
                        ExecutionResult::Failed { error } => {
                            tracing::warn!("Actor execution failed: {}", error);
                            let _ = registry.set_state(&actor_id, ActorState::Failed);
                            if let Some(mailbox) = registry.get_mailbox(&actor_id) {
                                mailbox.clear();
                            }
                            false
                        }
                        ExecutionResult::NotReady => {
                            Self::handle_state_change_for(actor_id, message, registry);
                            true
                        }
                    }
                } else {
                    Self::handle_state_change_for(actor_id, message, registry);
                    true
                };

                if should_count {
                    stats.processed.fetch_add(1, Ordering::Relaxed);
                    registry.record_processed(&actor_id);
                    // The message is now consumed: release the mailbox slot
                    // it parked in. `Mailbox::send`/`try_send` acquire one
                    // capacity permit per message and `forget()` it so the
                    // slot stays held until consumption; the worker processes
                    // the `Task` copy from the work queue, so without this
                    // pop the permit and slot leak forever. After `capacity`
                    // cumulative messages the semaphore exhausted and every
                    // further send stalled (the 0.1.0 drain-stall bug).
                    if let Some(mailbox) = registry.get_mailbox(&actor_id) {
                        mailbox.try_recv();
                    }
                }
            }
            Some(ActorState::Suspended) => {
                // Control signals must still be *processed* while the actor
                // is suspended, or the actor can never be resumed: the
                // ordinary arm (which calls `handle_state_change_for`) is
                // the only path that leaves `Suspended`, so re-queueing the
                // Resume signal would make suspension permanent. Everything
                // else stays in the mailbox, in order, behind the signal.
                if matches!(
                    message.payload,
                    MessagePayload::Signal(_) | MessagePayload::Start | MessagePayload::Stop
                ) {
                    Self::handle_state_change_for(actor_id, message, registry);
                    if let Some(mailbox) = registry.get_mailbox(&actor_id) {
                        mailbox.try_recv();
                    }
                    // A control signal can end the suspension. When it does,
                    // whatever was queued *behind* it has to be run now: the
                    // tasks for those messages were consumed and dropped while
                    // the actor was suspended (each `send` enqueues one task,
                    // and the suspended arm below re-queues only the message),
                    // so nothing else will ever wake this actor up. Without
                    // this drain the last message sent before a resume is
                    // stranded in the mailbox until an unrelated later send
                    // happens to schedule the actor again.
                    //
                    // Draining inline rather than enqueueing a task needs no
                    // access to the work queues, and this worker already owns
                    // the only task there was for this actor.
                    if matches!(
                        registry.get_state(&actor_id),
                        Some(ActorState::Running) | Some(ActorState::Creating)
                    ) {
                        while let Some(mailbox) = registry.get_mailbox(&actor_id) {
                            if mailbox.is_empty() {
                                break;
                            }
                            match mailbox.try_recv() {
                                Some(queued) => Self::process_single_message(
                                    registry, actor_id, &queued, stats, executor,
                                ),
                                None => break,
                            }
                        }
                    }
                } else if let Some(mailbox) = registry.get_mailbox(&actor_id) {
                    // Suspended: re-queue (not receive), so the message keeps
                    // its place and is not lost when the mailbox is full.
                    let _ = mailbox.try_send(message.clone());
                }
            }
            _ => {}
        }
    }

    fn handle_state_change_for(actor_id: ActorId, message: &Message, registry: &ActorRegistry) {
        if matches!(message.payload, MessagePayload::Start) {
            let _ = registry.set_state(&actor_id, ActorState::Running);
        } else if matches!(message.payload, MessagePayload::Stop) {
            let _ = registry.set_state(&actor_id, ActorState::Stopped);
        } else if let Some(MessagePayload::Signal(signal)) = Some(&message.payload) {
            match signal {
                crate::Signal::Pause => {
                    let _ = registry.set_state(&actor_id, ActorState::Suspended);
                }
                crate::Signal::Resume => {
                    let _ = registry.set_state(&actor_id, ActorState::Running);
                }
                crate::Signal::Restart => {
                    let _ = registry.set_state(&actor_id, ActorState::Creating);
                }
            }
        }
    }
}

impl Drop for ActorScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Statistics for the scheduler.
#[derive(Debug)]
pub struct SchedulerStats {
    /// Whether the scheduler is running
    pub running: bool,
    /// Total actors spawned
    pub total_actors: u64,
    /// Currently active actors
    pub active_actors: usize,
    /// Total messages processed
    pub total_messages_processed: u64,
    /// Total batch tasks processed
    pub total_batches_processed: u64,
    /// Total tasks stolen
    pub total_stolen: u64,
    /// Number of workers
    pub worker_count: usize,
    /// Per-worker statistics
    pub workers: Vec<WorkerStatsInfo>,
}

/// Statistics for a worker.
#[derive(Debug)]
pub struct WorkerStatsInfo {
    /// Worker ID
    pub id: usize,
    /// Tasks processed
    pub processed: u64,
    /// Tasks stolen from others
    pub stolen: u64,
    /// Batch tasks processed
    pub batches_processed: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::{NoopPolicy, ResourcePolicy};

    /// Test policy admitting at most `max_actors` live actors, mirroring the
    /// upstream `QuotaEnforcer` max-actors behavior.
    struct CountingPolicy {
        max_actors: usize,
        live: std::sync::atomic::AtomicUsize,
    }

    impl CountingPolicy {
        fn new(max_actors: usize) -> Self {
            Self {
                max_actors,
                live: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    impl ResourcePolicy for CountingPolicy {
        fn admit_actor(&self) -> crate::Result<()> {
            let prev = self.live.fetch_add(1, Ordering::SeqCst);
            if prev >= self.max_actors {
                self.live.fetch_sub(1, Ordering::SeqCst);
                return Err(crate::Error::ResourceExhausted(format!(
                    "actor limit exceeded ({}/{})",
                    prev, self.max_actors
                )));
            }
            Ok(())
        }

        fn release_actor(&self) {
            self.live.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn test_scheduler_creation() {
        let config = SchedulerConfig::new().workers(2);
        let scheduler = ActorScheduler::new(config);

        assert!(!scheduler.running.load(Ordering::Relaxed));
        assert_eq!(scheduler.worker_stats.len(), 2);
    }

    #[tokio::test]
    async fn test_scheduler_spawn_actor() {
        let scheduler = ActorScheduler::new(SchedulerConfig::new().workers(1));
        scheduler.start().unwrap();

        let id = scheduler.spawn().unwrap();
        assert!(scheduler.registry().get_state(&id).is_some());

        scheduler.stop();
    }

    #[tokio::test]
    async fn test_scheduler_send_message() {
        let scheduler = ActorScheduler::new(SchedulerConfig::new().workers(1));
        scheduler.start().unwrap();

        let id = scheduler.spawn().unwrap();

        scheduler.set_actor_running(&id).unwrap();

        let msg = Message {
            sender: None,
            payload: MessagePayload::Custom(vec![1, 2, 3]),
            priority: Priority::Normal,
        };

        scheduler.send(id, msg).await.unwrap();

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        scheduler.stop();
    }

    #[test]
    fn test_config_effective_workers() {
        let config = SchedulerConfig::new().workers(0);
        assert!(config.effective_workers() > 0);

        let config = SchedulerConfig::new().workers(8);
        assert_eq!(config.effective_workers(), 8);
    }

    #[test]
    fn test_stealer_registry() {
        let registry = StealerRegistry::new();
        let (worker1, stealer1) = create_local_queue();
        let (worker2, stealer2) = create_local_queue();

        registry.add_stealer(0, stealer1);
        registry.add_stealer(1, stealer2);

        let stealers_for_0 = registry.get_stealers(0);
        assert_eq!(stealers_for_0.len(), 1);

        let stealers_for_1 = registry.get_stealers(1);
        assert_eq!(stealers_for_1.len(), 1);

        drop(worker1);
        drop(worker2);
    }

    #[tokio::test]
    async fn test_scheduler_with_null_executor() {
        let executor = Arc::new(NullExecutor::new());
        let scheduler =
            ActorScheduler::with_executor(SchedulerConfig::new().workers(2), executor.clone());
        scheduler.start().unwrap();

        let id = scheduler.spawn().unwrap();
        scheduler.set_actor_running(&id).unwrap();

        let msg = Message {
            sender: None,
            payload: MessagePayload::Custom(vec![1, 2, 3]),
            priority: Priority::Normal,
        };

        scheduler.send(id, msg).await.unwrap();

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        let stats = scheduler.stats();
        assert!(stats.total_messages_processed > 0 || stats.total_stolen > 0);

        scheduler.stop();
    }

    #[tokio::test]
    async fn test_work_stealing_between_workers() {
        let scheduler = ActorScheduler::new(SchedulerConfig::new().workers(4));
        scheduler.start().unwrap();

        let mut actors = Vec::new();
        for _ in 0..10 {
            let id = scheduler.spawn().unwrap();
            scheduler.set_actor_running(&id).unwrap();
            actors.push(id);
        }

        for actor_id in &actors {
            let msg = Message {
                sender: None,
                payload: MessagePayload::Custom(vec![1, 2, 3]),
                priority: Priority::Normal,
            };
            scheduler.send(*actor_id, msg).await.unwrap();
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        let stats = scheduler.stats();
        assert!(stats.total_messages_processed >= 5);
        assert_eq!(stats.worker_count, 4);

        scheduler.stop();
    }

    #[tokio::test]
    async fn test_scheduler_resource_policy_rejects_over_limit() {
        let policy = Arc::new(CountingPolicy::new(1));
        let scheduler = ActorScheduler::with_resource_policy(
            SchedulerConfig::new().workers(1),
            Arc::new(NullExecutor::new()),
            policy,
        );

        let first = scheduler.spawn().unwrap();
        assert!(scheduler.registry().get_state(&first).is_some());

        let result = scheduler.spawn();
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("actor limit exceeded"), "got: {err_msg}");

        // Releasing the killed actor frees a slot.
        scheduler.kill(&first).unwrap();
        let second = scheduler.spawn().unwrap();
        assert!(scheduler.registry().get_state(&second).is_some());

        scheduler.stop();
    }

    #[test]
    fn test_scheduler_noop_policy_admits_all() {
        let policy = NoopPolicy;
        assert!(policy.admit_actor().is_ok());
        assert!(policy.admit_message(100).is_ok());
        policy.release_actor();
    }

    /// Regression: a suspended actor must be resumable and stoppable.
    ///
    /// The dispatch used to re-queue *every* message while an actor was
    /// `Suspended`, including the `Resume`/`Stop` signals — so the only arm
    /// that could lift the suspension never ran and `pause()` was a permanent
    /// deadlock reachable from two documented handle methods. Control signals
    /// are now processed in place; ordinary messages still queue.
    #[test]
    fn a_suspended_actor_accepts_control_signals_and_resumes() {
        let rt = crate::rt();
        rt.block_on(async {
            let scheduler =
                std::sync::Arc::new(ActorScheduler::new(SchedulerConfig::new().workers(2)));
            scheduler.start().expect("workers start");
            let handle = crate::ActorBuilder::new()
                .name("suspending")
                .spawn(&scheduler)
                .expect("actor spawns");

            macro_rules! wait {
                ($cond:expr) => {{
                    let mut ok = false;
                    for _ in 0..200 {
                        if $cond {
                            ok = true;
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                    ok
                }};
            }

            handle.start().await.expect("start accepted");
            assert!(wait!(handle.is_running()), "actor runs");

            handle.pause().await.expect("pause accepted");
            assert!(wait!(handle.is_suspended()), "actor suspends");

            // A suspended actor still queues ordinary work rather than
            // dropping it. The baseline is taken *before* the send, since the
            // drain after the resume is what has to move this number.
            let processed_before_resume = handle.processed_count();
            handle
                .send(MessagePayload::Custom(vec![7]))
                .await
                .expect("a suspended actor accepts messages");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(handle.is_suspended(), "queued work does not resume it");

            // ...and Resume is processed while suspended.
            handle.resume().await.expect("resume accepted");
            assert!(
                wait!(handle.is_running()),
                "a suspended actor must be resumable — it used to stay \
                 Suspended forever because Resume was re-queued"
            );

            // ...and the work queued while suspended is actually run. Each
            // `send` enqueues one task, and the suspended arm consumed that
            // task while re-queueing only the message, so nothing was left to
            // wake the actor: the message sat in the mailbox indefinitely and
            // was only drained by some unrelated later send. `send` had
            // returned `Ok` the whole time.
            assert!(
                wait!(handle.processed_count() > processed_before_resume),
                "the message queued during the suspension must be processed \
                 after the resume, not stranded in the mailbox"
            );

            // Stop works too, which it also did not.
            handle.stop().await.expect("stop accepted");
            assert!(wait!(handle.is_stopped()), "and stoppable");

            scheduler.stop();
        });
    }

    /// A message sent to a suspended actor is accepted, held, and then run once
    /// the actor resumes — including when the resume is the last event, with no
    /// further sends to nudge the scheduler.
    #[test]
    fn work_queued_during_suspension_runs_after_the_resume() {
        let rt = crate::rt();
        rt.block_on(async {
            let scheduler =
                std::sync::Arc::new(ActorScheduler::new(SchedulerConfig::new().workers(2)));
            scheduler.start().expect("workers start");
            let handle = crate::ActorBuilder::new()
                .name("stranded")
                .spawn(&scheduler)
                .expect("actor spawns");

            macro_rules! wait {
                ($cond:expr) => {{
                    let mut ok = false;
                    for _ in 0..200 {
                        if $cond {
                            ok = true;
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                    ok
                }};
            }

            handle.start().await.expect("start accepted");
            assert!(wait!(handle.is_running()), "actor runs");

            handle.pause().await.expect("pause accepted");
            assert!(wait!(handle.is_suspended()), "actor suspends");

            let before = handle.processed_count();
            for payload in 0..3u8 {
                handle
                    .send(MessagePayload::Custom(vec![payload]))
                    .await
                    .expect("a suspended actor accepts messages");
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(
                handle.processed_count() == before,
                "nothing runs while suspended"
            );

            handle.resume().await.expect("resume accepted");
            assert!(
                wait!(handle.processed_count() >= before + 3),
                "all three queued messages run after the resume: {} of 3",
                handle.processed_count() - before
            );

            handle.stop().await.expect("stop accepted");
            assert!(wait!(handle.is_stopped()), "stoppable");
            scheduler.stop();
        });
    }
}
