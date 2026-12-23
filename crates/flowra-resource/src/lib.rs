//! Per-allocation OS quotas. Configure before running any connector code.
//! Missing kernel capabilities are a hard error on every execution path.
use std::fmt;
use std::process::Command;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskLimit {
    pub major: u32,
    pub minor: u32,
    pub bytes_per_second: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceLimits {
    pub cpu_millis: u32,
    pub memory_mib: u64,
    pub disk: Option<DiskLimit>,
}

impl ResourceLimits {
    pub fn new(cpu_millis: u32, memory_mib: u64) -> Result<Self, ResourceError> {
        if cpu_millis == 0 || memory_mib == 0 {
            return Err(ResourceError::InvalidLimits);
        }
        Ok(Self {
            cpu_millis,
            memory_mib,
            disk: None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolationKind {
    WindowsJobObject,
    LinuxCgroupV2,
}

impl IsolationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WindowsJobObject => "windows-job-object",
            Self::LinuxCgroupV2 => "linux-cgroup-v2",
        }
    }

    /// True for quotas that enforce CPU rate (not only a CPU-time kill limit)
    /// and a hard memory ceiling.
    pub fn enforces_cpu_rate(self) -> bool {
        matches!(self, Self::WindowsJobObject | Self::LinuxCgroupV2)
    }
}

impl fmt::Display for IsolationKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResourceError {
    InvalidLimits,
    /// The OS primitive is unavailable (for example cgroup v2 is not writable
    /// and the deployment requires it).
    Unavailable,
    /// The process could not be attached to an isolation domain.
    AttachFailed,
    /// The isolation domain could not be configured with the requested limits.
    ConfigureFailed,
}

impl fmt::Display for ResourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidLimits => "invalid_resource_limits",
            Self::Unavailable => "isolation_unavailable",
            Self::AttachFailed => "isolation_attach_failed",
            Self::ConfigureFailed => "isolation_configure_failed",
        })
    }
}

impl std::error::Error for ResourceError {}

#[cfg(windows)]
mod platform {
    use super::{IsolationKind, ResourceError, ResourceLimits};
    use std::ffi::c_void;
    use std::mem::size_of;
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_CPU_RATE_CONTROL_ENABLE,
        JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP, JOB_OBJECT_LIMIT_JOB_MEMORY,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOB_OBJECT_LIMIT_PROCESS_MEMORY,
        JOBOBJECT_CPU_RATE_CONTROL_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JobObjectCpuRateControlInformation, JobObjectExtendedLimitInformation,
        QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
    };
    use windows_sys::Win32::System::Threading::{
        OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SET_QUOTA, PROCESS_TERMINATE,
    };

    pub struct Guard {
        job: HANDLE,
    }

    // HANDLE is a kernel object handle; moving it between threads is safe as
    // long as it is used only through the documented Win32 APIs below.
    unsafe impl Send for Guard {}
    unsafe impl Sync for Guard {}

    impl Guard {
        pub fn prepare(
            cmd: &mut std::process::Command,
            limits: ResourceLimits,
        ) -> Result<Self, ResourceError> {
            use std::os::windows::process::CommandExt;
            use windows_sys::Win32::System::Threading::CREATE_SUSPENDED;
            // Current Windows versions do not support the job disk rate API.
            if limits.disk.is_some() {
                return Err(ResourceError::Unavailable);
            }
            cmd.creation_flags(CREATE_SUSPENDED);
            let cpus = std::thread::available_parallelism()
                .map_err(|_| ResourceError::Unavailable)?
                .get() as u64;
            let rate = u64::from(limits.cpu_millis) * 10_000 / (cpus * 1000);
            if !(1..=10000).contains(&rate) {
                return Err(ResourceError::InvalidLimits);
            }

            let memory_bytes = limits
                .memory_mib
                .checked_mul(1024 * 1024)
                .and_then(|value| usize::try_from(value).ok())
                .ok_or(ResourceError::InvalidLimits)?;
            // SAFETY: every pointer passed to Win32 is either null or points to
            // a live, correctly sized local structure; all handles are closed
            // on every error path.
            unsafe {
                let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
                if job.is_null() {
                    return Err(ResourceError::Unavailable);
                }
                let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
                info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                    | JOB_OBJECT_LIMIT_JOB_MEMORY
                    | JOB_OBJECT_LIMIT_PROCESS_MEMORY;
                info.ProcessMemoryLimit = memory_bytes;
                info.JobMemoryLimit = memory_bytes;
                let configured = SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    &info as *const _ as *const c_void,
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                );
                if configured == 0 {
                    CloseHandle(job);
                    return Err(ResourceError::ConfigureFailed);
                }

                let mut cpu: JOBOBJECT_CPU_RATE_CONTROL_INFORMATION = std::mem::zeroed();
                cpu.ControlFlags =
                    JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP;
                cpu.Anonymous.CpuRate = rate as u32;
                let cpu_configured = SetInformationJobObject(
                    job,
                    JobObjectCpuRateControlInformation,
                    &cpu as *const _ as *const c_void,
                    size_of::<JOBOBJECT_CPU_RATE_CONTROL_INFORMATION>() as u32,
                );
                if cpu_configured == 0 {
                    CloseHandle(job);
                    return Err(ResourceError::ConfigureFailed);
                }
                Ok(Self { job })
            }
        }

        pub fn activate(&self, pid: u32) -> Result<(), ResourceError> {
            use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
            use windows_sys::Win32::System::Diagnostics::ToolHelp::*;
            use windows_sys::Win32::System::Threading::{
                OpenThread, ResumeThread, THREAD_SUSPEND_RESUME,
            };
            // SAFETY: the child is still suspended. Only resume its initial
            // thread once the kill-on-close job owns the entire process.
            unsafe {
                let process = OpenProcess(
                    PROCESS_SET_QUOTA | PROCESS_TERMINATE | PROCESS_QUERY_LIMITED_INFORMATION,
                    0,
                    pid,
                );
                if process.is_null() {
                    return Err(ResourceError::AttachFailed);
                }
                let attached = AssignProcessToJobObject(self.job, process);
                CloseHandle(process);
                if attached == 0 {
                    return Err(ResourceError::AttachFailed);
                }
                let snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
                if snapshot == INVALID_HANDLE_VALUE {
                    return Err(ResourceError::AttachFailed);
                }
                let mut entry = THREADENTRY32 {
                    dwSize: size_of::<THREADENTRY32>() as u32,
                    ..Default::default()
                };
                let mut ok = Thread32First(snapshot, &mut entry);
                let mut resumed = false;
                while ok != 0 {
                    if entry.th32OwnerProcessID == pid {
                        let thread = OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID);
                        if !thread.is_null() {
                            resumed = ResumeThread(thread) == 1;
                            CloseHandle(thread);
                        }
                        break;
                    }
                    ok = Thread32Next(snapshot, &mut entry);
                }
                CloseHandle(snapshot);
                if !resumed {
                    return Err(ResourceError::AttachFailed);
                }
                Ok(())
            }
        }

        pub fn cpu_micros(&self) -> Option<u64> {
            use windows_sys::Win32::System::JobObjects::{
                JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
            };
            let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
            // SAFETY: initialized output buffer and live owned job handle.
            let ok = unsafe {
                QueryInformationJobObject(
                    self.job,
                    JobObjectBasicAccountingInformation,
                    (&mut info as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                    size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                    std::ptr::null_mut(),
                )
            };
            (ok != 0).then_some((info.TotalUserTime + info.TotalKernelTime) as u64 / 10)
        }

        pub fn kind(&self) -> IsolationKind {
            IsolationKind::WindowsJobObject
        }

        pub fn terminate(&self) {
            // SAFETY: `job` is a live handle owned by this guard.
            unsafe {
                let _ = TerminateJobObject(self.job, 1);
            }
        }

        pub fn peak_memory_bytes(&self) -> Option<u64> {
            // SAFETY: the output struct is initialized to zero and has the
            // exact type required for JobObjectExtendedLimitInformation.
            unsafe {
                let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
                let ok = QueryInformationJobObject(
                    self.job,
                    JobObjectExtendedLimitInformation,
                    &mut info as *mut _ as *mut c_void,
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                    std::ptr::null_mut(),
                );
                (ok != 0).then_some(info.PeakJobMemoryUsed as u64)
            }
        }
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            self.terminate();
            // SAFETY: `job` is owned by this guard and is closed exactly once.
            unsafe {
                CloseHandle(self.job);
            }
        }
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use super::{IsolationKind, ResourceError, ResourceLimits};
    use std::ffi::c_void;
    use std::fs;
    use std::os::unix::ffi::OsStrExt;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    const DEFAULT_CGROUP_ROOT: &str = "/sys/fs/cgroup";

    pub struct Guard {
        dir: PathBuf,
        reaper: libc::pid_t,
        reaper_pipe: libc::c_int,
    }

    impl Guard {
        pub fn prepare(
            cmd: &mut std::process::Command,
            limits: ResourceLimits,
        ) -> Result<Self, ResourceError> {
            use std::os::fd::AsRawFd;
            use std::os::unix::process::CommandExt;
            let bytes = limits
                .memory_mib
                .checked_mul(1024 * 1024)
                .ok_or(ResourceError::InvalidLimits)?;
            let root = std::env::var_os("FLOWRA_CGROUP_ROOT")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(DEFAULT_CGROUP_ROOT));
            let directory = fs::File::open(&root).map_err(|_| ResourceError::Unavailable)?;
            // SAFETY: fstatfs fills the provided structure on success.
            let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
            if unsafe { libc::fstatfs(directory.as_raw_fd(), stat.as_mut_ptr()) } != 0
                || unsafe { stat.assume_init() }.f_type != libc::CGROUP2_SUPER_MAGIC
            {
                return Err(ResourceError::Unavailable);
            }
            let period = 100_000_u64;
            let quota = u64::from(limits.cpu_millis) * period / 1000;
            if quota < 1000 {
                return Err(ResourceError::InvalidLimits);
            }
            let dir = root.join(format!(
                "flowra-{}-{:016x}",
                std::process::id(),
                getrandom_u64()
            ));
            fs::create_dir(&dir).map_err(|_| ResourceError::Unavailable)?;
            let mut guard = Self {
                dir,
                reaper: -1,
                reaper_pipe: -1,
            };
            let set = |file: &str, val: String| {
                fs::write(guard.dir.join(file), val).map_err(|_| ResourceError::ConfigureFailed)
            };
            set("cpu.max", format!("{quota} {period}"))?;
            set("memory.max", bytes.to_string())?;
            set("memory.swap.max", "0".into())?;
            set("memory.oom.group", "1".into())?;
            if let Some(io) = limits.disk {
                let rate = io.bytes_per_second;
                set(
                    "io.max",
                    format!("{}:{} rbps={rate} wbps={rate}", io.major, io.minor),
                )?;
            }
            if !guard.dir.join("cgroup.kill").exists() {
                return Err(ResourceError::Unavailable);
            }
            let procs = fs::OpenOptions::new()
                .write(true)
                .open(guard.dir.join("cgroup.procs"))
                .map_err(|_| ResourceError::AttachFailed)?;
            let parent = std::process::id();
            // SAFETY: only async-signal-safe syscalls between fork and exec.
            // Writing 0 moves this child, never the parent Worker.
            unsafe {
                cmd.pre_exec(move || {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0
                        || libc::getppid() as u32 != parent
                        || libc::write(procs.as_raw_fd(), b"0".as_ptr().cast(), 1) != 1
                    {
                        return Err(std::io::ErrorKind::PermissionDenied.into());
                    }
                    Ok(())
                });
            }
            guard.start_reaper()?;
            Ok(guard)
        }

        /// A Worker crash must not leave connector descendants running.
        /// Linux has no close-on-owner cgroup option, so a minimal detached
        /// reaper waits for the Worker's pipe EOF, kills the whole group and
        /// removes its directory. The child after fork calls only
        /// async-signal-safe libc functions. Its write end is close-on-exec,
        /// so the plugin itself cannot keep the reaper alive.
        fn start_reaper(&mut self) -> Result<(), ResourceError> {
            use std::ffi::CString;
            let kill = CString::new(self.dir.join("cgroup.kill").as_os_str().as_bytes())
                .map_err(|_| ResourceError::ConfigureFailed)?;
            let directory = CString::new(self.dir.as_os_str().as_bytes())
                .map_err(|_| ResourceError::ConfigureFailed)?;
            let mut pipe = [-1 as libc::c_int; 2];
            // SAFETY: `pipe` is a valid two-element array; O_CLOEXEC prevents
            // the plugin process from inheriting the liveness channel.
            if unsafe { libc::pipe2(pipe.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
                return Err(ResourceError::Unavailable);
            }
            // SAFETY: only async-signal-safe operations occur between fork
            // and `_exit` in the child. All paths are prepared in advance.
            let pid = unsafe { libc::fork() };
            if pid < 0 {
                // SAFETY: both descriptors belong to this function.
                unsafe {
                    libc::close(pipe[0]);
                    libc::close(pipe[1]);
                }
                return Err(ResourceError::Unavailable);
            }
            if pid == 0 {
                // SAFETY: see the comment above `fork`; no Rust allocation,
                // locking or unwinding is used in this child.
                unsafe {
                    libc::close(pipe[1]);
                    if pipe[0] != 0 {
                        if libc::dup2(pipe[0], 0) < 0 {
                            libc::_exit(1);
                        }
                        libc::close(pipe[0]);
                    }
                    // The reaper must not hold copies of the Worker's
                    // sockets or other descriptors. close_range covers old
                    // and new high-numbered descriptors on modern kernels.
                    let closed = libc::syscall(libc::SYS_close_range, 3_u32, u32::MAX, 0_u32);
                    if closed != 0 {
                        for fd in 3..1024 {
                            libc::close(fd);
                        }
                    }
                    let mut byte = 0_u8;
                    loop {
                        let read = libc::read(0, (&mut byte as *mut u8).cast(), 1);
                        if read < 0 && *libc::__errno_location() == libc::EINTR {
                            continue;
                        }
                        break;
                    }
                    libc::close(0);
                    let fd = libc::open(kill.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC);
                    if fd >= 0 {
                        let _ = libc::write(fd, b"1".as_ptr().cast(), 1);
                        libc::close(fd);
                    }
                    let pause = libc::timespec {
                        tv_sec: 0,
                        tv_nsec: 2_000_000,
                    };
                    for _ in 0..500 {
                        if libc::rmdir(directory.as_ptr()) == 0 {
                            break;
                        }
                        let error = *libc::__errno_location();
                        if error == libc::ENOENT || error == libc::ENOTDIR {
                            break;
                        }
                        libc::nanosleep(&pause, std::ptr::null_mut());
                    }
                    libc::_exit(0);
                }
            }
            // SAFETY: the parent owns the write end and closes the read end.
            unsafe {
                libc::close(pipe[0]);
            }
            self.reaper = pid;
            self.reaper_pipe = pipe[1];
            Ok(())
        }

        pub fn activate(&self, _pid: u32) -> Result<(), ResourceError> {
            Ok(())
        }
        pub fn kind(&self) -> IsolationKind {
            IsolationKind::LinuxCgroupV2
        }
        pub fn terminate(&self) {
            let _ = fs::write(self.dir.join("cgroup.kill"), "1");
        }
        pub fn peak_memory_bytes(&self) -> Option<u64> {
            fs::read_to_string(self.dir.join("memory.peak"))
                .ok()?
                .trim()
                .parse()
                .ok()
        }
        pub fn cpu_micros(&self) -> Option<u64> {
            fs::read_to_string(self.dir.join("cpu.stat"))
                .ok()?
                .lines()
                .find_map(|line| line.strip_prefix("usage_usec ")?.parse().ok())
        }
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            self.terminate();
            if self.reaper_pipe >= 0 {
                // Closing the liveness channel wakes the reaper; the child
                // itself still reaps the group if this Worker dies abruptly.
                // SAFETY: the descriptor is owned by this guard.
                unsafe {
                    libc::close(self.reaper_pipe);
                }
                self.reaper_pipe = -1;
            }
            for _ in 0..50 {
                if fs::remove_dir(&self.dir).is_ok() {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            if self.reaper > 0 {
                loop {
                    // SAFETY: waitpid targets the reaper child created in
                    // `start_reaper`; a null status pointer is permitted.
                    let result = unsafe { libc::waitpid(self.reaper, std::ptr::null_mut(), 0) };
                    if result < 0
                        && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
                    {
                        continue;
                    }
                    break;
                }
                self.reaper = -1;
            }
        }
    }

    fn getrandom_u64() -> u64 {
        let mut bytes = [0_u8; 8];
        // SAFETY: `bytes` is a valid writable buffer for the duration of the
        // syscall; the return value is checked for the full length.
        let filled = unsafe { libc::getrandom(bytes.as_mut_ptr() as *mut c_void, bytes.len(), 0) };
        if filled == bytes.len() as isize {
            u64::from_le_bytes(bytes)
        } else {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_nanos() as u64)
                .unwrap_or(1)
        }
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
mod platform {
    use super::{IsolationKind, ResourceError, ResourceLimits};

    pub struct Guard;

    impl Guard {
        pub fn prepare(
            _cmd: &mut std::process::Command,
            _limits: ResourceLimits,
        ) -> Result<Self, ResourceError> {
            Err(ResourceError::Unavailable)
        }
        pub fn kind(&self) -> IsolationKind {
            unreachable!()
        }
        pub fn activate(&self, _pid: u32) -> Result<(), ResourceError> {
            Err(ResourceError::Unavailable)
        }
        pub fn cpu_micros(&self) -> Option<u64> {
            None
        }
        pub fn terminate(&self) {}
        pub fn peak_memory_bytes(&self) -> Option<u64> {
            None
        }
    }
}

pub struct ResourceGuard {
    inner: platform::Guard,
}

impl ResourceGuard {
    pub fn activate(&self, pid: u32) -> Result<(), ResourceError> {
        self.inner.activate(pid)
    }
    pub fn cpu_micros(&self) -> Option<u64> {
        self.inner.cpu_micros()
    }
    pub fn prepare(cmd: &mut Command, limits: ResourceLimits) -> Result<Self, ResourceError> {
        if limits.cpu_millis == 0
            || limits.memory_mib == 0
            || limits.disk.is_some_and(|d| d.bytes_per_second == 0)
        {
            return Err(ResourceError::InvalidLimits);
        }

        Ok(Self {
            inner: platform::Guard::prepare(cmd, limits)?,
        })
    }

    pub fn kind(&self) -> IsolationKind {
        self.inner.kind()
    }

    pub fn terminate(&self) {
        self.inner.terminate();
    }

    pub fn peak_memory_bytes(&self) -> Option<u64> {
        self.inner.peak_memory_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_zero_limits_and_reports_kind_strings() {
        assert_eq!(
            ResourceLimits::new(0, 64),
            Err(ResourceError::InvalidLimits)
        );
        assert_eq!(
            ResourceLimits::new(100, 0),
            Err(ResourceError::InvalidLimits)
        );
        assert_eq!(
            IsolationKind::WindowsJobObject.as_str(),
            "windows-job-object"
        );
        assert_eq!(IsolationKind::LinuxCgroupV2.as_str(), "linux-cgroup-v2");
        assert!(IsolationKind::LinuxCgroupV2.enforces_cpu_rate());
    }
}
