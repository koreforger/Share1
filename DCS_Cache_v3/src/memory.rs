use serde_json::{Value, json};
#[cfg(windows)]
pub fn sample() -> Value {
    use windows_sys::Win32::System::{
        ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS_EX},
        SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX},
        Threading::GetCurrentProcess,
    };
    // SAFETY: Win32 receives initialized structures with their exact documented sizes.
    unsafe {
        let mut process: PROCESS_MEMORY_COUNTERS_EX = std::mem::zeroed();
        process.cb = std::mem::size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32;
        let ok = GetProcessMemoryInfo(
            GetCurrentProcess(),
            &mut process as *mut _ as *mut _,
            process.cb,
        ) != 0;
        let mut host: MEMORYSTATUSEX = std::mem::zeroed();
        host.dwLength = std::mem::size_of::<MEMORYSTATUSEX>() as u32;
        let host_ok = GlobalMemoryStatusEx(&mut host) != 0;
        json!({"working_set_bytes":if ok{Some(process.WorkingSetSize)}else{None},"private_commit_bytes":if ok{Some(process.PrivateUsage)}else{None},"peak_working_set_bytes":if ok{Some(process.PeakWorkingSetSize)}else{None},"host_total_bytes":if host_ok{Some(host.ullTotalPhys)}else{None},"host_available_bytes":if host_ok{Some(host.ullAvailPhys)}else{None}})
    }
}
#[cfg(not(windows))]
pub fn sample() -> Value {
    let text = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let get = |name: &str| {
        text.lines()
            .find(|l| l.starts_with(name))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|n| n.parse::<u64>().ok())
            .map(|n| n * 1024)
    };
    json!({"working_set_bytes":get("VmRSS:"),"private_resident_bytes":get("RssAnon:"),"virtual_bytes":get("VmSize:")})
}
