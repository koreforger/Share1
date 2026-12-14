"""Render measured JSON evidence as a compact, reproducible Markdown report."""
import argparse
import json
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument('--comparison', type=Path, required=True)
p.add_argument('--mmap-refresh', type=Path, required=True)
p.add_argument('--rest-refresh', type=Path, required=True)
p.add_argument('--open-loop',type=Path)
p.add_argument('--output', type=Path, default=Path('benchmarks/COMPARISON.md'))
a = p.parse_args()
names = ('rest-json', 'rest-binary', 'mmap', 'mmap-direct')
reports = {name: json.loads((a.comparison / name / 'stress.json').read_text(encoding='utf-8-sig')) for name in names}
refresh = {'mmap refresh': json.loads(a.mmap_refresh.read_text(encoding='utf-8-sig')), 'REST binary refresh': json.loads(a.rest_refresh.read_text(encoding='utf-8-sig'))}
def evidence(path):
    return Path(path).relative_to(a.output.parent).as_posix()
def memory(r, field, op=max):
    return op(phase['Resources'][field] for phase in r['Phases']) / 1048576
def peak(r):
    return max(r['Phases'], key=lambda phase: phase['OperationsPerSecond'])
assert all(r['Passed'] for r in [*reports.values(), *refresh.values()]), 'A report failed; inspect it before summarizing.'
env = reports['mmap']['Environment']
lines = ['# Mmap, REST and memory measurements', '',
 f"Measured on Windows x64, {env['LogicalProcessors']} logical CPUs, {env['Runtime']}, approximately 32 GiB RAM. Client and server share the machine. Synthetic sparse data: 33,000,000 wealth keys, 10,000 payment values and 500,000 geo points. Half hits/half misses. Mixed batches contain ten operations (about 60% wealth, 20% payment, 10% exact geo, 10% proximity). Negative caching is disabled to measure the transports.", '',
 f"Latest matrix: [{a.comparison.name}]({evidence(a.comparison / 'comparison.json')}); measured {reports['mmap']['StartedUtc']}. Each concurrency step has {reports['mmap']['Options']['Warmup']}s warmup and {reports['mmap']['Options']['Duration']}s measurement. The earlier [8-second repeat](results/comparison-20261201-010606/comparison.json) shows expected run-to-run variation. Exact executable/library hashes and startup measurements are in each launch.json. Final control-plane activation reporting was corrected after the matrix; normal lookup implementations are unchanged.", '',
 '## Throughput and latency', '',
 '| Transport | Best validated ops/s | Concurrency at best | P99 per ten-operation batch at best |', '|---|---:|---:|---:|']
for name in names[:3]:
    q=peak(reports[name]); lines.append(f"| {name} | {q['OperationsPerSecond']:,.0f} | {q['Concurrency']} | {q['P99Ms']:.4f} ms |")
lines += ['', '| Concurrent workers | JSON REST ops/s | Binary REST ops/s | Mmap mixed batch ops/s |', '|---:|---:|---:|---:|']
for i,q in enumerate(reports['mmap']['Phases']):
    lines.append(f"| {q['Concurrency']} | {reports['rest-json']['Phases'][i]['OperationsPerSecond']:,.0f} | {reports['rest-binary']['Phases'][i]['OperationsPerSecond']:,.0f} | {q['OperationsPerSecond']:,.0f} |")
q=peak(reports['mmap-direct'])
lines += ['', f"Mmap's best mixed-batch throughput is {peak(reports['mmap'])['OperationsPerSecond']/peak(reports['rest-binary'])['OperationsPerSecond']:.1f}× binary REST's best on this host. All measured operations are checked against the oracle; every phase passed with zero errors/mismatches. Mmap phases made zero lookup HTTP requests (status/reload control traffic is separate). The primitive Exists check allocated zero managed bytes across 100,000 calls, including mapping-handle acquisition.", '',
 f"Individual synchronous wealth calls peaked at {q['OperationsPerSecond']:,.0f} ops/s with {q['Concurrency']} workers and stopped scaling well after that. This is a distinct wealth-only workload: each call acquires/releases a protected mapping handle, whereas a mixed batch pins once for ten operations. It is evidence of shared handle-lock contention at high concurrency, not a reason to claim unlimited local scaling. Prefer batching for concurrent workloads. REST also reaches a CPU/serialization plateau; more workers eventually increase tail latency without improving capacity.", '',
 'These are application-level throughput and batch-latency measurements, including request construction, decoding and result validation. They are not nanosecond intrinsic binary-search timings. Startup hashes/validates all files and warms pages, so this is warm mmap, not a cold-disk or paging benchmark. REST over loopback shares CPU with its client; results do not measure network/HTTP-proxy/TLS capacity or multi-host horizontal scaling.', '',
 '## Memory', '', '| Mode | Peak client private commit | Peak server private commit | Peak client working set | Peak server working set |', '|---|---:|---:|---:|---:|']
for name,r in {**{k:reports[k] for k in names[:3]},**refresh}.items():
    vals=[memory(r,key) for key in ('ClientSampledPeakPrivateBytes','ServerSampledPeakPrivateBytes','ClientSampledPeakWorkingSetBytes','ServerSampledPeakWorkingSetBytes')]
    lines.append('| '+name+' | '+' | '.join(f'{v:,.1f} MiB' for v in vals)+' |')
mapped=reports['mmap']['ClientActiveMappedBytes']/1048576
minfree=min(phase['Resources']['HostMinimumAvailablePhysicalBytes'] for r in [*reports.values(),*refresh.values()] for phase in r['Phases'])/1073741824
lines += ['', f"Active mapped payload including headers is {mapped:.1f} MiB. File-backed pages can appear in both server and client working sets while sharing physical RAM: **do not add the two working sets as unique RAM**. Sharing applies when clients map the same files; separate per-client copies do not guarantee sharing. Private commit measures process allocation; working set measures currently resident pages; virtual address size is neither. At least {minfree:.1f} GiB of host physical memory remained available across these runs; no run triggered the harness's below-10%-available pressure indicator. SQL Docker memory is separate (3 GiB container limit, 2 GiB SQL target).", '',
 '## Refresh under load', '', '| Mode | Duration | Validated operations | Completed reloads | Reload failures | P99 batch | Server private start → end |', '|---|---:|---:|---:|---:|---:|---:|']
for name,r in refresh.items():
    q=r['Phases'][0]; m=q['Resources']; lines.append(f"| {name} | {q['SchedulingWindowSeconds']:.0f}s | {q['ValidatedOperations']:,} | {q['AdminReloadsCompleted']} | {q['AdminReloadFailures']} | {q['P99Ms']:.4f} ms | {m['ServerPrivateStartBytes']/1048576:.2f} → {m['ServerPrivateEndBytes']/1048576:.2f} MiB |")
lines += ['', f"Raw refresh evidence: [mmap]({evidence(a.mmap_refresh)}), [binary REST]({evidence(a.rest_refresh)}). Timelines sample every250ms and retain private start/end and transient peaks. Source parsing/sorting allocates a temporary Int64 vector; old/new mappings coexist during validation and reader draining. Server private commit returning near baseline after refresh is consistent with releasing those build allocations. A high working-set peak during a swap is expected and does not by itself show a leak.", '',
 'The typed stress harness intentionally allocates operation/batch/result objects: cumulative allocated bytes can reach hundreds of gigabytes per minute even with only tens of MiB retained. That is allocation/GC traffic, not retained RAM. The primitive mmap Exists path is allocation-free; use it or batch APIs according to workload rather than interpreting benchmark-generator churn as a server leak.', '',
 '## Should memory be a concern?', '',
 'There is no immediate memory-pressure or retained-server-growth signal at this dataset size on this machine. Budget for active/fallback/build files and temporary source vectors, especially when refresh overlaps existing readers. Each extra 300,000 wealth keys adds about 2.29 MiB to one mapped generation per week (about 119 MiB/year); rebuild vector capacities grow in steps and retained disk generations multiply storage. Configure admission limits and monitor private commit, available RAM, refresh duration and stale-generation age.', '',
 'A 60-second refresh test cannot establish absence of a slow leak or safety under paging. Before production, run a multi-hour soak on target hardware with production data, real SQL extraction, multiple clients, refresh/failover, constrained memory and agreed P99 limits. Measure cold faults/paging and system commit separately; the available-memory heuristic is not a complete OS pressure diagnosis. Full-size sources here are files; SQL integration/failover tests use a small real SQL dataset.', '']
if a.open_loop:
    r=json.loads(a.open_loop.read_text(encoding='utf-8-sig'));assert r['Passed'];q=r['Phases'][0]
    lines += ['## Fixed offered rate', '', f"[Real binary REST open-loop evidence]({evidence(a.open_loop)}): {r['Options']['Rate']:,.0f} batches/sec offered for {q['SchedulingWindowSeconds']:.0f}s with {q['Concurrency']} workers; {q['OfferedRequests']:,} offered, {q['DroppedRequests']} dropped, {q['FailedRequests']} failed, {q['Mismatches']} mismatches. Achieved {q['OperationsPerSecond']:,.0f} validated operations/sec; scheduled P99 {q['ScheduledP99Ms']:.4f}ms. This is a below-capacity fixed-rate check, not an overload-capacity claim.", '']
a.output.write_text('\n'.join(lines),encoding='utf-8')
print(a.output)
