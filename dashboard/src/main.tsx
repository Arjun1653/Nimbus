import { useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import './style.css';

type Container = { id: string; workload_id: string; state: string };
type Sample = { at: string; cpu_percent: number; memory_bytes: number; memory_total: number; containers: Container[] };
type Node = { reachable: boolean; sample?: Sample; log_error?: string };
type Assignment = { slot: number; node_id?: string; container_id?: string; status: string };
type Workload = { spec: { workload_id: string; image: string; replica_count: number; desired_state: string }; assignments: Assignment[] | null };
type Snapshot = {
  observed_at?: string;
  cluster?: { leader_id: string; term: number; members: string[]; workloads: Workload[] };
  cluster_reachable: boolean;
  nodes: Record<string, Node>;
  events: { at: string; message: string }[];
};
type Point = { timestamp: string; value: number };
type Log = { timestamp: string; stream: string; line: string; line_truncated?: boolean };
type Results<T> = { items: T[]; truncated: boolean };
type Incident = {
  incident_id: string; timestamp: string; phase: string; action_taken: string;
  outcome: string; model?: string; model_note?: string; diagnosis?: string; proposal?: string;
  signal: { symptom: string };
  events: { at: string; message: string }[];
};

const clock = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' });
const showTime = (value: string) => clock.format(new Date(value));
const memory = (bytes: number) => bytes >= 1024 ** 3 ? (bytes / 1024 ** 3).toFixed(1) + ' GiB' : Math.round(bytes / 1024 ** 2) + ' MiB';
const pollMs = 3000;
const maxAgeMs = 30_000;

function fresh(at?: string) {
  if (!at) return false;
  const age = Date.now() - Date.parse(at);
  return age >= -5000 && age <= maxAgeMs;
}

function request(path: string, signal: AbortSignal) {
  return fetch('/v1/' + path, {
    signal: AbortSignal.any([signal, AbortSignal.timeout(12_000)]), cache: 'no-store',
  });
}

async function load<T>(path: string, signal: AbortSignal): Promise<T> {
  const response = await request(path, signal);
  if (!response.ok) throw new Error('HTTP ' + response.status);
  return await response.json() as T;
}

function useOverview() {
  const [snapshot, setSnapshot] = useState<Snapshot>();
  const [error, setError] = useState('');
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function refresh() {
      try {
        const value = await load<Snapshot>('overview', controller.signal);
        setSnapshot(value);
        setError(value.observed_at && !fresh(value.observed_at) ? 'The collector snapshot is stale. Waiting for fresh observations…' : '');
      } catch {
        if (!controller.signal.aborted) setError('The collector could not be reached. Retrying…');
      }
      if (!controller.signal.aborted) timer = setTimeout(refresh, pollMs);
    }
    void refresh();
    return () => { controller.abort(); clearTimeout(timer); };
  }, []);
  return { snapshot, error };
}

function App() {
  const { snapshot, error } = useOverview();
  const [nodeChoice, setNodeChoice] = useState('');
  const [workloadChoice, setWorkloadChoice] = useState('');
  const [replicaChoice, setReplicaChoice] = useState('');
  const [minutes, setMinutes] = useState(15);
  const [series, setSeries] = useState<{ key: string; cpu: Point[]; memory: Point[]; logs: Log[]; truncated: boolean; metricsTruncated: boolean; error?: string }>();
  const nodeIDs = Object.keys(snapshot?.nodes ?? {}).sort();
  const workloads = snapshot?.cluster?.workloads ?? [];
  const workload = workloads.find((item) => item.spec.workload_id === workloadChoice);
  const replicas = workload?.assignments?.filter((slot) => slot.container_id && slot.node_id) ?? [];
  const selected = replicas.find((slot) => String(slot.slot) === replicaChoice);
  const node = workload ? selected?.node_id ?? '' : nodeIDs.includes(nodeChoice) ? nodeChoice : nodeIDs[0] ?? '';
  const container = workload ? selected?.container_id ?? '' : '';
  const workloadID = workload && !container ? workload.spec.workload_id : '';
  const selectedKey = [node, container, workloadID, minutes].join('/');
  const visible = series?.key === selectedKey ? series : undefined;

  useEffect(() => {
    if (!node && !workloadID) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const tick = async () => {
      const end = new Date();
      const start = new Date(end.getTime() - minutes * 60 * 1000);
      const range = { start: start.toISOString(), end: end.toISOString() };
      const metric = (name: string) => new URLSearchParams({ ...range, node, metric: name, container, workload: workloadID, limit: '5000' });
      const results = await Promise.allSettled([
        load<Results<Point>>('metrics?' + metric('cpu_percent'), controller.signal),
        load<Results<Point>>('metrics?' + metric('memory_bytes'), controller.signal),
        container
          ? load<Results<Log>>('logs?' + new URLSearchParams({ ...range, container, limit: '100' }), controller.signal)
          : Promise.resolve({ items: [], truncated: false } as Results<Log>),
      ]);
      if (controller.signal.aborted) return;
      const [cpu, memory, logs] = results;
      setSeries({
        key: selectedKey,
        cpu: cpu.status === 'fulfilled' ? cpu.value.items : [],
        memory: memory.status === 'fulfilled' ? memory.value.items : [],
        logs: logs.status === 'fulfilled' ? logs.value.items : [],
        truncated: logs.status === 'fulfilled' && logs.value.truncated,
        metricsTruncated: [cpu, memory].some((result) => result.status === 'fulfilled' && result.value.truncated),
        error: results.some((value) => value.status === 'rejected') ? 'Some telemetry queries failed. Retrying…' : undefined,
      });
      timer = setTimeout(() => { void tick(); }, pollMs);
    };
    void tick();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [node, container, workloadID, minutes, selectedKey]);

  const onlineNow = (entry?: Node) => !error && entry?.reachable && fresh(entry.sample?.at);
  const clusterLive = !error && snapshot?.cluster_reachable;
  const online = nodeIDs.filter((id) => onlineNow(snapshot?.nodes[id])).length;
  const confirmed = (item: Workload, slot: Assignment) => {
    const entry = slot.node_id && snapshot?.nodes[slot.node_id];
    return clusterLive && entry && onlineNow(entry) && slot.status === 'running' &&
      item.spec.desired_state === 'running' && slot.slot < item.spec.replica_count &&
      entry.sample?.containers.some((c) => c.id === slot.container_id && c.workload_id === item.spec.workload_id && c.state === 'running');
  };
  const countRunning = (item: Workload) => (item.assignments ?? []).filter((slot) => confirmed(item, slot)).length;
  const running = workloads.reduce((count, item) => count + countRunning(item), 0);
  const desired = workloads.reduce((count, item) => count + (item.spec.desired_state === 'running' ? item.spec.replica_count : 0), 0);

  return <main>
    <header className="masthead">
      <a href="/" className="brand"><span className="brand-mark" aria-hidden="true">n</span> Nimbus</a>
      <span className={'pill ' + (!error && snapshot?.cluster_reachable ? 'ok' : 'bad')}>
        {!error && snapshot?.cluster_reachable ? 'Live' : snapshot ? 'Collector or control plane unavailable' : 'Connecting'}
      </span>
    </header>
    <div className="intro">
      <h1>Cluster overview</h1>
      <p>Node health, workloads, and resource usage.</p>
    </div>
    {error && <p className="notice" role="status">{error}</p>}
    <section className="tiles" aria-label="Cluster summary">
      <Tile label="Raft leader" value={clusterLive ? snapshot?.cluster?.leader_id ?? '—' : '—'} detail={clusterLive && snapshot?.cluster ? 'Term ' + snapshot.cluster.term + ' · ' + snapshot.cluster.members.length + ' members' : 'Waiting for control plane'} />
      <Tile label="Nodes online" value={!error && nodeIDs.length ? online + ' / ' + nodeIDs.length : '—'} detail={error ? 'Waiting for telemetry' : online !== nodeIDs.length ? (nodeIDs.length - online) + ' unreachable or stale' : 'Telemetry agents'} />
      <Tile label="Replicas running" value={clusterLive && snapshot?.cluster ? running + ' / ' + desired : '—'} detail={workloads.length + (workloads.length === 1 ? ' workload' : ' workloads')} />
    </section>
    <section className="panel">
      <div className="section-head"><h2>Nodes</h2></div>
      <div className="table-wrap"><table>
        <thead><tr><th>Node</th><th>Health</th><th>CPU</th><th>Memory</th><th>Containers</th><th>Last sample</th></tr></thead>
        <tbody>{nodeIDs.map((id) => {
          const entry = snapshot!.nodes[id];
          const sample = entry.sample;
          const live = onlineNow(entry);
          return <tr key={id}>
            <td><button className="text-button" onClick={() => { setWorkloadChoice(''); setNodeChoice(id); }}>{id}</button></td>
            <td><span className={'pill ' + (live ? 'ok' : 'bad')}>{live ? 'Online' : error || entry.reachable ? 'Stale' : 'Unreachable'}</span></td>
            <td>{live && sample ? sample.cpu_percent.toFixed(1) + '%' : '—'}</td>
            <td>{live && sample ? memory(sample.memory_bytes) : '—'}</td>
            <td>{live && sample ? sample.containers.filter((item) => item.state === 'running').length : '—'}</td>
            <td className="muted">{sample ? showTime(sample.at) : '—'}</td>
          </tr>;
        })}</tbody>
      </table></div>
      {nodeIDs.length === 0 && <p className="empty">Waiting for the first node samples.</p>}
    </section>
    <section className="panel">
      <div className="section-head"><h2>Workloads</h2></div>
      <div className="table-wrap"><table>
        <thead><tr><th>Workload</th><th>Image</th><th>Running / desired</th><th>Placements</th></tr></thead>
        <tbody>{workloads.map((item) => {
          const placements = item.assignments ?? [];
          return <tr key={item.spec.workload_id}>
            <td><button className="text-button" onClick={() => { setWorkloadChoice(item.spec.workload_id); setReplicaChoice(''); }}>{item.spec.workload_id}</button></td>
            <td className="muted">{item.spec.image}</td>
            <td>{clusterLive ? countRunning(item) + ' / ' + (item.spec.desired_state === 'running' ? item.spec.replica_count : 0) : '—'}</td>
            <td><div className="placements">{placements.map((slot) => <span className={'mini ' + (confirmed(item, slot) ? '' : 'muted')} title={'Replica ' + (slot.slot + 1) + ': ' + (slot.status === 'running' && !confirmed(item, slot) ? 'unconfirmed' : slot.status)} key={slot.slot}>
              {slot.node_id || 'Pending'}
            </span>)}</div></td>
          </tr>;
        })}</tbody>
      </table></div>
      {workloads.length === 0 && <p className="empty">No workloads reported.</p>}
    </section>
    <section className="panel">
      <div className="section-head stacked">
        <h2>Resource usage</h2>
        <div className="filters">
          <label>Scope<select value={workloadChoice} onChange={(e) => { setWorkloadChoice(e.target.value); setReplicaChoice(''); }}><option value="">Node</option>{workloads.map((item) => <option key={item.spec.workload_id}>{item.spec.workload_id}</option>)}</select></label>
          {workload
            ? <label>Replica<select value={selected ? String(selected.slot) : ''} onChange={(e) => setReplicaChoice(e.target.value)}><option value="">All running replicas</option>{replicas.map((slot) => <option key={slot.slot} value={slot.slot}>#{slot.slot + 1} · {slot.node_id}</option>)}</select></label>
            : <label>Node<select value={node} onChange={(e) => setNodeChoice(e.target.value)}>{nodeIDs.map((id) => <option key={id}>{id}</option>)}</select></label>}
          <label>Window<select value={minutes} onChange={(e) => setMinutes(Number(e.target.value))}><option value={5}>Last 5 minutes</option><option value={15}>Last 15 minutes</option><option value={60}>Last hour</option><option value={360}>Last 6 hours</option></select></label>
        </div>
      </div>
      {visible?.error && <p className="notice" role="status">{visible.error}</p>}
      {visible?.metricsTruncated && <p className="empty">Charts show the latest 5,000 samples in this window.</p>}
      <div className="charts">
        <Chart title="CPU utilization" points={visible?.cpu ?? []} format={(v) => v.toFixed(1) + '%'} total={workload ? undefined : 100} minutes={minutes} />
        <Chart title="Memory usage" points={visible?.memory ?? []} format={memory} total={container ? undefined : snapshot?.nodes[node]?.sample?.memory_total} minutes={minutes} />
      </div>
    </section>
    {container && <section className="panel">
      <div className="section-head"><h2>Container logs</h2><span className="mono muted">{container.slice(0, 12)}</span></div>
      {snapshot?.nodes[node]?.log_error && <p className="notice">{snapshot.nodes[node].log_error}</p>}
      {visible?.truncated && <p className="empty">Showing the latest 100 entries in this window.</p>}
      <div className="logs">
        {(visible?.logs ?? []).map((entry, idx) => <div className="log-line" key={entry.timestamp + '/' + idx}><time>{showTime(entry.timestamp)}</time><span className={entry.stream === 'stderr' ? 'bad-text' : 'muted'}>{entry.stream}</span><span>{entry.line}{entry.line_truncated ? '… [truncated]' : ''}</span></div>)}
        {!visible?.logs.length && <p className="empty">No log entries in this window.</p>}
      </div>
    </section>}
    <section className="panel">
      <div className="section-head"><h2>Recent events</h2></div>
      <ol className="events">{[...(snapshot?.events ?? [])].reverse().map((event, idx) => <li key={event.at + '/' + idx}><time>{showTime(event.at)}</time><span>{event.message}</span></li>)}</ol>
      {!snapshot?.events.length && <p className="empty">No recent events.</p>}
    </section>
    <Incidents />
  </main>;
}

function Incidents() {
  const [items, setItems] = useState<Incident[]>();
  const [stale, setStale] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function refresh() {
      try {
        const response = await request('incidents', controller.signal);
        if (response.status === 404) return;
        if (!response.ok) throw new Error('Incident query failed');
        setItems((await response.json() as { items: Incident[] }).items);
        setStale(false);
      } catch {
        if (!controller.signal.aborted) setStale(true);
      }
      if (!controller.signal.aborted) timer = setTimeout(() => { void refresh(); }, pollMs);
    }
    void refresh();
    return () => { controller.abort(); clearTimeout(timer); };
  }, []);
  if (!items && !stale) return null;
  return <section className="panel" aria-label="Incident log">
    <div className="section-head"><h2>Incident log</h2><span className="muted">{items?.length ?? 0} recent</span></div>
    {stale && <p className="notice" role="status">Incident log unavailable. Retrying…</p>}
    {!items?.length && !stale && <p className="empty">No incidents recorded.</p>}
    {items?.map((incident) => <article className="incident" key={incident.incident_id}>
      <div className="incident-head"><h3>{incident.signal.symptom}</h3><span className={'pill ' + (incident.phase === 'resolved' ? 'ok' : 'bad')}>{incident.phase.replaceAll('_', ' ')}</span></div>
      <div className="muted"><time dateTime={incident.timestamp}>{showTime(incident.timestamp)}</time>{incident.model && ' · ' + incident.model}</div>
      {incident.diagnosis && <p>{incident.diagnosis}</p>}
      <p>{incident.outcome}</p>
      {incident.proposal && incident.proposal !== 'none' && <p className="muted">Proposed action: {incident.proposal}</p>}
      {incident.action_taken !== 'none' && <p className="muted">Attempted action: {incident.action_taken}</p>}
      {incident.model_note && <p className="muted">{incident.model_note}</p>}
      <details><summary>Incident timeline</summary><ol className="events">
        {incident.events.map((event, idx) => <li key={event.at + idx}><time dateTime={event.at}>{showTime(event.at)}</time>{event.message}</li>)}
      </ol></details>
    </article>)}
  </section>;
}

function Tile({ label, value, detail }: { label: string; value: string; detail: string }) {
  return <article className="tile"><div className="muted">{label}</div><strong>{value}</strong><div className="muted">{detail}</div></article>;
}

function Chart({ title, points, format, total, minutes }: { title: string; points: Point[]; format: (value: number) => string; total?: number; minutes: number }) {
  const recent = points.at(-1);
  const end = Date.now();
  const width = 610;
  const height = 112;
  const viewStart = end - minutes * 60 * 1000;
  const upper = Math.max(total ?? 0, 1, ...points.map((p) => p.value));
  const coords = (point: Point) => [Math.max(0, Math.min(width, ((Date.parse(point.timestamp) - viewStart) / (end - viewStart)) * width)), height - (point.value / upper) * height];
  let path = '';
  let previousAt = 0;
  for (const point of points) {
    const at = Date.parse(point.timestamp);
    const [x, y] = coords(point);
    path += (previousAt !== 0 && at - previousAt < 10000 ? ' L ' : ' M ') + x.toFixed(1) + ' ' + y.toFixed(1);
    previousAt = at;
  }
  return <article className="chart">
    <div className="chart-head"><h3>{title}</h3><strong>{recent && fresh(recent.timestamp) ? format(recent.value) : '—'}</strong></div>
    <div className="plot">
      <svg viewBox={`0 -4 ${width} ${height + 8}`} preserveAspectRatio="none" role="img" aria-label={title + ' over time'}>
        {[0, 0.25, 0.5, 0.75, 1].map((line) => <line key={line} x1="0" x2={width} y1={height * line} y2={height * line} />)}
        <path d={path} />
        {recent && <circle cx={coords(recent)[0]} cy={coords(recent)[1]} r="3" />}
      </svg>
      {!recent && <span>No samples in this window</span>}
    </div>
    <div className="axis"><span>{minutes >= 60 ? minutes / 60 + 'h' : minutes + 'm'} ago</span><span>{recent ? 'Latest ' + showTime(recent.timestamp) : 'Now'}</span></div>
  </article>;
}

createRoot(document.getElementById('root')!).render(<App />);
