'use strict';
const TRIAL_URL = 'https://raw.githubusercontent.com/Austfi/mountain_windninja/breck-wind-trial/scorecard.json';
const TRIAL_API = 'https://api.github.com/repos/Austfi/mountain_windninja/contents/scorecard.json?ref=breck-wind-trial';
const el = id => document.getElementById(id);
const names = {CABP6: 'Peak 6', CABP8: 'Peak 8', CAHSB: 'Horseshoe Bowl'};
const models = {
  mass: ['Mass', 'HRRR 10 m'],
  hrrr80: ['Mass', 'HRRR 80 m'],
  rrfs80: ['Mass', 'RRFS 80 m'],
  momentum: ['Momentum', 'HRRR 10 m'],
  hrrr: ['HRRR', 'Direct 10 m'],
  nbm: ['NBM', 'Direct 10 m']
};
const views = {
  speed: {
    cols: [['MAE', 'mae_mph'], ['Change', 'delta_mae_mph'], ['Bias', 'bias_mph'], ['RMSE', 'rmse_mph']],
    explanation: 'All values in mph. Change is the difference in mean absolute error (MAE) from Mass with HRRR 10 m. Negative changes mean smaller errors. Positive bias means winds were overpredicted. RMSE gives more weight to large errors.'
  },
  direction: {
    cols: [['Direction MAE', 'direction_mae_deg'], ['Vector RMSE', 'vector_rmse_mph'], ['Speed MAE', 'mae_mph']],
    explanation: 'Direction error is in degrees. Vector error combines wind speed and direction in mph. Speed error is in mph. Smaller values mean closer agreement.'
  },
  events: {
    cols: [['Hits', 'hit'], ['Misses', 'miss'], ['False alarms', 'false_alarm']],
    explanation: 'An event is an observed hourly wind of at least 30 mph. A hit means both forecast and observation reached that speed. A miss means only the observation did. A false alarm means only the forecast did. Gusts do not count.'
  }
};
const phase = {collecting: 'Collecting forecasts', settling: 'Awaiting final reports', complete: 'Complete'};
const local = {timeZone: 'America/Denver', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit', timeZoneName: 'short'};
const validHour = new Intl.DateTimeFormat('en-US', {...local, minute: undefined});
const full = new Intl.DateTimeFormat('en-US', {...local, year: 'numeric'});
const short = new Intl.DateTimeFormat('en-US', local);
const stamp = (value, formatter = short) => Number.isFinite(Date.parse(value)) ? formatter.format(new Date(value)) : '—';
const decimal = (n, digits = 1) => Number.isFinite(n) ? n.toFixed(digits) : '—';
const integer = n => Number.isInteger(n) ? n.toLocaleString('en-US') : '—';
const select = el('station'), group = el('group'), metric = el('metric'), valid = el('valid');
let report, recent;
function append(parent, tag, text = '') {
  const node = document.createElement(tag);
  node.textContent = text;
  parent.append(node);
  return node;
}
function modelRow(parent, key) {
  const row = append(parent, 'tr');
  row.dataset.model = key;
  const label = append(row, 'th', models[key][0]);
  label.scope = 'row';
  append(label, 'small', models[key][1]);
  return row;
}
function heading(id, labels) {
  const row = el(id);
  row.replaceChildren();
  for (const label of labels) append(row, 'th', label).scope = 'col';
}
function options() {
  const old = group.value;
  const scores = report.scores[select.value];
  group.replaceChildren(new Option('All hours', 'overall'), new Option('Stricter QC', 'clean'));
  for (const [kind, label] of [['lead','Forecast lead'], ['speed','Observed speed'], ['direction','Observed sector']]) {
    const block = append(group, 'optgroup');
    block.label = label;
    for (const value of Object.keys(scores['by_' + kind])) {
      const text = kind === 'lead' ? 'Lead ' + value + ' h' : kind === 'speed' ? value + ' mph' : 'From ' + value;
      block.append(new Option(text, kind + ':' + value));
    }
  }
  if ([...group.options].some(o => o.value === old)) group.value = old;
}
function comparison() {
  const selected = report.scores[select.value];
  const [key, filter] = group.value.split(':');
  const score = filter ? selected['by_' + key][filter] : selected[key];
  const view = views[metric.value];
  el('counts').textContent = integer(score.n) + ' matched station-hour' + (score.n === 1 ? '' : 's');
  const summary = [integer(score.n_direction) + ' direction', integer(score.n_vector) + ' vector'];
  for (const [reason, n] of Object.entries(score.exclusions || {})) summary.push(n + ' ' + reason);
  const zeros = score.flags?.speed_and_gust_zero;
  if (zeros) summary.push(zeros + ' double zero' + (zeros === 1 ? '' : 's') + (key === 'clean' ? ' removed' : ' flagged'));
  el('samples').textContent = summary.join(' · ');
  heading('measure', ['Model', ...view.cols.map(col => col[0])]);
  const body = el('scores');
  body.replaceChildren();
  for (const name of Object.keys(models)) {
    const row = modelRow(body, name);
    for (const [, field] of view.cols) {
      const value = score.models[name][field];
      const signed = field === 'bias_mph' || field === 'delta_mae_mph';
      const suffix = field === 'direction_mae_deg' ? '°' : '';
      const digits = metric.value === 'events' ? 0 : suffix ? 1 : 2;
      const text = (signed && value > 0 ? '+' : '') + decimal(value, digits) + suffix;
      const cell = append(row, 'td', Number.isFinite(value) && score.n ? text : '—');
      if (field === 'delta_mae_mph' && value) cell.className = value < 0 ? 'better' : 'worse';
    }
  }
  const note = key === 'clean' ? 'Stricter QC removes every hour with both mean wind and gust at zero. ' : '';
  el('explanation').textContent = (score.n ? '' : 'No matches for this selection. ') + note + view.explanation;
}
function forecastValues() {
  const index = valid.selectedIndex;
  el('prev').disabled = index <= 0;
  el('next').disabled = index < 0 || index >= valid.options.length - 1;
  const rows = recent.filter(p => p.valid_time === valid.value);
  el('values').hidden = !rows.length;
  const issued = el('issued'), observed = el('observed');
  issued.replaceChildren();
  observed.replaceChildren();
  if (!rows.length) {
    el('cycle').textContent = 'No eligible forecast yet for this station.';
    return;
  }
  const p = rows[0];
  el('cycle').textContent = 'Issued ' + stamp(p.published_at) + ' · Cycle ' + stamp(p.cycle) + ' · Lead ' + p.lead + ' h';
  const sites = select.value === 'all' ? Object.keys(names) : [select.value];
  heading('sites', ['Model', ...sites.map(id => names[id])]);
  const bySite = new Map(rows.map(p => [p.station, p]));
  for (const name of ['observed', ...Object.keys(models)]) {
    const obs = name === 'observed';
    const row = obs ? append(observed, 'tr') : modelRow(issued, name);
    if (obs) append(row, 'th', 'Observed').scope = 'row';
    for (const site of sites) {
      const pair = bySite.get(site);
      const value = pair?.[name];
      if (!value || (obs && pair.status !== 'matched')) {
        append(row, 'td', obs && pair ? pair.status || 'pending' : '—');
        continue;
      }
      const cell = append(row, 'td', decimal(value.mph));
      append(cell, 'small', value.mph > 0 && Number.isFinite(value.from_deg_true) ? Math.round(value.from_deg_true) % 360 + '°' : '—');
    }
  }
}
function render() {
  const all = report.scores.all.overall;
  el('panels').classList.toggle('new', !all.n);
  el('context').textContent = all.n ? 'Only forecasts issued before the valid hour count.' :
    report.phase === 'complete' ? 'No complete station-hours matched.' : 'Waiting for first complete hour with a usable station report.';
  options();
  comparison();
  recent = report.pairs.filter(p => p.kind === 'forecast' && Date.parse(p.published_at) < Date.parse(p.valid_time)
    && (select.value === 'all' || p.station === select.value));
  const times = [...new Set(recent.map(p => p.valid_time))].sort();
  const old = valid.value;
  valid.replaceChildren(...times.map(t => new Option(stamp(t, validHour), t)));
  valid.disabled = !times.length;
  if (times.length) {
    valid.value = times.includes(old) ? old :
      times.find(t => Date.parse(t) + 3600000 > Date.parse(report.generated_utc)) || times.at(-1);
  } else {
    valid.add(new Option('Awaiting forecast', ''));
  }
  forecastValues();
}
function overview() {
  const c = report.coverage;
  el('matched').textContent = integer(report.scores.all.overall.n);
  el('issuedCount').textContent = integer(c.issued);
  el('cycles').textContent = integer(c.cycles);
  el('coverage').textContent = integer(c.closed) + ' of ' + integer(c.expected) + ' station-hours closed · ' +
    integer(c.missing_forecasts) + ' without a forecast';
  el('range').textContent = 'Window from ' + stamp(report.start_utc, full) + ' until ' + stamp(report.end_utc, full);
  const latest = report.last_issue, attempt = report.last_attempt;
  const info = [];
  if (latest?.published_at) info.push('Latest issue ' + stamp(latest.published_at));
  if (latest?.gaps?.length) info.push('Missing leads ' + latest.gaps.map(g => g.lead + ' h').join(', '));
  if (attempt?.at) info.push('Last check ' + stamp(attempt.at) + ' (' + attempt.status + ')');
  el('attempt').textContent = info.join(' · ');
  const sites = el('freshness');
  sites.replaceChildren();
  for (const [id, name] of Object.entries(names)) {
    const station = report.stations[id];
    const card = append(sites, 'div');
    card.dataset.station = id;
    card.dataset.status = station.status;
    append(card, 'strong', name);
    append(card, 'span', station.status[0].toUpperCase() + station.status.slice(1));
    append(card, 'small', station.last_wind_utc ? stamp(station.last_wind_utc) : 'No usable wind time');
  }
}
function validReport(data) {
  if (data.schema !== 1 || !phase[data.phase] || !data.coverage || !Array.isArray(data.pairs)) return false;
  if (![data.start_utc, data.end_utc, data.generated_utc].every(t => Number.isFinite(Date.parse(t)))) return false;
  if (!Object.keys(names).every(id => data.stations?.[id]?.status)) return false;
  const complete = s => Number.isInteger(s?.n) && Object.keys(models).every(m => s?.models?.[m]);
  return ['all', ...Object.keys(names)].every(id => {
    const g = data.scores[id];
    return complete(g.overall) && complete(g.clean) && [g.by_lead, g.by_speed, g.by_direction]
      .every(group => Object.values(group).every(complete));
  });
}
async function download() {
  for (const url of [TRIAL_URL, TRIAL_API]) {
    const abort = new AbortController();
    const timer = setTimeout(() => abort.abort(), 10000);
    try {
      const response = await fetch(url + (url.includes('?') ? '&' : '?') + 't=' + Date.now(), {
        signal: abort.signal, cache: 'no-store', headers: {Accept:'application/vnd.github.raw+json'}
      });
      if (!response.ok) continue;
      const data = await response.json();
      if (validReport(data)) return data;
    } catch { /* Try the other public endpoint. */ }
    finally { clearTimeout(timer); }
  }
  throw new Error('Unavailable scorecard');
}
async function refresh() {
  const status = el('status'), retry = el('retry');
  retry.disabled = true;
  status.textContent = 'Checking for the latest report…';
  try {
    const next = await download();
    if (!report || Date.parse(next.generated_utc) >= Date.parse(report.generated_utc)) report = next;
    overview();
    render();
    el('trial').hidden = false;
    status.textContent = phase[report.phase] + ' · Updated ' + stamp(report.generated_utc, full);
    retry.textContent = 'Refresh';
  } catch {
    status.textContent = el('trial').hidden ? 'Trial data unavailable. The first report may still be preparing.' :
      'Refresh unavailable. Showing the report from ' + stamp(report.generated_utc, full) + '.';
    retry.textContent = 'Retry';
  } finally { retry.disabled = false; }
}
el('source').href = TRIAL_URL;
select.addEventListener('change', render);
group.addEventListener('change', comparison);
metric.addEventListener('change', comparison);
valid.addEventListener('change', forecastValues);
el('prev').addEventListener('click', () => { valid.selectedIndex--; forecastValues(); });
el('next').addEventListener('click', () => { valid.selectedIndex++; forecastValues(); });
el('retry').addEventListener('click', refresh);
refresh();
