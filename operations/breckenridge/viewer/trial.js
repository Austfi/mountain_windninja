'use strict';
const TRIAL_URL = 'https://raw.githubusercontent.com/Austfi/mountain_windninja/breck-wind-trial/scorecard.json';
const TRIAL_API = 'https://api.github.com/repos/Austfi/mountain_windninja/contents/scorecard.json?ref=breck-wind-trial';
const el = id => document.getElementById(id);
const names = {CABP6: 'Peak 6', CABP8: 'Peak 8', CAHSB: 'Horseshoe Bowl'};
const models = {
  mass: ['Mass', 'HRRR 10 m'],
  hrrr80: ['Mass 100 m', 'HRRR 80 m'],
  rrfs80: ['Mass', 'RRFS 80 m'],
  momentum: ['Momentum', 'HRRR 10 m'],
  hrrr: ['HRRR', 'Direct 10 m'],
  nbm: ['NBM', 'Direct 10 m'],
  hrrr80_50: ['Mass 50 m', 'HRRR 80 m'],
  hrrr_profile: ['Mass 100 m', 'HRRR profile']
};
const experiments = ['hrrr80_50', 'hrrr_profile'];
const original = Object.keys(models).filter(k => !experiments.includes(k));
const expanded = ['hrrr80', ...experiments, ...original.filter(k => k !== 'hrrr80')];
const views = {
  speed: {
    cols: [['MAE', 'mae_mph'], ['Change', 'delta_mae_mph'], ['Bias', 'bias_mph'], ['RMSE', 'rmse_mph']],
    explanation: 'All values in mph. MAE is mean absolute error. Negative changes mean smaller errors. Positive bias means winds were overpredicted. RMSE gives more weight to large errors.'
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
const validHour = new Intl.DateTimeFormat('en-US', {...local, minute: undefined, timeZoneName: undefined});
const full = new Intl.DateTimeFormat('en-US', {...local, year: 'numeric'});
const short = new Intl.DateTimeFormat('en-US', local);
const stamp = (value, formatter = short) => Number.isFinite(Date.parse(value)) ? formatter.format(new Date(value)) : '—';
const decimal = (n, digits = 1) => Number.isFinite(n) ? n.toFixed(digits) : '—';
const integer = n => Number.isInteger(n) ? n.toLocaleString('en-US') : '—';
const select = el('station'), group = el('group'), metric = el('metric'), valid = el('valid');
const speedBand = el('speedBand'), sector = el('sector');
let report, recent, useExperiments = false, userChoice;
const modelKeys = () => useExperiments ? expanded : original;
const compare = () => useExperiments ? report.scores.experimental : report.scores;
const issues = () => useExperiments ? report.experimental_pairs : report.pairs;
const issuedAt = p => (useExperiments && p.experimental_published_at) || p.published_at;
function reportAge() {
  if (!report) return;
  const age = Date.now() - Date.parse(report.generated_utc);
  const warning = el('reportWarning');
  let message = '';
  if (age < -300000) {
    message = 'This report is ahead of the device clock. Check the time settings.';
  } else if (report.phase !== 'complete' && age >= 3 * 3600000) {
    message = 'Stale scorecard. The last update was at least three hours ago. Station conditions may have changed.';
  } else if (report.phase === 'collecting' && report.last_attempt?.status === 'unavailable') {
    message = 'No new forecast was available at the last check.';
    if (report.last_issue?.published_at) message += ' Last issue ' + stamp(report.last_issue.published_at) + '.';
  }
  if (warning.textContent !== message) warning.textContent = message;
  warning.hidden = !message;
}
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
function selectWindOptions(field, choices, title, label) {
  const saved = field.value;
  field.replaceChildren(new Option(title, ''));
  for (const k of Object.keys(choices)) field.add(new Option(label(k), k));
  if (choices[saved]) field.value = saved;
}
function options() {
  const old = group.value;
  const scores = compare()[select.value];
  group.replaceChildren(new Option('All hours', 'overall'), new Option('Stricter QC', 'clean'));
  const block = append(group, 'optgroup');
  block.label = 'Forecast lead';
  for (const lead of Object.keys(scores.by_lead)) block.append(new Option('Lead ' + lead + ' h', 'lead:' + lead));
  if ([...group.options].some(o => o.value === old)) group.value = old;
  selectWindOptions(speedBand, scores.by_speed, 'All speeds', k => k + ' mph');
  selectWindOptions(sector, scores.by_direction, 'Any', k => k);
}
function comparison(event) {
  const selected = compare()[select.value];
  const [key, filter] = group.value.split(':');
  el('windFilters').hidden = key !== 'overall';
  if (key !== 'overall') speedBand.value = sector.value = '';
  // Old archived cards have single dimensions only.
  if (speedBand.value && sector.value && !selected.by_speed_direction) {
    (event?.target === sector ? speedBand : sector).value = '';
  }
  const s = speedBand.value, d = sector.value;
  let score = filter ? selected['by_' + key][filter] : selected[key];
  if (s && d) score = selected.by_speed_direction[s][d];
  else if (s) score = selected.by_speed[s];
  else if (d) score = selected.by_direction[d];
  const view = views[metric.value];
  el('counts').textContent = integer(score.n) + ' station-hour' + (score.n === 1 ? '' : 's') + ' matched';
  const summary = [integer(score.n_direction) + ' direction', integer(score.n_vector) + ' vector'];
  for (const [reason, n] of Object.entries(score.exclusions || {})) summary.push(n + ' ' + reason);
  const zeros = score.flags?.speed_and_gust_zero;
  if (zeros) summary.push(zeros + ' double zero' + (zeros === 1 ? '' : 's') + (key === 'clean' ? ' removed' : ' flagged'));
  if (d) summary.push('observed wind ≥5 mph');
  el('samples').textContent = summary.join(' · ');
  // Hits plus misses counts observed events on the shared sample.
  const warning = el('sampleWarning');
  const events = score.models.hrrr.hit + score.models.hrrr.miss;
  const count = metric.value === 'events' ? events : metric.value === 'direction' ? score.n_direction : score.n;
  warning.textContent = !score.n ? '' :
    metric.value === 'events' && !events ? 'No measured winds reached 30 mph. Only false alarms can be assessed.' :
    metric.value === 'direction' && !count ? 'No usable direction matches for this selection.' :
    count < 24 ? 'Small sample. A single storm can drive these differences. Compare several storms before choosing a model.' : '';
  warning.hidden = !warning.textContent;
  el('reference').textContent = metric.value !== 'speed' ? '' :
    'Change vs. ' + (useExperiments ? 'HRRR 80 m on the 100 m grid' : 'Mass with HRRR 10 m');
  heading('measure', ['Model', ...view.cols.map(col => col[0])]);
  const body = el('scores');
  body.replaceChildren();
  for (const name of modelKeys()) {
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
  el('cycle').textContent = 'Issued ' + stamp(issuedAt(p)) + ' · Cycle ' + stamp(p.cycle) + ' · Lead ' + p.lead + ' h';
  const sites = select.value === 'all' ? Object.keys(names) : [select.value];
  heading('sites', ['Model', ...sites.map(id => names[id])]);
  const bySite = new Map(rows.map(p => [p.station, p]));
  const extras = useExperiments ? [] : experiments.filter(m => rows.some(p => p[m]));
  if (extras.length) {
    el('cycle').textContent += ' · Additional runs shown when available. Scores use only the original six.';
  }
  for (const name of ['observed', ...modelKeys(), ...extras]) {
    const obs = name === 'observed';
    const row = obs ? append(observed, 'tr') : modelRow(issued, name);
    if (obs) append(row, 'th', 'Observed').scope = 'row';
    const added = p.arm_published_at?.[name];
    if (extras.includes(name) && added && added !== p.published_at) {
      append(row.querySelector('th'), 'small', stamp(added));
    }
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
  const all = compare().all.overall;
  el('panels').classList.toggle('new', !all.n);
  el('context').textContent = all.n ? 'Only forecasts issued before the valid hour count.' :
    report.phase === 'complete' ? 'No complete station-hours matched.' : 'Waiting for first complete hour with a usable station report.';
  options();
  comparison();
  recent = issues().filter(p => p.kind === 'forecast' && Date.parse(issuedAt(p)) < Date.parse(p.valid_time)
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
  const c = useExperiments ? report.experimental_coverage : report.coverage;
  el('cohorts').hidden = el('regimes').hidden = el('dailyExperimental').hidden = !report.scores.experimental;
  el('expanded').setAttribute('aria-pressed', String(useExperiments));
  el('original').setAttribute('aria-pressed', String(!useExperiments));
  el('firstValid').hidden = !useExperiments;
  el('firstValid').textContent = c.first_valid_utc ?
    'First eight-model hour ' + stamp(c.first_valid_utc) : 'Waiting for all eight forecasts on the same cycle.';
  el('armSummary').hidden = !report.arm_coverage;
  if (report.arm_coverage) {
    el('armSummary').textContent = 'Individual runs across all stations · ' + experiments.map((m, i) => {
      const a = report.arm_coverage[m];
      return (i ? 'HRRR profile ' : '50 m grid ') + integer(a.issued) + ' issued, ' + integer(a.matched) + ' matched';
    }).join(' · ');
  }
  el('matched').textContent = integer(compare().all.overall.n);
  el('issuedCount').textContent = integer(c.issued);
  el('cycles').textContent = integer(c.cycles);
  el('coverage').textContent = integer(c.closed) + ' of ' + integer(c.expected) + ' station-hours closed · ' +
    integer(c.missing_forecasts) + ' without a complete set';
  el('range').textContent = 'Window from ' + stamp(report.start_utc, full) + ' until ' + stamp(report.end_utc, full);
  const latest = report.last_issue, attempt = report.last_attempt;
  const info = [];
  if (latest?.published_at) info.push('Latest issue ' + stamp(latest.published_at));
  if (latest?.gaps?.length) info.push('Missing leads ' + latest.gaps.map(g => g.lead + ' h').join(', '));
  for (const arm of experiments) {
    const gaps = (report.experiment_gaps || []).filter(g => g[arm]).map(g => g.lead + ' h');
    if (gaps.length) info.push((arm === 'hrrr80_50' ? '50 m grid' : 'HRRR profile') + ' unavailable for leads ' + gaps.join(', '));
  }
  if (attempt?.at) info.push('Last check ' + stamp(attempt.at) + ' (' + attempt.status + ')');
  el('attempt').textContent = info.join(' · ');
  el('stationAsOf').textContent = 'Status as of ' + stamp(report.generated_utc, full);
  const sites = el('freshness');
  sites.replaceChildren();
  for (const [id, name] of Object.entries(names)) {
    const station = report.stations[id];
    const card = append(sites, 'div');
    card.dataset.station = id;
    card.dataset.status = station.status;
    append(card, 'strong', name);
    append(card, 'span', station.status === 'current' ? 'Recent at update' : station.status[0].toUpperCase() + station.status.slice(1));
    append(card, 'small', station.last_wind_utc ? stamp(station.last_wind_utc) : 'No usable wind time');
  }
}
function validReport(data) {
  if (data.schema !== 1 || !phase[data.phase] || !data.coverage || !Array.isArray(data.pairs)) return false;
  if (![data.start_utc, data.end_utc, data.generated_utc].every(t => Number.isFinite(Date.parse(t)))) return false;
  if (!Object.keys(names).every(id => data.stations?.[id]?.status)) return false;
  const hasCohort = (cohort, keys) => {
    const complete = s => Number.isInteger(s?.n) && keys.every(m => s?.models?.[m]);
    return ['all', ...Object.keys(names)].every(id => {
      const g = cohort[id];
      return complete(g.overall) && complete(g.clean) && [g.by_lead, g.by_speed, g.by_direction]
        .every(group => Object.values(group).every(complete)) &&
        (!g.by_speed_direction || Object.keys(g.by_speed).every(band =>
          Object.keys(g.by_direction).every(sector => complete(g.by_speed_direction[band]?.[sector]))));
    });
  };
  return hasCohort(data.scores, original) && (!data.scores.experimental ||
    (data.experimental_coverage && Array.isArray(data.experimental_pairs) && hasCohort(data.scores.experimental, expanded)));
}
function chooseCohort() {
  useExperiments = Boolean(report.scores.experimental && (userChoice ?? report.experimental_coverage?.issued));
  overview();
  render();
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
    reportAge();
    chooseCohort();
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
el('expanded').addEventListener('click', () => { userChoice = true; chooseCohort(); });
el('original').addEventListener('click', () => { userChoice = false; chooseCohort(); });
speedBand.addEventListener('change', comparison);
sector.addEventListener('change', comparison);
select.addEventListener('change', render);
group.addEventListener('change', comparison);
metric.addEventListener('change', comparison);
valid.addEventListener('change', forecastValues);
el('prev').addEventListener('click', () => { valid.selectedIndex--; forecastValues(); });
el('next').addEventListener('click', () => { valid.selectedIndex++; forecastValues(); });
el('retry').addEventListener('click', refresh);
setInterval(reportAge, 60000);
document.addEventListener('visibilitychange', reportAge);
refresh();
