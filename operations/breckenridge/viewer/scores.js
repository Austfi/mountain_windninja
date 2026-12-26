'use strict';
const SCORE_URL = 'https://raw.githubusercontent.com/Austfi/mountain_windninja/breck-wind-verification/scorecard.json';
const SCORE_API = 'https://api.github.com/repos/Austfi/mountain_windninja/contents/scorecard.json?ref=breck-wind-verification';
const byId = id => document.getElementById(id);
const kind = byId('kind'), station = byId('station');
const names = {CABP6: 'Peak 6', CABP8: 'Peak 8', CAHSB: 'Horseshoe Bowl'};
const models = {hrrr: 'HRRR', mass: 'Mass', momentum: 'Momentum'};
const labels = {forecast: 'Live forecasts', hindcast: 'Retrospective', nowcast: 'Nowcasts'};
const explanations = {
  forecast: 'Both solvers were published before the observed hour began.',
  hindcast: 'Retrospective runs replay past conditions. These scores cannot establish live forecast skill.',
  nowcast: 'Nowcasts were published during the observed hour. Later releases are excluded.'
};
let report;
function add(parent, tag, value) {
  const el = document.createElement(tag);
  el.textContent = value;
  parent.append(el);
  return el;
}
const number = (n, suffix = '') => Number.isFinite(n) ? n.toFixed(1) + suffix : '—';
const localTime = {timeZone: 'America/Denver', month: 'short', day: 'numeric', hour: 'numeric',
  minute: '2-digit', timeZoneName: 'short'};
const fullDate = new Intl.DateTimeFormat('en-US', {...localTime, year: 'numeric'});
const shortDate = new Intl.DateTimeFormat('en-US', localTime);
const stamp = iso => fullDate.format(new Date(iso));
function reportAge() {
  if (!report) return;
  const age = Date.now() - Date.parse(report.generated_utc);
  const warning = byId('reportWarning');
  const message = age < -300000 ? 'This report is ahead of the device clock. Check the time settings.' :
    age >= 3 * 3600000 ? 'Stale scorecard. The last update was at least three hours ago. Station conditions may have changed.' : '';
  if (warning.textContent !== message) warning.textContent = message;
  warning.hidden = !message;
}
function stations() {
  byId('stationAsOf').textContent = 'Status as of ' + stamp(report.generated_utc);
  const container = byId('freshness');
  container.replaceChildren();
  for (const [id, name] of Object.entries(names)) {
    const site = report.stations[id];
    const card = add(container, 'div', '');
    card.dataset.station = id;
    card.dataset.status = site.status;
    add(card, 'strong', name);
    add(card, 'span', site.status === 'current' ? 'Recent at update' : site.status[0].toUpperCase() + site.status.slice(1));
    add(card, 'small', site.last_wind_utc ? stamp(site.last_wind_utc) : 'No usable wind time');
  }
}
function matches() {
  const latest = new Map();
  for (const sample of report.pairs) {
    if (sample.kind !== kind.value || (station.value !== 'all' && sample.station !== station.value)) continue;
    const key = sample.station + sample.valid_time;
    if (!latest.has(key) || sample.cycle > latest.get(key).cycle) latest.set(key, sample);
  }
  const rows = [...latest.values()].filter(r => r.status === 'matched' && r.observed)
    .sort((a, b) => b.valid_time.localeCompare(a.valid_time));
  const body = byId('recent');
  body.replaceChildren();
  byId('matches').hidden = !rows.length;
  byId('empty').hidden = !!rows.length;
  byId('empty').textContent = 'No completed matches in the recent sample for this selection.';
  for (const sample of rows.slice(0, 12)) {
    const row = add(body, 'tr', '');
    const heading = add(row, 'th', names[sample.station]);
    heading.scope = 'row';
    add(heading, 'small', shortDate.format(new Date(sample.valid_time)));
    add(heading, 'small', 'Lead ' + sample.lead + ' h');
    for (const model of ['observed', ...Object.keys(models)]) {
      const wind = sample[model];
      const cell = add(row, 'td', number(wind.mph));
      add(cell, 'small', number(wind.from_deg_true, '°'));
    }
  }
}
let band = 'all';
function calibration() {
  const block = byId('calibration');
  const test = report.speed_trial;
  const site = test?.stations?.[station.value];
  const scores = site?.[band];
  const methods = {hrrr: 'HRRR', adjusted: 'Adjusted HRRR', mass: 'Mass', momentum: 'Momentum'};
  block.hidden = kind.value !== 'forecast' || test?.version !== 'hrrr10-cell-speed-v1' ||
    !Number.isInteger(scores?.n) || !Object.keys(methods).every(k => scores.models?.[k]);
  if (block.hidden) return;
  const title = names[station.value] || 'All stations';
  byId('trialCount').textContent = title + ' · ' + scores.n + ' matched station-hour' + (scores.n === 1 ? '' : 's');
  byId('trialProgress').textContent = site.issued + ' issued across all speeds · ' + site.pending + ' awaiting hour end';
  const table = byId('trialRows');
  table.replaceChildren();
  byId('trialTable').hidden = !scores.n;
  const all = band === 'all';
  for (const cell of byId('trialTable').querySelectorAll('thead th:nth-child(n+4)')) cell.hidden = !all;
  if (scores.n) {
    for (const [key, label] of Object.entries(methods)) {
      const m = scores.models[key];
      const row = add(table, 'tr', '');
      row.dataset.model = key;
      add(row, 'th', label).scope = 'row';
      add(row, 'td', number(m.mae_mph));
      add(row, 'td', (m.bias_mph > 0 ? '+' : '') + number(m.bias_mph));
      if (all) for (const field of ['hits','misses','false_alarms']) add(row, 'td', m[field]);
    }
  }
  byId('trialNote').textContent = !scores.n ? 'No completed matches in this speed range yet.' :
    scores.n < 24 ? 'Small sample. Check several storms before drawing conclusions.' : '';
}
for (const button of byId('speedBands').querySelectorAll('button')) {
  button.onclick = () => {
    band = button.dataset.band;
    for (const item of byId('speedBands').querySelectorAll('button')) {
      item.setAttribute('aria-pressed', String(item === button));
    }
    calibration();
  };
}
function render() {
  const selected = report.scores[kind.value];
  const score = selected[station.value];
  for (const opt of kind.options) opt.textContent = labels[opt.value] + ' · ' + report.scores[opt.value][station.value].n;
  for (const opt of station.options) opt.textContent = (names[opt.value] || 'All stations') + ' · ' + selected[opt.value].n;
  byId('context').dataset.kind = kind.value;
  byId('context').textContent = explanations[kind.value] + ' Live forecast matches · ' + report.scores.forecast[station.value].n;
  byId('counts').textContent = score.n + ' matched station-hour' + (score.n === 1 ? '' : 's');
  const counts = [score.n_direction + ' direction', score.n_vector + ' vector'];
  for (const [status, count] of Object.entries(score.exclusions)) counts.push(count + ' ' + status);
  byId('samples').textContent = counts.join(' · ');
  // A display reminder only. Station-hours are correlated within a storm.
  const warning = byId('sampleWarning');
  warning.textContent = !score.n ? 'No matched station-hours for this selection.' :
    score.n < 24 ? 'Small sample. A single storm can drive these differences. Compare several storms before choosing a model.' :
    score.n_direction < 24 ? 'Direction has fewer than 24 matches. Treat that comparison as preliminary.' : '';
  warning.hidden = !warning.textContent;
  const table = byId('scores');
  table.replaceChildren();
  for (const [key, label] of Object.entries(models)) {
    const stats = score.models[key];
    const row = add(table, 'tr', '');
    add(row, 'th', label).scope = 'row';
    add(row, 'td', number(stats.mae_mph));
    add(row, 'td', (stats.bias_mph > 0 ? '+' : '') + number(stats.bias_mph));
    add(row, 'td', number(stats.direction_mae_deg, '°'));
    add(row, 'td', number(stats.vector_rmse_mph));
  }
  matches();
  calibration();
}
async function download() {
  for (const url of [SCORE_URL, SCORE_API]) {
    const abort = new AbortController();
    const timer = setTimeout(() => abort.abort(), 10000);
    try {
      const response = await fetch(url + (url.includes('?') ? '&' : '?') + 't=' + Date.now(), {
        cache: 'no-store', signal: abort.signal, headers: {Accept: 'application/vnd.github.raw+json'}
      });
      if (!response.ok) continue;
      const data = await response.json();
      if (data.schema_version !== 1 || !Array.isArray(data.pairs) || !Number.isFinite(Date.parse(data.generated_utc))) continue;
      if (!Object.keys(names).every(id => data.stations[id]?.status)) continue;
      if (Object.keys(labels).every(k => ['all', ...Object.keys(names)].every(id => {
        const entry = data.scores[k][id];
        return Number.isInteger(entry.n) && entry.exclusions && Object.keys(models).every(key => entry.models[key]);
      }))) return data;
    } catch { /* The alternate endpoint may still be available. */ }
    finally { clearTimeout(timer); }
  }
  throw new Error('No valid scorecard');
}
async function refresh() {
  const retry = byId('retry'), status = byId('status');
  retry.disabled = true;
  status.textContent = 'Checking for a new scorecard…';
  try {
    const next = await download();
    if (!report) kind.value = next.scores.forecast.all.n > 0 ? 'forecast' : 'hindcast';
    if (!report || Date.parse(next.generated_utc) >= Date.parse(report.generated_utc)) report = next;
    reportAge();
    stations();
    render();
    status.textContent = 'Updated ' + stamp(report.generated_utc) + ' · ' + report.window_days + '-day window';
    byId('verification').hidden = false;
    retry.textContent = 'Refresh';
  } catch {
    status.textContent = byId('verification').hidden ? 'Station scores are unavailable.' :
      'Refresh unavailable. Showing the report from ' + stamp(report.generated_utc) + '.';
    retry.textContent = 'Retry';
  } finally { retry.disabled = false; }
}
byId('source').href = SCORE_URL;
kind.addEventListener('change', render);
station.addEventListener('change', render);
byId('retry').addEventListener('click', refresh);
setInterval(reportAge, 60000);
document.addEventListener('visibilitychange', reportAge);
refresh();
