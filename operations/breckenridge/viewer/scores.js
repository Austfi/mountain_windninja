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
  const massWarning = byId('massWarning');
  const cycleAge = Date.now() - Date.parse(report.mass80?.latest_cycle);
  const massMessage = message || (cycleAge >= 4 * 3600000 ?
    'The latest paired forecast cycle is at least four hours old.' : '');
  if (massWarning.textContent !== massMessage) massWarning.textContent = massMessage;
  massWarning.hidden = !massMessage;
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
// HRRR 80 m forces the mass solver. This pair is independent of the direct HRRR trial.
const massStation = byId('massStation'), massGroup = byId('massGroup'), massValid = byId('massValid');
const hourDate = new Intl.DateTimeFormat('en-US', {...localTime, minute: undefined});
for (const id of ['all', ...Object.keys(names)]) massStation.add(new Option(names[id] || 'All stations', id));
function validMassScore(score) {
  return score?.models?.raw && score.models.corrected &&
    ['n', 'issued', 'pending', 'n_direction', 'n_vector'].every(k => Number.isInteger(score[k]));
}
function validMassPair(pair) {
  return names[pair?.station] && Number.isInteger(pair.lead) &&
    ['cycle', 'published_at', 'valid_time'].every(k => Number.isFinite(Date.parse(pair[k]))) &&
    ['raw', 'corrected'].every(k => Number.isFinite(pair[k]?.mph)) &&
    ['direction+recent', 'recent', 'direction', 'raw'].includes(pair.mode) &&
    (!pair.mode.includes('recent') || (Number.isInteger(pair.obs_count) && pair.obs_count > 0 &&
      Number.isFinite(Date.parse(pair.obs_time)) && Number.isFinite(pair.obs_weight)));
}
function inputNote(pair) {
  if (pair.mode === 'raw') return 'Uncorrected · no adjustment available';
  if (pair.mode === 'direction') return 'Direction only · no recent observation used';
  const recent = pair.obs_count + ' recent hour' + (pair.obs_count === 1 ? '' : 's');
  const notes = [pair.mode === 'direction+recent' ? 'Direction + ' + recent : 'Recent only · ' + recent];
  if (Number.isFinite(pair.obs_weight)) notes.push(Math.round(pair.obs_weight * 100) + '% observation weight');
  // The input timestamp marks the start of the last completed observation bucket.
  const closed = Date.parse(pair.obs_time) + 3600000;
  const minutes = Math.floor((Date.parse(pair.published_at) - closed) / 60000);
  if (minutes >= 0) {
    const age = minutes < 60 ? minutes + ' min' : Math.floor(minutes / 60) + ' h ' + minutes % 60 + ' min';
    notes.push('Latest input ended ' + shortDate.format(closed) + ' (' + age + ' old at issue)');
  }
  return notes.join(' · ');
}
function massPairs() {
  const samples = report.mass80.pairs.filter(p => p.valid_time === massValid.value &&
    (station.value === 'all' || station.value === p.station));
  const body = byId('massPairs');
  body.replaceChildren();
  byId('massPrev').disabled = massValid.selectedIndex <= 0;
  byId('massNext').disabled = massValid.selectedIndex >= massValid.length - 1;
  const issue = p => 'Cycle ' + hourDate.format(new Date(p.cycle)) + ' · +' + p.lead +
    ' h · Issued ' + shortDate.format(new Date(p.published_at));
  const shared = new Set(samples.map(issue)).size === 1;
  byId('massIssue').textContent = shared ? issue(samples[0]) : '';
  for (const pair of samples) {
    const row = add(body, 'tr', '');
    row.className = 'pair';
    add(row, 'th', names[pair.station]).scope = 'row';
    for (const key of ['raw', 'corrected', 'observed']) {
      if (key === 'observed' && pair.status !== 'matched') {
        const cell = add(row, 'td', '');
        add(cell, 'small', {pending: 'Pending', unavailable: 'No feed', missing: 'Missing', excluded: 'Excluded'}[pair.status] || '—');
      } else {
        const cell = add(row, 'td', number(pair[key]?.mph));
        add(cell, 'small', number(pair[key]?.from_deg_true, '°'));
      }
    }
    const input = add(body, 'tr', '');
    input.className = 'input';
    add(input, 'td', (shared ? '' : issue(pair) + ' · ') + inputNote(pair)).colSpan = 4;
  }
}
function massScores() {
  const site = report.mass80.stations[station.value];
  const score = site.by_lead?.[massGroup.value] || site[massGroup.value];
  const matched = score.n + ' matched station-hour' + (score.n === 1 ? '' : 's');
  byId('massCount').textContent = [massStation.selectedOptions[0].text, massGroup.selectedOptions[0].text, matched].join(' · ');
  const samples = [score.issued + ' issued', score.pending + ' pending',
    score.n_direction + ' direction', score.n_vector + ' vector'];
  for (const [status, n] of Object.entries(score.exclusions || {})) {
    if (status !== 'pending' && n) samples.push(n + ' ' + status);
  }
  byId('massSamples').textContent = samples.join(' · ');
  const note = byId('massNote');
  note.textContent = !score.n ? 'No completed matches in this sample yet.' : score.n < 24 ?
    'Small sample. Compare several storms before drawing conclusions.' : '';
  note.hidden = !note.textContent;
  byId('massScores').hidden = !score.n;
  const body = byId('massErrors');
  body.replaceChildren();
  if (!score.n) return;
  function metric(label, field, format = number) {
    const row = add(body, 'tr', '');
    add(row, 'th', label).scope = 'row';
    for (const model of ['raw', 'corrected']) add(row, 'td', format(score.models[model][field]));
  }
  metric('Speed MAE · mph', 'mae_mph');
  metric('Speed bias · mph', 'bias_mph', n => (n > 0 ? '+' : '') + number(n));
  metric('Direction MAE', 'direction_mae_deg', n => number(n, '°'));
  metric('Vector RMSE · mph', 'vector_rmse_mph');
  // Filtering on an observed event removes every possible false alarm.
  if (massGroup.value !== 'strong') {
    metric('30+ mph hits', 'hit', n => n ?? '—');
    metric('Misses', 'miss', n => n ?? '—');
    metric('False alarms', 'false_alarm', n => n ?? '—');
  }
}
function mass80() {
  const data = report.mass80;
  const site = data?.stations?.[station.value];
  const ready = data?.version === 'mass80-station-v1' && Array.isArray(data.pairs) &&
    data.pairs.every(validMassPair) && validMassScore(site?.overall) &&
    (!data.latest_cycle || Number.isFinite(Date.parse(data.latest_cycle)));
  byId('mass80').hidden = kind.value !== 'forecast';
  byId('massPanel').hidden = !ready;
  byId('massAsOf').textContent = !ready ? 'Paired forecasts are unavailable in this scorecard.' :
    (data.latest_cycle ? 'Latest cycle ' + stamp(data.latest_cycle) + ' · ' : '') + 'Updated ' + stamp(report.generated_utc);
  if (!ready || kind.value !== 'forecast') return;
  massStation.value = station.value;
  const selected = massGroup.value;
  massGroup.replaceChildren(new Option('All hours', 'overall'));
  if (validMassScore(site.with_recent)) massGroup.add(new Option('Recent input', 'with_recent'));
  if (validMassScore(site.strong)) massGroup.add(new Option('Observed 30+ mph', 'strong'));
  for (const [lead, score] of Object.entries(site.by_lead || {})) {
    if (validMassScore(score)) massGroup.add(new Option('Lead ' + lead + ' h', lead));
  }
  if ([...massGroup.options].some(o => o.value === selected)) massGroup.value = selected;
  massScores();
  const hours = [...new Set(data.pairs.filter(p => station.value === 'all' || station.value === p.station)
    .map(p => p.valid_time))].sort();
  const previous = massValid.value;
  massValid.replaceChildren();
  for (const iso of hours) massValid.add(new Option(hourDate.format(new Date(iso)), iso));
  byId('massHours').hidden = !hours.length;
  byId('massEmpty').hidden = !!hours.length;
  if (!hours.length) return;
  const current = hours.find(iso => Date.parse(iso) + 3600000 > Date.parse(report.generated_utc));
  massValid.value = hours.includes(previous) ? previous : current || hours.at(-1);
  massPairs();
}
massStation.onchange = () => { station.value = massStation.value; render(); };
massGroup.onchange = massScores;
massValid.onchange = massPairs;
byId('massPrev').onclick = () => { massValid.selectedIndex--; massPairs(); };
byId('massNext').onclick = () => { massValid.selectedIndex++; massPairs(); };
function showMass80() {
  if (location.hash !== '#mass80' || !report) return;
  if (kind.value !== 'forecast') { kind.value = 'forecast'; render(); }
  byId('mass80').scrollIntoView();
}
window.addEventListener('hashchange', showMass80);
document.querySelector('a[href="#mass80"]').onclick = () => {
  if (location.hash === '#mass80') showMass80();
};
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
  mass80();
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
    const initial = !report;
    if (initial) kind.value = next.scores.forecast.all.n > 0 || next.mass80 || location.hash === '#mass80' ? 'forecast' : 'hindcast';
    if (!report || Date.parse(next.generated_utc) >= Date.parse(report.generated_utc)) report = next;
    reportAge();
    stations();
    render();
    status.textContent = 'Updated ' + stamp(report.generated_utc) + ' · ' + report.window_days + '-day window';
    byId('verification').hidden = false;
    retry.textContent = 'Refresh';
    if (initial) showMass80();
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
