'use strict';
// Relative to index.html. A cross-origin replacement must allow GET from this site.
const FORECAST_URL = 'https://raw.githubusercontent.com/Austfi/mountain_windninja/breck-wind-data/latest.json';
let activeSolver=new URLSearchParams(location.search).get('solver')==='momentum'?'momentum':'mass';
function fieldUrl(key){
  const base=new URL(FORECAST_URL,location.href);
  return key==='momentum'?new URL('momentum/latest.json',base):base;
}
const PERIOD = 3600000;
const MPH = 3600 / 1609.344;
const rad = Math.PI / 180;
const $ = id => document.getElementById(id);
const clamp = (n, lo, hi) => Math.max(lo, Math.min(hi, n));
const scale = ['#33547d', '#277fa1', '#24a69a', '#99d7a3', '#eee691', '#ffb65e', '#e76242', '#ae3861', '#6c336b'];
const interval = 5; // mph per color stop
const landmarks = [
  // EPSG:32613 from the Breckenridge GNIS label set, IDs 179626–8, 179647–8, 204681.
  ['Peak 8', 405171.9, 4369814.6, 'left'],
  ['Peak 6', 404439.7, 4372168.8, 'left'],
  ['Peak 7', 404942.7, 4370454.3, 'left'],
  ['Peak 9', 404926.4, 4367466.9, 'left'],
  ['Peak 10', 405102.3, 4366536.6, 'left'],
  ['Vista Haus', ...utm(-106.0843, 39.4711), 'right'],
  ['Horseshoe Bowl', ...utm(-106.0915, 39.4753), 'right'],
  ['Breckenridge', 410698.2, 4370743.7, 'left']
];
const palette = scale.map(s => s.slice(1).match(/../g).map(x => parseInt(x,16)));
const colors = Array.from({length:(scale.length-1)*interval*10+1}, (_,n) => {
  const a = n / (interval * 10), i = Math.min(Math.floor(a), scale.length-2);
  return palette[i].map((value,j) => Math.round(value+(palette[i+1][j]-value)*(a-i)));
});
function color(mph) { return colors[clamp(Math.round(mph*10),0,colors.length-1)]; }
const mt = options => new Intl.DateTimeFormat('en-US',{timeZone:'America/Denver',...options});
const day = mt({weekday:'short',month:'short',day:'numeric'});
const time = mt({hour:'numeric',minute:'2-digit',timeZoneName:'short'});
const short = mt({hour:'numeric'});
const stamp = n => day.format(n)+' · '+time.format(n);
const cycleText = n => new Date(n).toISOString().slice(11,13)+'Z';
const dirs = 'N NNE NE ENE E ESE SE SSE S SSW SW WSW W WNW NW NNW'.split(' ');
function wind(u,v) {
  const speed = Math.hypot(u,v)*MPH;
  const from = (Math.atan2(-u,-v)/rad+360)%360;
  return {speed,from,dir:speed<0.05?'Calm':dirs[Math.round(from/22.5)%16]};
}

// WGS84 to UTM 13N, local to the Breckenridge domain. The outer geographic
// bounding box is only a fallback. Projected cells preserve grid convergence.
function utm(lon,lat) {
  const a=6378137, e=0.0066943799901413165, p=lat*rad, k=0.9996;
  const n=a/Math.sqrt(1-e*Math.sin(p)**2), t=Math.tan(p)**2, ep=e/(1-e);
  const c=ep*Math.cos(p)**2, b=Math.cos(p)*(lon+105)*rad;
  const m=a*((1-e/4-3*e**2/64-5*e**3/256)*p
    -(3*e/8+3*e**2/32+45*e**3/1024)*Math.sin(2*p)
    +(15*e**2/256+45*e**3/1024)*Math.sin(4*p)-35*e**3/3072*Math.sin(6*p));
  return [
    500000+k*n*(b+(1-t+c)*b**3/6+(5-18*t+t*t+72*c-58*ep)*b**5/120),
    k*(m+n*Math.tan(p)*(b*b/2+(5-t+9*c+4*c*c)*b**4/24+(61-58*t+t*t+600*c-330*ep)*b**6/720))
  ];
}
function grid(d,lon,lat) {
  if(Number.isFinite(d.x0) && Number.isFinite(d.y0)) {
    const [e,n]=utm(lon,lat);
    return {x:(e-d.x0)/d.resolution_m,y:d.height-(n-d.y0)/d.resolution_m};
  }
  const {west,east,north,south}=d.bounds;
  return {x:d.width*(lon-west)/(east-west),y:d.height*(north-lat)/(north-south)};
}
function position(d,x,y) {
  const {west,east,north,south}=d.bounds;
  let lon=west+(east-west)*x/d.width, lat=north-(north-south)*y/d.height;
  if (Number.isFinite(d.x0) && Number.isFinite(d.y0)) {
    for(let i=0;i<4;i++) {
      const [e,n]=utm(lon,lat);
      lat+=(d.y0+(d.height-y)*d.resolution_m-n)/111100;
      lon+=(d.x0+x*d.resolution_m-e)/(111320*Math.cos(lat*rad));
    }
  }
  return [lon,lat];
}
function check(d,solver=activeSolver) {
  const fail = () => { throw new Error('Invalid Breckenridge forecast'); };
  if(!d || !Array.isArray(d.hours)||d.hours.length!==6||d.wind_units!=="m/s"||d.model!=="HRRR"||d.solver!==(solver==='momentum'?'momentum':'mass_conservation')||d.replay!==false||d.vegetation!=='landfire_2025'||d.row_order!=="north-to-south"||d.crs!=="EPSG:32613"||!Number.isFinite(d.x0)||!Number.isFinite(d.y0)||d.resolution_m!==100) fail();
  const size=d.width*d.height;
  const okShape=n=>Number.isInteger(n)&&n>=2&&n<=1000;
  const okArray=(xs,max)=>Array.isArray(xs)&&xs.length===size&&xs.every(x=>Number.isFinite(x)&&Math.abs(x)<max);
  const date=s=>typeof s==='string' && /(Z|[+-]00:00)$/.test(s) && Number.isFinite(Date.parse(s));
  const b=d.bounds;
  if(!b||![b.west,b.east,b.south,b.north].every(Number.isFinite)
      ||!(b.west<-106.101&&b.east>-106.101&&b.south<39.474&&b.north>39.474)
      ||!okShape(d.width)||!okShape(d.height)||d.resolution_m<=0||!Number.isFinite(d.resolution_m)
      ||d.height_m!==10||!date(d.generated_at)||!date(d.cycle)
      ||Date.parse(d.generated_at)<Date.parse(d.cycle)||!okArray(d.elevation,9000)) fail();
  const center=grid(d,-106.101,39.474);
  if(center.x<0||center.x>=d.width||center.y<0||center.y>=d.height) fail();
  for(const [i,h] of d.hours.entries()){
    if(!Number.isInteger(h.lead)||h.lead<0||!date(h.valid_time)
       ||Date.parse(h.valid_time)!==Date.parse(d.cycle)+h.lead*PERIOD
       ||(i>0&&d.hours[i-1].lead+1!==h.lead)
       ||!okArray(h.u,180)||!okArray(h.v,180)) fail();
  }
  return d;
}
function freshness(d,now) {
  const cycle=Date.parse(d.cycle), generated=Date.parse(d.generated_at);
  if(d.replay) return ['Replay','Historical test run. This is an archived forecast.'];
  if(now<cycle||now+5*60000<generated) return ['Check time','The run is ahead of the device clock. Check your time settings.'];
  const end=Date.parse(d.hours.at(-1).valid_time);
  if(now>end) return ['Expired','Forecast ended '+stamp(end)+'. Showing the last run for reference.'];
  if(now-cycle>4*PERIOD) return ['Stale','The HRRR run is over four hours old. Check for a newer forecast.'];
  return ['Current',''];
}

let data, index=0, places=[], selected, playing, ageWarning='', loading=false;
let zoom=1, focus, drag, gamma=0, view;
const map=$('map'), ctx=map.getContext('2d');
function at(point) {
  return clamp(Math.floor(point.y),0,data.height-1)*data.width+clamp(Math.floor(point.x),0,data.width-1);
}
function sample(h,p) { const i=at(p);return wind(h.u[i],h.v[i]); }

// Station positions in UTM 13N from verify_breck.py. Summit labels have separate coordinates.
const stationSites = {
  CABP6:['Peak 6',404433.0,4372143.8],
  CABP8:['Peak 8',405169.9,4369814.8],
  CAHSB:['Horseshoe Bowl',406119.6,4370091.8]
};
const stationIds=Object.keys(stationSites);
function stationPoint(id) {
  const [name,e,n]=stationSites[id];
  return {name:name+' station',station:id,x:(e-data.x0)/data.resolution_m,y:data.height-(n-data.y0)/data.resolution_m};
}
function checkSummary(summary,key,d) {
  const fail=()=>{throw new Error('Station forecast mismatch')};
  if(summary.status!=='pass'||summary.replay!==false||summary.cycle!==d.cycle||summary.generated_at!==d.generated_at||
    summary.solver!==(key==='mass'?'mass_conservation':'momentum')||summary.height_m!==d.height_m||
    summary.windninja_version!==d.windninja_version||summary.vegetation!==d.vegetation||
    !Array.isArray(summary.hours)||summary.hours.length!==d.hours.length)fail();
  for(const id of stationIds){
    const [name,e,n]=stationSites[id];
    const x=Math.floor((e-d.x0)/d.resolution_m),y=Math.floor(d.height-(n-d.y0)/d.resolution_m);
    const site=summary.stations[id];
    if(site.label!==name||x<0||x>=d.width||y<0||y>=d.height||site.index!==y*d.width+x)fail();
  }
  for(const [i,h] of summary.hours.entries()){
    if(h.valid_time!==d.hours[i].valid_time||h.lead!==d.hours[i].lead)fail();
    for(const id of stationIds){
      for(const v of [h.station_locations[id],h.hrrr_at_same_cells[id]]){
        const bearing=v.from_deg_true;
        if(!Number.isFinite(v.mph)||v.mph<0||v.mph>400||
          !(bearing===null&&v.mph<=1||Number.isFinite(bearing)&&bearing>=0&&bearing<360))fail();
      }
    }
  }
  return summary;
}
let stationRun;
function showStations() {
  if(!$('stationCompare'))return;
  const current=data.hours[index];
  $('stationTime').dateTime=current.valid_time;
  $('stationTime').textContent=time.format(Date.parse(current.valid_time));
  const run=stationRun;
  const ready=run?.mass && run.cycle===data.cycle && run.generated===data.generated_at;
  const table=$('stationTable');
  table.hidden=!ready;
  $('stationMessage').hidden=!!ready;
  if(!ready){
    $('stationRows').replaceChildren();
    $('stationMessage').textContent=run?.failed?'Station comparison unavailable for this run.':'Loading station forecasts…';
    return;
  }
  const mass=run.mass.hours[index], momentum=run.momentum.hours[index];
  table.dataset.solver=activeSolver;
  for(const [i,id] of stationIds.entries()){
    let row=$('stationRows').rows[i];
    if(!row){
      row=$('stationRows').insertRow();
      row.dataset.station=id;
      const header=document.createElement('th'), button=document.createElement('button');
      header.scope='row';
      button.textContent=stationSites[id][0];
      button.onclick=()=>choose(stationPoint(id),true);
      header.append(button);row.append(header);
      for(const model of ['hrrr','mass','momentum']){
        const field=row.insertCell();
        field.dataset.model=model;
        field.append(document.createElement('strong'),document.createElement('small'));
      }
    }
    row.querySelector('button').setAttribute('aria-pressed',selected.station===id);
    const values=[mass.hrrr_at_same_cells[id],mass.station_locations[id],momentum.station_locations[id]];
    values.forEach((v,j)=>{
      const field=row.cells[j+1];
      field.firstChild.textContent=v.mph.toFixed(1);
      field.lastChild.textContent=v.from_deg_true===null?'—':Math.round(v.from_deg_true)%360+'°';
    });
  }
}
async function loadStations(d) {
  if(!$('stationCompare'))return;
  if(stationRun && !stationRun.failed && stationRun.cycle===d.cycle && stationRun.generated===d.generated_at)return;
  const run=stationRun={cycle:d.cycle,generated:d.generated_at};
  showStations();
  try{
    const [mass,momentum]=await Promise.all(['mass','momentum'].map(key=>{
      const url=new URL('summary.json',fieldUrl(key));
      url.searchParams.set('t',String(Date.parse(d.generated_at)));
      return forecastJSON(url,json=>checkSummary(json,key,d));
    }));
    if(stationRun!==run)return;
    for(const [i,h] of mass.hours.entries())for(const id of stationIds){
      const a=h.hrrr_at_same_cells[id], b=momentum.hours[i].hrrr_at_same_cells[id];
      if(a.mph!==b.mph||a.from_deg_true!==b.from_deg_true)throw new Error('Different HRRR baselines');
    }
    Object.assign(run,{mass,momentum});
  }catch{run.failed=true;}
  if(stationRun===run)showStations();
}
function updateStatus(){
  if(!data)return;
  const [state,note]=freshness(data,Date.now());
  $('state').textContent=ageWarning&&state==='Current'?'Offline':state;
  $('state').dataset.tone=ageWarning||note?'warning':'ok';
  $('notice').textContent=[note,ageWarning].filter(Boolean).join(' ');
  $('notice').hidden=!$('notice').textContent;
}

// Calculate northwest hillshade from terrain gradients in metres/metre.
// Upsampling is for smooth rendering only. Point values use the nearest cell.
function relief(d){
  const {width:w,height:h,resolution_m:r,elevation:z}=d;
  const mul=clamp(Math.ceil(760/Math.max(w,h)),1,9);
  const W=w*mul,H=h*mul, light=new Float32Array(w*h);
  const alt=(x,y)=>z[clamp(y,0,h-1)*w+clamp(x,0,w-1)];
  for(let y=0;y<h;y++)for(let x=0;x<w;x++){
    const dx=(alt(x+1,y)-alt(x-1,y))/r, dy=(alt(x,y+1)-alt(x,y-1))/r;
    light[y*w+x]=clamp(.68+.48*(.5*dx+.5*dy+.707)/Math.hypot(dx,dy,1),.56,1.17);
  }
  const shade=new Float32Array(W*H);
  // Grid samples are at pixel centers, with edge replication at the border.
  function blend(xs,i,j,fx,fy){
    return (xs[i]*(1-fx)+xs[i+1]*fx)*(1-fy)+(xs[j]*(1-fx)+xs[j+1]*fx)*fy;
  }
  const lookup=(n,m)=>Array.from({length:n},(_,i)=>{
    const u=clamp((i+.5)/mul-.5,0,m-1), base=Math.min(m-2,Math.floor(u));
    return [base,u-base];
  });
  const xx=lookup(W,w),yy=lookup(H,h);
  for(let y=0;y<H;y++)for(let x=0;x<W;x++){
    const [a,fx]=xx[x],[b,fy]=yy[y],i=b*w+a;
    const elev=blend(z,i,i+w,fx,fy);
    const slope=Math.max(Math.abs(z[i]-z[i+1]),Math.abs(z[i]-z[i+w]))/mul;
    const line=clamp(1-Math.abs(elev-100*Math.round(elev/100))/Math.max(.2,slope*1.05),0,1);
    shade[y*W+x]=blend(light,i,i+w,fx,fy)*(1-line*.18);
  }
  const layer=document.createElement('canvas');
  layer.width=W;layer.height=H;
  const context=layer.getContext('2d'), pixels=context.createImageData(W,H);
  return h=>{
    const speeds=h.u.map((u,i)=>Math.hypot(u,h.v[i])*MPH);
    for(let y=0;y<H;y++)for(let x=0;x<W;x++){
      const [a,fx]=xx[x],[b,fy]=yy[y],i=b*w+a,p=y*W+x;
      const c=color(blend(speeds,i,i+w,fx,fy));
      for(let k=0;k<3;k++)pixels.data[4*p+k]=c[k]*shade[p];
      pixels.data[4*p+3]=255;
    }
    context.putImageData(pixels,0,0);
    return layer;
  };
}
let terrain, makeFrame;
function resize() {
  if(!data||$('forecast').hidden)return;
  const {width:w,height:h}=map.getBoundingClientRect();
  if(!w||!h)return;
  const ratio=Math.min(window.devicePixelRatio||1,3);
  map.width=Math.round(w*ratio); map.height=Math.round(h*ratio);
  ctx.setTransform(map.width/w,0,0,map.height/h,0,0);
  view={w,h};
  draw();
}
function draw(){
  if(!view)return;
  const {w,h}=view, gx=data.width/zoom,gy=data.height/zoom;
  const left=clamp(focus.x-gx/2,0,data.width-gx),top=clamp(focus.y-gy/2,0,data.height-gy);
  const sx=w/gx,sy=h/gy;
  Object.assign(view,{left,top,sx,sy});
  const screen=p=>[(p.x-left)*sx,(p.y-top)*sy];
  ctx.drawImage(terrain,-left*sx,-top*sy,w*zoom,h*zoom);
  const step=w<400?31:37;
  const nx=Math.round(w/step),ny=Math.round(h/step);
  ctx.lineCap='round';ctx.lineJoin='round';
  for(let j=0;j<ny;j++)for(let i=0;i<nx;i++){
    const x=(i+.5)*w/nx,y=(j+.5)*h/ny;
    if((x<38&&y<50)||(x>w-60&&y>h-104)||(x<90&&y>h-40))continue;
    const {speed,from}=sample(data.hours[index],{x:left+x/sx,y:top+y/sy});
    if(speed<.5)continue;
    const len=clamp(11+speed*.47,12,22),stem=len/2;
    ctx.save();ctx.translate(x,y);ctx.rotate((from+180)*rad-gamma);
    ctx.beginPath();ctx.moveTo(0,stem);ctx.lineTo(0,-stem);
    ctx.moveTo(-3.5,-stem+5);ctx.lineTo(0,-stem);ctx.lineTo(3.5,-stem+5);
    ctx.strokeStyle='#ffffffab';ctx.lineWidth=3.25;ctx.stroke();
    ctx.strokeStyle='#112f39';ctx.lineWidth=1.65;ctx.stroke();ctx.restore();
  }
  view.labels=[];
  const occupied=[[0,0,35,53],[w-60,h-102,w,h],[0,h-36,95,h]];
  const collides=box=>occupied.some(q=>q[0]<box[2]&&q[2]>box[0]&&q[1]<box[3]&&q[3]>box[1]);
  const [ax,ay]=screen(selected);
  const centerVisible=ax>=0&&ax<=w&&ay>=0&&ay<=h;
  if(centerVisible){
    occupied.push([ax-10,ay-10,ax+10,ay+10]);
    ctx.beginPath();ctx.arc(ax,ay,8,0,2*Math.PI);
    ctx.lineWidth=5;ctx.strokeStyle='#112e38';ctx.stroke();
    ctx.lineWidth=2.7;ctx.strokeStyle='#fff';ctx.stroke();
    ctx.fillStyle='#112e38';ctx.beginPath();ctx.arc(ax,ay,3.1,0,2*Math.PI);ctx.fill();
  }
  ctx.textBaseline='middle';
  for(const p of [selected,...places.filter(pt=>pt!==selected)]){
    const [x,y]=screen(p), active=p===selected;
    if(x<0||x>w||y<0||y>h)continue;
    if(!active&&collides([x-4,y-4,x+4,y+4]))continue;
    if(!active){
      ctx.beginPath();ctx.arc(x,y,3.5,0,2*Math.PI);
      ctx.lineWidth=1.6;ctx.strokeStyle='#fff';ctx.stroke();ctx.fillStyle='#102e37';ctx.fill();
    }
    const v=sample(data.hours[index],p);
    const label=active?p.name+'  ·  '+v.speed.toFixed(1)+' mph  '+(v.dir==='Calm'?'':v.dir):p.name;
    ctx.font=(active?'bold ':'600 ')+(w<400?11:12)+'px system-ui, sans-serif';
    const len=Math.ceil(ctx.measureText(label).width)+12, tall=active?24:20;
    const side=p.side==='left'?0:1;
    const sides=[[x-8-len,y-tall/2],[x+8,y-tall/2]];
    const tx=clamp(x-len/2,4,w-len-4);
    const above=[tx,y-14-tall],below=[tx,y+14];
    // Keep the selected Peak 8 tag below the ridge to leave Peak 7 visible.
    const priority=p.name==='Peak 8'?[below,above]:[above,below];
    const options=active?[...priority,[x+13,y-tall/2],[x-13-len,y-tall/2]]:
      [sides[side],sides[1-side],below,above,[x+8,y-25],[x+8,y+5]];
    const match=options.find(([u,v])=>u>=2&&v>=2&&u+len<=w-2&&v+tall<=h-2&&!collides([u,v,u+len,v+tall]));
    if(!match)continue;
    const [bx,by]=match;
    occupied.push([bx-2,by-2,bx+len+2,by+tall+2]);
    view.labels.push({p,bx,by,len,tall});
    ctx.fillStyle=active?'#102e37':'#fffffff2';
    ctx.beginPath();
    if(ctx.roundRect)ctx.roundRect(bx,by,len,tall,5);else ctx.rect(bx,by,len,tall);
    ctx.fill();
    ctx.fillStyle=active?'#fff':'#102e37';
    ctx.fillText(label,bx+6,by+tall/2);
  }
  const distance=[5000,2000,1000,500,250,100,50,25].find(m=>m*sx/data.resolution_m<=80)||10;
  $('scale').textContent=distance>=1000?distance/1000+' km':distance+' m';
  $('scale').style.width=distance*sx/data.resolution_m+'px';
}

function pointInfo(){
  const a=selected, wind=sample(data.hours[index],a);
  const [lon,lat]=position(data,a.x,a.y);
  $('place').textContent=a.name;
  $('coords').textContent=lat.toFixed(4)+'° N · '+(-lon).toFixed(4)+'° W';
  $('speed').textContent=wind.speed.toFixed(1);
  $('bearing').textContent=wind.dir==='Calm'?'Calm':'From '+wind.dir+' · '+(Math.round(wind.from)%360)+'°';
  $('pointer').style.transform='rotate('+(wind.from+180)+'deg)';
  $('pointer').style.visibility=wind.dir==='Calm'?'hidden':'visible';
  Array.from($('sites').children).forEach((el,i)=>el.setAttribute('aria-pressed',places[i]===a));
  Array.from($('series').children).forEach((el,i)=>el.setAttribute('aria-current',i===index));
  showStations();
}
function series(){
  const values=data.hours.map(h=>sample(h,selected));
  const top=Math.max(5,...values.map(v=>v.speed));
  $('series').replaceChildren(...values.map((v,i)=>{
    const button=document.createElement('button');
    button.className='row';
    const t=Date.parse(data.hours[i].valid_time);
    button.setAttribute('aria-label', stamp(t)+', '+v.speed.toFixed(1)+' mph, '+(v.dir==='Calm'?'calm':'from '+v.dir));
    button.innerHTML='<span class="when"></span><span class="bar"><i></i></span><span class="val"></span><span class="from"><svg aria-hidden="true" viewBox="0 0 20 20"><path d="M10 18V3m-5 5 5-5 5 5" fill="none" stroke="currentColor" stroke-linecap="round" stroke-width="2"/></svg><span></span></span>';
    button.querySelector('.when').textContent=short.format(t);
    button.querySelector('.val').textContent=v.speed.toFixed(1);
    const bar=button.querySelector('i');
    bar.style.width=(100*v.speed/top)+'%';
    bar.style.background='rgb('+color(v.speed).join(',')+')';
    button.querySelector('.from span').textContent=v.dir;
    button.querySelector('svg').style.transform='rotate('+(v.from+180)+'deg)';
    if(v.dir==='Calm')button.querySelector('svg').style.visibility='hidden';
    button.onclick=()=>showStep(i);
    return button;
  }));
}
function stop(){
  clearInterval(playing);playing=null;
  $('play').setAttribute('aria-pressed','false');
  $('play').setAttribute('aria-label','Play forecast hours');
}
function showStep(n,auto=false){
  if(!auto)stop();
  index=clamp(n,0,data.hours.length-1);
  const step=data.hours[index],t=Date.parse(step.valid_time);
  $('valid').textContent=time.format(t);
  $('date').textContent=day.format(t);
  $('offset').textContent='+'+step.lead+' h';
  $('step').value=String(index);
  $('step').setAttribute('aria-valuetext', stamp(t));
  $('prev').disabled=index===0;
  $('next').disabled=index===data.hours.length-1;
  Array.from($('ticks').children).forEach((tick,i)=>tick.toggleAttribute('data-active',i===index));
  terrain=makeFrame(step);
  pointInfo();draw();
}
function changeZoom(n){
  zoom=clamp(n,1,4);
  $('plus').disabled=zoom===4;
  $('minus').disabled=zoom===1;
  map.classList.toggle('zoomed',zoom>1);
  focus=zoom===1?{x:data.width/2,y:data.height/2}:{x:selected.x,y:selected.y};
  draw();
}
function choose(point,center=false){
  stop();
  selected=point;
  if(center)focus={x:point.x,y:point.y};
  series();pointInfo();draw();
}
function cell(x,y) {
  return {name:'Map point',x:clamp(Math.floor(x),0,data.width-1)+.5,y:clamp(Math.floor(y),0,data.height-1)+.5};
}
map.addEventListener('pointerdown',e=>{
  if(!data||!view||!e.isPrimary||e.button!==0)return;
  map.setPointerCapture(e.pointerId);
  drag={x:e.clientX,y:e.clientY,left:view.left,top:view.top,moved:false};
});
map.addEventListener('pointermove',e=>{
  if(!drag||!e.isPrimary)return;
  const dx=e.clientX-drag.x,dy=e.clientY-drag.y;
  if(!drag.moved&&Math.hypot(dx,dy)<6)return;
  drag.moved=true;
  if(zoom>1){
    focus={x:drag.left+data.width/(2*zoom)-dx/view.sx,y:drag.top+data.height/(2*zoom)-dy/view.sy};
    draw();
  }
});
map.addEventListener('pointercancel',()=>{drag=null;});
map.addEventListener('pointerup',e=>{
  if(!drag||!e.isPrimary)return;
  if(!drag.moved){
    const box=map.getBoundingClientRect();
    const x=view.left+(e.clientX-box.left)/view.sx,y=view.top+(e.clientY-box.top)/view.sy;
    const tapX=e.clientX-box.left,tapY=e.clientY-box.top;
    const tag=view.labels.find(({bx,by,len,tall})=>tapX>=bx&&tapX<=bx+len&&tapY>=by&&tapY<=by+tall);
    const nearest=places.find(p=>Math.hypot((p.x-x)*view.sx,(p.y-y)*view.sy)<=8);
    choose(tag?.p||nearest||cell(x,y));
  }
  drag=null;
});
map.addEventListener('keydown',e=>{
  const move={ArrowUp:[0,-1],ArrowRight:[1,0],ArrowDown:[0,1],ArrowLeft:[-1,0]}[e.key];
  if(!move||!data)return;
  e.preventDefault();
  choose(cell(selected.x+move[0],selected.y+move[1]),true);
});
$('prev').onclick=()=>showStep(index-1);
$('next').onclick=()=>showStep(index+1);
$('play').onclick=()=>{
  if(playing){stop();return;}
  $('play').setAttribute('aria-label','Pause forecast hours');
  $('play').setAttribute('aria-pressed','true');
  const advance=()=>showStep((index+1)%data.hours.length,true);
  advance();playing=setInterval(advance,1400);
};
$('step').oninput=e=>showStep(Number(e.target.value));
$('plus').onclick=()=>changeZoom(zoom*2);
$('minus').onclick=()=>changeZoom(zoom/2);

function mount(d){
  const old=selected, last=data&&data.hours[index].valid_time;
  data=d;
  const projected=Number.isFinite(d.x0)&&Number.isFinite(d.y0);
  const [lon,lat]=position(d,d.width/2,d.height/2);
  gamma=projected?(lon+105)*Math.sin(lat*rad)*rad:0;
  $('plot').style.aspectRatio=d.width+' / '+d.height;
  const [x0,y0]=projected?[d.x0,d.y0]:utm(d.bounds.west,d.bounds.south);
  places=landmarks.map(([name,e,n,side])=>({name,side,x:(e-x0)/d.resolution_m,y:d.height-(n-y0)/d.resolution_m}))
    .filter(p=>p.x>=0&&p.x<d.width&&p.y>=0&&p.y<d.height);
  selected=old?.station?stationPoint(old.station):
    places.find(p=>p.name===old?.name)||(old?.name==='Map point'?cell(old.x,old.y):places[0])||cell(d.width/2,d.height/2);
  $('sites').replaceChildren(...places.map(p=>{
    const button=document.createElement('button');button.textContent=p.name;
    button.onclick=()=>choose(p,true);
    return button;
  }));
  $('ticks').replaceChildren(...d.hours.map((h,i)=>{
    const el=document.createElement('span');
    if(i===0||i===d.hours.length-1||(i%Math.ceil(d.hours.length/6)===0&&d.hours.length-1-i>=Math.ceil(d.hours.length/6))){
      el.textContent=short.format(Date.parse(h.valid_time));
    }
    return el;
  }));
  $('step').max=d.hours.length-1;
  $('play').disabled=$('step').disabled=d.hours.length<2;
  $('model-version').textContent=d.windninja_version?' · v'+d.windninja_version:'';
  $('resolution').textContent=d.resolution_m+' m';
  $('height').textContent=d.height_m+' m';
  $('solver').textContent=String(d.solver||'mass_conservation').replaceAll('_',' ');
  const init=Date.parse(d.cycle);
  $('cycle').textContent='HRRR '+cycleText(init)+' initialized '+stamp(init)+' · Valid through '+stamp(Date.parse(d.hours.at(-1).valid_time));
  $('generated').textContent='WindNinja '+(d.windninja_version?d.windninja_version+' ':'')+'generated '+stamp(Date.parse(d.generated_at));
  $('provenance').href=new URL('files/provenance.json',fieldUrl(activeSolver)).href;
  $('provenance').hidden=false;
  const atTime=d.hours.findIndex(h=>h.valid_time===last);
  const next=d.hours.findIndex(h=>Date.parse(h.valid_time)>=Date.now());
  makeFrame=relief(d);
  view=null;
  series();
  showStep(atTime>=0?atTime:next<0?d.hours.length-1:next);
  changeZoom(zoom);
  $('loading').hidden=true;$('forecast').hidden=false;
  resize();
}
// Both URLs read the same published branch. Keep failed requests within a
// short time budget and use an independent GitHub endpoint on transient errors.
async function forecastJSON(source,validate){
  const raw=new URL(source,location.href);
  const route='https://api.github.com/repos/Austfi/mountain_windninja/contents/';
  const attempts=[raw];
  if(raw.hostname==='raw.githubusercontent.com'){
    const path=raw.pathname.split('/breck-wind-data/')[1];
    if(['latest.json','momentum/latest.json','summary.json','momentum/summary.json','files/provenance.json','momentum/files/provenance.json'].includes(path)){
      const api=new URL(path,route);
      api.searchParams.set('ref','breck-wind-data');
      const retry=new URL(raw);
      retry.searchParams.set('retry',String(Math.floor(Date.now()/30000)));
      attempts.push(api,retry);
    }
  }
  let last;
  for(const [n,endpoint] of attempts.entries()){
    if(n)await new Promise(resolve=>setTimeout(resolve,n===1?250:1200));
    const ctrl=new AbortController();
    const timer=setTimeout(()=>ctrl.abort(),n?6000:7500);
    try{
      const headers=endpoint.hostname==='api.github.com'?{Accept:'application/vnd.github.raw+json'}:{};
      const r=await fetch(endpoint,{cache:'no-store',credentials:'omit',headers,signal:ctrl.signal});
      if(!r.ok)throw new Error('Forecast HTTP '+r.status);
      const json=await r.json();
      return validate(json);
    }catch(error){
      last=error;
    }finally{clearTimeout(timer);}
  }
  throw last;
}
function modelUI(){
  for(const key of ['mass','momentum']){
    $(key).setAttribute('aria-pressed',String(activeSolver===key));
    $(key).disabled=loading;
  }
  const url=new URL(location.href);
  if(activeSolver==='momentum')url.searchParams.set('solver','momentum');
  else url.searchParams.delete('solver');
  history.replaceState(null,'',url);
  for(const link of document.querySelectorAll('a[href*="/particles/"]')){
    link.href='https://austfi.github.io/breckenridge-wind/particles/'+(activeSolver==='momentum'?'?solver=momentum':'');
  }
}
async function load(target=activeSolver){
  if(typeof target!=='string')target=activeSolver;
  if(loading)return;
  loading=true;modelUI();
  if(target!==activeSolver)$('state').textContent='Loading';
  $('refresh').disabled=$('retry').disabled=true;
  try{
    const url=fieldUrl(target);
    url.searchParams.set('t',String(Math.floor(Date.now()/300000)));
    const d=await forecastJSON(url,obj=>{
      const candidate=check(obj,target);
      if(data&&(Date.parse(candidate.cycle)<Date.parse(data.cycle)||Date.parse(candidate.generated_at)<Date.parse(data.generated_at))){
        throw new Error('Older run received');
      }
      return candidate;
    });
    if(!data||target!==activeSolver||d.generated_at!==data.generated_at||d.cycle!==data.cycle){
      activeSolver=target;
      mount(d);
      try{localStorage.setItem('breck-paired-'+target,JSON.stringify(d));}catch{/* Storage is optional. */}
    }
    ageWarning='';
  }catch(error){
    console.warn('Wind forecast:',error.message);
    if(!data){
      try{
        const cached=JSON.parse(localStorage.getItem('breck-paired-'+target));
        if(cached&&Date.now()-Date.parse(cached.generated_at)<86400000){const parsed=check(cached,target);activeSolver=target;mount(parsed);}
      }catch{/* No saved forecast on this device. */}
    }
    if(data)ageWarning=target!==activeSolver?'Could not switch solvers. The last complete '+activeSolver+' map is still displayed.':'Could not refresh. The last complete run is still displayed.';
    else{
      $('state').textContent='Unavailable';$('state').dataset.tone='warning';
      $('loading-title').textContent='Forecast unavailable';
      $('loading-text').textContent='No complete Breckenridge run could be loaded. Check your connection or try again in a few minutes.';
      $('retry').hidden=false;
    }
  }finally{
    loading=false;modelUI();
    $('refresh').disabled=$('retry').disabled=false;
    updateStatus();
    if(data)loadStations(data);
  }
}
$('ramp').style.background='linear-gradient(to right,'+scale.join(',')+')';
$('values').replaceChildren(...scale.map((_,i)=>{
  const el=document.createElement('span');el.textContent=(i*interval)+(i===scale.length-1?'+':'');return el;
}));
for(const key of ['mass','momentum'])$(key).onclick=()=>load(key);
$('refresh').onclick=$('retry').onclick=()=>load();
new ResizeObserver(resize).observe($('plot'));
setInterval(updateStatus,60000);
setInterval(()=>{if(!document.hidden)load();},300000);
document.addEventListener('visibilitychange',()=>{
  if(document.hidden)stop();
  else {updateStatus();load();}
});
load();
