'use strict';
const http = require('node:http');
const {randomInt,randomBytes} = require('node:crypto');
const {readFileSync} = require('node:fs');
const {WebSocketServer} = require('ws');
const html = readFileSync(__dirname+'/index.html');
const server = http.createServer((req,res)=>{
  res.setHeader('Cache-Control','no-store');
  const path=req.url.split('?')[0];
  if(path==='/health')return res.end('RUNSIC online v4');
  if(path!=='/'&&path!=='/index.html'){res.writeHead(404);return res.end()}
  res.setHeader('Content-Type','text/html; charset=utf-8');res.end(html);
});
const wss=new WebSocketServer({server,path:'/play',maxPayload:2048,perMessageDeflate:false});
const rooms=new Map(), protocol=4;
const send=(s,data)=>{if(s?.readyState===1)s.send(JSON.stringify(data))};
function broadcast(r,msg){for(const p of r.p)send(p?.s,msg)}
function sync(r){
  const {code,stage,level,lives,points,reason,from,checkpoint,run,result,choice,at}=r;
  broadcast(r,{type:'room',skins:r.p.map(p=>p?.skin||0),listed:r.listed,code,stage,level,lives,points,reason,from,checkpoint,run,result,choice,at,
    song:r.order[level-1],connected:r.p.map(p=>!!p?.s),ready:r.p.map(p=>!!p?.ready)});
}

// A new run is committed only after every peer has confirmed its local clocks.
function prepare(r,m){
  r.pending={action:m.value,totals:m.totals};
  const run=++r.run;
  for(const p of r.p)p.ack=false;
  broadcast(r,{type:'prepare',run});
  r.timer=setTimeout(()=>{
    if(!r.pending||run!==r.run)return;
    const slow=r.p.filter(p=>p&&!p.ack);
    for(const p of slow)p.ready=false;
    stop(r,'Sin respuesta de '+slow.map(p=>'J'+(p.i+1)).join(', '));
  },10000);
}
function commit(r){
  const {action,totals}=r.pending;
  clearTimeout(r.timer);r.pending=null;
  r.p.forEach((p,j)=>p.total=totals[j]);
  r.choice=action==='restart'?'restart':'retry';
  if(r.stage==='result'&&r.result.ok){
    r.points-=r.result.earned;if(r.result.bonus)r.lives--;
  }
  begin(r);
}
function stop(r,reason){
  if(r.pending){clearTimeout(r.timer);r.pending=null;r.run++}

  r.reason=reason;
  if(r.stage==='play'){
    r.stage='lobby'; r.run++;
    r.from=r.checkpoint?30:0; r.choice='retry';
  }
  sync(r);
}
function closeRoom(r,message){
  clearTimeout(r.timer);rooms.delete(r.code);
  for(const p of r.p)if(p?.s){p.s.member=null;send(p.s,{type:'error',message});p.s.close()}
}
function create(m){
  let code;do code=String(randomInt(100000,1000000));while(rooms.has(code));
  const order=Array.from({length:100},(_,i)=>i);
  for(let i=99;i>0;i--){let j=randomInt(i+1);[order[i],order[j]]=[order[j],order[i]]}
  const r={code,order,listed:m.listed!==false,p:Array([2,3,4].includes(m.size)?m.size:2).fill(null),run:0,stage:'lobby',level:1,lives:3,points:0,from:0,
    checkpoint:null,result:null,reason:'',choice:'retry',active:Date.now()};
  rooms.set(code,r);return r;
}
function join(s,m){
  const fail=message=>send(s,{type:'error',message});
  if(m.type==='create'&&rooms.size>=300)return fail('Servidor lleno. Inténtalo más tarde.');
  let r=m.type==='create'?create(m):rooms.get(m.code);
  if(!r)return fail('Sala inexistente o caducada. Crea otra sala.');
  let i=m.type==='create'?0:r.p.findIndex(x=>!x),p=r.p[i];
  if(m.type==='resume'){
    i=r.p.findIndex(x=>x&&x.token===m.token);
    if(i<0)return fail('La sesión ha caducado.');
    p=r.p[i];
    if(p.s){p.s.member=null;p.s.close(4001,"Replaced");stop(r,'Se ha recuperado la conexión.')}
  }else if(i<0||p)return fail('La sala está completa.');
  else p=r.p[i]={token:randomBytes(24).toString('hex'),i,ready:false};
  p.ready=false;p.s=s;s.member={r,p};r.active=Date.now();
  send(s,{type:'seat',i,token:p.token,code:r.code});sync(r);
}
function begin(r){
  if(r.choice==='next'){
    r.level++;r.checkpoint=null;r.from=0;r.result=null;r.reason='';r.choice='retry';r.stage='lobby';
    r.run++;return sync(r);
  }
  if(r.choice==='restart'||r.stage==='result'){r.from=0;r.checkpoint=null}
  r.choice='retry';r.stage='play';r.reason='';r.result=null;r.run++;
  r.at=Date.now()+3300+Math.min(1500,Math.max(...r.p.map(p=>p.rtt)));
  for(let p of r.p){p.done=null;p.half=r.checkpoint?.[p.i]??null;p.last=0}
  sync(r);
}
function finish(r){
  const counts=r.p.map(p=>p.done),totals=r.p.map(p=>p.total);
  const ratio=Math.min(...counts.map((n,i)=>n/totals[i]));
  const ok=ratio>.75,bonus=ok&&[5,20,50,75].includes(r.level);
  const earned=counts.reduce((a,b)=>a+b,0)*100;
  if(ok){r.points+=earned;if(bonus)r.lives++}else r.lives--;
  r.result={counts,totals,ok,earned,bonus,reward:ratio>.90};r.run++;
  r.stage=!r.lives||ok&&r.level===100?'final':'result';
  r.choice=ok?'next':'restart';r.from=0;r.checkpoint=null;sync(r);
}
function handle(s,m){
  if(!m||typeof m.type!=='string')return;
  if(m.type==='ping'&&Number.isFinite(m.t))return send(s,{type:'pong',t:m.t,now:Date.now()});
  if(!s.member&&m.type==='list'){
    if(Date.now()-(s.browse||0)<500)return;
    s.browse=Date.now();
    const list=[...rooms.values()].filter(r=>r.listed&&r.p[0]?.s&&r.p.includes(null)).slice(0,40)
      .map(r=>({code:r.code,n:r.p.filter(Boolean).length,size:r.p.length,song:r.order[r.level-1]}));
    return send(s,{type:'list',list});
  }
  if(!s.member){if(['create','join','resume'].includes(m.type))join(s,m);return}
  let {r,p}=s.member,i=p.i;
  r.active=Date.now();
  if(m.type==='leave'){
    if(i===0)return closeRoom(r,'El anfitrión ha cerrado la sala.');
    s.member=null;r.p[i]=null;s.close();
    stop(r,'J'+(i+1)+' ha salido. Invita a otro jugador.');return;
  }
  if(r.stage==='final')return;
  if(m.type==='unavailable'&&(m.run===r.run||m.run===r.run-1)){
    if(!p.ready)return;
    p.ready=false;
    const why={hidden:'en segundo plano',audio:'audio suspendido',clock:'reloj sin sincronizar',slow:'dispositivo sin respuesta',late:'inicio tardío',network:'red inestable',cancel:'preparación cancelada'};
    return stop(r,'J'+(i+1)+' · '+(why[m.why]||'pendiente de confirmar'));
  }
  if(m.run!==r.run)return;
  if(r.pending){
    if(m.type==='ack'&&Number.isFinite(m.rtt)&&m.rtt>=0&&m.rtt<=1500){
      p.ack=true;p.rtt=Math.round(m.rtt);
      if(r.p.every(x=>x?.s&&x.ready&&x.ack))commit(r);
    }
    return;
  }
  if(r.stage!=='play'){
    if(m.type==='ready'){
      p.ready=!!m.value;
      if(Number.isInteger(m.skin)&&m.skin>=0&&m.skin<103)p.skin=m.skin;
      if(r.p.every(x=>x?.s))r.reason=r.reason.startsWith('J')?'':r.reason;
      sync(r);return;
    }
    if(m.type!=='go'||i!==0||!r.p.every(x=>x?.s&&x.ready))return;
    if(!Array.isArray(m.totals)||m.totals.length!==r.p.length||m.totals.some(n=>!Number.isInteger(n)||n<1||n>1000))return;
    if(r.stage==='result'&&r.result.ok&&m.value==='next'){
      r.choice='next';begin(r);return;
    }
    prepare(r,m);return;
  }
  const elapsed=(Date.now()-r.at)/1000+r.from;
  if(m.type==='pause')return stop(r,'Pausa de J'+(i+1));
  if(m.type==='crash'&&elapsed>=0)return stop(r,'Choque de J'+(i+1)+' · '+Math.min(60,elapsed).toFixed(1)+' s');
  if(!Number.isInteger(m.count)||m.count<0||m.count>p.total)return;
  if(m.type==='half'&&elapsed>=29&&p.half===null){
    p.half=m.count;
    if(r.p.every(x=>x.half!==null))r.checkpoint=r.p.map(x=>x.half);
  }
  if(m.type==='move'&&Number.isFinite(m.z)&&Number.isFinite(m.t)&&Math.abs(m.t-elapsed)<2&&Date.now()-p.last>=24){
    p.last=Date.now();
    for(const peer of r.p)if(peer!==p&&peer.s&&peer.s.bufferedAmount<16384)
      send(peer.s,{type:'move',i,run:r.run,t:m.t,z:Math.max(0,Math.min(9,m.z)),count:m.count});
  }
  if(m.type==='done'&&elapsed>=59&&p.done===null){
    p.done=m.count;if(r.p.every(x=>x.done!==null))finish(r);
  }
}
wss.on('connection',s=>{
  if(wss.clients.size>700)return s.close();
  send(s,{type:'hello',protocol});s.alive=true;s.since=Date.now();s.rate=0;s.limit=Date.now();
  s.on('error',()=>s.terminate());s.on('pong',()=>s.alive=true);
  s.on('message',(buf,binary)=>{
    if(Date.now()-s.limit>1000){s.rate=0;s.limit=Date.now()}
    if(binary||++s.rate>90)return s.close(1008);
    let m;try{m=JSON.parse(buf)}catch{return s.close(1007)}
    handle(s,m);
  });
  s.on('close',()=>{
    if(!s.member)return;
    const {r,p}=s.member;p.s=null;p.ready=false;p.lost=Date.now();
    stop(r,'J'+(p.i+1)+' sin conexión. Esperando su regreso…');
  });
});
setInterval(()=>{
  const now=Date.now();
  for(let s of wss.clients){
    if((!s.alive&&now-s.pingAt>15000)||(!s.member&&now-s.since>180000)){s.terminate();continue}
    if(s.alive){s.alive=false;s.pingAt=now;s.ping()}
  }
  for(let r of rooms.values()){
    if(now-r.active>1200000||r.p[0]&&!r.p[0].s&&now-r.p[0].lost>120000)closeRoom(r,'La sala ha caducado.');
    else if(r.p.some(p=>p&&!p.s&&now-p.lost>120000)){
      r.p=r.p.map(p=>p&&!p.s&&now-p.lost>120000?null:p);
      stop(r,'Plaza libre. Invita a otro jugador.');
    }
    else if(r.stage==='play'&&now>r.at+(70-r.from)*1000)stop(r,'Conexión interrumpida');
  }
},6000).unref();
server.listen(Number(process.env.PORT)||3000,'0.0.0.0',()=>console.log('RUNSIC online',server.address().port));
