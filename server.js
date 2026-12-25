'use strict';
const http = require('node:http');
const {randomInt,randomBytes} = require('node:crypto');
const {readFileSync} = require('node:fs');
const {WebSocketServer} = require('ws');
const html = readFileSync(__dirname+'/index.html');
const server = http.createServer((req,res)=>{
  res.setHeader('Cache-Control','no-store');
  const path=req.url.split('?')[0];
  if(path==='/health')return res.end('RUNSIC online v15');
  if(path!=='/'&&path!=='/index.html'){res.writeHead(404);return res.end()}
  res.setHeader('Content-Type','text/html; charset=utf-8');res.end(html);
});
const wss=new WebSocketServer({server,path:'/play',maxPayload:28500,perMessageDeflate:false});
const rooms=new Map(),protocol=15;
const send=(s,data)=>{if(s?.readyState===1)s.send(JSON.stringify(data))};
const present=r=>r.p.filter(p=>p?.s);
const active=r=>present(r).filter(p=>p.live);
function broadcast(r,m){for(const p of present(r))send(p.s,m)}
function elect(r){
  const pool=(r.pending||r.stage==='play')&&active(r).length?active(r):present(r);
  if(!pool.some(p=>p.i===r.host))r.host=(pool.find(p=>p.ready)||pool[0])?.i??-1;
}
function state(r){
  const {code,stage,level,lives,points,reason,from,checkpoint,run,result,at,listed,host}=r;
  return {type:'room',code,stage,level,lives,points,reason,from,checkpoint,run,result,at,listed,host,
    pending:!!r.pending,song:r.order[level-1],skins:r.p.map(p=>p?.skin||0),
    connected:r.p.map(p=>!!p?.s),live:r.p.map(p=>!!p?.s&&!!p.live),ready:r.p.map(p=>!!p?.s&&!!p.ready)};
}
// During a song existing participants receive membership deltas only.
function sync(r,starting=false){
  elect(r);
  const m=state(r);
  for(const p of present(r)){
    p.s.seenArt??=[]
    r.p.forEach((v,i)=>{
      const pixels=v?.pixels||null
      if(p.s.seenArt[i]!==pixels){
        send(p.s,{type:'portrait',i,pixels,photo:!!v?.photo})
        p.s.seenArt[i]=pixels
      }
    })
    if(!starting&&p.live&&(r.stage==='play'||r.pending))
      send(p.s,{type:'members',run:r.run,host:m.host,live:m.live,skins:m.skins,connected:m.connected});
    else send(p.s,m);
  }
}
function create(m){
  let code;do code=String(randomInt(100000,1000000));while(rooms.has(code));
  const order=Array.from({length:101},(_,i)=>i);
  for(let i=99;i>0;i--){let j=randomInt(i+1);[order[i],order[j]]=[order[j],order[i]]}

  const r={code,order,listed:m.listed!==false,p:Array([2,3,4].includes(m.size)?m.size:2).fill(null),host:0,
    run:0,stage:'lobby',level:1,lives:3,points:0,from:0,checkpoint:null,result:null,reason:'',active:Date.now()};
  rooms.set(code,r);return r;
}
function closeRoom(r,message){
  clearTimeout(r.timer);rooms.delete(r.code);
  for(const p of present(r)){p.s.member=null;send(p.s,{type:'error',message});p.s.close()}
}
function stop(r,reason){
  clearTimeout(r.timer);r.pending=null;r.run++;r.reason=reason;
  if(r.stage==='play'){r.stage='lobby';r.from=r.checkpoint?30:0}
  for(const p of present(r))p.live=false;
  sync(r);
}
function prepare(r,m){
  r.pending={action:m.value,totals:m.totals,second:m.second};
  const run=++r.run;
  for(const p of present(r)){p.live=p.ready;p.ack=false}
  for(const p of active(r))send(p.s,{type:'prepare',run});
  r.timer=setTimeout(()=>{
    if(!r.pending||run!==r.run)return;
    const slow=active(r).filter(p=>!p.ack);
    for(const p of slow){p.ready=false;p.live=false}
    reconcile(r,'Sin respuesta de '+slow.map(p=>'J'+(p.i+1)).join(', '));
  },10000);
}
function commit(r){
  const {action,totals,second}=r.pending;
  clearTimeout(r.timer);r.pending=null;
  if(r.stage==='result'&&r.result.ok){
    r.points-=r.result.earned;if(r.result.bonus)r.lives--;
  }
  if(action==='restart'||r.stage==='result'){r.from=0;r.checkpoint=null}
  r.frozen=null;r.stage='play';r.reason='';r.result=null;r.run++;
  r.at=Date.now()+3300+Math.max(...active(r).map(p=>p.rtt));
  for(const p of active(r)){
    let i=p.i;
    if(!r.from)p.partial=false;
    else if(r.checkpoint?.[i]==null)p.partial=true;
    p.total=p.partial?second[i]:totals[i];p.done=null;p.half=r.from?(r.checkpoint?.[i]??0):null;p.last=0;
  }
  sync(r,true);
}
function challenge13(id,level,player){
 const length=3+Math.floor((level-1)/20)
 let x=(id+1)*8797+level*2477+player*107
 const seq=[]
 while(seq.length<length){
   x=(Math.imul(x,1664525)+1013904223)>>>0
   const note=(x>>>8)%(level<=10?5:7)
   if(seq.at(-1)!==note)seq.push(note)
 }
 return seq
}
function grade13(seq,answer){
 return 100*seq.filter((note,i)=>note===answer[i]).length
}
function finish(r){
  const group=active(r),counts=r.p.map(p=>p?.live?p.done:null),totals=r.p.map(p=>p?.live?p.total:null);
  const ratio=Math.min(...group.map(p=>p.done/p.total));
  const ok=ratio>.75,bonus=ok&&[5,20,50,75].includes(r.level);
  const earned=group.reduce((a,p)=>a+p.done*100,0);
  if(ok){r.points+=earned;if(bonus)r.lives++}else r.lives--;
  r.result={counts,totals,ok,earned,bonus,reward:ratio>.90,sol:r.p.map(()=>null),tries:r.p.map(()=>0),quizUntil:r.p.map(()=>0)};r.run++;
  r.stage=!r.lives||ok&&r.level===101?'final':'result';
  r.from=0;r.checkpoint=null;
  for(const p of present(r))p.live=false;
  sync(r);
}
function checkpoint(r){
  const group=active(r);
  if(!r.from&&group.length&&group.every(p=>p.half!==null))
    r.checkpoint=r.p.map(p=>p?.live?p.half:null);
}
function reconcile(r,why){
  elect(r);
  const group=active(r);
  if((r.stage==='play'||r.pending)&&!group.length)return stop(r,why);
  if(r.pending&&group.every(p=>p.ack))return commit(r);
  if(r.stage==='play'){
    checkpoint(r);
    if(group.every(p=>p.done!==null))return finish(r);
  }else if(!r.pending)r.reason=why;
  sync(r);
}
function detach(s,voluntary){
  if(!s.member)return;
  const {r,p}=s.member;s.member=null;
  if(p.s!==s)return;
  if(r.result)r.result.quizUntil[p.i]=0;
  p.s=null;p.live=p.ready=false;p.lost=Date.now();
  if(voluntary)r.p[p.i]=null;
  if(!present(r).length)r.empty=Date.now();
  reconcile(r,'J'+(p.i+1)+(voluntary?' ha salido':' sin conexión'));
}
function join(s,m){
  const fail=message=>send(s,{type:'error',message});
  if(m.type==='create'&&rooms.size>=300)return fail('Servidor lleno. Inténtalo más tarde.');
  let r=m.type==='create'?create(m):rooms.get(m.code);
  if(!r||r.stage==='final')return fail('Sala finalizada o caducada.');
  let i=r.p.findIndex(x=>!x);
  if(m.type==='resume'){
    i=r.p.findIndex(x=>x&&x.token===m.token);
    if(i<0)return fail('La plaza ya no está disponible. Vuelve a buscar la sala.');
    const old=r.p[i].s;
    if(old){detach(old,false);old.close(4001,'Replaced')}
  }else{
    if(i<0)i=r.p.findIndex(x=>!x.s);
    if(i<0)return fail('La sala está completa.');
    r.p[i]={token:randomBytes(24).toString('hex'),i};
    if(r.checkpoint)r.checkpoint[i]=null;
    if(r.result)r.result.counts[i]=null;
  }
  const p=r.p[i];p.live=p.ready=false;p.s=s;s.member={r,p};r.empty=0;r.active=Date.now();
  if(r.stage!=='play'&&r.reason.startsWith('J'))r.reason='';
  send(s,{type:'seat',i,token:p.token,code:r.code});sync(r);
}
function handle(s,m){
  if(!m||typeof m.type!=='string')return;
  if(m.type==='ping'&&Number.isFinite(m.t)){
    if(s.member)s.member.r.active=Date.now();
    return send(s,{type:'pong',t:m.t,now:Date.now()});
  }
  if(!s.member&&m.type==='list'){
    if(Date.now()-(s.browse||0)<400)return;
    s.browse=Date.now();
    const list=[...rooms.values()].filter(r=>r.listed&&r.stage!=='final'&&present(r).length<r.p.length)
      .sort((a,b)=>b.active-a.active)
      .map(r=>({code:r.code,n:present(r).length,size:r.p.length,song:r.order[r.level-1],playing:r.stage==='play'||!!r.pending}));
    return send(s,{type:'list',list});
  }
  if(!s.member){if(['create','join','resume'].includes(m.type))join(s,m);return}
  let {r,p}=s.member,i=p.i;
  r.active=Date.now();
  if(m.type==='leave'){detach(s,true);return s.close()}
  if(['quizOpen','quizCancel','quizAnswer'].includes(m.type)){
    const q=r.result
    if(m.run!==r.run||!q||q.counts[i]==null||q.tries[i]>=2||q.sol[i]===100*challenge13(r.order[r.level-1],r.level,i).length)return
    if(m.type==='quizOpen'){
      if(!q.quizUntil[i])q.quizUntil[i]=Date.now()+63000
    }else if(m.type==='quizCancel')q.quizUntil[i]=0
    else{
      const notes=challenge13(r.order[r.level-1],r.level,i)
      if(m.attempt!==q.tries[i]+1||q.quizUntil[i]<Date.now()||!Array.isArray(m.answer)||m.answer.length!==notes.length||!m.answer.every(x=>Number.isInteger(x)&&x>=0&&x<7))return
      const best=Math.max(q.sol[i]||0,grade13(notes,m.answer)),delta=best-(q.sol[i]||0)
      q.tries[i]++;q.sol[i]=best
      if(q.tries[i]===2||best===notes.length*100)q.quizUntil[i]=0
      q.earned+=delta;r.points+=delta
    }
    sync(r);return
  }
  if(r.stage==='final')return;
  if(m.type==='unavailable'&&(m.run===r.run||m.run===r.run-1)){
    if(!p.ready)return;
    p.ready=p.live=false;
    const why={hidden:'en segundo plano',audio:'audio suspendido',clock:'reloj sin sincronizar',slow:'dispositivo sin respuesta',late:'inicio tardío',network:'red inestable',cancel:'preparación cancelada'};
    return reconcile(r,'J'+(i+1)+' · '+(why[m.why]||'pendiente de confirmar'));
  }
  if(m.run!==r.run)return;
  if(r.pending){
    if(p.live&&m.type==='ack'&&Number.isFinite(m.rtt)&&m.rtt>=0&&m.rtt<=1500){
      p.ack=true;p.rtt=Math.round(m.rtt);
      if(active(r).every(x=>x.ack))commit(r);
    }
    return;
  }
  if(r.stage!=='play'){
    if(m.type==='portrait'){
      if(typeof m.pixels!=='string'||m.pixels.length!==27648||!/^[A-Za-z0-9+/]+$/.test(m.pixels))return
      if(p.pixels===m.pixels)return
      if(Date.now()-(p.artTime||0)>5000){p.artTime=Date.now();p.artCount=0}
      if(++p.artCount>12)return
      p.pixels=m.pixels;p.photo=!!m.photo
      return sync(r)
    }
    if(m.type==='ready'){
      p.ready=!!m.value;

      if(p.ready&&r.reason.startsWith('J'))r.reason='';
      sync(r);return;
    }
    if(m.type!=='go'||i!==r.host||!p.ready||r.result?.quizUntil.some(v=>v>Date.now()))return;
    if(!present(r).every(x=>x.ready)&&!m.skip)return;
    for(const ns of [m.totals,m.second])if(!Array.isArray(ns)||ns.length!==r.p.length||ns.some(n=>!Number.isInteger(n)||n<1||n>1000))return;
    if(r.stage==='result'&&r.result.ok&&m.value==='next'){
      r.level++;r.checkpoint=null;r.from=0;r.result=null;r.reason='';r.stage='lobby';r.run++;return sync(r);
    }
    prepare(r,m);sync(r);return;
  }
  if(!p.live||p.done!==null)return;
  const elapsed=(Date.now()-r.at)/1000+r.from;
  if(m.type==='pause'&&r.frozen==null&&elapsed<59.5){
    r.frozen=Math.max(r.from,elapsed+.18);
    return broadcast(r,{type:'freeze',run:r.run,t:r.frozen,i})
  }
  if(m.type==='continue'&&r.frozen!=null&&i===r.host){
    r.at=Date.now()+450+Math.max(...active(r).map(q=>q.rtt))-1000*(r.frozen-r.from);
    r.frozen=null;
    return broadcast(r,{type:'continue',run:r.run,at:r.at})
  }
  if(m.type==='accent'&&Number.isInteger(m.index)&&m.index>=0&&m.index<p.total+(p.partial?500:0)&&Number.isFinite(m.t)&&Math.abs(m.t-elapsed)<1.5){
    for(const peer of active(r))if(peer!==p)send(peer.s,{type:'accent',run:r.run,i,index:m.index,t:m.t})
    return
  }
  if(m.type==='crash'&&elapsed>=0){if(--r.lives===0)r.stage='final';return stop(r,'Choque de J'+(i+1)+' · '+Math.min(60,elapsed).toFixed(1)+' s')}
  if(!Number.isInteger(m.count)||m.count<0||m.count>p.total)return;
  if(m.type==='half'&&elapsed>=29&&p.half===null){p.half=m.count;checkpoint(r)}
  if(m.type==='move'&&Number.isFinite(m.z)&&Number.isFinite(m.t)&&Math.abs(m.t-elapsed)<2&&Date.now()-p.last>=24){
    p.last=Date.now();
    for(const peer of active(r))if(peer!==p&&peer.s.bufferedAmount<16384)
      send(peer.s,{type:'move',i,run:r.run,t:m.t,z:Math.max(0,Math.min(9,m.z)),count:m.count});
  }
  if(m.type==='done'&&elapsed>=59){
    p.done=m.count;if(active(r).every(x=>x.done!==null))finish(r);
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
  s.on('close',()=>detach(s,false));
});
setInterval(()=>{
  const now=Date.now();
  for(let s of wss.clients){
    if(!s.alive&&now-s.pingAt>12000){s.terminate();continue}
    if(s.alive){s.alive=false;s.pingAt=now;s.ping()}
  }
  for(const r of rooms.values()){
    if(r.result?.quizUntil.some(v=>v&&v<=now)){
      r.result.quizUntil=r.result.quizUntil.map(v=>v>now?v:0);sync(r)
    }
    if(r.empty&&now-r.empty>120000||now-r.active>1200000)closeRoom(r,'La sala ha caducado.');
    else if(r.stage==='play'&&r.frozen==null&&now>r.at+(66-r.from)*1000){
      for(const p of active(r))if(p.done===null)p.live=p.ready=false;
      reconcile(r,'Fin de espera');
    }
  }
},2000).unref();
server.listen(Number(process.env.PORT)||3000,'0.0.0.0',()=>console.log('RUNSIC online',server.address().port));
