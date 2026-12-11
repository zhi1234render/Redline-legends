const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,MAX=6;
const srv=http.createServer((q,r)=>{
  if(q.url==='/healthz'){r.writeHead(200);return r.end('ok')}
  r.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-cache'});
  r.end(fs.readFileSync(path.join(__dirname,'index.html')));
});
const wss=new WebSocketServer({server:srv,path:'/ws',maxPayload:4096});
const rooms=new Map();let nid=1;
const clean=c=>{c=c||{};return{n:String(c.n||'Car').slice(0,12),c:/^#[0-9a-f]{6}$/i.test(c.c)?c.c:'#ffffff',r:'SABCD'.includes(c.r)&&c.r?c.r:'D',t:Math.min(40,+c.t||0)}};
const tx=(ws,o)=>{if(ws.readyState===1)ws.send(JSON.stringify(o))};
const others=(rm,me,o)=>rm.p.forEach(p=>{if(p!==me)tx(p.ws,o)});
const pub=p=>({id:p.id,name:p.name,slot:p.slot,car:p.car});
wss.on('connection',ws=>{
  let me=null,rm=null;ws.isAlive=true;ws.on('pong',()=>{ws.isAlive=true});
  ws.on('message',d=>{
    let m;try{m=JSON.parse(d)}catch(e){return}
    if(m.t==='join'&&!me){
      const code=String(m.room||'lobby').replace(/[^\w-]/g,'').slice(0,16)||'lobby';
      const room=rooms.get(code)||{code,p:new Set(),racing:false};
      if(room.p.size>=MAX)return tx(ws,{t:'err',m:'Room is full'});
      if(room.racing)return tx(ws,{t:'err',m:'Race in progress, try again soon'});
      rm=room;rooms.set(code,rm);
      const used=new Set([...rm.p].map(p=>p.slot));let slot=0;while(used.has(slot))slot++;
      me={ws,id:nid++,name:String(m.name||'Racer').slice(0,14),slot,car:clean(m.car),inRace:false};
      rm.p.add(me);
      tx(ws,{t:'joined',id:me.id,slot,players:[...rm.p].map(pub)});
      others(rm,me,{t:'pj',p:pub(me)});return;
    }
    if(!me)return;
    if(m.t==='s')others(rm,me,{t:'s',id:me.id,p:+m.p||0,x:Math.max(-1.1,Math.min(1.1,+m.x||0)),v:Math.max(0,Math.min(30000,+m.v||0))});
    else if(m.t==='meta'){me.car=clean(m.car);others(rm,me,{t:'pm',id:me.id,car:me.car})}
    else if(m.t==='start'&&!rm.racing){
      rm.racing=true;rm.p.forEach(p=>{p.inRace=true});
      const o={t:'go',tr:Math.max(0,Math.min(2,m.tr|0))};rm.p.forEach(p=>tx(p.ws,o));
      rm.timer=setTimeout(()=>{rm.racing=false},10*60*1000);
    }else if(m.t==='lobby'){
      me.inRace=false;
      if(![...rm.p].some(p=>p.inRace)){rm.racing=false;clearTimeout(rm.timer)}
    }
  });
  ws.on('close',()=>{
    if(!me)return;
    rm.p.delete(me);others(rm,me,{t:'pl',id:me.id});
    if(!rm.p.size){clearTimeout(rm.timer);rooms.delete(rm.code)}
    else if(![...rm.p].some(p=>p.inRace))rm.racing=false;
  });
});
setInterval(()=>wss.clients.forEach(w=>{if(!w.isAlive)return w.terminate();w.isAlive=false;w.ping()}),30000);
srv.listen(PORT,()=>console.log('Redline Legends listening on '+PORT));
