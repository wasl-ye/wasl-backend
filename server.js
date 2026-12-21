// WASL backend — Node, no external deps. Double-entry ledger, FCM hooks.
// Persistence: local db.json by default; if NEON_DATABASE_URL (or DATABASE_URL) is set,
// the whole state is stored in Neon Postgres (kv table, key 'db') via Neon SQL-over-HTTP,
// so it survives ephemeral filesystems (e.g. Render Free). Single instance only.
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||8790, DBF=path.join(__dirname,'db.json');
const ADMIN_TOKEN=process.env.ADMIN_TOKEN||'change-me-admin';
const defaultDb=()=>({users:[],providers:[],orders:[],services:[],ratings:[],complaints:[],chats:[],
 charges:[],withdrawals:[],locations:[],ledger:[],wallets:{},otps:{},support:[],devices:[],cities:['صنعاء','عدن','تعز','إب','الحديدة','المكلا','مأرب','ذمار'],
 ads:[],config:{commission:15,deliveryCommission:15,orderFee:0,cancelFee:0,minPrice:0}});
let db=defaultDb();
try{db={...db,...JSON.parse(fs.readFileSync(DBF,'utf8'))}}catch(e){}
// ---------- persistence: Neon Postgres (optional) or local db.json ----------
const NEON_URL=process.env.NEON_DATABASE_URL||process.env.DATABASE_URL||'';
async function fetchT(url,opts={},ms=8000){const c=new AbortController();const t=setTimeout(()=>c.abort(),ms);
 try{return await fetch(url,{...opts,signal:c.signal})}finally{clearTimeout(t)}}
function neonEndpoint(){
 if(process.env.NEON_HTTP_ENDPOINT)return process.env.NEON_HTTP_ENDPOINT; // override (tests)
 const host=new URL(NEON_URL).hostname; // ep-xxx.<region>.aws.neon.tech -> api.<region>.aws.neon.tech
 return 'https://'+host.replace(/^[^.]+\./,'api.')+'/sql';
}
async function neonSql(query,params=[]){
 const r=await fetchT(neonEndpoint(),{method:'POST',
  headers:{'Content-Type':'application/json','Neon-Connection-String':NEON_URL},
  body:JSON.stringify({query,params})},15000);
 const j=await r.json().catch(()=>({}));
 if(!r.ok)throw new Error('neon_http_'+r.status+(j.message?': '+String(j.message).slice(0,200):''));
 return j;
}
let _saveTimer=null,_savePromise=null,_saveDirty=false,_saveDirtySince=0,_saveError=null;
function flushSave(){
 if(!NEON_URL)return Promise.resolve();
 if(_savePromise)return _savePromise.then(()=>flushSave());
 if(!_saveDirty)return Promise.resolve();
 _saveDirty=false;
 _savePromise=(async()=>{
  try{
   await neonSql("INSERT INTO kv(key,value) VALUES('db',$1::jsonb) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
    [JSON.stringify(db)]);
   _saveError=null;
  }catch(e){
   _saveError=e.message;_saveDirty=true; // keep dirty and retry; never drop state silently
   console.error('Neon save failed (will retry):',e.message);
   setTimeout(()=>{flushSave()},5000).unref?.();
  }finally{_savePromise=null}
 })();
 return _savePromise.then(()=>{if(_saveDirty&&!_saveError)return flushSave()});
}
// Debounced (max ~3s) so frequent save() calls don't hammer Neon;
// SIGTERM/SIGINT flush immediately (see shutdown handler below).
function save(){
 if(!NEON_URL){fs.writeFileSync(DBF,JSON.stringify(db,null,1));return}
 if(!_saveDirty)_saveDirtySince=Date.now();
 _saveDirty=true;
 const wait=Math.max(0,Math.min(800,3000-(Date.now()-_saveDirtySince)));
 clearTimeout(_saveTimer);_saveTimer=setTimeout(()=>{flushSave()},wait);_saveTimer.unref?.();
}
async function loadFromNeon(){
 await neonSql('CREATE TABLE IF NOT EXISTS kv(key text PRIMARY KEY, value jsonb NOT NULL)');
 const j=await neonSql("SELECT value FROM kv WHERE key='db'");
 const row=j.rows&&j.rows[0];
 if(row&&row.value&&typeof row.value==='object'){
  db={...defaultDb(),...row.value};
  return 'loaded';
 }
 return 'empty'; // first run: seed Neon from whatever local db.json held
}
const id=p=>p+Date.now()+crypto.randomBytes(3).toString('hex');
function ledger(txId,entries,memo){ // double-entry: debits must equal credits
 const d=entries.reduce((s,e)=>s+(e.debit||0),0),c=entries.reduce((s,e)=>s+(e.credit||0),0);
 if(d!==c)throw new Error('unbalanced ledger '+d+' != '+c);
 entries.forEach(e=>db.ledger.push({id:id('LE'),txId,...e,memo,at:new Date().toISOString()}));}
function wallet(user){if(!db.wallets[user])db.wallets[user]={available:0,pending:0};return db.wallets[user]}
async function fcm(tokens,title,body){ // FCM hook: set FCM_SERVER_KEY + provider fcmToken
 if(!process.env.FCM_SERVER_KEY||!tokens.length){console.log('[FCM hook]',title,body,'->',tokens.length,'devices');return}
 try{await fetch('https://fcm.googleapis.com/fcm/send',{method:'POST',
  headers:{'Content-Type':'application/json',Authorization:'key='+process.env.FCM_SERVER_KEY},
  body:JSON.stringify({registration_ids:tokens,notification:{title,body}})})}catch(e){console.error(e)}}
function send(res,code,obj){res.writeHead(code,{'Content-Type':'application/json; charset=utf-8','Access-Control-Allow-Origin':'*','Access-Control-Allow-Headers':'Content-Type,Authorization','Access-Control-Allow-Methods':'GET,POST,PUT,DELETE,OPTIONS'});res.end(JSON.stringify(obj))}
function body(req){return new Promise(r=>{let s='';req.on('data',c=>s+=c);req.on('end',()=>{try{r(JSON.parse(s||'{}'))}catch(e){r({})}})})}
const server=http.createServer(async(req,res)=>{
 const u=new URL(req.url,'http://x'),p=u.pathname;
 if(req.method==='OPTIONS')return send(res,200,{});
 if(p==='/'||p==='/admin'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
  const af=[path.join(__dirname,'..','admin','index.html'),path.join(__dirname,'admin','index.html')].find(f=>fs.existsSync(f));return res.end(af?fs.readFileSync(af,'utf8'):'WASL admin missing')}
 if(p==='/health')return send(res,200,{ok:true,app:'WASL',version:'8.0',orders:db.orders.length,providers:db.providers.length,storage:NEON_URL?'neon':'local-file',savePending:_saveDirty||!!_savePromise,saveError:_saveError});
 if(p==='/privacy'||p==='/terms'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
  return res.end('<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8"><title>وَصْل</title><body style="font-family:system-ui;max-width:760px;margin:30px auto;padding:20px;line-height:1.9"><h1>'+(p==='/privacy'?'سياسة خصوصية وَصْل':'شروط استخدام وَصْل')+'</h1><p>'+(p==='/privacy'?'يجمع وَصْل الاسم ورقم الجوال والمدينة والعناوين وسجل الطلبات والمحفظة لتشغيل الخدمة فقط، ويستخدم الموقع عند السماح به لتحديد الانطلاق وتتبع الطلب النشط، ولا يبيع البيانات. حذف الحساب عبر الدعم 733936535.':'وَصْل وسيط إلكتروني يربط العميل بمقدمي خدمة مستقلين ولا يمتلك مركبات أو بضائع. العمولة الافتراضية 15%. الدفع بالتحويل (ون كاش/جيب/الكريمي) يتطلب إرفاق الإيصال ورقم العملية، ولا يُرسل الطلب لمقدمي الخدمة إلا بعد تأكيد الإدارة للدفع. شحن المحفظة يُضاف بعد تحقق الإدارة من وصول المبلغ. أول قبول يقفل الطلب.')+'</p></body></html>')}
 const isAdmin=(req.headers.authorization||'')==='Bearer '+ADMIN_TOKEN;
 try{

 // ---- auth OTP (SMS webhook hook; OTP_DEV=1 returns code for testing only) ----
 if(req.method==='POST'&&p==='/auth/otp/request'){const b=await body(req);const phone=String(b.phone||'').trim();
  if(phone.length<9)return send(res,400,{ok:false,error:'invalid phone'});
  const code=String(Math.floor(1000+Math.random()*9000));
  db.otps[phone]={hash:crypto.createHash('sha256').update(phone+':'+code).digest('hex'),
   exp:Date.now()+5*60*1000,attempts:0,name:b.name||''};save();
  if(process.env.SMS_WEBHOOK_URL){try{await fetch(process.env.SMS_WEBHOOK_URL,{method:'POST',
   headers:{'Content-Type':'application/json',...(process.env.SMS_WEBHOOK_TOKEN?{Authorization:'Bearer '+process.env.SMS_WEBHOOK_TOKEN}:{})},
   body:JSON.stringify({phone,message:'رمز تحقق وَصْل: '+code,code})})}catch(e){console.error('[SMS hook]',e)}}
  else console.log('[OTP hook] no SMS provider configured for',phone);
  return send(res,200,{ok:true,expiresIn:300,...(process.env.OTP_DEV==='1'?{devCode:code}:{})})}
 if(req.method==='POST'&&p==='/auth/otp/verify'){const b=await body(req);const phone=String(b.phone||'').trim();
  const rec=db.otps[phone];if(!rec||Date.now()>rec.exp)return send(res,400,{ok:false,error:'expired'});
  if(rec.attempts>=5)return send(res,429,{ok:false,error:'too many attempts'});
  const hash=crypto.createHash('sha256').update(phone+':'+String(b.code||'')).digest('hex');
  if(hash!==rec.hash){rec.attempts++;save();return send(res,400,{ok:false,error:'wrong code'})}
  delete db.otps[phone];
  let user=db.users.find(x=>x.phone===phone);
  if(!user){user={id:id('U'),phone,name:b.name||rec.name||'',at:new Date().toISOString()};db.users.unshift(user)}
  else if(b.name)user.name=b.name;
  user.token=crypto.randomBytes(24).toString('hex');save();
  return send(res,200,{ok:true,token:user.token,user:{id:user.id,phone:user.phone,name:user.name}})}
 if(req.method==='POST'&&p==='/devices'){const b=await body(req);b.id=id('DV');b.at=new Date().toISOString();
  db.devices.unshift(b);save();return send(res,201,{ok:true})}
 // ---- live location broadcast / tracking ----
 if(req.method==='POST'&&p==='/location'){const b=await body(req);
  const rec={phone:String(b.phone||''),provider:b.provider||'',lat:Number(b.lat),lon:Number(b.lon),
   orderId:String(b.orderId||''),at:new Date().toISOString()};
  if(!isFinite(rec.lat)||!isFinite(rec.lon))return send(res,400,{ok:false,error:'invalid coordinates'});
  db.locations=db.locations.filter(x=>x.phone!==rec.phone);db.locations.unshift(rec);
  if(db.locations.length>500)db.locations.length=500;save();return send(res,201,{ok:true,...rec})}
 if(req.method==='GET'&&p==='/location'){const oid=u.searchParams.get('orderId')||'';
  const phone=u.searchParams.get('phone')||'';
  const rec=db.locations.find(x=>(oid&&x.orderId===oid)||(phone&&x.phone===phone))||db.locations[0];
  if(!rec)return send(res,404,{ok:false,error:'no location yet'});
  return send(res,200,{ok:true,...rec})}
 if(req.method==='POST'&&p==='/support'){const b=await body(req);b.id=id('SUP');b.status='جديدة';b.at=new Date().toISOString();
  db.support.unshift(b);save();return send(res,201,b)}
 if(req.method==='GET'&&p==='/config')return send(res,200,db.config);
 if(req.method==='GET'&&p==='/cities')return send(res,200,db.cities);
 if(req.method==='GET'&&p==='/ads')return send(res,200,db.ads);
 if(req.method==='GET'&&p==='/providers'){let l=db.providers.filter(x=>x.status==='مفعّل');
  const s=u.searchParams.get('service');if(s)l=l.filter(x=>(x.type+x.service).includes(s));return send(res,200,l)}
 if(req.method==='POST'&&p==='/providers'){const b=await body(req);b.id=id('PR');b.status='قيد مراجعة الإدارة';b.at=new Date().toISOString();
  db.providers.unshift(b);save();return send(res,201,b)}
 if(req.method==='POST'&&p==='/orders'){const b=await body(req);b.id=b.id||id('WSL');
  const isTransfer=/ون كاش|جيب|الكريمي/.test(b.pay||'');
  if(isTransfer&&(b.payStatus==='قيد المراجعة'||b.status==='بانتظار تأكيد الدفع')){
   // Yemen transfer flow: order is held until admin verifies receipt + transaction number
   if(!b.payTxn||String(b.payTxn).trim().length<4)return send(res,400,{ok:false,error:'transaction number required'});
   if(!b.receiptImage)return send(res,400,{ok:false,error:'receipt image required'});
   if(db.orders.some(o=>o.id!==b.id&&o.pay===b.pay&&o.payTxn&&o.payTxn===b.payTxn&&o.status!=='ملغي'))
    return send(res,409,{ok:false,error:'duplicate transaction number for this payment method'});
   b.status='بانتظار تأكيد الدفع';b.payStatus='قيد المراجعة';b.paymentSubmittedAt=new Date().toISOString();
  }else{b.status=b.status||'بانتظار قبول مقدم خدمة';
   if(!b.payStatus)b.payStatus=/نقد/.test(b.pay||'')?'الدفع عند التنفيذ':'مؤكد'}
  const pct=db.config.commission;b.commission=Math.floor((b.amount||0)*pct/100);b.net=(b.amount||0)-b.commission;
  const existing=db.orders.findIndex(o=>o.id===b.id);
  if(existing>=0)db.orders[existing]={...db.orders[existing],...b};else db.orders.unshift(b);
  save();
  if(b.status==='بانتظار قبول مقدم خدمة'){
   const toks=db.providers.filter(x=>x.status==='مفعّل'&&x.fcmToken).map(x=>x.fcmToken);
   fcm(toks,'طلب جديد في وَصْل',(b.type||'')+' — '+(b.amount||0)+' ر.ي')}
  return send(res,201,b)}
 if(req.method==='GET'&&p==='/orders'){let l=db.orders;const s=u.searchParams.get('status');if(s)l=l.filter(x=>x.status===s);return send(res,200,l)}
 const acc=p.match(/^\/orders\/([^/]+)\/accept$/);
 if(req.method==='POST'&&acc){const b=await body(req);const o=db.orders.find(x=>x.id===acc[1]);
  if(!o)return send(res,404,{error:'not found'});
  if(o.status==='بانتظار تأكيد الدفع')return send(res,409,{error:'payment not confirmed yet',payStatus:o.payStatus});
  if(o.status!=='بانتظار قبول مقدم خدمة')return send(res,409,{error:'already accepted',provider:o.provider});
  o.status='تم القبول';o.provider=b.provider||'';save();return send(res,200,o)}
 const upd=p.match(/^\/orders\/([^/]+)$/);
 if(req.method==='POST'&&upd){const b=await body(req);const i=db.orders.findIndex(x=>x.id===upd[1]);
  if(i>=0)db.orders[i]={...db.orders[i],...b};else db.orders.unshift(b);
  const o=db.orders.find(x=>x.id===upd[1]);
  if(o&&o.status==='مكتمل'&&!o.ledgerDone){o.ledgerDone=true;const tx=id('TX');
   const debitAcct=(o.payStatus==='مؤكد'&&/ون كاش|جيب|الكريمي/.test(o.pay||''))
     ?'wasl:payment-clearing:'+o.pay:'customer:'+(o.customer||'guest');
   ledger(tx,[{account:debitAcct,debit:o.amount,credit:0},
    {account:'provider:'+(o.provider||''),debit:0,credit:o.net},
    {account:'wasl:commission',debit:0,credit:o.commission}],'order '+o.id);
   wallet('provider:'+(o.provider||'')).available+=o.net}
  save();return send(res,200,o||b)}
 if(req.method==='POST'&&p==='/wallet/charge'){const b=await body(req);
  if(db.charges.some(c=>c.txn===b.txn&&c.method===b.method))return send(res,409,{error:'duplicate transfer'});
  b.id=b.id||id('CH');b.status='قيد المراجعة';db.charges.unshift(b);save();return send(res,201,b)}
 if(req.method==='POST'&&p==='/wallet/withdraw'){const b=await body(req);b.id=b.id||id('WD');b.status='قيد المراجعة';
  db.withdrawals.unshift(b);save();return send(res,201,b)}
 if(req.method==='POST'&&['/ratings','/complaints','/chats','/services'].includes(p)){
  const b=await body(req);b.id=b.id||id('X');db[p.slice(1)].unshift(b);save();return send(res,201,b)}
 // ---- admin ----
 if(p.startsWith('/admin/')){if(!isAdmin)return send(res,401,{error:'admin token required'});
  if(req.method==='GET'&&p==='/admin/state')return send(res,200,db);
  const b=await body(req);
  if(p==='/admin/provider-status'){const pr=db.providers.find(x=>x.id===b.id);if(pr)pr.status=b.status;save();return send(res,200,pr||{})}
  if(p==='/admin/config'){db.config={...db.config,...b};save();return send(res,200,db.config)}
  if(p==='/admin/cities'){db.cities=b.cities||db.cities;save();return send(res,200,db.cities)}
  if(p==='/admin/ads'){b.id=id('AD');db.ads.unshift(b);save();return send(res,201,b)}
  if(p==='/admin/service'){if(b.delete)db.services=db.services.filter(x=>x.id!==b.id);
   else if(b.id){const i=db.services.findIndex(x=>x.id===b.id);if(i>=0)db.services[i]=b;else db.services.unshift(b)}
   else{b.id=id('SV');db.services.unshift(b)}save();return send(res,200,b)}
  if(p==='/admin/charge-approve'){const c=db.charges.find(x=>x.id===b.id);if(!c)return send(res,404,{});
   if(c.status!=='قيد المراجعة')return send(res,409,{error:'already processed'});
   c.status=b.approve?'مقبول':'مرفوض';
   if(b.approve){const tx=id('TX');ledger(tx,[{account:'wasl:cash:'+c.method,debit:c.amount,credit:0},
     {account:'customer:'+(c.user||'guest'),debit:0,credit:c.amount}],'charge '+c.txn);
    wallet('customer:'+(c.user||'guest')).available+=c.amount}
   save();return send(res,200,c)}
  if(p==='/admin/withdraw-status'){const w=db.withdrawals.find(x=>x.id===b.id);if(!w)return send(res,404,{});
   w.status=b.status;if(b.reason)w.reason=b.reason;
   if(b.status==='مكتمل'&&!w.ledgerDone){w.ledgerDone=true;const tx=id('TX');
    ledger(tx,[{account:'provider:'+(w.user||''),debit:w.amount,credit:0},
     {account:'wasl:cash:'+w.method,debit:0,credit:w.amount}],'withdraw '+w.id);
    const wal=wallet('provider:'+(w.user||''));wal.available=Math.max(0,wal.available-w.amount)}
   save();return send(res,200,w)}
  if(p==='/admin/support-status'){const t=db.support.find(x=>x.id===b.id);if(t)t.status=b.status;save();return send(res,200,t||{})}
  if(p==='/admin/order-status'){const o=db.orders.find(x=>x.id===b.id);if(o)o.status=b.status;save();return send(res,200,o||{})}
  if(p==='/admin/payment-approve'){const o=db.orders.find(x=>x.id===b.id);if(!o)return send(res,404,{error:'order not found'});
   if(o.status!=='بانتظار تأكيد الدفع'||o.payStatus!=='قيد المراجعة')
    return send(res,409,{error:'payment is not pending review',status:o.status,payStatus:o.payStatus});
   if(b.approve){o.payStatus='مؤكد';o.status='بانتظار قبول مقدم خدمة';o.paymentApprovedAt=new Date().toISOString();
    delete o.paymentRejectReason;
    const tx=id('TX');ledger(tx,[{account:'wasl:cash:'+o.pay,debit:o.amount,credit:0},
     {account:'wasl:payment-clearing:'+o.pay,debit:0,credit:o.amount}],'payment confirmed order '+o.id+' txn '+(o.payTxn||''));
    const toks=db.providers.filter(x=>x.status==='مفعّل'&&x.fcmToken).map(x=>x.fcmToken);
    fcm(toks,'طلب جديد في وَصْل',(o.type||'')+' — '+(o.amount||0)+' ر.ي');
   }else{o.payStatus='مرفوض';o.status='بانتظار تأكيد الدفع';
    o.paymentRejectReason=b.reason||'لم نتمكن من التحقق من التحويل، تأكد من الإيصال ورقم العملية وأعد الإرسال';
    o.paymentRejectedAt=new Date().toISOString()}
   save();return send(res,200,o)}
 }
 return send(res,404,{error:'not found',path:p});
 }catch(e){return send(res,500,{error:String(e.message||e)})}
});
async function start(){
 if(NEON_URL){
  let lastErr=null;
  for(let i=0;i<5;i++){
   try{const how=await loadFromNeon();console.log('Neon storage:',how);lastErr=null;break}
   catch(e){lastErr=e;console.error('Neon load attempt '+(i+1)+' failed:',e.message);
    if(i<4)await new Promise(r=>setTimeout(r,2000*(i+1)))}
  }
  if(lastErr){console.error('Neon unreachable; refusing to start with empty state.');process.exit(1)}
 }
 save();
 if(NEON_URL)await flushSave();
 server.listen(PORT,()=>console.log('WASL backend on :'+PORT+' admin at /admin '+(NEON_URL?'(Neon storage)':'(local db.json)')));
}
let _shuttingDown=false;
for(const sig of ['SIGTERM','SIGINT'])process.on(sig,async()=>{
 if(_shuttingDown)return;_shuttingDown=true;
 console.log(sig,'received; flushing state...');
 clearTimeout(_saveTimer);
 try{await Promise.race([flushSave(),new Promise(r=>setTimeout(r,4000))])}catch(e){}
 server.close(()=>process.exit(0));
 setTimeout(()=>process.exit(0),5000).unref?.();
});
start();
