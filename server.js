// WASL backend v11 — real matching only: no simulated drivers/providers, ever.
// Orders are broadcast only to registered, admin-approved, available providers;
// the first real provider to accept is shown to the customer with their real
// registered name/phone/vehicle. Until then the order has NO provider name.
// Persistence: Neon Postgres via NEON_DATABASE_URL/DATABASE_URL, else db.json.
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||8790, DBF=path.join(__dirname,'db.json');
const ADMIN_TOKEN=process.env.ADMIN_TOKEN||'change-me-admin';
const defaultDb=()=>({users:[],providers:[],orders:[],services:[],ratings:[],complaints:[],chats:[],
 charges:[],withdrawals:[],locations:[],ledger:[],wallets:{},otps:{},support:[],devices:[],
 cities:['صنعاء','عدن','تعز','إب','الحديدة','المكلا','مأرب','ذمار'],
 ads:[],config:{commission:15,deliveryCommission:15,orderFee:0,cancelFee:0,minPrice:0}});
let db=defaultDb();
try{db={...db,...JSON.parse(fs.readFileSync(DBF,'utf8'))}}catch(e){}
// ---------- persistence: Neon Postgres (optional) or local db.json ----------
const NEON_URL=process.env.NEON_DATABASE_URL||process.env.DATABASE_URL||'';
async function fetchT(url,opts={},ms=8000){const c=new AbortController();const t=setTimeout(()=>c.abort(),ms);
 try{return await fetch(url,{...opts,signal:c.signal})}finally{clearTimeout(t)}}
function neonEndpoint(){
 if(process.env.NEON_HTTP_ENDPOINT)return process.env.NEON_HTTP_ENDPOINT;
 const host=new URL(NEON_URL).hostname;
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
   _saveError=e.message;_saveDirty=true;
   console.error('Neon save failed (will retry):',e.message);
   setTimeout(()=>{flushSave()},5000).unref?.();
  }finally{_savePromise=null}
 })();
 return _savePromise.then(()=>{if(_saveDirty&&!_saveError)return flushSave()});
}
function save(){
 if(!NEON_URL){try{fs.writeFileSync(DBF,JSON.stringify(db,null,1))}catch(e){console.error(e)}return}
 if(!_saveDirty)_saveDirtySince=Date.now();
 _saveDirty=true;
 const wait=Math.max(0,Math.min(800,3000-(Date.now()-_saveDirtySince)));
 clearTimeout(_saveTimer);_saveTimer=setTimeout(()=>{flushSave()},wait);_saveTimer.unref?.();
}
async function loadFromNeon(){
 await neonSql('CREATE TABLE IF NOT EXISTS kv(key text PRIMARY KEY, value jsonb NOT NULL)');
 const j=await neonSql("SELECT value FROM kv WHERE key='db'");
 const row=j.rows&&j.rows[0];
 if(row&&row.value&&typeof row.value==='object'){db={...defaultDb(),...row.value};return 'loaded'}
 return 'empty';
}
const id=p=>p+Date.now()+crypto.randomBytes(3).toString('hex');
const nowISO=()=>new Date().toISOString();
function ledger(txId,entries,memo){
 const d=entries.reduce((s,e)=>s+(e.debit||0),0),c=entries.reduce((s,e)=>s+(e.credit||0),0);
 if(d!==c)throw new Error('unbalanced ledger '+d+' != '+c);
 entries.forEach(e=>db.ledger.push({id:id('LE'),txId,...e,memo,at:nowISO()}));}
function wallet(user){if(!db.wallets[user])db.wallets[user]={available:0,pending:0};return db.wallets[user]}
// ---------- FCM (HTTP v1 via service account, or legacy server key) ----------
let _fcmTok=null,_fcmTokExp=0;
async function fcmAccessToken(){
 const raw=process.env.FCM_SERVICE_ACCOUNT_JSON||'';
 const file=process.env.FCM_SERVICE_ACCOUNT_FILE||'';
 let sa=null;
 try{sa=raw?JSON.parse(raw):(file&&fs.existsSync(file)?JSON.parse(fs.readFileSync(file,'utf8')):null)}catch(e){}
 if(!sa)return null;
 if(_fcmTok&&Date.now()<_fcmTokExp-60000)return {tok:_fcmTok,project:sa.project_id};
 const b64=o=>Buffer.from(JSON.stringify(o)).toString('base64url');
 const iat=Math.floor(Date.now()/1000);
 const unsigned=b64({alg:'RS256',typ:'JWT'})+'.'+b64({iss:sa.client_email,
  scope:'https://www.googleapis.com/auth/firebase.messaging',
  aud:'https://oauth2.googleapis.com/token',iat,exp:iat+3600});
 const sig=crypto.createSign('RSA-SHA256').update(unsigned).sign(sa.private_key,'base64url');
 const r=await fetchT('https://oauth2.googleapis.com/token',{method:'POST',
  headers:{'Content-Type':'application/x-www-form-urlencoded'},
  body:'grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion='+unsigned+'.'+sig});
 const j=await r.json().catch(()=>({}));
 if(!j.access_token)throw new Error('fcm oauth failed');
 _fcmTok=j.access_token;_fcmTokExp=Date.now()+(j.expires_in||3600)*1000;
 return {tok:_fcmTok,project:sa.project_id};
}
async function fcm(tokens,title,body,data={}){
 tokens=[...new Set(tokens.filter(Boolean))];
 if(!tokens.length)return;
 try{
  const auth=await fcmAccessToken();
  if(auth){
   for(const t of tokens)await fetchT('https://fcm.googleapis.com/v1/projects/'+auth.project+'/messages:send',
    {method:'POST',headers:{'Content-Type':'application/json',Authorization:'Bearer '+auth.tok},
     body:JSON.stringify({message:{token:t,notification:{title,body},
      data:Object.fromEntries(Object.entries(data).map(([k,v])=>[k,String(v)])),
      android:{priority:'high'}}})});
   return;
  }
  if(process.env.FCM_SERVER_KEY){
   await fetchT('https://fcm.googleapis.com/fcm/send',{method:'POST',
    headers:{'Content-Type':'application/json',Authorization:'key='+process.env.FCM_SERVER_KEY},
    body:JSON.stringify({registration_ids:tokens,notification:{title,body},data})});
   return;
  }
  console.log('[FCM not configured]',title,'->',tokens.length,'devices (polling fallback active)');
 }catch(e){console.error('[FCM]',e.message)}
}
const fcmConfigured=()=>!!(process.env.FCM_SERVICE_ACCOUNT_JSON||process.env.FCM_SERVICE_ACCOUNT_FILE||process.env.FCM_SERVER_KEY);
// ---------- auth ----------
function hashPass(pass,salt){return crypto.scryptSync(String(pass),salt,32).toString('hex')}
function setPassword(user,pass){user.passSalt=crypto.randomBytes(16).toString('hex');user.passHash=hashPass(pass,user.passSalt)}
function checkPassword(user,pass){
 if(!user.passHash||!user.passSalt)return false;
 const h=Buffer.from(hashPass(pass,user.passSalt),'hex'),s=Buffer.from(user.passHash,'hex');
 return h.length===s.length&&crypto.timingSafeEqual(h,s)}
function newToken(user){user.token=crypto.randomBytes(24).toString('hex');return user.token}
function authUser(req){
 const h=req.headers.authorization||'';
 const tok=h.startsWith('Bearer ')?h.slice(7):(req.headers['x-auth-token']||'');
 if(!tok)return null;
 return db.users.find(x=>x.token&&x.token===tok)||null;
}
const providerOf=user=>user?db.providers.find(x=>x.userId===user.id||x.phone===user.phone):null;
function publicUser(u){return {id:u.id,phone:u.phone,name:u.name||'',wallet:wallet('customer:'+u.phone).available}}
function publicProvider(pr){if(!pr)return null;
 const {passHash,passSalt,token,...rest}=pr;return rest}
// ---------- order matching ----------
function orderCategory(o){
 if(o.category)return o.category;
 const t=o.type||'';
 if(t.includes('مشوار'))return 'ride';
 if(t.includes('توصيل'))return 'delivery';
 if(t.includes('تسوق'))return 'shopping';
 return 'home';
}
function providerMatches(pr,o){
 if(!pr||pr.status!=='مفعّل'||pr.available===false)return false;
 if(o.targetProviderId)return o.targetProviderId===pr.id;
 if(o.city&&pr.city&&o.city!==pr.city)return false;
 const cat=orderCategory(o),type=pr.type||'',svc=(pr.service||'')+' '+type;
 if(cat==='ride')return type.includes('سائق');
 if(cat==='delivery'||cat==='shopping')return type.includes('مندوب')||type.includes('سائق');
 // home / professional services: profession match or general home provider
 const want=(o.service||o.type||'').trim();
 return svc.includes(want)||type.includes('منزلية')||type.includes('مهنية');
}
function providerLocation(pr){
 const rec=db.locations.find(x=>x.providerId===pr.id);
 if(!rec)return null;
 return {lat:rec.lat,lon:rec.lon,at:rec.at,fresh:Date.now()-new Date(rec.at).getTime()<180000};
}
function orderView(o,role){
 const v={...o};
 if(role==='customer'){delete v.commission;delete v.net;delete v.receiptImage;delete v.rejected}
 if(role==='provider'){delete v.receiptImage}
 if(o.providerId){
  const pr=db.providers.find(x=>x.id===o.providerId);
  if(pr){v.provider=pr.name;v.providerPhone=pr.phone;v.providerVehicle=pr.vehicle||'';
   v.providerType=pr.type;v.providerArea=pr.area||'';
   const loc=providerLocation(pr);if(loc)v.providerLocation=loc}
 }else{v.provider='';v.providerPhone='';v.providerVehicle=''}
 return v;
}
function send(res,code,obj){res.writeHead(code,{'Content-Type':'application/json; charset=utf-8','Access-Control-Allow-Origin':'*','Access-Control-Allow-Headers':'Content-Type,Authorization,X-Auth-Token','Access-Control-Allow-Methods':'GET,POST,PUT,DELETE,OPTIONS'});res.end(JSON.stringify(obj))}
function body(req){return new Promise(r=>{let s='';req.on('data',c=>s+=c);req.on('end',()=>{try{r(JSON.parse(s||'{}'))}catch(e){r({})}})})}
const cleanPhone=p=>String(p||'').replace(/[^\d+]/g,'').trim();

const server=http.createServer(async(req,res)=>{
 const u=new URL(req.url,'http://x'),p=u.pathname;
 if(req.method==='OPTIONS')return send(res,200,{});
 if(p==='/'||p==='/admin'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
  const af=[path.join(__dirname,'..','admin','index.html'),path.join(__dirname,'admin','index.html')].find(f=>fs.existsSync(f));
  return res.end(af?fs.readFileSync(af,'utf8'):'WASL admin missing')}
 if(p==='/health')return send(res,200,{ok:true,app:'WASL',version:'11.0',
  orders:db.orders.length,providers:db.providers.length,
  approvedProviders:db.providers.filter(x=>x.status==='مفعّل').length,
  storage:NEON_URL?'neon':'local-file',fcm:fcmConfigured(),
  sms:!!process.env.SMS_WEBHOOK_URL,
  savePending:_saveDirty||!!_savePromise,saveError:_saveError});
 if(p==='/privacy'||p==='/terms'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
  return res.end('<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8"><title>وَصْل</title><body style="font-family:system-ui;max-width:760px;margin:30px auto;padding:20px;line-height:1.9"><h1>'+(p==='/privacy'?'سياسة خصوصية وَصْل':'شروط استخدام وَصْل')+'</h1><p>'+(p==='/privacy'?'يجمع وَصْل الاسم ورقم الجوال والمدينة والعناوين وسجل الطلبات والمحفظة لتشغيل الخدمة فقط، ويستخدم الموقع عند السماح به لتحديد الانطلاق وتتبع الطلب النشط، ولا يبيع البيانات. حذف الحساب عبر الدعم 733936535.':'وَصْل وسيط إلكتروني يربط العميل بمقدمي خدمة مستقلين معتمدين ولا يمتلك مركبات أو بضائع. لا يظهر اسم مقدم الخدمة إلا بعد قبوله الحقيقي للطلب. العمولة الافتراضية 15%. الدفع بالتحويل (ون كاش/جيب/الكريمي) يتطلب إرفاق الإيصال ورقم العملية، ولا يُرسل الطلب لمقدمي الخدمة إلا بعد تأكيد الإدارة للدفع. شحن المحفظة يُضاف بعد تحقق الإدارة من وصول المبلغ. أول قبول حقيقي يقفل الطلب.')+'</p></body></html>')}
 const isAdmin=(req.headers.authorization||'')==='Bearer '+ADMIN_TOKEN;
 const user=authUser(req);
 try{
 // ---- account: phone + password (real, works without SMS) ----
 if(req.method==='POST'&&p==='/auth/register'){const b=await body(req);
  const phone=cleanPhone(b.phone),name=String(b.name||'').trim();
  if(phone.length<9)return send(res,400,{ok:false,error:'invalid phone'});
  if(!name)return send(res,400,{ok:false,error:'name required'});
  if(String(b.password||'').length<6)return send(res,400,{ok:false,error:'password too short'});
  if(db.users.some(x=>x.phone===phone))return send(res,409,{ok:false,error:'account exists, login instead'});
  const nu={id:id('U'),phone,name,at:nowISO()};setPassword(nu,b.password);newToken(nu);
  db.users.unshift(nu);save();
  return send(res,201,{ok:true,token:nu.token,user:publicUser(nu),provider:publicProvider(providerOf(nu))})}
 if(req.method==='POST'&&p==='/auth/login'){const b=await body(req);
  const phone=cleanPhone(b.phone);const nu=db.users.find(x=>x.phone===phone);
  if(!nu||!checkPassword(nu,b.password||''))
   return send(res,401,{ok:false,error:'wrong phone or password'});
  newToken(nu);save();
  return send(res,200,{ok:true,token:nu.token,user:publicUser(nu),provider:publicProvider(providerOf(nu))})}
 // ---- OTP (only meaningful when an SMS provider webhook is configured) ----
 if(req.method==='POST'&&p==='/auth/otp/request'){const b=await body(req);const phone=cleanPhone(b.phone);
  if(phone.length<9)return send(res,400,{ok:false,error:'invalid phone'});
  if(!process.env.SMS_WEBHOOK_URL&&process.env.OTP_DEV!=='1')
   return send(res,501,{ok:false,error:'sms_not_configured',
    message:'خدمة الرسائل غير مفعلة بعد، استخدم الدخول برقم الجوال وكلمة المرور'});
  const code=String(Math.floor(1000+Math.random()*9000));
  db.otps[phone]={hash:crypto.createHash('sha256').update(phone+':'+code).digest('hex'),
   exp:Date.now()+5*60*1000,attempts:0,name:b.name||''};save();
  if(process.env.SMS_WEBHOOK_URL){try{await fetchT(process.env.SMS_WEBHOOK_URL,{method:'POST',
   headers:{'Content-Type':'application/json',...(process.env.SMS_WEBHOOK_TOKEN?{Authorization:'Bearer '+process.env.SMS_WEBHOOK_TOKEN}:{})},
   body:JSON.stringify({phone,message:'رمز تحقق وَصْل: '+code,code})})}catch(e){console.error('[SMS hook]',e.message)}}
  return send(res,200,{ok:true,expiresIn:300,...(process.env.OTP_DEV==='1'?{devCode:code}:{})})}
 if(req.method==='POST'&&p==='/auth/otp/verify'){const b=await body(req);const phone=cleanPhone(b.phone);
  const rec=db.otps[phone];if(!rec||Date.now()>rec.exp)return send(res,400,{ok:false,error:'expired'});
  if(rec.attempts>=5)return send(res,429,{ok:false,error:'too many attempts'});
  const hash=crypto.createHash('sha256').update(phone+':'+String(b.code||'')).digest('hex');
  if(hash!==rec.hash){rec.attempts++;save();return send(res,400,{ok:false,error:'wrong code'})}
  delete db.otps[phone];
  let nu=db.users.find(x=>x.phone===phone);
  if(!nu){nu={id:id('U'),phone,name:b.name||rec.name||'',at:nowISO()};db.users.unshift(nu)}
  else if(b.name)nu.name=b.name;
  newToken(nu);save();
  return send(res,200,{ok:true,token:nu.token,user:publicUser(nu),provider:publicProvider(providerOf(nu))})}
 if(req.method==='GET'&&p==='/me'){if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);
  return send(res,200,{ok:true,user:publicUser(user),provider:publicProvider(pr),
   providerWallet:pr?wallet('provider:'+pr.id).available:0,
   charges:db.charges.filter(c=>c.user===user.phone),
   withdrawals:pr?db.withdrawals.filter(w=>w.providerId===pr.id):[]})}
 if(req.method==='POST'&&p==='/devices'){if(!user)return send(res,401,{ok:false,error:'login required'});
  const b=await body(req);
  db.devices=db.devices.filter(d=>!(d.userId===user.id&&d.platform===b.platform));
  db.devices.unshift({id:id('DV'),userId:user.id,phone:user.phone,platform:b.platform||'android',
   fcmToken:b.fcmToken||'',at:nowISO()});save();return send(res,201,{ok:true})}
 // ---- providers ----
 if(req.method==='GET'&&p==='/providers'){
  let l=db.providers.filter(x=>x.status==='مفعّل'&&x.available!==false);
  const s=u.searchParams.get('service');
  if(s)l=l.filter(x=>providerMatches(x,{type:s,service:s,category:'home',city:u.searchParams.get('city')||x.city}));
  return send(res,200,l.map(publicProvider))}
 if(req.method==='POST'&&p==='/providers'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const b=await body(req);
  if(providerOf(user))return send(res,409,{ok:false,error:'provider application already exists',
   provider:publicProvider(providerOf(user))});
  const pr={id:id('PR'),userId:user.id,phone:user.phone,
   name:String(b.name||user.name||'').trim(),type:String(b.type||''),city:String(b.city||'صنعاء'),
   area:String(b.area||''),service:String(b.service||''),vehicle:String(b.vehicle||''),
   desc:String(b.desc||''),status:'قيد مراجعة الإدارة',available:true,at:nowISO()};
  if(!pr.name||!pr.type)return send(res,400,{ok:false,error:'name and type required'});
  db.providers.unshift(pr);save();return send(res,201,publicProvider(pr))}
 if(req.method==='GET'&&p==='/provider/me'){if(!user)return send(res,401,{ok:false,error:'login required'});
  return send(res,200,{ok:true,provider:publicProvider(providerOf(user))})}
 if(req.method==='POST'&&p==='/provider/availability'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);if(!pr)return send(res,404,{ok:false,error:'not a provider'});
  const b=await body(req);pr.available=!!b.available;save();
  return send(res,200,{ok:true,provider:publicProvider(pr)})}
 // ---- live location: approved provider only, tied to their accepted order ----
 if(req.method==='POST'&&p==='/location'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);
  if(!pr||pr.status!=='مفعّل')return send(res,403,{ok:false,error:'approved provider only'});
  const b=await body(req);
  const rec={providerId:pr.id,phone:pr.phone,provider:pr.name,
   lat:Number(b.lat),lon:Number(b.lon),orderId:String(b.orderId||''),at:nowISO()};
  if(!isFinite(rec.lat)||!isFinite(rec.lon))return send(res,400,{ok:false,error:'invalid coordinates'});
  if(rec.orderId){const o=db.orders.find(x=>x.id===rec.orderId);
   if(!o||o.providerId!==pr.id)return send(res,403,{ok:false,error:'order not accepted by you'})}
  db.locations=db.locations.filter(x=>x.providerId!==pr.id);db.locations.unshift(rec);
  if(db.locations.length>500)db.locations.length=500;save();return send(res,201,{ok:true,...rec})}
 if(req.method==='GET'&&p==='/location'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const oid=u.searchParams.get('orderId')||'';
  const o=db.orders.find(x=>x.id===oid);
  if(!o||!o.providerId)return send(res,404,{ok:false,error:'no accepted provider yet'});
  const pr=providerOf(user);
  if(o.customerPhone!==user.phone&&(!pr||pr.id!==o.providerId)&&!isAdmin)
   return send(res,403,{ok:false,error:'not your order'});
  const rec=db.locations.find(x=>x.providerId===o.providerId);
  if(!rec)return send(res,404,{ok:false,error:'provider location not shared yet'});
  return send(res,200,{ok:true,...rec,fresh:Date.now()-new Date(rec.at).getTime()<180000})}
 if(req.method==='POST'&&p==='/support'){const b=await body(req);
  const s={id:id('SUP'),text:String(b.text||''),phone:user?user.phone:cleanPhone(b.phone),
   status:'جديدة',at:nowISO()};db.support.unshift(s);save();return send(res,201,s)}
 if(req.method==='GET'&&p==='/config'){const {commission,deliveryCommission,...rest}=db.config;
  return send(res,200,rest)}
 if(req.method==='GET'&&p==='/cities')return send(res,200,db.cities);
 if(req.method==='GET'&&p==='/ads')return send(res,200,db.ads);
 // ---- orders ----
 if(req.method==='POST'&&p==='/orders'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const b=await body(req);
  const amount=Math.round(Number(b.amount)||0);
  if(amount<=0)return send(res,400,{ok:false,error:'invalid amount'});
  const pay=String(b.pay||'نقدًا');
  const isTransfer=/ون كاش|جيب|الكريمي/.test(pay);
  const o={id:id('WSL'),type:String(b.type||'طلب'),category:String(b.category||''),
   service:String(b.service||''),details:String(b.details||''),
   from:String(b.from||''),to:String(b.to||''),
   fromLat:Number(b.fromLat)||null,fromLon:Number(b.fromLon)||null,
   toLat:Number(b.toLat)||null,toLon:Number(b.toLon)||null,
   distanceKm:Number(b.distanceKm)||0,durationMin:Number(b.durationMin)||0,
   amount,pay,city:String(b.city||'صنعاء'),
   customerId:user.id,customerPhone:user.phone,customerName:user.name||'',
   providerId:'',provider:'',targetProviderId:String(b.targetProviderId||''),
   rejected:[],at:nowISO()};
  o.category=orderCategory(o);
  if(o.targetProviderId){
   const tp=db.providers.find(x=>x.id===o.targetProviderId);
   if(!tp||tp.status!=='مفعّل'||tp.available===false)
    return send(res,409,{ok:false,error:'chosen provider is not available'});
  }
  if(isTransfer){
   o.payTxn=String(b.payTxn||'').trim();o.receiptImage=String(b.receiptImage||'');
   o.receiptName=String(b.receiptName||'');
   if(o.payTxn.length<4)return send(res,400,{ok:false,error:'transaction number required'});
   if(!o.receiptImage)return send(res,400,{ok:false,error:'receipt image required'});
   if(db.orders.some(x=>x.pay===pay&&x.payTxn===o.payTxn&&x.status!=='ملغي'))
    return send(res,409,{ok:false,error:'duplicate transaction number for this payment method'});
   o.status='بانتظار تأكيد الدفع';o.payStatus='قيد المراجعة';o.paymentSubmittedAt=nowISO();
  }else if(pay.includes('محفظة')){
   const w=wallet('customer:'+user.phone);
   if(w.available<amount)return send(res,409,{ok:false,error:'insufficient wallet balance'});
   w.available-=amount;o.status='بانتظار قبول مقدم خدمة';o.payStatus='مؤكد';
  }else{o.status='بانتظار قبول مقدم خدمة';o.payStatus='الدفع عند التنفيذ'}
  const pct=db.config.commission;o.commission=Math.floor(amount*pct/100);o.net=amount-o.commission;
  db.orders.unshift(o);save();
  if(o.status==='بانتظار قبول مقدم خدمة')notifyProviders(o);
  return send(res,201,orderView(o,'customer'))}
 function notifyProviders(o){
  const toks=db.providers.filter(pr=>providerMatches(pr,o)&&pr.phone!==o.customerPhone)
   .flatMap(pr=>db.devices.filter(d=>d.userId===pr.userId&&d.fcmToken).map(d=>d.fcmToken));
  fcm(toks,'طلب جديد في وَصْل',(o.type||'')+' — '+(o.amount||0)+' ر.ي',{orderId:o.id,kind:'new_order'});
 }
 function notifyCustomer(o,title,bodyTxt){
  const toks=db.devices.filter(d=>d.userId===o.customerId&&d.fcmToken).map(d=>d.fcmToken);
  fcm(toks,title,bodyTxt,{orderId:o.id,kind:'order_status'});
 }
 if(req.method==='GET'&&p==='/orders/mine'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  return send(res,200,db.orders.filter(o=>o.customerId===user.id).map(o=>orderView(o,'customer')))}
 if(req.method==='GET'&&p==='/provider/incoming'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);
  if(!pr)return send(res,404,{ok:false,error:'not a provider'});
  if(pr.status!=='مفعّل')return send(res,403,{ok:false,error:'provider not approved yet',status:pr.status});
  if(pr.available===false)return send(res,200,[]);
  return send(res,200,db.orders.filter(o=>o.status==='بانتظار قبول مقدم خدمة'
   &&o.customerPhone!==pr.phone&&providerMatches(pr,o)
   &&!(o.rejected||[]).includes(pr.id)).map(o=>orderView(o,'provider')))}
 if(req.method==='GET'&&p==='/provider/orders'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);if(!pr)return send(res,404,{ok:false,error:'not a provider'});
  return send(res,200,db.orders.filter(o=>o.providerId===pr.id).map(o=>orderView(o,'provider')))}
 const acc=p.match(/^\/orders\/([^/]+)\/accept$/);
 if(req.method==='POST'&&acc){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);
  if(!pr||pr.status!=='مفعّل')return send(res,403,{ok:false,error:'approved provider only'});
  if(pr.available===false)return send(res,409,{ok:false,error:'you are unavailable'});
  const o=db.orders.find(x=>x.id===acc[1]);
  if(!o)return send(res,404,{ok:false,error:'not found'});
  if(o.customerPhone===pr.phone)return send(res,409,{ok:false,error:'cannot accept your own order'});
  if(o.status==='بانتظار تأكيد الدفع')return send(res,409,{ok:false,error:'payment not confirmed yet'});
  if(o.status!=='بانتظار قبول مقدم خدمة')
   return send(res,409,{ok:false,error:'already accepted',provider:o.provider||''});
  if(!providerMatches(pr,o))return send(res,403,{ok:false,error:'order does not match your service'});
  o.status='تم القبول';o.providerId=pr.id;o.provider=pr.name;o.acceptedAt=nowISO();save();
  notifyCustomer(o,'تم قبول طلبك',pr.name+' قبل طلبك وهو في الطريق');
  return send(res,200,orderView(o,'provider'))}
 const rej=p.match(/^\/orders\/([^/]+)\/reject$/);
 if(req.method==='POST'&&rej){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);if(!pr)return send(res,404,{ok:false,error:'not a provider'});
  const o=db.orders.find(x=>x.id===rej[1]);if(!o)return send(res,404,{ok:false,error:'not found'});
  o.rejected=o.rejected||[];if(!o.rejected.includes(pr.id))o.rejected.push(pr.id);save();
  return send(res,200,{ok:true})}
 const stat=p.match(/^\/orders\/([^/]+)\/status$/);
 if(req.method==='POST'&&stat){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const b=await body(req);const o=db.orders.find(x=>x.id===stat[1]);
  if(!o)return send(res,404,{ok:false,error:'not found'});
  const pr=providerOf(user);
  const isProv=pr&&o.providerId===pr.id, isCust=o.customerId===user.id;
  const want=String(b.status||'');
  if(want==='قيد التنفيذ'&&isProv&&o.status==='تم القبول')o.status='قيد التنفيذ';
  else if(want==='مكتمل'&&(isProv||isCust)&&['تم القبول','قيد التنفيذ'].includes(o.status)){
   o.status='مكتمل';o.completedAt=nowISO();
   if(!o.ledgerDone){o.ledgerDone=true;const tx=id('TX');
    const debitAcct=o.pay.includes('محفظة')?'wasl:wallet-clearing'
     :(o.payStatus==='مؤكد'&&/ون كاش|جيب|الكريمي/.test(o.pay)?'wasl:payment-clearing:'+o.pay:'customer:'+o.customerPhone);
    ledger(tx,[{account:debitAcct,debit:o.amount,credit:0},
     {account:'provider:'+o.providerId,debit:0,credit:o.net},
     {account:'wasl:commission',debit:0,credit:o.commission}],'order '+o.id);
    wallet('provider:'+o.providerId).available+=o.net}
  }
  else if(want==='ملغي'&&isCust&&['بانتظار قبول مقدم خدمة','بانتظار تأكيد الدفع'].includes(o.status)){
   o.status='ملغي';
   if(o.pay.includes('محفظة')&&o.payStatus==='مؤكد'&&!o.refunded){
    o.refunded=true;wallet('customer:'+user.phone).available+=o.amount}
  }
  else return send(res,409,{ok:false,error:'invalid status transition',status:o.status});
  save();
  if(isProv)notifyCustomer(o,'تحديث طلبك','حالة طلبك الآن: '+o.status);
  return send(res,200,orderView(o,isProv?'provider':'customer'))}
 const one=p.match(/^\/orders\/([^/]+)$/);
 if(req.method==='GET'&&one){
  if(!user&&!isAdmin)return send(res,401,{ok:false,error:'login required'});
  const o=db.orders.find(x=>x.id===one[1]);if(!o)return send(res,404,{ok:false,error:'not found'});
  const pr=user?providerOf(user):null;
  if(isAdmin)return send(res,200,orderView(o,'admin'));
  if(o.customerId===user.id)return send(res,200,orderView(o,'customer'));
  if(pr&&o.providerId===pr.id)return send(res,200,orderView(o,'provider'));
  return send(res,403,{ok:false,error:'not your order'})}
 // legacy generic order update: admin only (prevents fake acceptance)
 if(req.method==='POST'&&one){
  if(!isAdmin)return send(res,403,{ok:false,error:'use accept/status endpoints'});
  const b=await body(req);const o=db.orders.find(x=>x.id===one[1]);
  if(!o)return send(res,404,{ok:false,error:'not found'});
  Object.assign(o,b);save();return send(res,200,orderView(o,'admin'))}
 if(req.method==='GET'&&p==='/orders'){
  if(!isAdmin)return send(res,401,{ok:false,error:'admin only'});
  return send(res,200,db.orders.map(o=>orderView(o,'admin')))}
 // ---- wallet ----
 if(req.method==='POST'&&p==='/wallet/charge'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const b=await body(req);
  const amount=Math.round(Number(b.amount)||0);
  if(amount<=0||String(b.txn||'').length<4||!b.receiptImage||!b.sender)
   return send(res,400,{ok:false,error:'amount, receipt, transaction number and sender required'});
  if(db.charges.some(c=>c.txn===b.txn&&c.method===b.method&&c.status!=='مرفوض'))
   return send(res,409,{ok:false,error:'duplicate transfer'});
  const c={id:id('CH'),user:user.phone,userId:user.id,amount,method:String(b.method||''),
   txn:String(b.txn),sender:String(b.sender),receiptImage:String(b.receiptImage),
   receiptName:String(b.receiptName||''),status:'قيد المراجعة',at:nowISO()};
  db.charges.unshift(c);save();
  const {receiptImage,...pub}=c;return send(res,201,pub)}
 if(req.method==='POST'&&p==='/wallet/withdraw'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);if(!pr)return send(res,404,{ok:false,error:'not a provider'});
  const b=await body(req);const amount=Math.round(Number(b.amount)||0);
  const w=wallet('provider:'+pr.id);
  if(amount<=0||!b.account)return send(res,400,{ok:false,error:'amount and account required'});
  if(amount>w.available)return send(res,409,{ok:false,error:'insufficient provider balance'});
  w.available-=amount;w.pending+=amount;
  const wd={id:id('WD'),providerId:pr.id,user:pr.phone,amount,method:String(b.method||''),
   account:String(b.account),status:'قيد المراجعة',at:nowISO()};
  db.withdrawals.unshift(wd);save();return send(res,201,wd)}
 // ---- chats / ratings / complaints (parties only) ----
 if(req.method==='POST'&&p==='/chats'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const b=await body(req);const o=db.orders.find(x=>x.id===b.order);
  if(!o||!o.providerId)return send(res,409,{ok:false,error:'chat opens after a real provider accepts'});
  const pr=providerOf(user);
  if(o.customerId!==user.id&&(!pr||pr.id!==o.providerId))
   return send(res,403,{ok:false,error:'not your order'});
  const m={id:id('MSG'),order:o.id,from:user.name||user.phone,fromPhone:user.phone,
   text:String(b.text||''),at:nowISO()};
  if(!m.text)return send(res,400,{ok:false,error:'empty message'});
  db.chats.push(m);save();
  const otherId=o.customerId===user.id?(db.providers.find(x=>x.id===o.providerId)||{}).userId:o.customerId;
  fcm(db.devices.filter(d=>d.userId===otherId&&d.fcmToken).map(d=>d.fcmToken),
   'رسالة جديدة في وَصْل',m.text,{orderId:o.id,kind:'chat'});
  return send(res,201,m)}
 if(req.method==='GET'&&p==='/chats'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const o=db.orders.find(x=>x.id===(u.searchParams.get('orderId')||''));
  if(!o)return send(res,404,{ok:false,error:'order not found'});
  const pr=providerOf(user);
  if(o.customerId!==user.id&&(!pr||pr.id!==o.providerId))
   return send(res,403,{ok:false,error:'not your order'});
  return send(res,200,db.chats.filter(m=>m.order===o.id))}
 if(req.method==='POST'&&['/ratings','/complaints'].includes(p)){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const b=await body(req);
  const rec={id:id('X'),order:String(b.order||''),stars:String(b.stars||''),
   tags:String(b.tags||''),comment:String(b.comment||''),text:String(b.text||''),
   phone:user.phone,at:nowISO()};
  db[p.slice(1)].unshift(rec);save();return send(res,201,rec)}
 if(req.method==='POST'&&p==='/services'){
  if(!user)return send(res,401,{ok:false,error:'login required'});
  const pr=providerOf(user);if(!pr)return send(res,404,{ok:false,error:'not a provider'});
  const b=await body(req);
  const s={id:id('SV'),providerId:pr.id,name:String(b.name||''),desc:String(b.desc||''),
   price:String(b.price||''),area:String(b.area||''),hours:String(b.hours||''),at:nowISO()};
  db.services.unshift(s);save();return send(res,201,s)}
 // ---- admin ----
 if(p.startsWith('/admin/')){if(!isAdmin)return send(res,401,{error:'admin token required'});
  if(req.method==='GET'&&p==='/admin/state'){
   const safe=JSON.parse(JSON.stringify(db));
   safe.users=safe.users.map(({passHash,passSalt,token,...rest})=>rest);
   delete safe.otps;
   return send(res,200,safe)}
  const b=await body(req);
  if(p==='/admin/provider-status'){const pr=db.providers.find(x=>x.id===b.id);
   if(!pr)return send(res,404,{error:'provider not found'});
   pr.status=b.status;save();
   fcm(db.devices.filter(d=>d.userId===pr.userId&&d.fcmToken).map(d=>d.fcmToken),
    'حساب مقدم الخدمة','حالة حسابك في وَصْل: '+b.status,{kind:'provider_status'});
   return send(res,200,publicProvider(pr))}
  if(p==='/admin/config'){db.config={...db.config,...b};save();return send(res,200,db.config)}
  if(p==='/admin/cities'){db.cities=b.cities||db.cities;save();return send(res,200,db.cities)}
  if(p==='/admin/ads'){const ad={id:id('AD'),text:String(b.text||'')};db.ads.unshift(ad);save();return send(res,201,ad)}
  if(p==='/admin/service'){if(b.delete)db.services=db.services.filter(x=>x.id!==b.id);
   else if(b.id){const i=db.services.findIndex(x=>x.id===b.id);if(i>=0)db.services[i]=b;else db.services.unshift(b)}
   else{b.id=id('SV');db.services.unshift(b)}save();return send(res,200,b)}
  if(p==='/admin/charge-approve'){const c=db.charges.find(x=>x.id===b.id);if(!c)return send(res,404,{});
   if(c.status!=='قيد المراجعة')return send(res,409,{error:'already processed'});
   c.status=b.approve?'مقبول':'مرفوض';
   if(b.approve){const tx=id('TX');ledger(tx,[{account:'wasl:cash:'+c.method,debit:c.amount,credit:0},
     {account:'customer:'+c.user,debit:0,credit:c.amount}],'charge '+c.txn);
    wallet('customer:'+c.user).available+=c.amount}
   save();return send(res,200,c)}
  if(p==='/admin/withdraw-status'){const w=db.withdrawals.find(x=>x.id===b.id);if(!w)return send(res,404,{});
   const wal=wallet('provider:'+w.providerId);
   if(b.status==='مرفوض'&&w.status!=='مرفوض'&&w.status!=='مكتمل'){
    wal.pending=Math.max(0,wal.pending-w.amount);wal.available+=w.amount}
   w.status=b.status;if(b.reason)w.reason=b.reason;
   if(b.status==='مكتمل'&&!w.ledgerDone){w.ledgerDone=true;const tx=id('TX');
    ledger(tx,[{account:'provider:'+w.providerId,debit:w.amount,credit:0},
     {account:'wasl:cash:'+w.method,debit:0,credit:w.amount}],'withdraw '+w.id);
    wal.pending=Math.max(0,wal.pending-w.amount)}
   save();return send(res,200,w)}
  if(p==='/admin/support-status'){const t=db.support.find(x=>x.id===b.id);if(t)t.status=b.status;save();return send(res,200,t||{})}
  if(p==='/admin/order-status'){const o=db.orders.find(x=>x.id===b.id);if(o)o.status=b.status;save();return send(res,200,o?orderView(o,'admin'):{})}
  if(p==='/admin/payment-approve'){const o=db.orders.find(x=>x.id===b.id);
   if(!o)return send(res,404,{error:'order not found'});
   if(o.status!=='بانتظار تأكيد الدفع'||o.payStatus!=='قيد المراجعة')
    return send(res,409,{error:'payment is not pending review',status:o.status,payStatus:o.payStatus});
   if(b.approve){o.payStatus='مؤكد';o.status='بانتظار قبول مقدم خدمة';o.paymentApprovedAt=nowISO();
    delete o.paymentRejectReason;
    const tx=id('TX');ledger(tx,[{account:'wasl:cash:'+o.pay,debit:o.amount,credit:0},
     {account:'wasl:payment-clearing:'+o.pay,debit:0,credit:o.amount}],
     'payment confirmed order '+o.id+' txn '+(o.payTxn||''));
    notifyProviders(o);
    notifyCustomer(o,'تم تأكيد دفعك','أُرسل طلبك الآن إلى مقدمي الخدمة');
   }else{o.payStatus='مرفوض';o.status='بانتظار تأكيد الدفع';
    o.paymentRejectReason=b.reason||'لم نتمكن من التحقق من التحويل، تأكد من الإيصال ورقم العملية وأعد الإرسال';
    o.paymentRejectedAt=nowISO();
    notifyCustomer(o,'لم يُقبل إثبات الدفع',o.paymentRejectReason)}
   save();return send(res,200,orderView(o,'admin'))}
  if(p==='/admin/delete-test-data'){
   const before=db.orders.length;
   db.orders=db.orders.filter(o=>!o.test);
   db.providers=db.providers.filter(x=>!x.test);
   save();return send(res,200,{ok:true,removedOrders:before-db.orders.length})}
 }
 return send(res,404,{error:'not found',path:p});
 }catch(e){console.error(e);return send(res,500,{error:String(e.message||e)})}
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
 // migrate legacy providers: availability defaults on only when approved
 db.providers.forEach(pr=>{if(pr.available===undefined)pr.available=true});
 save();
 if(NEON_URL)await flushSave();
 server.listen(PORT,()=>console.log('WASL backend v11 on :'+PORT+' admin at /admin '+(NEON_URL?'(Neon storage)':'(local db.json)')));
 // keep-alive self-ping (free hosts sleep when idle; this only helps while awake)
 const selfUrl=process.env.SELF_URL||process.env.RENDER_EXTERNAL_URL||'';
 if(selfUrl)setInterval(()=>{fetchT(selfUrl+'/health',{},10000).catch(()=>{})},10*60*1000).unref?.();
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
