// Independent RTSP settings card/controller. Kept out of
// application-settings.ts so upstream changes to the main settings page only
// need the single mount line.
import {api} from '../api';
import {statusBadge} from '../ui-kit/controls/form';
import {dropdownSelect} from './dropdown';
import {button,element} from './dom';
import {settingsCopy,settingsSwitch} from './settings-content';
import {showToast} from './toast';
import {defaultRtspSettings,defaultRtspStatus,type RtspSettings,type RtspStatus,type RtspView} from '../rtsp-settings';

export class RtspSettingsController{
 private view?:RtspView;
 private disposed=false;
 private refresh?:ReturnType<typeof setInterval>;
 private pending=0;
 private version=0;
 private cameras?:string[];
 private camerasError?:string;
 private discovering=false;
 private error='';
 constructor(private changed:()=>void){}

 dispose():void{
  this.disposed=true;++this.version;
  clearInterval(this.refresh);this.refresh=undefined;
 }
 load():Promise<void>{
  if(this.disposed)return Promise.resolve();
  const version=this.version;
  return this.loadCurrent(version);
 }
 private async loadCurrent(version:number):Promise<void>{
  try{
   const view=await api.rtspSettings();
   if(this.disposed||this.version!==version)return;
   if(view?.settings&&view?.status){this.view=view;this.error='';}
  }catch(error){
   if(this.disposed||this.version!==version)return;
   this.error=(error as {message?:string})?.message??'RTSP 设置不可用';
  }
  this.syncRefresh();
  if(!this.disposed)this.changed();
 }
 private syncRefresh():void{
  const active=!this.disposed&&this.view?.settings.enabled===true;
  if(!active){clearInterval(this.refresh);this.refresh=undefined;return;}
  if(this.refresh!==undefined)return;
  this.refresh=setInterval(()=>{void this.refreshStatus();},4000);
 }
 private async refreshStatus():Promise<void>{
  if(this.disposed||!this.view?.settings.enabled||this.pending>0)return;
  if(document.visibilityState==='hidden')return;
  const focused=document.activeElement;
  if(focused&&/^(INPUT|SELECT|TEXTAREA)$/.test(focused.tagName))return;
  try{
   const status=await api.rtspStatus();
   if(this.disposed||!this.view||!status)return;
   if(JSON.stringify(status)!==JSON.stringify(this.view.status)){this.view={...this.view,status};this.changed();}
  }catch{/* keep the previous status on transient errors */}
 }
 private async save(change:(settings:RtspSettings)=>void):Promise<void>{
  if(!this.view)return;
  const previous=structuredClone(this.view);
  const next=structuredClone(this.view);change(next.settings);this.view=next;++this.version;++this.pending;this.changed();
  try{
   const view=await api.changeRtspSettings(next.settings);
   if(this.disposed)return;
   if(view?.settings&&view?.status){this.view=view;this.error='';}
   this.syncRefresh();
  }catch{
   if(!this.disposed){this.view=previous;this.error='设置未保存';await this.load();}
  }finally{--this.pending;}
  if(!this.disposed)this.changed();
 }
 private async discover():Promise<void>{
  if(this.discovering)return;
  this.discovering=true;this.camerasError=undefined;this.changed();
  try{this.cameras=await api.rtspCameras();}
  catch(error){this.camerasError=(error as {message?:string})?.message??'查询摄像头失败';}
  finally{this.discovering=false;if(!this.disposed)this.changed();}
 }
 private row(label:string,control:HTMLElement,description=''):HTMLElement{return element('div','settings-row',settingsCopy(label,description),control);}
 private toggle(key:string,label:string,value:boolean,change:(value:boolean)=>void,description=''):HTMLElement{
  const control=settingsSwitch(label,value,change);control.dataset.focusKey=key;return this.row(label,control,description);
 }
 private choice(key:string,label:string,value:string,options:{value:string;label:string}[],change:(value:string)=>void,description=''):HTMLElement{
  const select=dropdownSelect({label,options,value,className:'settings-select',change});select.dataset.focusKey=key;return this.row(label,select,description);
 }
 private number(key:string,label:string,value:number,change:(value:number)=>void):HTMLElement{
  const input=element('input','settings-number');input.type='text';input.inputMode='numeric';input.pattern='[0-9]*';input.maxLength=5;input.defaultValue=String(value);input.value=String(value);input.dataset.focusKey=key;input.setAttribute('aria-label',label);input.addEventListener('change',()=>{const n=Number(input.value);if(/^\d{4,5}$/.test(input.value)&&Number.isInteger(n)&&n>=1024&&n<=65535)change(n);else input.value=String(value);});return this.row(label,input);
 }
 card():HTMLElement{
  const card=element('div','settings-card');
  const settings=this.view?.settings??defaultRtspSettings;
  const status: RtspStatus=this.view?.status??{...defaultRtspStatus,port:settings.port,bind:settings.bind};
  const badgeState=status.state==='starting'?'stopped':status.state;
  const badge=statusBadge(status.state==='running'?'运行中':status.state==='starting'?'启动中':status.state==='error'?'未启动':'已关闭','settings-mcp-status',badgeState,true);
  const service=this.toggle('rtsp-enabled','RTSP 串流',settings.enabled,value=>{void this.save(s=>{s.enabled=value;});},'把已登录账号下的摄像头画面以 RTSP 流提供给 NVR、播放器或智能家居。');
  service.classList.add('settings-mcp-service');service.insertBefore(badge,service.lastElementChild);
  const port=this.number('rtsp-port','RTSP 端口',settings.port,value=>{void this.save(s=>{s.port=value;});});
  const bind=this.choice('rtsp-bind','访问范围',settings.bind,[{value:'127.0.0.1',label:'仅本机'},{value:'0.0.0.0',label:'局域网'}],value=>{void this.save(s=>{s.bind=value as '127.0.0.1'|'0.0.0.0';});},'局域网访问需在 Windows 防火墙放行该端口。');
  const quality=this.choice('rtsp-quality','画质',settings.quality,[{value:'auto',label:'自动'},{value:'sd',label:'标清'},{value:'hd',label:'高清'}],value=>{void this.save(s=>{s.quality=value as 'auto'|'sd'|'hd';});});
  const host=settings.bind==='0.0.0.0'?(status.host&&status.host!=='0.0.0.0'?status.host:'<本机IP>'):'127.0.0.1';
  const endpoint=element('div','settings-mcp-endpoint');
  endpoint.append(element('span','settings-mcp-address-label','拉流地址'),element('div','settings-mcp-address-value',element('code','settings-mcp-url',`rtsp://${host}:${settings.port}/<摄像头DID>`)));
  card.append(service,endpoint,port,bind,quality);
  if(this.error)card.append(element('p','settings-caption',this.error));
  else if(status.error)card.append(element('p','settings-caption',status.error));
  else if(status.state==='running'){
   const streaming=status.streams.filter(s=>s.state==='streaming').length;
   card.append(element('p','settings-caption',status.streams.length?`正在串流 ${streaming} / ${status.streams.length} 路摄像头（空闲 60 秒自动停流）`:'按需拉流：暂无客户端连接，拉流后自动启动，空闲 60 秒自动停流'));
   if(status.streams.length){
    const list=element('div','settings-mcp-endpoint');
    list.append(element('span','settings-mcp-address-label','摄像头拉流地址（每台摄像头按 DID 独立成流）'));
    for(const stream of status.streams){
     const url=`rtsp://${host}:${settings.port}/${stream.did}`;
     const row=element('div','settings-mcp-address-value');
     row.append(element('code','settings-mcp-url',url),element('span','settings-caption',stream.state==='streaming'?`${stream.clients} 个客户端`:(stream.error??stream.state)));
     const copy=button('复制','settings-action settings-mcp-button',()=>{void navigator.clipboard.writeText(url).then(()=>showToast(document.body,`已复制 ${stream.did} 的拉流地址`,true),()=>showToast(document.body,'复制失败',false));});
     row.append(copy);
     list.append(row);
    }
    card.append(list);
   }
  }
  const discover=button(this.discovering?'查询中…':'发现摄像头','settings-action settings-mcp-button',()=>{void this.discover();});
  discover.dataset.focusKey='rtsp-discover';discover.disabled=this.discovering;
  const discoverRow=element('div','settings-mcp-endpoint');
  discoverRow.append(element('span','settings-mcp-address-label','摄像头地址'),discover);
  if(this.camerasError)discoverRow.append(element('span','settings-caption',this.camerasError));
  card.append(discoverRow);
  if(this.cameras?.length){
   const found=element('div','settings-mcp-endpoint');
   found.append(element('span','settings-mcp-address-label','已发现摄像头（每台按 DID 独立成流）'));
   for(const did of this.cameras){
    const url=`rtsp://${host}:${settings.port}/${did}`;
    const row=element('div','settings-mcp-address-value');
    row.append(element('code','settings-mcp-url',url));
    const copy=button('复制','settings-action settings-mcp-button',()=>{void navigator.clipboard.writeText(url).then(()=>showToast(document.body,`已复制 ${did} 的拉流地址`,true),()=>showToast(document.body,'复制失败',false));});
    row.append(copy);
    found.append(row);
   }
   card.append(found);
  }
  return card;
 }
}
