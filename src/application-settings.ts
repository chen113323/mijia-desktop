export interface HomeTarget{scope:string;homeId:string}
export function mcpHomeSelected(settings:ApplicationSettings['mcp'],scope:string|null,homeId:string):boolean{return !!scope&&!settings.excludedHomes.some(h=>h.scope===scope&&h.homeId===homeId);}
export function selectMcpHome(settings:ApplicationSettings['mcp'],scope:string,homeId:string,selected:boolean):void{
 settings.excludedHomes=settings.excludedHomes.filter(h=>h.scope!==scope||h.homeId!==homeId);
 if(!selected)settings.excludedHomes.push({scope,homeId});
}
export type StartupMonitorTarget=HomeTarget|{scope:string;allHomes:true};
export interface DesktopOptions{autoCheckUpdates:boolean;monitorSeparateWindow:boolean;monitorSplitLenses?:boolean;silentAutostart?:boolean}
export interface RtspSettings{enabled:boolean;port:number;bind:'127.0.0.1'|'0.0.0.0';quality:'auto'|'sd'|'hd'}
export interface RtspStreamStatus{did:string;url?:string;state:string;clients:number;error:string|null}
export interface RtspStatus{state:'running'|'stopped'|'starting'|'error';port:number;bind:string;host?:string;error?:string|null;streams:RtspStreamStatus[]}
export interface ApplicationSettings{
 version:1;startupMonitor:boolean;startupHome:StartupMonitorTarget|null;closeToTray:boolean;keepAwake:boolean;
 mcp:{enabled:boolean;localPort:number;excludedHomes:HomeTarget[]};
 rtsp:RtspSettings;
}
export interface ApplicationSettingsView{
 settings:ApplicationSettings;desktopOptions:DesktopOptions;autostart:boolean;scope:string|null;
  mcpStatus:{state:'running'|'stopped'|'error';localUrl?:string;error?:{message:string}};
  rtspStatus?:RtspStatus;
  update:AppUpdateStatus;
}
export interface AppUpdateStatus{
 revision:number;state:'idle'|'checking'|'current'|'available'|'downloading'|'ready'|'installing'|'error';
 currentVersion:string;latestVersion:string|null;notes:string|null;checkedAt:string|null;
 downloadedBytes:number;totalBytes:number|null;message:string;packageKind:'installer'|'portable';supported:boolean;canInstall:boolean;canDownload:boolean;installFailure?:boolean;
}
export interface AppUpdateResult{id:string;previousVersion:string;version:string;notes:string}
