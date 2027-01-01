export interface RtspSettings{enabled:boolean;port:number;bind:'127.0.0.1'|'0.0.0.0';quality:'auto'|'sd'|'hd'}
export interface RtspStreamStatus{did:string;url?:string;state:string;clients:number;error:string|null}
export interface RtspStatus{state:'running'|'stopped'|'starting'|'error';port:number;bind:string;host?:string;error?:string|null;streams:RtspStreamStatus[]}
export interface RtspView{settings:RtspSettings;status:RtspStatus}
export const defaultRtspSettings:RtspSettings={enabled:false,port:8554,bind:'127.0.0.1',quality:'hd'};
export const defaultRtspStatus:RtspStatus={state:'stopped',port:8554,bind:'127.0.0.1',error:null,streams:[]};
