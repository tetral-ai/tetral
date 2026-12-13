import { expect, test } from 'bun:test';
function peerFor(adapter: 'github'|'slack') { return new McpHTTPProtocolFixture(adapter); }
import { createHmac } from 'node:crypto';
import { Server, ServerCredentials, Metadata, credentials, status } from '@grpc/grpc-js';
import { AgentControllerServiceService } from '@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js';
import type { AgentControllerServiceServer, CommitMcpToolResultRequest, RelinquishMcpToolResultRequest } from '@tetral/gateway-protocol/src/gen-agent-controller/tetral/agent_controller/v1/agent_controller.js';
import { McpConnectorServiceClient, McpErrorKind, RunMcpToolStatus } from '@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js';
import type { RunMcpToolRequest, RunMcpToolResponse } from '@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js';
import { createRuntimeBindingTokenVerifier } from '@tetral/gateway-protocol/src/binding-token.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { AgentControllerMcpToolResultIdempotencyStore } from '../../src/agent-controller-client.js';
import { McpSDKClient, streamableHTTPTransportOptions } from '../../src/client.js';
import { McpConnectorServiceShell } from '../../src/service.js';
import { createJsonLogger } from '../../src/logger.js';
import { createMcpConnectorGrpcServer } from '../../src/server.js';
import { McpHTTPProtocolFixture, until, loopback } from '../fixtures/mcp-http-protocol.js';
import { DiscoverySDKClient } from '../../src/discovery.js';
import type { RequestOptions } from '@modelcontextprotocol/sdk/shared/protocol.js';
import { registeredServer } from '../fixtures/registered-server.js';
const key='test-runtime-binding-hmac-key-of-32bytes';
const sent=(method:string)=>`direct-sdk ${method} github-session-1 unrecognized`;
interface ClockCharges {
 now: () => number;
 claim: () => void;
}
async function composition(sinkFails=false, loseAck=false, clock?: ClockCharges){
 const lines:string[]=[];const logger=createJsonLogger({write:line=>{if(sinkFails)throw new Error("fixture-sink-secret");lines.push(line);}});
 const peer=peerFor('github');peer.notificationsEnabled=false;const commits:CommitMcpToolResultRequest[]=[];const relinquishes:RelinquishMcpToolResultRequest[]=[];const stored=new Map<string,string>();const claimed=new Set<string>();
 let rpc:McpConnectorServiceClient|undefined;
 const agentController=new Server();agentController.addService(AgentControllerServiceService,{
  claimMcpToolResult:(call,callback)=>{const event=call.request.toolUseEventId;const result=stored.get(event);clock?.claim();if(result!==undefined){callback(null,{alreadyCompleted:{resultJson:result}});return;}if(claimed.has(event)){callback(null,{inFlight:{}});return;}claimed.add(event);callback(null,{acquired:{mcpServerName:'work-github',toolName:peer.tools[0]!.name,inputJson:'{"nonce":"rpc-control"}'}});},
  commitMcpToolResult:(call,callback)=>{commits.push(call.request);stored.set(call.request.toolUseEventId,call.request.resultJson);if(loseAck&&commits.length===1){callback({code:status.UNAVAILABLE,message:'fixture-ack-sentinel'});return;}callback(null,loseAck?{duplicate:{resultJson:call.request.resultJson}}:{committed:{resultJson:call.request.resultJson}});},
  relinquishMcpToolResult:(call,callback)=>{relinquishes.push(call.request);claimed.delete(call.request.toolUseEventId);callback(null,{relinquished:{}});},
 }as AgentControllerServiceServer);
 const port=await new Promise<number>((resolve,reject)=>agentController.bindAsync('127.0.0.1:0',ServerCredentials.createInsecure(),(error,port)=>error?reject(error):resolve(port)));
 const store=new AgentControllerMcpToolResultIdempotencyStore({address:'127.0.0.1:'+port,roleToken: "role-token",logger});
 let service!:McpConnectorServiceShell;
 const clientTimeouts:number[]=[];const sdkTimeouts:number[]=[];
 class ObservedSDK extends DiscoverySDKClient {
  override async callTool(params:Parameters<DiscoverySDKClient['callTool']>[0],schema?:Parameters<DiscoverySDKClient['callTool']>[1],options?:RequestOptions){
   if(options?.timeout!==undefined)sdkTimeouts.push(options.timeout);
   return super.callTool(params,schema,options);
  }
 }
 class ObservedClient extends McpSDKClient {
  override async callTool(input:Parameters<McpSDKClient['callTool']>[0],options?:Parameters<McpSDKClient['callTool']>[1]){
   if(options?.timeoutMs!==undefined)clientTimeouts.push(options.timeoutMs);
   return super.callTool(input,options);
  }
 }
 const client=new ObservedClient({fetch:loopback,logger,monotonicNow:clock?.now,createClient:clock===undefined?undefined:()=>new ObservedSDK({name:'rpc-component-sdk',version:'1'},{}),serverResolver:{async resolve(){return registeredServer('github','work-github');}},credentialResolver:{async resolve(){return {ok:true,mode:'bearer',token:'fixture',tokenHash:'fixture',vaultId:'v',credentialId:'c'};},async refresh(){throw new Error('Unexpected refresh');}},createTransport:input=>new StreamableHTTPClientTransport(peer.url,streamableHTTPTransportOptions(input))});
 service=new McpConnectorServiceShell({monotonicNow:clock?.now,client,idempotencyStore:store,authenticator:{async authenticate({metadata}){return metadata.get('authorization')[0]==='Bearer component-caller'?{ok:true,runtimeId: 'rpc-runtime'}:{ok:false,code:'Unauthenticated',message:'caller rejected'};}},runtimeBindingTokenVerifier:createRuntimeBindingTokenVerifier({hmacKey:key}),ready:()=>true,logger});
 const server=createMcpConnectorGrpcServer(service);const connectorPort=await server.bind('127.0.0.1:0');rpc=new McpConnectorServiceClient('127.0.0.1:'+connectorPort,credentials.createInsecure());
 const run=(event:string,timeoutMs=5000)=>new Promise<RunMcpToolResponse>((resolve,reject)=>rpc!.runMcpTool(request(event),metadata(),{deadline:new Date(Date.now()+timeoutMs)},(error,response)=>error?reject(error):resolve(response)));
 const start=(event:string,timeoutMs?:number)=>{
  let call!:ReturnType<McpConnectorServiceClient['runMcpTool']>;
  const outcome=new Promise<RunMcpToolResponse>((resolve,reject)=>{
   const callback=(error:Error|null,response:RunMcpToolResponse)=>error?reject(error):resolve(response);
   call=timeoutMs===undefined?rpc!.runMcpTool(request(event),metadata(),callback):rpc!.runMcpTool(request(event),metadata(),{deadline:new Date(Date.now()+timeoutMs)},callback);
  });
  return {outcome,cancel:()=>call.cancel()};
 };
 const runShell=(event:string,timeoutMs?:number)=>service.runMcpTool(request(event),metadata(),timeoutMs===undefined?undefined:{timeoutMs});
 return {peer,client,commits,relinquishes,run,start,runShell,clientTimeouts,sdkTimeouts,lines,logger,close:async()=>{rpc!.close();await service.shutdown(new Date(Date.now()+5000));await client.closeAll();await store.close();await server.shutdown();agentController.forceShutdown();await peer.close();}};
}
function metadata(){const metadata=new Metadata();metadata.set('authorization','Bearer component-caller');return metadata;}
function request(toolUseEventId:string):RunMcpToolRequest{
 const identity={workspaceId:'wksp_rpc',sessionId:'sesn_rpc',sessionThreadId:'thrd_rpc',bindingId:'bind_rpc',bindingGeneration:1,runtimeProcessId:'rpc-process'};
 const payload=Buffer.from(JSON.stringify({v:1,workspace_id:identity.workspaceId,session_id:identity.sessionId,session_thread_id:identity.sessionThreadId,binding_id:identity.bindingId,binding_generation:identity.bindingGeneration,runtime_id:'rpc-runtime',runtime_process_id:identity.runtimeProcessId,exp:Math.floor(Date.now()/1000)+60})).toString('base64url');
 return {...identity,toolUseEventId,agentName:'',runtimeBindingToken:`rtbt_v1.${payload}.${createHmac('sha256',key).update(payload).digest('base64url')}`};
}

test('execution-created readiness reports outside initializer and AgentController verification re-lists published SDK client',async()=>{
 const f=await composition();try{await expect(f.run('sevt_rpc_cold')).resolves.toMatchObject({status:RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED});expect(f.peer.counts).toMatchObject({initialize:1,list:1,call:1});await f.run('sevt_rpc_warm');expect(f.peer.counts).toMatchObject({initialize:1,list:1,call:2});expect(f.commits.map(commit=>commit.toolUseEventId)).toEqual(['sevt_rpc_cold','sevt_rpc_warm']);const records=f.lines.map(line=>JSON.parse(line));for(const phase of ['server_resolution','credential_resolution','connect','readiness','tool_call','claim','execution','first_commit'])expect(records.some(record=>record.phase===phase&&record['workspace.id']==='wksp_rpc'&&record['session.id']==='sesn_rpc'&&typeof record['duration.ms']==='number')).toBe(true);const callRecord=records.find(record=>record.phase==='tool_call');expect(callRecord).toMatchObject({'mcp.tool_use_event_id':'sevt_rpc_cold',attempt:1});expect(callRecord['timeout.elapsed_ms']).toBeGreaterThanOrEqual(0);expect(callRecord['timeout.remaining_ms']).toBeGreaterThan(0);const claim=records.find(record=>record.phase==='claim');expect(callRecord['request.id']).toBe(claim['request.id']);expect(records.find(record=>record.phase==='first_commit')).toMatchObject({'request.id':claim['request.id'],'mcp.tool_use_event_id':'sevt_rpc_cold',outcome:'ack_received',attempt:1});expect(f.peer.trace()).toEqual([sent('initialize'),sent('tools/list'),sent('tools/call'),sent('tools/call')]);}finally{await f.close();}
},10000);

test('actual caller gRPC deadline cancels held HTTP, commits nothing and keeps the claim so a replay sends no call',async()=>{
 const f=await composition();await f.client.listTools({workspaceId:'wksp_rpc',sessionId:'sesn_rpc',mcpServerName:'work-github'});const held=f.peer.hold('tools/call');
 const operation=f.run('sevt_rpc_deadline',1000);void operation.catch(()=>undefined);
 try{await held.entered;await expect(operation).rejects.toMatchObject({code:4});await until(()=>f.peer.counts.cancelledCalls===1);const execution=await waitForRecord(f.lines,record=>record['event.kind']==='mcpconnector.call');expect(execution).toMatchObject({'error.code':'mcp_timeout','tool.use.event.id':'sevt_rpc_deadline'});expect(f.commits).toEqual([]);expect(f.relinquishes).toEqual([]);expect(f.peer.counts.call).toBe(1);expect(f.peer.counts.effects).toBe(1);await expect(f.run('sevt_rpc_deadline')).resolves.toEqual({status:RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR,errorKind:McpErrorKind.MCP_ERROR_KIND_IN_FLIGHT,errorMessage:'MCP tool result is already in flight.',callSent:false});expect(f.peer.counts.call).toBe(1);expect(f.peer.trace()).toEqual([sent('initialize'),sent('tools/list'),sent('tools/call')]);}finally{held.release();await f.close();}
},10000);

for(const finite of [true,false])test(`actual gRPC early caller cancellation before dispatch ${finite?'finite':'unbounded'} relinquishes the claim so a replay runs the call`,async()=>{
 const f=await composition();
 const held=f.peer.hold('tools/list');
 const event=`sevt_rpc_cancel_before_${finite}`;
 const operation=f.start(event,finite?5000:undefined);void operation.outcome.catch(()=>undefined);
 try{
  await held.entered;operation.cancel();
  await expect(operation.outcome).rejects.toMatchObject({code:status.CANCELLED});
  await until(()=>f.relinquishes.length===1);
  const execution=f.lines.map(line=>JSON.parse(line)).find(record=>record.phase==='execution');
  expect(f.relinquishes[0]!.toolUseEventId).toBe(event);expect(f.relinquishes[0]!.claimId).toBe(execution['request.id']);
  expect(f.commits).toEqual([]);expect(f.peer.counts.call).toBe(0);
  held.release();await expect(f.run(event)).resolves.toMatchObject({status:RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED,callSent:false});
  expect(f.commits.map(commit=>commit.toolUseEventId)).toEqual([event]);expect(f.peer.counts.call).toBe(1);
 }finally{held.release();await f.close();}
},10000);

for(const finite of [true,false])test(`actual gRPC early caller cancellation after dispatch ${finite?'finite':'unbounded'} commits nothing and keeps the claim`,async()=>{
 const f=await composition();
 await f.client.listTools({workspaceId:'wksp_rpc',sessionId:'sesn_rpc',mcpServerName:'work-github'});
 const held=f.peer.hold('tools/call');
 const event=`sevt_rpc_cancel_after_${finite}`;
 const operation=f.start(event,finite?5000:undefined);void operation.outcome.catch(()=>undefined);
 try{
  await held.entered;operation.cancel();
  await expect(operation.outcome).rejects.toMatchObject({code:status.CANCELLED});
  await until(()=>f.peer.counts.cancelledCalls===1);
  const record=await waitForRecord(f.lines,record=>record['event.kind']==='mcpconnector.call');
  expect(record['error.code']).toBe(finite?'mcp_timeout':'mcp_internal_error');
  expect(f.commits).toEqual([]);expect(f.relinquishes).toEqual([]);
  held.release();await expect(f.run(event)).resolves.toMatchObject({errorKind:McpErrorKind.MCP_ERROR_KIND_IN_FLIGHT});
  expect(f.peer.counts).toEqual({initialize:1,list:1,call:1,effects:1,cancelledCalls:1,notifications:0});
  expect(f.peer.trace()).toEqual([sent('initialize'),sent('tools/list'),sent('tools/call')]);
 }finally{held.release();await f.close();}
},10000);

test('actual SDK dependency diagnostics stay out of owner logs and throwing sink preserves receipt',async()=>{
 const f=await composition();try{const sentinel='SENTINEL_RAW_HTTP_BODY';f.peer.faultBody=sentinel;f.peer.faults.set('tools/call',[500]);await expect(f.run('sevt_safe_failure')).resolves.toEqual({status:RunMcpToolStatus.RUN_MCP_TOOL_STATUS_RUNTIME_ERROR,errorKind:McpErrorKind.MCP_ERROR_KIND_INTERNAL,errorMessage:'internal error',callSent:false});expect(f.commits).toEqual([]);expect(f.relinquishes).toEqual([]);expect(f.lines.join('')).not.toContain(sentinel);expect(f.lines.map(line=>JSON.parse(line)).find(record=>record.phase==='tool_call')).toMatchObject({outcome:'failed'});expect(f.peer.counts.effects).toBe(0);expect(f.peer.trace()).toEqual([sent('initialize'),sent('tools/list'),sent('tools/call')]);}finally{await f.close();}
 const broken=await composition(true);try{await expect(broken.run('sevt_sink_failure')).resolves.toMatchObject({status:RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED});expect(broken.commits).toHaveLength(1);expect(broken.peer.counts.effects).toBe(1);expect(broken.logger.stats().sinkFailures).toBeGreaterThan(0);expect(broken.peer.trace()).toEqual([sent('initialize'),sent('tools/list'),sent('tools/call')]);}finally{await broken.close();}
},10000);

test('lost first Commit ACK converges original receipt without another external execution',async()=>{
 const f=await composition(false,true);try{await expect(f.run('sevt_receipt_recovery')).resolves.toMatchObject({status:RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED});expect(f.peer.counts).toMatchObject({call:1,effects:1});expect(f.commits).toHaveLength(2);expect(f.commits[1]).toEqual(f.commits[0]);const records=f.lines.map(line=>JSON.parse(line));expect(records.find(record=>record.phase==='first_commit')).toMatchObject({outcome:'failed',attempt:1});expect(records.find(record=>record.phase==='receipt_recovery')).toMatchObject({outcome:'converged',attempt:1,'request.id':f.commits[0]!.claimId,'mcp.tool_use_event_id':'sevt_receipt_recovery'});expect(records.filter(record=>record.phase==='tool_call')).toHaveLength(1);expect(f.lines.join('')).not.toContain('fixture-ack-sentinel');expect(f.peer.trace()).toEqual([sent('initialize'),sent('tools/list'),sent('tools/call')]);}finally{await f.close();}
},10000);

for(const row of [
 {name:'default total',callerMs:undefined,claimMs:166000,remainingMs:4000},
 {name:'shorter caller',callerMs:10000,claimMs:9000,remainingMs:1000},
])test(`ServiceShell claim consumes the original monotonic allowance: ${row.name}`,async()=>{
 let elapsed=0;const f=await composition(false,false,{now:()=>elapsed,claim:()=>{elapsed+=row.claimMs;}});
 const event='sevt_claim_budget';
 try{
  await expect(f.runShell(event,row.callerMs)).resolves.toMatchObject({status:RunMcpToolStatus.RUN_MCP_TOOL_STATUS_COMPLETED});
  expect(f.clientTimeouts).toEqual([row.remainingMs]);
  expect(f.sdkTimeouts).toEqual([row.remainingMs]);
  expect(f.peer.counts).toMatchObject({initialize:1,list:1,call:1,effects:1});
  expect(f.commits).toHaveLength(1);
  expect(f.commits[0]!.toolUseEventId).toBe(event);
  const claim=f.lines.map(line=>JSON.parse(line)).find(record=>record.phase==='claim');
  expect(claim).toMatchObject({'timeout.elapsed_ms':row.claimMs,'timeout.remaining_ms':row.remainingMs});
  expect(f.commits[0]!.claimId).toBe(claim['request.id']);
  expect(f.peer.trace()).toEqual([sent('initialize'),sent('tools/list'),sent('tools/call')]);
 }finally{await f.close();}
},10000);

async function waitForRecord(lines:string[],predicate:(record:Record<string,unknown>)=>boolean):Promise<Record<string,unknown>>{
 let found:Record<string,unknown>|undefined;
 await until(()=>{found=lines.map(line=>JSON.parse(line) as Record<string,unknown>).find(predicate);return found!==undefined;});
 return found!;
}
