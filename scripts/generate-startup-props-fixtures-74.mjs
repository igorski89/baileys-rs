// Upstream master #3648 and #2438 at b3c2d0c5: run the real `makeServerProps`,
// `savedServerProps` and `applyServerProps` (`Utils/server-props.ts`) and
// `pickServerProps` and `fetchProps` (`Socket/chats.ts`) with saved server
// settings, and write tests/fixtures/startup_props.json. `ensureNctSalt` is
// recorded, not run. The 7.3-era generator for 42665ad2 is
// generate-startup-props-fixtures.mjs.
// Usage: node scripts/generate-startup-props-fixtures-74.mjs <upstream checkout at b3c2d0c5> [out]
import {stripTypeScriptTypes} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys'),out=process.argv[3]??'tests/fixtures/startup_props.json'
const temp=await mkdtemp(join(tmpdir(),'baileys-startup-props-'))
const slice=(source,start,end)=>{const i=source.indexOf(start);if(i<0)throw new Error(`missing ${start}`);const j=source.indexOf(end,i);if(j<0)throw new Error(`missing end of ${start}`);return source.slice(i,j)}
try {
 const src=join(upstream,'packages/baileys/src')
 const chats=await readFile(join(src,'Socket/chats.ts'),'utf8'),props=await readFile(join(src,'Utils/server-props.ts'),'utf8'),binary=await readFile(join(src,'WABinary/generic-utils.ts'),'utf8')
 const defaults=await readFile(join(src,'Defaults/index.ts'),'utf8'),tc=await readFile(join(src,'Utils/tc-token-utils.ts'),'utf8')
 const constants=slice(defaults,'export const PLACEHOLDER_MAX_AGE_SECONDS','\n')+'\n'+slice(tc,'export const DEFAULT_TC_TOKEN_LIFETIME','\n')+'\n'
 const helpers=binary.slice(binary.indexOf('const indexCache'),binary.indexOf('export const getBinaryNodeChildBuffer'))
 const serverProps=props.slice(props.indexOf('/** The numbers of the server settings'))
 const pick=slice(chats,'const pickServerProps =','\n\t/**')
 const fetch=slice(chats,'const fetchProps =','\n\t/**')
 const flags=['nctTokenSendEnabled','privacyTokenOn1to1','profilePicPrivacyToken','lidTrustedTokenIssueToLid','usernameContactDisplay','privacyTokenOnGroupCreate','privacyTokenOnGroupAdd','privacyTokenOnLookup']
 const factory=`export async function run(creds,response){const requests=[],events=[],authState={creds:JSON.parse(JSON.stringify(creds))};let ensured=0;const ensureNctSalt=async()=>{ensured++};const S_WHATSAPP_NET='@s.whatsapp.net',logger={debug(){}},ev={emit:(name,data)=>events.push({name,data:JSON.parse(JSON.stringify(data))})},query=async node=>{requests.push(node);return response};const serverProps=makeServerProps(authState.creds);const pickFlags=p=>Object.fromEntries(${JSON.stringify(flags)}.map(k=>[k,!!p[k]]));const startProps=pickFlags(serverProps);`
 const body=`await fetchProps();const c=authState.creds;return {requests,events,startProps,serverProps:pickFlags(serverProps),ensureNctSalt:ensured,lastPropHash:c.lastPropHash??null,saved:c.serverProps??null};}`
 await writeFile(join(temp,'props.mjs'),stripTypeScriptTypes((constants+helpers+serverProps).replace(/^import .*$/gm,'')+factory+pick+fetch+body))
 const {run}=await import(pathToFileURL(join(temp,'props.mjs')))
 const node=(tag,attrs={},content)=>({tag,attrs,...(content===undefined?{}:{content})}),prop=attrs=>node('prop',attrs)
 const nine=['10518','9666','14303','3639','4746','865','909','996','997']
 const all=['24941',...nine,'11261','11262','40287']
 const full=(codes,over={})=>Object.fromEntries(codes.map(c=>[c,over[c]===undefined?null:over[c]]))
 const savedCases=[
  ['none',{}],
  ['hash only',{lastPropHash:'old'}],
  ['complete',{lastPropHash:'old',serverProps:{hash:'old',values:full(all,{'10518':'false','14303':'true','11261':'1'})}}],
  ['nine codes',{lastPropHash:'old',serverProps:{hash:'old',values:full(nine,{'10518':'false','14303':'true'})}}],
  ['other hash',{lastPropHash:'newer',serverProps:{hash:'old',values:full(all,{'10518':'false'})}}],
  ['incomplete',{lastPropHash:'old',serverProps:{hash:'old',values:{'10518':'false','9666':null,'24941':'true'}}}],
  ['extra code',{lastPropHash:'old',serverProps:{hash:'old',values:{...full(all,{'9666':'0','40287':'true'}),'1234':'x'}}}]
 ]
 const lists=[[],[prop({name:'10518',value:'true'})],[prop({name:'privacy_token_sending_on_all_1_on_1_messages',value:'false'}),prop({config_code:'9666',config_value:'0'})],[prop({name:'14303',value:'',config_value:'1'}),prop({name:'3639',value:'7'}),prop({name:'unknown',value:'x'}),node('ignored',{name:'10518',value:'false'})],[prop({name:'10518'})],
  [prop({name:'24941',value:'true'})],[prop({name:'wa_nct_token_send_enabled',value:'1'}),prop({name:'privacy_token_sending_on_group_create',value:'true'})],[prop({config_code:'11262',config_value:'1'}),prop({name:'web_usync_privacy_hints',value:'true'}),prop({name:'24941',value:'false'})]]
 const cases=[]
 for(const [label,creds] of savedCases)for(const hash of [null,'','old','new'])for(const list of lists){
  const response=node('iq',{},[node('props',hash===null?{}:{hash},list)])
  cases.push({label,creds,response,expected:await run(creds,response)})
 }
 for(const [label,creds] of savedCases){const response=node('iq');cases.push({label:`${label}, no props`,creds,response,expected:await run(creds,response)})}
 await writeFile(out,JSON.stringify({cases},null,2)+'\n');console.log(`Generated ${cases.length} fetchProps cases`)
}finally{await rm(temp,{recursive:true,force:true})}
