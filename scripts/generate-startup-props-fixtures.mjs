// Upstream master #3646 (42665ad2): run the real `fetchProps` with saved
// server settings, sliced from `packages/baileys/src/Socket/chats.ts`, and
// write tests/fixtures/startup_props.json.
// Usage: node scripts/generate-startup-props-fixtures.mjs <upstream checkout at 42665ad2> [out]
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
 const source=await readFile(join(src,'Socket/chats.ts'),'utf8'),binary=await readFile(join(src,'WABinary/generic-utils.ts'),'utf8')
 const helpers=binary.slice(binary.indexOf('const indexCache'),binary.indexOf('export const getBinaryNodeChildBuffer'))
 const codes=slice(source,'const SERVER_PROP_CODES =','/** `history` is set')
 const apply=slice(source,'const applyServerProps =','// the server doesn\'t send them again')
 const pick=slice(source,'const pickServerProps =','/** fetch AB props */')
 const fetch=slice(source,'const fetchProps =','\n\t/**')
 const factory=`export async function run(creds,response){const requests=[],events=[],authState={creds:JSON.parse(JSON.stringify(creds))},DEFAULT_TC_TOKEN_LIFETIME={duration:604800,buckets:4},serverProps={privacyTokenOn1to1:true,profilePicPrivacyToken:true,lidTrustedTokenIssueToLid:false,usernameContactDisplay:true},S_WHATSAPP_NET='@s.whatsapp.net',logger={debug(){}},ev={emit:(name,data)=>events.push({name,data:JSON.parse(JSON.stringify(data))})},query=async node=>{requests.push(node);return response};`
 const body=`const atStart=savedServerProps(authState.creds);if(atStart)applyServerProps(atStart.values);const startProps={...serverProps};await fetchProps();const c=authState.creds;return {requests,events,startProps:{privacyTokenOn1to1:startProps.privacyTokenOn1to1,profilePicPrivacyToken:startProps.profilePicPrivacyToken,lidTrustedTokenIssueToLid:startProps.lidTrustedTokenIssueToLid},serverProps:{privacyTokenOn1to1:serverProps.privacyTokenOn1to1,profilePicPrivacyToken:serverProps.profilePicPrivacyToken,lidTrustedTokenIssueToLid:serverProps.lidTrustedTokenIssueToLid},lastPropHash:c.lastPropHash??null,saved:c.serverProps??null};}`
 await writeFile(join(temp,'props.mjs'),stripTypeScriptTypes(helpers+codes+factory+apply+pick+fetch+body))
 const {run}=await import(pathToFileURL(join(temp,'props.mjs')))
 const node=(tag,attrs={},content)=>({tag,attrs,...(content===undefined?{}:{content})}),prop=attrs=>node('prop',attrs)
 const all=['10518','9666','14303','3639','4746','865','909','996','997']
 const full=(over={})=>Object.fromEntries(all.map(c=>[c,over[c]===undefined?null:over[c]]))
 const savedCases=[
  ['none',{}],
  ['hash only',{lastPropHash:'old'}],
  ['complete',{lastPropHash:'old',serverProps:{hash:'old',values:full({'10518':'false','14303':'true'})}}],
  ['other hash',{lastPropHash:'newer',serverProps:{hash:'old',values:full({'10518':'false'})}}],
  ['incomplete',{lastPropHash:'old',serverProps:{hash:'old',values:{'10518':'false','9666':null}}}],
  ['extra code',{lastPropHash:'old',serverProps:{hash:'old',values:{...full({'9666':'0'}),'1234':'x'}}}]
 ]
 const lists=[[],[prop({name:'10518',value:'true'})],[prop({name:'privacy_token_sending_on_all_1_on_1_messages',value:'false'}),prop({config_code:'9666',config_value:'0'})],[prop({name:'14303',value:'',config_value:'1'}),prop({name:'3639',value:'7'}),prop({name:'unknown',value:'x'}),node('ignored',{name:'10518',value:'false'})],[prop({name:'10518'})]]
 const cases=[]
 for(const [label,creds] of savedCases)for(const hash of [null,'','old','new'])for(const list of lists){
  const response=node('iq',{},[node('props',hash===null?{}:{hash},list)])
  cases.push({label,creds,response,expected:await run(creds,response)})
 }
 for(const [label,creds] of savedCases){const response=node('iq');cases.push({label:`${label}, no props`,creds,response,expected:await run(creds,response)})}
 await writeFile(out,JSON.stringify({cases},null,2)+'\n');console.log(`Generated ${cases.length} fetchProps cases`)
}finally{await rm(temp,{recursive:true,force:true})}
