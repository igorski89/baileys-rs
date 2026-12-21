// Run upstream 7.2.4's username helpers (Utils/username.ts) and learnUsernames
// (Socket/chats.ts) on synthetic input.
// node scripts/generate-username-fixtures.mjs <upstream packages/baileys> <dir with node_modules/lru-cache>
import {stripTypeScriptTypes,createRequire} from 'node:module'
import {readFile,writeFile,mkdtemp,rm} from 'node:fs/promises'
import {join,resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {pathToFileURL} from 'node:url'
const upstream=resolve(process.argv[2]??'../Baileys/packages/baileys'),modules=resolve(process.argv[3]??'../Baileys-pr')
const {LRUCache}=createRequire(join(modules,'package.json'))('lru-cache'),temp=await mkdtemp(join(tmpdir(),'baileys-username-'))
const slice=(text,from,to)=>{const i=text.indexOf(from),j=text.indexOf(to,i);if(i<0||j<0)throw Error(`cannot find ${from}`);return text.slice(i,j)}
try {
  for(const name of ['constants','jid-utils']){
    let s=await readFile(join(upstream,`src/WABinary/${name}.ts`),'utf8');s=s.replace(/export enum WAJIDDomains \{([^}]+)\}/,(_,b)=>'export const WAJIDDomains = {'+b.replaceAll('=',':')+'}')
    await writeFile(join(temp,`${name}.mjs`),stripTypeScriptTypes(s).replaceAll("'./constants'","'./constants.mjs'").replaceAll("'./jid-utils'","'./jid-utils.mjs'"))
  }
  let utils=await readFile(join(upstream,'src/Utils/username.ts'),'utf8')
  utils=stripTypeScriptTypes(utils.replace(/import type [^\n]+\n/,'')).replace("from '../WABinary'","from './jid-utils.mjs'")
  await writeFile(join(temp,'username.mjs'),utils)
  const chats=await readFile(join(upstream,'src/Socket/chats.ts'),'utf8')
  const learn=slice(chats,'\tconst knownUsernames = new LRUCache','\n\t/** fetch the usernames of users')
  await writeFile(join(temp,'learn.mjs'),`import {jidNormalizedUser} from './jid-utils.mjs';import {normalizeUsername} from './username.mjs';
export const make=(LRUCache,shouldIgnoreJid,ev)=>{${stripTypeScriptTypes(learn)};return learnUsernames}`)
  const u=await import(pathToFileURL(join(temp,'username.mjs'))),{make}=await import(pathToFileURL(join(temp,'learn.mjs')))

  const names=['ab','abc','a'.repeat(35),'a'.repeat(36),'abc def','abç','émile','1234','_1_','a_1','.abc','abc.','a..b','a.b','www.site','WWW.x','site.com','x.HTML','x.htm','x.txt2','mywhatsapp','FaceBookfan','oculus_','insta','@abc','ab-c','ABC','a'.repeat(3)+'💚','']
  const validate=names.map(name=>({name,error:u.validateUsername(name)??null}))
  const keys=['1234','123','12345','ABC123','abc123','ABCDEF','ABCDE1','ABCD','1234567','AB12C3','12 4',''].map(key=>({key,valid:u.isUsernameKey(key)}))
  const normalize=['@abc','abc','@@abc','@',''].map(name=>({name,normalized:u.normalizeUsername(name)}))
  const messageKeys=[
    {remoteJid:'100@s.whatsapp.net',remoteJidAlt:'900@lid',remoteJidUsername:'alice'},
    {remoteJid:'900@lid',remoteJidAlt:'100@s.whatsapp.net',remoteJidUsername:'alice'},
    {remoteJid:'g@g.us',participant:'200@s.whatsapp.net',participantAlt:'800@lid',participantUsername:'bob'},
    {remoteJid:'g@g.us',participant:'200@s.whatsapp.net',participantAlt:'300@s.whatsapp.net'},
    {remoteJid:'100@s.whatsapp.net'},
  ].map(key=>({key,expected:u.getMessageKeyUsernames(key)}))
  const groups=[
    {id:'g@g.us',owner:'900@lid',ownerUsername:'own',subjectOwner:'901@lid',subjectOwnerUsername:'subj',descOwner:'902@lid',descOwnerUsername:'desc',participants:[{id:'900@lid',username:'own'},{id:'200@s.whatsapp.net',lid:'800@lid',username:'second'},{id:'300@s.whatsapp.net',lid:'300@s.whatsapp.net'},{id:'400@s.whatsapp.net'}]},
    {id:'g@g.us',participants:[]},
  ].map(metadata=>({metadata,expected:u.getGroupMetadataUsernames(metadata)}))

  // Calls to learnUsernames on one socket, in order; jids ending in @broadcast are ignored.
  const calls=[
    [{id:'900@lid',username:'alice'},{id:'901:3@lid',username:'@bob'}],
    [{id:'900@lid',username:'alice'}],
    [{id:'900@lid',username:'alice2'},{id:'900@lid',username:'alice2'}],
    [{id:'900@lid',username:null},{id:'901@lid',username:undefined},{id:'902@lid',username:''}],
    [{id:'900@lid',username:null}],
    [{id:'900@lid',username:'alice'},{id:undefined,username:'x'},{id:'',username:'x'},{id:null,username:'x'}],
    [{id:'status@broadcast',username:'x'},{id:'not a jid',username:'x'}],
    [{id:'903@lid',username:'@'},{id:'903@lid',username:'@'}],
    [{id:'100:2@s.whatsapp.net',username:'pn'}],
  ]
  const events=[],learnUsernames=make(LRUCache,jid=>jid.endsWith('@broadcast'),{emit:(event,data)=>events.push({event,data:data.map(c=>({id:c.id,username:c.username===undefined?null:c.username}))})})
  const learning=calls.map(updates=>{events.length=0;learnUsernames(updates);return {updates:updates.map(x=>({id:x.id??null,username:x.username===undefined?'(undefined)':x.username})),events:[...events]}})
  await writeFile('tests/fixtures/username.json',JSON.stringify({validate,keys,normalize,messageKeys,groups,learning},null,1)+'\n')
  console.log(`Generated ${validate.length} names, ${keys.length} keys and ${learning.length} learn calls`)
}finally{await rm(temp,{recursive:true,force:true})}
