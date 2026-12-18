'use strict';

if(process.env.REHEARSAL_CHILD==='issuer' && process.send){
// Test-only issuer process. The ephemeral Ed25519 private key never leaves
// this process. IPC carries only the public key and requested signatures.
const {generateKeyPairSync,sign} = require('node:crypto');
const pair=generateKeyPairSync('ed25519');
process.send?.({type:'ready',publicKey:pair.publicKey.export({type:'spki',format:'pem'})});
process.on('message',message=>{
  if(message?.type!=='sign' || !Number.isSafeInteger(message.id)
    || typeof message.payload!=='string')return;
  try {
    const signature=sign(null,Buffer.from(message.payload,'base64'),pair.privateKey);
    process.send?.({type:'signature',id:message.id,value:signature.toString('base64')});
  } catch {
    process.send?.({type:'refused',id:message.id});
  }
});
}
