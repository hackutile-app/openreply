npm run worker &
exec node -e "require('http').createServer((q,r)=>r.end('ok')).listen(process.env.PORT||10000)"
