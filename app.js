const http = require('http');
const port = process.env.PORT || 3000;
http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end('<h1>Hello from co!</h1><p>这个应用由 Muse 创建仓库并部署到 Altare。</p>');
}).listen(port, '0.0.0.0', () => console.log('Listening on ' + port));
