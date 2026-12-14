// Responde quem e e o que recebeu, para o teste conferir o roteamento do nginx.
import { createServer } from 'node:http';

const nome = process.argv[2];
const server = createServer((req, res) => {
  res.setHeader('Content-Type', 'application/json');
  res.end(JSON.stringify({
    servico: nome,
    url: req.url,
    authorization: req.headers.authorization ?? null,
    forwardedFor: req.headers['x-forwarded-for'] ?? null,
    forwardedProto: req.headers['x-forwarded-proto'] ?? null
  }));
});
server.on('upgrade', (req, socket) => {
  socket.end(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nX-Servico: ${nome}${req.url}\r\n\r\n`);
});
server.listen(8080);
process.on('SIGTERM', () => process.exit(0));
