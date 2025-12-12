// server.js
const express = require('express');
const path = require('path');
const mqtt = require('mqtt');
const WebSocket = require('ws');

const MQTT_HOST = process.env.MQTT_HOST || '0e21d6f5acd94ae9b0dd90343c84ce7b.s1.eu.hivemq.cloud';
const MQTT_PORT = process.env.MQTT_PORT ? parseInt(process.env.MQTT_PORT) : 8883;
const MQTT_USER = process.env.MQTT_USER || 'm3innova';
const MQTT_PASS = process.env.MQTT_PASS || 'M3innova';

// Topics
const TOPIC_DISTANCE = 'iot/esp32/distance';
const TOPIC_STATUS = 'iot/esp32/led/status';
const TOPIC_CONTROL = 'iot/esp32/led/control';
const TOPIC_ALERT = 'iot/esp32/alert';

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (req,res)=> res.json({ok:true}));

const server = app.listen(PORT, () => {
  console.log('Server listening on port', PORT);
});

const wss = new WebSocket.Server({ server });
let wsClients = new Set();

wss.on('connection', (ws) => {
  console.log('WebSocket client connected');
  wsClients.add(ws);
  ws.on('message', (msg) => {
    try {
      const data = JSON.parse(msg);
      if (data.type === 'control' && data.payload) {
        // publish to MQTT broker
        const payload = typeof data.payload === 'string' ? data.payload : JSON.stringify(data.payload);
        mqttClient.publish(TOPIC_CONTROL, payload);
      }
    } catch (e) {
      console.warn('WS message parse error', e);
    }
  });
  ws.on('close', () => wsClients.delete(ws));
});

// MQTT connection (TLS)
const connectUrl = `mqtts://${MQTT_HOST}:${MQTT_PORT}`;
const mqttClient = mqtt.connect(connectUrl, {
  username: MQTT_USER,
  password: MQTT_PASS,
  rejectUnauthorized: false  // accept the broker cert; change to true if you configure CA
});

mqttClient.on('connect', () => {
  console.log('Connected to MQTT broker at', MQTT_HOST);
  mqttClient.subscribe([TOPIC_DISTANCE, TOPIC_STATUS, TOPIC_ALERT], (err) => {
    if (err) console.error('Subscribe error', err);
  });
});

mqttClient.on('error', (err) => {
  console.error('MQTT Error', err);
});

mqttClient.on('message', (topic, message) => {
  const txt = message.toString();
  // normalize message type name for WS clients
  let type;
  if (topic === TOPIC_DISTANCE) type = 'distance';
  else if (topic === TOPIC_STATUS) type = 'status';
  else if (topic === TOPIC_ALERT) type = 'alert';
  else type = topic;

  const payload = { type, value: txt };

  const raw = JSON.stringify(payload);
  wsClients.forEach(ws => {
    if (ws.readyState === WebSocket.OPEN) ws.send(raw);
  });
});
