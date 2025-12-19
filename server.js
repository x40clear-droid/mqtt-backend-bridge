/**
 * [BACKEND APPLICATION]
 * This is a Node.js script. Run this locally or on a VPS.
 * Usage: 
 *   1. npm install express socket.io mqtt cors
 *   2. node server.js
 */

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mqtt = require('mqtt');
const cors = require('cors');

const app = express();
app.use(cors());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*", // Allow connections from your Vercel app
    methods: ["GET", "POST"]
  }
});

// Use the port assigned by the cloud provider (Render/Railway) or 3001 for localhost
const PORT = process.env.PORT || 3001;

// Store MQTT clients per socket connection
const mqttClients = new Map();

io.on('connection', (socket) => {
  console.log(`[Web] UI Connected: ${socket.id}`);

  // 1. Handle Request to Connect to MQTT Broker
  socket.on('mqtt_connect', (config) => {
    try {
      if (mqttClients.has(socket.id)) {
        mqttClients.get(socket.id).end();
        mqttClients.delete(socket.id);
      }

      // Allow connecting to standard TCP ports (1883) since this is Node.js
      const protocol = config.protocol === 'ws' ? 'ws' : 'mqtt'; // Map 'tcp' to 'mqtt'
      const brokerUrl = `${protocol}://${config.host}:${config.port}`;
      
      console.log(`[MQTT] Connecting to ${brokerUrl} for ${socket.id}`);

      const client = mqtt.connect(brokerUrl, {
        username: config.username,
        password: config.password,
        clientId: `backend_bridge_${socket.id.substring(0, 4)}`,
        connectTimeout: 5000,
      });

      client.on('connect', () => {
        console.log(`[MQTT] Connected: ${brokerUrl}`);
        socket.emit('mqtt_status', { status: 'Connected' });
      });

      client.on('error', (err) => {
        console.error(`[MQTT] Error: ${err.message}`);
        socket.emit('mqtt_status', { status: 'Error', error: err.message });
      });

      client.on('close', () => {
        console.log(`[MQTT] Closed`);
        // Don't auto-emit disconnect here to avoid loops, let UI decide
      });

      client.on('message', (topic, message) => {
        // Relay message to Web UI
        // Send as ArrayBuffer/Buffer to match frontend expectation
        socket.emit('mqtt_message', {
            topic: topic,
            payload: message, 
            qos: 0,
            retain: false
        });
      });

      mqttClients.set(socket.id, client);

    } catch (e) {
      console.error("Bridge Error:", e);
      socket.emit('mqtt_status', { status: 'Error', error: e.message });
    }
  });

  // 2. Handle Subscription
  socket.on('mqtt_subscribe', (topic) => {
    const client = mqttClients.get(socket.id);
    if (client && client.connected) {
      client.subscribe(topic, (err) => {
        if (!err) console.log(`[MQTT] Subscribed to ${topic}`);
      });
    }
  });

  // 3. Handle Unsubscription
  socket.on('mqtt_unsubscribe', (topic) => {
    const client = mqttClients.get(socket.id);
    if (client && client.connected) {
      client.unsubscribe(topic);
    }
  });

  // 4. Handle Disconnect
  socket.on('mqtt_disconnect', () => {
    const client = mqttClients.get(socket.id);
    if (client) {
      client.end();
      mqttClients.delete(socket.id);
      console.log(`[MQTT] Disconnected by User`);
      socket.emit('mqtt_status', { status: 'Disconnected' });
    }
  });

  // Cleanup on socket disconnect
  socket.on('disconnect', () => {
    console.log(`[Web] UI Disconnected: ${socket.id}`);
    const client = mqttClients.get(socket.id);
    if (client) {
      client.end();
      mqttClients.delete(socket.id);
    }
  });
});

server.listen(PORT, () => {
  console.log(`=========================================`);
  console.log(`   MQTT Backend Bridge running on :${PORT}`);
  console.log(`=========================================`);
});