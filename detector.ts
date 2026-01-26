import { Kafka } from 'kafkajs';
import * as fs from 'fs';
import * as path from 'path';

const BROKER_URL = 'BROKERURL';
const INPUT_TOPIC = 'market-orders';
const OUTPUT_TOPIC = 'investigation-results';
const MY_TEAM_NAME = 'TEAMNAME'; 

const caCert = fs.readFileSync(path.resolve(__dirname, './ca.pem'));
const clientCert = fs.readFileSync(path.resolve(__dirname, './service.cert'));
const clientKey = fs.readFileSync(path.resolve(__dirname, './service.key'));

const kafka = new Kafka({
  clientId: `investigator-${MY_TEAM_NAME}`,
  brokers: [BROKER_URL],
  ssl: {
    rejectUnauthorized: true,
    ca: [caCert],
    key: clientKey,
    cert: clientCert,
  }
});

const consumer = kafka.consumer({ groupId: `group-${MY_TEAM_NAME}` });
const producer = kafka.producer();

async function run() {
  await consumer.connect();
  await producer.connect();


}

run().catch(console.error);