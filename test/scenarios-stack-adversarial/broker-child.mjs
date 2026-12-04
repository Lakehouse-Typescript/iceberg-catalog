import { startKafka } from '../scenarios-streaming-ts/streaming.mjs';

const broker = await startKafka();
process.send({ bootstrap: broker.bootstrap });
