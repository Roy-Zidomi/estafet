import { Worker } from "@estafet/sdk";

import { activities } from "./activities.ts";
import { koneksi, TASK_QUEUE } from "./config.ts";
import { pesanTiket, refundTerlambat } from "./workflow.ts";

const worker = new Worker({ ...koneksi(), taskQueue: TASK_QUEUE, workflows: [pesanTiket, refundTerlambat], activities });
await worker.run();
process.exit(0);
