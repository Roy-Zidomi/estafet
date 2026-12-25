import { Worker } from "@estafet/sdk";

import { activities, TASK_QUEUE, workflows } from "./workflows.ts";

const { ESTAFET_ADDRESS: address = "", ESTAFET_API_KEY: apiKey = "" } = process.env;
await new Worker({ address, apiKey, taskQueue: TASK_QUEUE, workflows, activities }).run();
