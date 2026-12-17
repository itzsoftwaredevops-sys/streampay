/**
 * Example: page through all recipient streams and plan chunked `withdraw_many`
 * batches (<= 20 ids per batch) using `iterateRecipientStreams` and `planClaimAll`.
 */
import {
  StreamPayClient,
  iterateRecipientStreams,
  planClaimAll,
} from "../src/index.js";

async function main(): Promise<void> {
  const contractId = process.env.STREAMPAY_CONTRACT_ID;
  const recipient = process.env.STREAMPAY_RECIPIENT;
  if (!contractId || !recipient) {
    throw new Error("Set STREAMPAY_CONTRACT_ID and STREAMPAY_RECIPIENT to run this example.");
  }

  const client = new StreamPayClient({
    contractId,
    ...(process.env.SOROBAN_RPC_URL ? { rpcUrl: process.env.SOROBAN_RPC_URL } : {}),
  });

  const streamIds: bigint[] = [];
  for await (const streamId of iterateRecipientStreams(client, recipient, { pageSize: 25 })) {
    streamIds.push(streamId);
  }

  const batches = planClaimAll(streamIds, { maxChunk: 20 });
  console.log(`Found ${streamIds.length} recipient streams across ${batches.length} withdraw_many batch(es).`);
  batches.forEach((chunk, idx) => {
    console.log(`Batch ${idx + 1}: ${chunk.map((id) => id.toString()).join(", ")}`);
  });
}

void main();
