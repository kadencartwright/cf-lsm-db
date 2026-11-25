/** Test-only Worker: hosts the lake-compute container DO and its R2 gateway (no application). */
export { LakeComputeContainer, R2S3Gateway } from "../src/compute-container.ts";
export default {
  fetch() {
    return new Response("not found", { status: 404 });
  },
} satisfies ExportedHandler;
