/**
 * Local-only RustFS settings shared by the stack and the node bundle. These are
 * throwaway credentials for a container that only listens on the swarm's
 * private overlay network; nothing here is a real secret.
 */
export const RUSTFS_IMAGE = "rustfs/rustfs:1.0.6";
export const RUSTFS_SERVICE = "slate-rustfs";
export const S3 = {
  endpoint: `http://${RUSTFS_SERVICE}:9000`,
  bucket: "slate",
  accessKeyId: "slatelocal",
  secretAccessKey: "slatelocalsecret",
};
export const SHARD_COUNT = 16;
