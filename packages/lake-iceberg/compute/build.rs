fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Vendored protoc: no system protobuf compiler needed (also inside the Docker build).
    unsafe { std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?) };
    tonic_prost_build::configure().build_client(true).compile_protos(&["proto/lake_compute.proto"], &["proto"])?;
    Ok(())
}
