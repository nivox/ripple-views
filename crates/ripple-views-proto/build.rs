fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "proto/ripple/v1/common.proto",
        "proto/ripple/v1/demand_worker.proto",
        "proto/ripple/v1/lifecycle_worker.proto",
    ];
    for proto in &protos {
        println!("cargo:rerun-if-changed={proto}");
    }
    tonic_build::configure().compile_protos(&protos, &["proto"])?;
    Ok(())
}
