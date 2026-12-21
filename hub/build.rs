//! Two internal cfgs keep the multi-hub gates short:
//! - `mh_routes`: route presence code (route-test fixtures or the release `multihub` feature)
//! - `mh_copies`: direct-copy code (copy-test fixtures or the release `multihub` feature)
//! A compiled-in path still needs the runtime switch (`HUB_MULTIHUB`) to serve anything.
fn main() {
    println!("cargo::rustc-check-cfg=cfg(mh_routes)");
    println!("cargo::rustc-check-cfg=cfg(mh_copies)");
    let on = |f: &str| std::env::var_os(format!("CARGO_FEATURE_{f}")).is_some();
    if on("ROUTE_TEST") || on("MULTIHUB") {
        println!("cargo::rustc-cfg=mh_routes");
    }
    if on("COPY_TEST") || on("MULTIHUB") {
        println!("cargo::rustc-cfg=mh_copies");
    }
}
