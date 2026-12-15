fn main() {
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os == "linux" {
        // Export Lua C API symbols from the binary so dynamic Lua C modules
        // (e.g. `lua-mongo`) loaded via `require(...)` can resolve `lua_*` symbols.
        println!("cargo:rustc-link-arg-bins=-rdynamic");
    } else if target_os == "macos" {
        println!("cargo:rustc-link-arg-bins=-Wl,-export_dynamic");
    }
}
