//! Generate only the installed network provider bindings.
use std::{env, path::PathBuf};

fn main() {
    let mut builder = bindgen::Builder::default()
        .header_contents("worker.h", "#include <rptadv_iax2_client.h>")
        .allowlist_type("rptadv_.*")
        .allowlist_var("RPTADV_IAX2_SERVICE_ONLY")
        .layout_tests(false)
        .generate_comments(false)
        .clang_macro_fallback()
        .clang_macro_fallback_build_dir(PathBuf::from(env::var_os("OUT_DIR").unwrap()))
        .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()));
    for (key, default) in [
        ("RPTADV_CODEC_INCLUDE", "/usr/include/rptadv-codec"),
        ("RPTADV_IAX2_INCLUDE", "/usr/include/rptadv_iax2"),
    ] {
        println!("cargo:rerun-if-env-changed={key}");
        let dir = env::var(key).unwrap_or_else(|_| default.to_owned());
        builder = builder.clang_arg(format!("-I{dir}"));
    }
    builder
        .generate()
        .expect("installed IAX2 headers")
        .write_to_file(PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("abi.rs"))
        .expect("write IAX2 bindings");
}
