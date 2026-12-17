use std::{env, path::PathBuf};

fn main() {
    let include = env::var_os("RPTADV_GATEWAY_PCM_INCLUDE")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../gateway-pcm/include")
        });
    let header = include.join("rptadv_gateway_pcm_v1.h");
    println!("cargo:rerun-if-changed={}", header.display());
    println!("cargo:rerun-if-env-changed=RPTADV_GATEWAY_PCM_INCLUDE");
    bindgen::Builder::default()
        .header(header.to_str().expect("UTF-8 staged SDK path"))
        .allowlist_type("rptadv_pcm_.*")
        .allowlist_var("RPTADV_PCM_MAX_FRAMES")
        .layout_tests(false)
        .generate_comments(false)
        .generate()
        .expect("generate exact installed Gateway PCM ABI")
        .write_to_file(PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("pcm.rs"))
        .expect("write generated bindings");
}
