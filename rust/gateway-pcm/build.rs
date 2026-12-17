fn main() {
    println!("cargo:rustc-cdylib-link-arg=-Wl,-soname,librptadv_gateway_pcm.so.1");
}
