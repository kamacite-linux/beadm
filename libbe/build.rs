fn main() {
    println!("cargo:rustc-link-lib=zfs");
    println!("cargo:rustc-link-lib=zfs_core");
    println!("cargo:rustc-link-lib=nvpair");
}
