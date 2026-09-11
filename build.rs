//! Build script for aike-sqlite.
//!
//! Copies `types/sqlite.d.ts` (the TypeScript declaration for this module)
//! into `aike/types/base/sqlite.d.ts`, so aike's own `build.rs` picks it up
//! when assembling its aggregate `types/aike.d.ts`. Per project convention the
//! generated aggregate is never edited directly — the source fragment lives in
//! `aike/types/base/`.

use std::{env, fs, path::Path};

fn main() {
    let manifest_dir = env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR not set");
    let src = Path::new(&manifest_dir).join("types").join("sqlite.d.ts");

    // Resolve aike relative to this crate: <workspace>/aike
    let aike_types_base = Path::new(&manifest_dir)
        .parent()
        .map(|p| p.join("aike").join("types").join("base"))
        .expect("aike-sqlite must be inside the workspace");

    if let Err(e) = fs::create_dir_all(&aike_types_base) {
        println!("cargo:warning=aike-sqlite: cannot create {}: {e}", aike_types_base.display());
        return;
    }
    let dst = aike_types_base.join("sqlite.d.ts");
    if let Err(e) = fs::copy(&src, &dst) {
        println!("cargo:warning=aike-sqlite: cannot copy {} -> {}: {e}", src.display(), dst.display());
    } else {
        println!("cargo:rerun-if-changed={}", src.display());
    }
}
