//! Build script for fdb-sys
//!
//! Supports two build modes:
//! - `vendored` (default): Clone and build fdb5 from source using ecbuild
//! - `system`: Use `CMake` `find_package` to find system-installed fdb5
//!
//! Both modes build the CXX bridge for C++ to Rust bindings.

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/lib.rs");
    println!("cargo:rerun-if-changed=cpp/FdbBridge.h");
    println!("cargo:rerun-if-changed=cpp/Types.h");
    println!("cargo:rerun-if-changed=cpp/Key.h");
    println!("cargo:rerun-if-changed=cpp/Key.cc");
    println!("cargo:rerun-if-changed=cpp/Library.h");
    println!("cargo:rerun-if-changed=cpp/Library.cc");
    println!("cargo:rerun-if-changed=cpp/FdbHandle.h");
    println!("cargo:rerun-if-changed=cpp/FdbHandle.cc");
    println!("cargo:rerun-if-changed=cpp/ListIteratorHandle.h");
    println!("cargo:rerun-if-changed=cpp/ListIteratorHandle.cc");
    println!("cargo:rerun-if-changed=cpp/DumpIteratorHandle.h");
    println!("cargo:rerun-if-changed=cpp/DumpIteratorHandle.cc");
    println!("cargo:rerun-if-changed=cpp/StatusIteratorHandle.h");
    println!("cargo:rerun-if-changed=cpp/StatusIteratorHandle.cc");
    println!("cargo:rerun-if-changed=cpp/WipeIteratorHandle.h");
    println!("cargo:rerun-if-changed=cpp/WipeIteratorHandle.cc");
    println!("cargo:rerun-if-changed=cpp/PurgeIteratorHandle.h");
    println!("cargo:rerun-if-changed=cpp/PurgeIteratorHandle.cc");
    println!("cargo:rerun-if-changed=cpp/StatsIteratorHandle.h");
    println!("cargo:rerun-if-changed=cpp/StatsIteratorHandle.cc");
    println!("cargo:rerun-if-changed=cpp/ControlIteratorHandle.h");
    println!("cargo:rerun-if-changed=cpp/ControlIteratorHandle.cc");
    println!("cargo:rerun-if-changed=cpp/MessageArchiverWrapper.h");
    println!("cargo:rerun-if-changed=cpp/MessageArchiverWrapper.cc");
    println!("cargo:rerun-if-env-changed=fdb5_DIR");
    println!("cargo:rerun-if-env-changed=CMAKE_PREFIX_PATH");
    println!("cargo:rerun-if-env-changed=DOCS_RS");

    if bindman_utils::is_docs_rs() {
        generate_exceptions(&docs_source_include());
        return;
    }

    bindman_utils::validate_build_mode(cfg!(feature = "system"), cfg!(feature = "vendored"));

    if cfg!(feature = "system") {
        build_system();
    } else {
        build_vendored();
    }
}

/// Generate `fdb_exceptions.{h,rs}` for fdb-sys's cxx bridge: the FDB's own
/// exception classes from the headers under `include`, plus the catch blocks
/// inherited from the upstream `-sys` crates (eckit-sys, metkit-sys) via
/// [`bindman_build::collect_dep_exception_sources`].
///
/// `SchemaError` derives from `eckit::StreamParser::Error`, which no inherited
/// catch block covers. The remote client's classes derive from
/// `eckit::RemoteException`, whose inherited catch block precedes any own one
/// in the generated handler, so they are not listed: they arrive as that
/// eckit variant.
fn generate_exceptions(include: &std::path::Path) {
    let out_dir = std::path::PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR not set"));

    let own = vec![bindman_build::ExceptionSource {
        header: include.join("fdb5/api/exceptions/SchemaError.h"),
        include_path: "fdb5/api/exceptions/SchemaError.h".to_string(),
        cpp_namespace: "fdb5".to_string(),
        message_prefix: "fdb".to_string(),
        base_class: "eckit::StreamParser::Error".to_string(),
        recursive: true,
    }];

    let inherited = bindman_build::collect_dep_exception_sources();

    bindman_build::generate_exception_bridge(&bindman_build::ExceptionBridgeConfig {
        primary_namespace: "fdb",
        out_dir: &out_dir,
        own: &own,
        inherited: &inherited,
    });

    bindman_build::publish_exception_sources(&own, &out_dir);
}

/// Header root for docs builds (`DOCS_RS=1`), where the native FDB build is
/// skipped. `docs-headers/` mirrors the include-tree layout with symlinks
/// into this repo's `src/`; `cargo package` embeds the linked files' content.
fn docs_source_include() -> std::path::PathBuf {
    std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"))
        .join("docs-headers")
}

/// Build using system-installed fdb5 via `CMake` `find_package`
#[cfg(feature = "system")]
fn build_system() {
    use std::env;
    use std::path::PathBuf;

    let crate_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR not set"));

    // Get dependency paths from -sys crates
    let eckit_include = env::var("DEP_ECKIT_SYS_INCLUDE")
        .expect("DEP_ECKIT_SYS_INCLUDE not set - eckit-sys must be a dependency");
    let eckit_cpp_dir = env::var("DEP_ECKIT_SYS_CPP_DIR")
        .expect("DEP_ECKIT_SYS_CPP_DIR not set - eckit-sys must be a dependency");
    let metkit_include = env::var("DEP_METKIT_SYS_INCLUDE")
        .expect("DEP_METKIT_SYS_INCLUDE not set - metkit-sys must be a dependency");
    let metkit_cpp_dir = env::var("DEP_METKIT_SYS_CPP_DIR")
        .expect("DEP_METKIT_SYS_CPP_DIR not set - metkit-sys must be a dependency");
    let eccodes_include = env::var("DEP_ECCODES_SYS_INCLUDE")
        .expect("DEP_ECCODES_SYS_INCLUDE not set - eccodes-sys must be a dependency");
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR not set"));

    let (root, fdb_include, lib_dir) = bindman_utils::cmake_find_package("fdb5", "5.10.0");

    generate_exceptions(&fdb_include);

    println!("cargo:rustc-link-search=native={}", lib_dir.display());
    println!("cargo:rustc-link-lib=dylib=fdb5");

    // Build the CXX bridge
    cxx_build::bridge("src/lib.rs")
        .file(crate_dir.join("cpp/Key.cc"))
        .file(crate_dir.join("cpp/Library.cc"))
        .file(crate_dir.join("cpp/FdbHandle.cc"))
        .file(crate_dir.join("cpp/ListIteratorHandle.cc"))
        .file(crate_dir.join("cpp/DumpIteratorHandle.cc"))
        .file(crate_dir.join("cpp/StatusIteratorHandle.cc"))
        .file(crate_dir.join("cpp/WipeIteratorHandle.cc"))
        .file(crate_dir.join("cpp/PurgeIteratorHandle.cc"))
        .file(crate_dir.join("cpp/StatsIteratorHandle.cc"))
        .file(crate_dir.join("cpp/ControlIteratorHandle.cc"))
        .file(crate_dir.join("cpp/MessageArchiverWrapper.cc"))
        .include(&fdb_include)
        .include(&eckit_include)
        .include(&eckit_cpp_dir) // for EckitBridge.h
        .include(&metkit_include)
        .include(&metkit_cpp_dir) // for MetkitBridge.h
        .include(&eccodes_include)
        .include(crate_dir.join("cpp"))
        .include(&out_dir) // for fdb_exceptions.h (generated)
        .std("c++17")
        .compile("fdb_sys_bridge");

    // Link to eckit and metkit (bridge uses their symbols)
    let eckit_root = env::var("DEP_ECKIT_SYS_ROOT")
        .expect("DEP_ECKIT_SYS_ROOT not set - eckit-sys must be a dependency");
    let metkit_root = env::var("DEP_METKIT_SYS_ROOT")
        .expect("DEP_METKIT_SYS_ROOT not set - metkit-sys must be a dependency");
    let eccodes_root = env::var("DEP_ECCODES_SYS_ROOT")
        .expect("DEP_ECCODES_SYS_ROOT not set - eccodes-sys must be a dependency");

    println!("cargo:rustc-link-search=native={eckit_root}/lib");
    println!("cargo:rustc-link-lib=dylib=eckit");
    println!("cargo:rustc-link-search=native={metkit_root}/lib");
    println!("cargo:rustc-link-lib=dylib=metkit");
    bindman_utils::link_cpp_stdlib();

    // Rpaths for this crate's own test binaries; consumers emit their own.
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib_dir.display());
    println!("cargo:rustc-link-arg=-Wl,-rpath,{eckit_root}/lib");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{metkit_root}/lib");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{eccodes_root}/lib");

    // Re-publish each dependency's install lib dir so the downstream
    // `fdb` crate's build script can emit matching absolute rpath
    // entries on the final binary. `rustc-link-arg` emitted by a
    // library crate's build.rs does not reach binaries that link the
    // crate, so the rpath flags have to come from `fdb/build.rs`.
    println!("cargo:system_fdb5_lib={}", lib_dir.display());
    println!("cargo:system_eckit_lib={eckit_root}/lib");
    println!("cargo:system_metkit_lib={metkit_root}/lib");
    println!("cargo:system_eccodes_lib={eccodes_root}/lib");

    // Export for downstream crates
    println!("cargo:root={}", root.display());
    println!("cargo:include={}", fdb_include.display());

    // Check C++ API
    bindman_build::check_cpp_api(&fdb_include, &crate_dir.join("src/lib.rs"));
}

#[cfg(not(feature = "system"))]
fn build_system() {
    unreachable!("build_system called without system feature");
}

/// Locate the fdb C++ sources: prefer the in-tree checkout when the crate
/// lives inside the fdb repository (path or git dependency), falling back
/// to cloning the release tag (packaged crates.io case).
#[cfg(feature = "vendored")]
fn resolve_fdb_src(src_dir: &std::path::Path) -> std::path::PathBuf {
    use std::fs;

    const FDB_REPO: &str = "https://github.com/ecmwf/fdb.git";
    const FDB_TAG: &str = env!("CARGO_PKG_VERSION");

    let manifest_dir = std::path::PathBuf::from(
        std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR not set"),
    );
    if let Some(root) = manifest_dir.ancestors().nth(3)
        && root.join("CMakeLists.txt").exists()
        && root.join("VERSION").exists()
        && root.join("src/fdb5").is_dir()
    {
        eprintln!("fdb-sys: building in-tree sources at {}", root.display());

        // Retrigger on C++ source edits.
        println!("cargo:rerun-if-changed={}", root.join("src").display());
        println!(
            "cargo:rerun-if-changed={}",
            root.join("CMakeLists.txt").display()
        );
        println!("cargo:rerun-if-changed={}", root.join("VERSION").display());

        // Diverging is fine mid-development, but should never go unnoticed.
        let tree_version = fs::read_to_string(root.join("VERSION"))
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        if tree_version != FDB_TAG {
            println!(
                "cargo:warning=fdb-sys {FDB_TAG} is building in-tree fdb {tree_version} (versions differ)"
            );
        }

        return root.to_path_buf();
    }

    let fdb_src = bindman_utils::git_clone(FDB_REPO, FDB_TAG, &src_dir.join("fdb"));

    // Patch CMakeLists.txt to remove tests subdirectory (buggy when
    // ENABLE_TESTS=OFF). Only clones are patched; the in-tree checkout
    // must never be modified.
    let cmakelists = fdb_src.join("CMakeLists.txt");
    if let Ok(content) = fs::read_to_string(&cmakelists) {
        let patched = content.replace("add_subdirectory( tests )", "# add_subdirectory( tests )");
        fs::write(&cmakelists, patched).expect("failed to patch CMakeLists.txt");
    }

    fdb_src
}

/// Build fdb5 from source using ecbuild
#[cfg(feature = "vendored")]
#[allow(clippy::too_many_lines)]
fn build_vendored() {
    use std::env;
    use std::fs;
    use std::path::PathBuf;
    use std::process::Command;

    const ECBUILD_REPO: &str = "https://github.com/ecmwf/ecbuild.git";
    const ECBUILD_TAG: &str = "3.13.1";

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR not set"));
    let src_dir = out_dir.join("src");
    let build_dir = out_dir.join("build");
    let install_dir = out_dir.join("install");

    fs::create_dir_all(&src_dir).expect("Failed to create src directory");
    fs::create_dir_all(&build_dir).expect("Failed to create build directory");

    // Get dependency paths from -sys crates
    let eckit_root = env::var("DEP_ECKIT_SYS_ROOT")
        .expect("DEP_ECKIT_SYS_ROOT not set - eckit-sys must be a dependency");
    let metkit_root = env::var("DEP_METKIT_SYS_ROOT")
        .expect("DEP_METKIT_SYS_ROOT not set - metkit-sys must be a dependency");
    let eccodes_root = env::var("DEP_ECCODES_SYS_ROOT")
        .expect("DEP_ECCODES_SYS_ROOT not set - eccodes-sys must be a dependency");

    let ecbuild_src = bindman_utils::git_clone(ECBUILD_REPO, ECBUILD_TAG, &src_dir.join("ecbuild"));
    let fdb_src = resolve_fdb_src(&src_dir);

    // cmake hard-errors if the source path recorded in CMakeCache.txt changes
    // (e.g. cloned <-> in-tree); wipe the build dir when it is stale.
    if let Ok(cache) = fs::read_to_string(build_dir.join("CMakeCache.txt")) {
        let cached_src = cache
            .lines()
            .find_map(|l| l.strip_prefix("CMAKE_HOME_DIRECTORY:INTERNAL="));
        if cached_src != fdb_src.to_str() {
            fs::remove_dir_all(&build_dir).expect("Failed to remove stale fdb build directory");
            fs::create_dir_all(&build_dir).expect("Failed to create build directory");
        }
    }

    let ecbuild_bin = ecbuild_src.join("bin/ecbuild");
    let num_jobs = bindman_utils::build_parallelism();

    let cmake_prefix_path = format!("{eckit_root};{metkit_root};{eccodes_root}");

    // Build fdb
    let mut cmd = Command::new(&ecbuild_bin);
    cmd.current_dir(&build_dir)
        .arg(format!("--prefix={}", install_dir.display()))
        .arg("--")
        .arg(&fdb_src)
        .arg(format!("-DCMAKE_PREFIX_PATH={cmake_prefix_path}"))
        .arg(format!(
            "-DCMAKE_BUILD_TYPE={}",
            bindman_utils::cmake_build_type()
        ))
        // Always disabled (no features)
        .arg("-DENABLE_TESTS=OFF")
        .arg("-DBUILD_TESTING=OFF")
        .arg("-DENABLE_DOCS=OFF")
        .arg("-DENABLE_FDB_DOCUMENTATION=OFF")
        .arg("-DENABLE_BUILD_TOOLS=OFF")
        .arg("-DENABLE_FDB_BUILD_TOOLS=OFF")
        .arg("-DENABLE_PYTHON_ZARR_INTERFACE=OFF");

    // Core features
    cmd.arg(format!(
        "-DENABLE_GRIB={}",
        bindman_utils::on_off(cfg!(feature = "grib"))
    ));
    cmd.arg(format!(
        "-DENABLE_TOCFDB={}",
        bindman_utils::on_off(cfg!(feature = "tocfdb"))
    ));
    cmd.arg(format!(
        "-DENABLE_FDB_REMOTE={}",
        bindman_utils::on_off(cfg!(feature = "fdb-remote"))
    ));

    // Storage backends
    cmd.arg(format!(
        "-DENABLE_RADOSFDB={}",
        bindman_utils::on_off(cfg!(feature = "radosfdb"))
    ));
    cmd.arg(format!(
        "-DENABLE_LUSTRE={}",
        bindman_utils::on_off(cfg!(feature = "lustre"))
    ));
    cmd.arg(format!(
        "-DENABLE_DAOSFDB={}",
        bindman_utils::on_off(cfg!(feature = "daosfdb"))
    ));
    cmd.arg(format!(
        "-DENABLE_DAOS_ADMIN={}",
        bindman_utils::on_off(cfg!(feature = "daos-admin"))
    ));
    cmd.arg(format!(
        "-DENABLE_DUMMY_DAOS={}",
        bindman_utils::on_off(cfg!(feature = "dummy-daos"))
    ));

    // Other
    cmd.arg(format!(
        "-DENABLE_EXPERIMENTAL={}",
        bindman_utils::on_off(cfg!(feature = "experimental"))
    ));
    cmd.arg(format!(
        "-DENABLE_SANDBOX={}",
        bindman_utils::on_off(cfg!(feature = "sandbox"))
    ));

    // Use @rpath install names — the leaf binary sets rpaths via bindman_utils::emit_rpaths()
    #[cfg(target_os = "macos")]
    cmd.arg("-DCMAKE_INSTALL_NAME_DIR=@rpath");

    bindman_utils::run_command(&mut cmd, "ecbuild configure fdb");

    bindman_utils::run_command(
        Command::new("cmake")
            .args(["--build", ".", "--parallel", &num_jobs])
            .current_dir(&build_dir),
        "cmake build fdb",
    );

    bindman_utils::run_command(
        Command::new("cmake")
            .args(["--install", "."])
            .current_dir(&build_dir),
        "cmake install fdb",
    );

    let include_dir = install_dir.join("include");
    let crate_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR not set"));

    generate_exceptions(&include_dir);

    // FDB source directory contains private headers that may be needed
    let fdb_src_include = fdb_src.join("src");

    let eckit_cpp_dir = env::var("DEP_ECKIT_SYS_CPP_DIR")
        .expect("DEP_ECKIT_SYS_CPP_DIR not set - eckit-sys must be a dependency");
    let metkit_cpp_dir = env::var("DEP_METKIT_SYS_CPP_DIR")
        .expect("DEP_METKIT_SYS_CPP_DIR not set - metkit-sys must be a dependency");

    // Build the CXX bridge
    cxx_build::bridge("src/lib.rs")
        .file(crate_dir.join("cpp/Key.cc"))
        .file(crate_dir.join("cpp/Library.cc"))
        .file(crate_dir.join("cpp/FdbHandle.cc"))
        .file(crate_dir.join("cpp/ListIteratorHandle.cc"))
        .file(crate_dir.join("cpp/DumpIteratorHandle.cc"))
        .file(crate_dir.join("cpp/StatusIteratorHandle.cc"))
        .file(crate_dir.join("cpp/WipeIteratorHandle.cc"))
        .file(crate_dir.join("cpp/PurgeIteratorHandle.cc"))
        .file(crate_dir.join("cpp/StatsIteratorHandle.cc"))
        .file(crate_dir.join("cpp/ControlIteratorHandle.cc"))
        .file(crate_dir.join("cpp/MessageArchiverWrapper.cc"))
        .include(&include_dir)
        .include(&fdb_src_include)
        .include(format!("{eckit_root}/include"))
        .include(&eckit_cpp_dir) // for EckitBridge.h
        .include(format!("{metkit_root}/include"))
        .include(&metkit_cpp_dir) // for MetkitBridge.h
        .include(format!("{eccodes_root}/include"))
        .include(crate_dir.join("cpp"))
        .include(&out_dir) // for fdb_exceptions.h (generated)
        .std("c++17")
        .compile("fdb_sys_bridge");

    // Link against the install directory
    let fdb_lib_dir = bindman_utils::resolve_lib_dir(&install_dir);
    println!("cargo:rustc-link-search=native={}", fdb_lib_dir.display());
    println!("cargo:rustc-link-lib=dylib=fdb5");
    bindman_utils::link_cpp_stdlib();

    // Export for downstream crates (still point to install dir for headers)
    println!("cargo:root={}", install_dir.display());
    println!("cargo:include={}", include_dir.display());

    // Check C++ API
    bindman_build::check_cpp_api(&fdb_src_include, &crate_dir.join("src/lib.rs"));
}

#[cfg(not(feature = "vendored"))]
fn build_vendored() {
    unreachable!("build_vendored called without vendored feature");
}
