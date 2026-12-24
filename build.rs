use std::env;
use std::error::Error;
use std::path::PathBuf;
use std::process::Command;

fn run(cmd: &str, args: &[&str]) -> Result<(), Box<dyn Error>> {
    let output = Command::new(cmd)
        .args(args)
        .output()
        .map_err(|e| format!("failed to invoke `{cmd}`: {e}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("`{cmd} {args:?}` exited with {}: {stderr}", output.status).into());
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_else(|_| "linux".to_string());
    if target_os != "linux" {
        return Err(format!("poll-http1-ws targets Linux only (found target_os={target_os})").into());
    }

    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    let source = "c/posix_net.c";
    let object = out_dir.join("posix_net.o");
    let archive = out_dir.join("libposix_net.a");
    let object_str = object.to_str().ok_or("OUT_DIR is not valid UTF-8")?;
    let archive_str = archive.to_str().ok_or("OUT_DIR is not valid UTF-8")?;

    let cc = env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let ar = env::var("AR").unwrap_or_else(|_| "ar".to_string());

    run(
        &cc,
        &[
            "-std=c11",
            "-D_GNU_SOURCE",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-O2",
            "-c",
            source,
            "-o",
            object_str,
        ],
    )?;
    run(&ar, &["rcs", archive_str, object_str])?;

    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static=posix_net");
    println!("cargo:rerun-if-changed={source}");
    println!("cargo:rerun-if-env-changed=CC");
    println!("cargo:rerun-if-env-changed=AR");
    Ok(())
}
