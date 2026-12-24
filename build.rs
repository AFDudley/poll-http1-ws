use std::env;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::process::Command;

struct BuildPlan {
    cc: String,
    cc_args: Vec<String>,
    ar: String,
    ar_args: Vec<String>,
    directives: Vec<String>,
}

fn plan_build(
    target_os: &str,
    out_dir: &Path,
    cc: String,
    ar: String,
) -> Result<BuildPlan, Box<dyn Error>> {
    if target_os != "linux" {
        return Err(
            format!("poll-http1-ws targets Linux only (found target_os={target_os})").into(),
        );
    }

    let source = "c/posix_net.c";
    let object = out_dir.join("posix_net.o");
    let archive = out_dir.join("libposix_net.a");
    let object_str = object.to_str().ok_or("OUT_DIR is not valid UTF-8")?;
    let archive_str = archive.to_str().ok_or("OUT_DIR is not valid UTF-8")?;

    let cc_args = [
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
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let ar_args = ["rcs", archive_str, object_str]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let directives = vec![
        format!("cargo:rustc-link-search=native={}", out_dir.display()),
        "cargo:rustc-link-lib=static=posix_net".to_owned(),
        format!("cargo:rerun-if-changed={source}"),
        "cargo:rerun-if-env-changed=CC".to_owned(),
        "cargo:rerun-if-env-changed=AR".to_owned(),
    ];

    Ok(BuildPlan {
        cc,
        cc_args,
        ar,
        ar_args,
        directives,
    })
}

fn run(cmd: &str, args: &[String]) -> Result<(), Box<dyn Error>> {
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

fn emit_directives(directives: &[String]) {
    for directive in directives {
        println!("{directive}");
    }
}

fn read_env() -> Result<(String, PathBuf, String, String), Box<dyn Error>> {
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_else(|_| "linux".to_string());
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    let cc = env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let ar = env::var("AR").unwrap_or_else(|_| "ar".to_string());
    Ok((target_os, out_dir, cc, ar))
}

fn main() -> Result<(), Box<dyn Error>> {
    let (target_os, out_dir, cc, ar) = read_env()?;
    let plan = plan_build(&target_os, &out_dir, cc, ar)?;
    run(&plan.cc, &plan.cc_args)?;
    run(&plan.ar, &plan.ar_args)?;
    emit_directives(&plan.directives);
    Ok(())
}
