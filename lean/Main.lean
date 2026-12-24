import PollHttp1Ws

open PollHttp1Ws.RustAst
open PollHttp1Ws.Http1
open PollHttp1Ws.Ws
open PollHttp1Ws.PosixNet

private structure Target where
  relPath : String
  content : String

private def targets : List Target :=
  let _ := httpModuleCert
  let _ := wsModuleCert
  let _ := posixNet_safe
  [ ⟨"src/http1.rs", renderRustModule httpModule⟩
  , ⟨"src/ws.rs", renderRustModule wsModule⟩
  , ⟨"c/posix_net.c", emitPosixNet⟩
  ]

private inductive Mode | check | write

private def parseArgs (args : List String) (mode : Option Mode) (root : System.FilePath) :
    Except String (Mode × System.FilePath) :=
  match args with
  | [] =>
    match mode with
    | some m => .ok (m, root)
    | none => .error "usage: emit-net (--write | --check) [--root <dir>]"
  | "--check" :: rest => parseArgs rest (some .check) root
  | "--write" :: rest => parseArgs rest (some .write) root
  | "--root" :: dir :: rest => parseArgs rest mode (System.FilePath.mk dir)
  | other :: _ => .error s!"unknown argument: {other}"

private def writeAll (root : System.FilePath) : IO UInt32 := do
  for tgt in targets do
    let full := root / tgt.relPath
    if let some parent := full.parent then
      IO.FS.createDirAll parent
    IO.FS.writeFile full tgt.content
    IO.println s!"wrote {tgt.relPath} ({tgt.content.utf8ByteSize} bytes)"
  return 0

private def checkAll (root : System.FilePath) : IO UInt32 := do
  let mut failed := false
  for tgt in targets do
    let full := root / tgt.relPath
    if !(← full.pathExists) then
      IO.eprintln s!"MISSING: {tgt.relPath}"
      failed := true
    else
      let actual ← IO.FS.readFile full
      if actual == tgt.content then
        IO.println s!"OK: {tgt.relPath} ({tgt.content.utf8ByteSize} bytes, byte-identical)"
      else
        IO.eprintln s!"DRIFT: {tgt.relPath} differs from Lean emitter output"
        failed := true
  return if failed then 1 else 0

def main (args : List String) : IO UInt32 := do
  match parseArgs args none (System.FilePath.mk ".") with
  | .error msg =>
    IO.eprintln msg
    return 2
  | .ok (.write, root) => writeAll root
  | .ok (.check, root) => checkAll root
