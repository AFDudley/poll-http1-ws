import PollHttp1Ws

open PollHttp1Ws.Emit

private def writeAll (root : System.FilePath) : IO UInt32 := do
  for tgt in targets do
    let full := root / tgt.relPath.val
    if let some parent := full.parent then
      IO.FS.createDirAll parent
    IO.FS.writeFile full tgt.content.val
    IO.println s!"wrote {tgt.relPath.val} ({tgt.content.val.utf8ByteSize} bytes)"
  return 0

private def checkAll (root : System.FilePath) : IO UInt32 := do
  let mut failed := false
  for tgt in targets do
    let full := root / tgt.relPath.val
    try
      let actual ← IO.FS.readFile full
      if actual == tgt.content.val then
        IO.println s!"OK: {tgt.relPath.val} ({tgt.content.val.utf8ByteSize} bytes, byte-identical)"
      else
        IO.eprintln s!"DRIFT: {tgt.relPath.val} differs from Lean emitter output"
        failed := true
    catch
      | .noFileOrDirectory .. =>
        IO.eprintln s!"MISSING: {tgt.relPath.val}"
        failed := true
      | e =>
        IO.eprintln s!"ERROR: {tgt.relPath.val}: {e}"
        failed := true
  return if failed then 1 else 0

def main (args : List String) : IO UInt32 := do
  match parseArgs args none "." with
  | .error msg =>
    IO.eprintln msg
    return 2
  | .ok (.write, rootStr) => writeAll (System.FilePath.mk rootStr)
  | .ok (.check, rootStr) => checkAll (System.FilePath.mk rootStr)
