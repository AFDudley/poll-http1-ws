import PollHttp1Ws

open PollHttp1Ws.Emit

def main (args : List String) : IO UInt32 := do
  match parseArgs args none "." with
  | .error msg =>
    IO.eprintln msg
    return 2
  | .ok (.write, rootStr) =>
    let root := System.FilePath.mk rootStr
    for tgt in targets do
      let full := root / tgt.relPath.raw
      if let some parent := full.parent then
        IO.FS.createDirAll parent
      IO.FS.writeFile full tgt.content.raw
      IO.println s!"wrote {tgt.relPath.raw} ({tgt.content.raw.utf8ByteSize} bytes)"
    return 0
  | .ok (.check, rootStr) =>
    let root := System.FilePath.mk rootStr
    let mut failed := false
    for tgt in targets do
      let full := root / tgt.relPath.raw
      try
        let actual ← IO.FS.readFile full
        if actual == tgt.content.raw then
          IO.println s!"OK: {tgt.relPath.raw} ({tgt.content.raw.utf8ByteSize} bytes, byte-identical)"
        else
          IO.eprintln s!"DRIFT: {tgt.relPath.raw} differs from Lean emitter output"
          failed := true
      catch
        | .noFileOrDirectory .. =>
          IO.eprintln s!"MISSING: {tgt.relPath.raw}"
          failed := true
        | e =>
          IO.eprintln s!"ERROR: {tgt.relPath.raw}: {e}"
          failed := true
    return if failed then 1 else 0
