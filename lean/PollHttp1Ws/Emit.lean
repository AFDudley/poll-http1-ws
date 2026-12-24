import PollHttp1Ws.Types.Values
import PollHttp1Ws.RustAst
import PollHttp1Ws.Http1
import PollHttp1Ws.Ws
import PollHttp1Ws.PosixNet

/-!
  Pure emitter target table and CLI argument parser (`PollHttp1Ws.Emit`).
-/

namespace PollHttp1Ws.Emit

open PollHttp1Ws.Types.Values
open PollHttp1Ws.RustAst
open PollHttp1Ws.Http1
open PollHttp1Ws.Ws
open PollHttp1Ws.PosixNet

/-- One generated output file paired with its repository-relative path. -/
structure Target where
  relPath : NonEmptyText
  content : NonEmptyText

/-- Certified list of emitted files. -/
def targets : List Target :=
  let _ := httpModuleCert
  let _ := wsModuleCert
  let _ := posixNet_safe
  [ ⟨NonEmptyText.ofLiteral "src/http1.rs",
      NonEmptyText.ofLiteral (renderRustModule httpModule) (renderRustModule_ne_empty httpModule)⟩
  , ⟨NonEmptyText.ofLiteral "src/ws.rs",
      NonEmptyText.ofLiteral (renderRustModule wsModule) (renderRustModule_ne_empty wsModule)⟩
  , ⟨NonEmptyText.ofLiteral "c/posix_net.c",
      NonEmptyText.ofLiteral emitPosixNet emitPosixNet_ne_empty⟩
  ]

/-- Emitter CLI operation mode. -/
inductive Mode | check | write

/-- Parse `emit-net` command-line arguments into a mode and root directory path string. -/
def parseArgs (args : List String) (mode : Option Mode) (root : String) :
    Except String (Mode × String) :=
  match args with
  | [] =>
    match mode with
    | some m => .ok (m, root)
    | none => .error "usage: emit-net (--write | --check) [--root <dir>]"
  | "--check" :: rest => parseArgs rest (some .check) root
  | "--write" :: rest => parseArgs rest (some .write) root
  | "--root" :: dir :: rest => parseArgs rest mode dir
  | other :: _ => .error s!"unknown argument: {other}"

end PollHttp1Ws.Emit
