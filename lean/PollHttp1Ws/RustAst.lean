/-!
  Closed, typed Rust AST, pure line renderer, and module safety certificates
  (`PollHttp1Ws.RustAst`).

  Items are constructed from typed AST nodes rather than raw source templates.
  `safeModule_no_unsafe` proves that any module whose items are all safe renders no line
  opening an `unsafe fn` declaration, and `RustModuleCert` pairs that guarantee with
  decidable completeness over the required declared names.
-/

namespace PollHttp1Ws.RustAst

/-- A guaranteed non-empty UTF-8 string. -/
structure NonEmptyText where
  private mk ::
  raw : String
  valid : raw ≠ ""
  deriving Repr, DecidableEq

namespace NonEmptyText

def parse (s : String) : Except String NonEmptyText :=
  if h : s ≠ "" then .ok ⟨s, h⟩
  else .error "empty text is not a valid NonEmptyText"

def ofLiteral (s : String) (h : s ≠ "" := by decide) : NonEmptyText :=
  ⟨s, h⟩

instance : BEq NonEmptyText where
  beq a b := a.raw == b.raw

instance : LawfulBEq NonEmptyText where
  rfl {a} := beq_self_eq_true a.raw
  eq_of_beq {a b} h := by
    cases a
    cases b
    cases eq_of_beq (α := String) h
    rfl

end NonEmptyText

/-- Item and field visibility. -/
inductive RustVis | pub_ | pubCrate | priv_

/-- Rust type expressions. -/
inductive RustTy
  | unit | bool | u8 | u16 | u32 | u64 | i16 | i32 | i64 | usize
  | strRef | string | byteSlice
  | vec (elem : RustTy)
  | named (name : NonEmptyText)
  | option (elem : RustTy)
  | result (ok err : RustTy)

/-- Function safety qualifier. -/
inductive RustSafety | safe | unsafe_

/-- Named field; `vis` is rendered in structs only. -/
structure RustField where
  vis : RustVis
  name : NonEmptyText
  ty : RustTy

/-- Function parameter. -/
structure RustParam where
  name : NonEmptyText
  ty : RustTy

/-- Enum variant; empty `fields` renders as a unit variant. -/
structure RustVariant where
  name : NonEmptyText
  fields : List RustField

/-- Top-level Rust items. -/
inductive RustItem
  | constStr (vis : RustVis) (name val : NonEmptyText)
  | structDef (vis : RustVis) (derives : List NonEmptyText) (name : NonEmptyText)
      (fields : List RustField)
  | enumDef (vis : RustVis) (derives : List NonEmptyText) (name : NonEmptyText)
      (variants : List RustVariant)
  | fnDef (vis : RustVis) (safety : RustSafety) (name : NonEmptyText) (params : List RustParam)
      (ret : RustTy) (bodyLines : List NonEmptyText)

/-- A complete emitted Rust module. -/
structure RustModule where
  header : NonEmptyText
  items : List RustItem

private def renderRustVis : RustVis → String
  | .pub_ => "pub " | .pubCrate => "pub(crate) " | .priv_ => ""

private def renderRustTy : RustTy → String
  | .unit => "()" | .bool => "bool" | .u8 => "u8" | .u16 => "u16" | .u32 => "u32" | .u64 => "u64"
  | .i16 => "i16" | .i32 => "i32" | .i64 => "i64" | .usize => "usize"
  | .strRef => "&str" | .byteSlice => "&[u8]" | .string => "String" | .named n => n.raw
  | .vec t => "Vec<" ++ renderRustTy t ++ ">"
  | .option t => "Option<" ++ renderRustTy t ++ ">"
  | .result t e => "Result<" ++ renderRustTy t ++ ", " ++ renderRustTy e ++ ">"

private def binding (n : NonEmptyText) (t : RustTy) : String :=
  n.raw ++ ": " ++ renderRustTy t

private def block (derives : List NonEmptyText) (head : String) (body : List String) : List String :=
  (if derives.isEmpty then [] else ["#[derive(" ++ ", ".intercalate (derives.map (·.raw)) ++ ")]"])
    ++ (head ++ " {") :: body.map ("    " ++ ·) ++ ["}"]

private def variantLine (v : RustVariant) : String :=
  v.name.raw ++ if v.fields.isEmpty then "," else
    " { " ++ ", ".intercalate (v.fields.map fun f => binding f.name f.ty) ++ " },"

private def renderRustItemLines : RustItem → List String
  | .constStr v n s => [renderRustVis v ++ "const " ++ n.raw ++ ": &str = " ++ s.raw.quote ++ ";"]
  | .structDef v ds n fs => block ds (renderRustVis v ++ "struct " ++ n.raw)
      (fs.map fun f => renderRustVis f.vis ++ binding f.name f.ty ++ ",")
  | .enumDef v ds n vs => block ds (renderRustVis v ++ "enum " ++ n.raw) (vs.map variantLine)
  | .fnDef v s n ps r body => block (body := body.map (·.raw)) [] (renderRustVis v
      ++ (if s matches .unsafe_ then "unsafe fn " else "fn ") ++ n.raw ++ "("
      ++ ", ".intercalate (ps.map fun p => binding p.name p.ty) ++ ") -> " ++ renderRustTy r)

/-- Render a module as source lines: header comment, then each item after a blank line. -/
def renderRustModuleLines (m : RustModule) : List String :=
  (m.header.raw.splitOn "\n").map ("// " ++ ·) ++ m.items.flatMap ("" :: renderRustItemLines ·)

/-- Render a module as source text with a trailing newline. -/
def renderRustModule (m : RustModule) : String :=
  String.intercalate "\n" (renderRustModuleLines m) ++ "\n"

/-- Rendered modules are always non-empty. -/
theorem renderRustModule_ne_empty (m : RustModule) : renderRustModule m ≠ "" := by
  intro h
  have hsz := congrArg String.utf8ByteSize h
  simp [renderRustModule, String.utf8ByteSize_append] at hsz

/-- True iff no item is an `unsafe fn`. -/
def RustModule.isSafe (m : RustModule) : Bool :=
  m.items.all (!· matches .fnDef _ .unsafe_ _ _ _ _)

/-- `line` opens an `unsafe fn` declaration at some visibility. -/
def OpensUnsafeFn (l : String) : Prop :=
  ∃ v, (renderRustVis v ++ "unsafe fn ").toList <+: l.toList

/-- A module of safe items renders no line opening an `unsafe fn`. -/
theorem safeModule_no_unsafe (m : RustModule) (h : m.isSafe) :
    ∀ line ∈ renderRustModuleLines m, ¬ OpensUnsafeFn line := by
  simp only [renderRustModuleLines, List.mem_append, List.mem_map, List.mem_flatMap]
  rintro line (⟨_, _, rfl⟩ | ⟨i, hi, hl⟩) ⟨v, hv⟩
  · cases v <;> simp [renderRustVis] at hv
  · have hs := List.all_eq_true.mp h i hi
    revert line
    rcases i with ⟨w⟩ | ⟨w⟩ | ⟨w⟩ | ⟨w, _ | _⟩ <;> cases v <;> cases w <;>
      simp +contextual [renderRustItemLines, block, renderRustVis, or_imp] at hs ⊢

/-- Name an item declares. -/
def RustItem.declName : RustItem → NonEmptyText
  | .constStr _ n _ | .structDef _ _ n _ | .enumDef _ _ n _ | .fnDef _ _ n _ _ _ => n

/-- Names a module declares, in item order. -/
def RustModule.declNames (m : RustModule) : List NonEmptyText :=
  m.items.map RustItem.declName

/-- Certificate that `m` declares no `unsafe fn` and declares every name in `required`. -/
structure RustModuleCert (m : RustModule) (required : List NonEmptyText) : Type where
  safe : m.isSafe = true
  complete : ∀ n ∈ required, n ∈ m.declNames

/-- A certified module renders no line opening an `unsafe fn`. -/
theorem RustModuleCert.no_unsafe_lines {m : RustModule} {req : List NonEmptyText}
    (cert : RustModuleCert m req) : ∀ line ∈ renderRustModuleLines m, ¬ OpensUnsafeFn line :=
  safeModule_no_unsafe m cert.safe

/-- Every item's name is declared and occurs in a rendered line. -/
theorem RustModuleCert.declName_subset_rendered {m : RustModule} {i : RustItem}
    (hi : i ∈ m.items) : i.declName ∈ m.declNames ∧
      ∃ line ∈ renderRustModuleLines m, i.declName.raw.toList <:+: line.toList := by
  refine ⟨List.mem_map_of_mem hi, ?_⟩
  rcases i with _ | ⟨_, _ | _⟩ | ⟨_, _ | _⟩ | ⟨_, _ | _⟩ <;>
    refine ⟨?_, List.mem_append_right _ (List.mem_flatMap.mpr ⟨_, hi, .tail _ ?_⟩), ?_⟩ <;>
    first | (refine .tail _ ?_; exact .head _) | exact .head _ | skip
  all_goals
    simp only [String.toList_append, RustItem.declName] <;>
    repeat first
      | exact (List.suffix_append _ _).isInfix
      | refine List.IsInfix.trans ?_ (List.prefix_append _ _).isInfix

/-- Every required name occurs in a rendered line of a certified module. -/
theorem RustModuleCert.required_rendered {m : RustModule} {req : List NonEmptyText}
    (cert : RustModuleCert m req) (n : NonEmptyText) (hn : n ∈ req) :
    ∃ line ∈ renderRustModuleLines m, n.raw.toList <:+: line.toList := by
  obtain ⟨_, hi, rfl⟩ := List.mem_map.mp (cert.complete n hn)
  exact (declName_subset_rendered hi).2

end PollHttp1Ws.RustAst
