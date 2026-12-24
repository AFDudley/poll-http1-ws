/-!
  Proof-carrying atomic value wrappers (`PollHttp1Ws.Types.Values`).
-/

namespace PollHttp1Ws.Types.Values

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

end PollHttp1Ws.Types.Values
