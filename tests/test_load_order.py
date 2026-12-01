"""Ordre des lignes sans monotonically_increasing_id()."""

from pathlib import Path

from check import check_section
from qlik2sql import inline_type, values_sql


def test_inline_is_a_plain_values() -> None:
    """Un INLINE est un simple VALUES : ses colonnes typees, rien de l'ordre
    de chargement."""
    sql = values_sql(["Code", "Lib"], [["1", "Un"], ["2", "Deux"]])
    assert sql == (
        "SELECT CAST(Code AS BIGINT) AS Code, Lib\nFROM VALUES\n"
        "  ('1', 'Un'),\n  ('2', 'Deux')\nAS t(Code, Lib)"
    )


def test_inline_numbers_are_typed() -> None:
    """Comme Qlik, un INLINE lit 99 comme un nombre ; un code a zero en tete
    ou une colonne mixte reste du texte."""
    assert inline_type(["99", "0", "-3", ""]) == "BIGINT"
    assert inline_type(["1.5", "2"]) == "DOUBLE"
    assert inline_type(["007", "1"]) is None
    assert inline_type(["1", "a"]) is None
    assert inline_type(["", ""]) is None


def test_check_refuses_monotonically_increasing_id(tmp_path: Path) -> None:
    """Le controle refuse la fonction, meme ecrite par le modele."""
    query = tmp_path / "query.sql"
    query.write_text(
        "-- l.1 : T\n"
        "SELECT Code, min(array(monotonically_increasing_id())) AS _qlik_order\n"
        "FROM VALUES ('1') AS v(Code) GROUP BY Code\n",
        encoding="utf-8",
    )
    errors, _ = check_section({"views": {}, "statement_lines": [1]}, query)
    assert any("monotonically_increasing_id() interdit" in e for e in errors)
