"""Comparaison des sorties Spark avec les exports Qlik."""

import pandas as pd

from compare import compare, strptime_format


def test_strptime_format() -> None:
    """Un format de date Qlik se traduit pour strptime, sauf noms de mois et millisecondes."""
    assert strptime_format("DD/MM/YYYY") == "%d/%m/%Y"
    assert strptime_format("YYYY-MM-DD hh:mm:ss") == "%Y-%m-%d %H:%M:%S"
    # noms de mois, millisecondes : on ne devine pas
    assert strptime_format("DD MMM YYYY") is None
    assert strptime_format("DD/MM/YYYY hh:mm:ss[.fff]") is None


def test_text_dates_of_qlik_export_match_spark_dates() -> None:
    """Les dates texte d'un export Qlik se comparent aux dates Spark avec le DateFormat."""
    qlik = pd.DataFrame({"Jour": ["29/12/2024", "30/12/2024"]})
    spark = pd.DataFrame({"Jour": pd.to_datetime(["2024-12-29", "2024-12-30"])})
    assert not compare(qlik, spark, 6, [])[0]
    assert compare(qlik, spark, 6, [], ["%d/%m/%Y"])[0]


def test_column_partly_like_dates_stays_text() -> None:
    """Une colonne dont seules certaines valeurs ressemblent a des dates reste du texte."""
    qlik = pd.DataFrame({"Code": ["01/02/2024", "ABC"]})
    spark = pd.DataFrame({"Code": ["01/02/2024", "ABC"]})
    assert compare(qlik, spark, 6, [], ["%d/%m/%Y"])[0]


def test_duplicates_are_counted() -> None:
    """Deux lignes identiques cote Qlik contre une seule cote Spark font un ecart."""
    qlik = pd.DataFrame({"a": ["x", "x"]})
    spark = pd.DataFrame({"a": ["x"]})
    assert not compare(qlik, spark, 6, [])[0]
