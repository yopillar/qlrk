"""Controles automatiques d'une requete traduite, sans modele et sans donnees.

On verifie work/<script>/<table>/query.sql par rapport a ce que le manifest
sait de la table :
  - il ne reste plus de bloc "TODO(model)"
  - il n'y a qu'une requete, et pas d'instruction interdite (CREATE, INSERT...)
  - elle ne lit que des vues ou des CTE qui existent
  - toutes les colonnes de sortie attendues y figurent
  - chaque instruction Qlik est citee dans un commentaire "l.<n>"
  - avec --parse (toujours le cas depuis translate.py), Spark parse la
    requete, puis l'analyse sur des vues vides quand on connait toutes leurs
    colonnes (colonne qui n'existe pas, fonction inconnue...)

Ca ne prouve pas que le resultat est juste, c'est le travail de verify.py
sur les donnees. Mais ca rattrape en une seconde les oublis classiques d'un
petit modele.

Usage :
    python tools/check.py work/ventes                  # toutes les tables
    python tools/check.py work/ventes --only 012_lot   # valide une table corrigee
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pyspark est facultatif pour les controles statiques
    from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))
import journal  # noqa: E402
from conf import missing_library, query_sha, work_dir  # noqa: E402
from qlik2sql import FILE_VIEW_SUFFIX  # noqa: E402

FORBIDDEN = (
    "CREATE",
    "INSERT",
    "DELETE",
    "UPDATE",
    "MERGE",
    "DROP",
    "ALTER",
    "TRUNCATE",
    "CACHE",
    "REFRESH",
)
# Au-dela de 30 % d'instructions Qlik non citees, on considere que la requete a
# saute une partie du script.
MAX_UNREFERENCED = 0.3


def strip_sql_comments(sql: str) -> str:
    """Retire les commentaires -- et /* */ d'une requete."""
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    return re.sub(r"--[^\n]*", " ", sql)


TOKENS = re.compile(r"'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\"|`(?:``|[^`])*`")


def strip_sql_strings(sql: str, idents: bool = False) -> str:
    """Vide les chaines '...' (et les noms `...` si idents=True). On traite les
    deux dans la meme regex, sinon l'apostrophe de `Payment's type` serait
    prise pour le debut d'une chaine."""

    def repl(m: re.Match[str]) -> str:
        """Chaine videe, ou nom vide si idents."""
        tok = m.group()
        if tok[0] in "'\"":
            return "''"
        return "``" if idents else tok

    return TOKENS.sub(repl, sql)


SPARK_TYPES = {
    "int": "INT",
    "integer": "INT",
    "bigint": "BIGINT",
    "long": "BIGINT",
    "smallint": "SMALLINT",
    "tinyint": "TINYINT",
    "binary": "BINARY",
    "double": "DOUBLE",
    "float": "DOUBLE",
    "decimal": "DECIMAL(38,10)",
    "numeric": "DECIMAL(38,10)",
    "number": "DOUBLE",
    "string": "STRING",
    "str": "STRING",
    "text": "STRING",
    "varchar": "STRING",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "datetime": "TIMESTAMP",
    "boolean": "BOOLEAN",
    "bool": "BOOLEAN",
}


def spark_type(t: object) -> str:
    """Traduit un type de conf/schema en type Spark (STRING si on ne le
    connait pas)."""
    if not t:
        return "STRING"
    text = str(t).lower().strip()
    # un decimal garde sa precision : decimal(18,2)
    if re.fullmatch(r"(decimal|numeric)\(\s*\d+\s*,\s*\d+\s*\)", text):
        return "DECIMAL" + text[text.index("(") :].replace(" ", "")
    return SPARK_TYPES.get(text.split("(")[0].strip(), "STRING")


# Erreurs liees aux types. Tant que toutes les colonnes ne sont pas typees (une
# colonne sans type est declaree STRING), on ne peut pas s'y fier.
TYPE_ERRORS = (
    "DATATYPE_MISMATCH",
    "CAST_WITHOUT_SUGGESTION",
    "UNEXPECTED_INPUT_TYPE",
    "BINARY_OP_DIFF_TYPES",
)
# Colonne introuvable : quand il n'y a pas de schema, les colonnes amont sont
# deduites du script et peuvent etre incompletes. On le signale, sans bloquer,
# sauf si toutes les colonnes lues sont sures (voir columns_sure).
KNOWLEDGE_ERRORS = ("UNRESOLVED_COLUMN",)


def spark_message(exc: Exception) -> str:
    """Premiere ligne utile d'une erreur de Spark.

    Le message commence parfois par une ligne vide : sans cela, le modele
    ne recevait que "syntaxe SQL :" et ne savait pas quoi corriger.

    Args:
        exc: l'erreur.

    Returns:
        Sa premiere ligne non vide, ou "".
    """
    return next((x.strip() for x in str(exc).splitlines() if x.strip()), "")


def unknown_columns(section: dict) -> list[str]:
    """Vues lues par la table dont on ne connait pas les colonnes.

    Spark ne peut pas analyser la requete sans elles : la table n'est alors
    pas controlee, et ses types de sortie ne sont pas calcules.

    Args:
        section: la table, avec ses vues.

    Returns:
        Les noms de ces vues.
    """
    return [v for v, p in section.get("views", {}).items() if not p.get("columns")]


def columns_sure(section: dict) -> bool:
    """Dit si toutes les colonnes que lit la table sont sures.

    Elles le sont quand elles viennent d'un schema de conf/schema ou d'un
    vrai fichier, pas d'un autre script (RESIDENT, STORE). Une colonne
    introuvable est alors une vraie erreur, que le modele peut corriger
    avec la liste que donne Spark.

    Args:
        section: la table, avec ses vues.

    Returns:
        True si chaque vue a des colonnes sures.
    """
    views = section.get("views", {}).values()
    return bool(views) and all(v.get("columns_sure") for v in views)


def cached_answers_dropped(cache_path: Path, section: dict) -> int:
    """Retire de work/expressions.json les reponses non verifiees d'une table
    que le controle refuse.

    Sans cela, la retraduction redonne au modele sa reponse fausse comme
    piste, et un modele faible la recopie.

    Args:
        cache_path: work/expressions.json.
        section: la table refusee.

    Returns:
        Le nombre de reponses retirees.
    """
    if not cache_path.exists():
        return 0
    cache = json.loads(cache_path.read_text(encoding="utf-8"))
    keys = [
        k
        for k in section.get("hole_answers", {})
        if k in cache and not cache[k].get("verified")
    ]
    for k in keys:
        del cache[k]
    if keys:
        cache_path.write_text(
            json.dumps(cache, indent=2, ensure_ascii=False), encoding="utf-8"
        )
    return len(keys)


class SparkChecker:
    """Parseur et analyseur de Spark, sans aucune donnee.

    La requete est analysee sur des vues vides qui ont les bonnes colonnes,
    ce qui suffit a verifier les noms de colonnes et de vues, les fonctions
    et les types de base. Rien n'est execute."""

    def __init__(self, spark: SparkSession) -> None:
        """Garde la session et son parseur SQL.

        Args:
            spark: une session locale, sans donnees.
        """
        import threading

        self.spark = spark
        self.parser = spark._jsparkSession.sessionState().sqlParser()
        # les vues sont partagees entre threads
        self.lock = threading.Lock()

    def parse(self, sql: str) -> str | None:
        """Erreur de syntaxe de la requete, ou None."""
        try:
            self.parser.parsePlan(sql)
            return None
        except Exception as exc:
            return "syntaxe SQL : " + spark_message(exc)[:300]

    def _declare_views(self, views: dict) -> None:
        """Declare les vues lues par une table, vides, avec leurs colonnes
        et leurs types. A appeler sous self.lock.

        Args:
            views: les vues de la section.
        """
        for name, v in views.items():
            types = v.get("types") or {}
            cols = [
                f"CAST(NULL AS {spark_type(types.get(c))}) AS `{c.replace('`', '``')}`"
                for c in dict.fromkeys(v["columns"])
                if c != "_qlik_order"
            ]
            # l'ordre de lecture, que read_input met sur la vue d'un fichier
            # (pas sur celle d'une table)
            if "table" not in v:
                cols.append("CAST(NULL AS ARRAY<BIGINT>) AS _qlik_order")
            self.spark.sql(
                f"SELECT {', '.join(cols)} WHERE false"
            ).createOrReplaceTempView(name)
            # vue de FileTime(), creee par read_input a cote de l'entree
            self.spark.sql(
                "SELECT CAST(NULL AS TIMESTAMP) AS file_time"
            ).createOrReplaceTempView(name + FILE_VIEW_SUFFIX)

    def columns_of(self, section: dict, sql: str) -> list[str] | None:
        """Colonnes que Spark donne a une requete, sur les vues vides de la
        section (rien n'est execute).

        Args:
            section: la table, avec ses vues.
            sql: la requete.

        Returns:
            Les noms des colonnes, ou None si Spark ne peut pas l'analyser.
        """
        if unknown_columns(section):
            return None
        with self.lock:
            try:
                self._declare_views(section.get("views", {}))
                return list(self.spark.sql(sql).schema.names)
            except Exception:
                return None

    def analyze(self, section: dict, sql: str) -> str | None:
        """Erreur de l'analyse Spark sur des vues vides, ou None.

        Garde au passage dans la section les types de sortie calcules par
        Spark (output_types).
        """
        views = section.get("views", {})
        if unknown_columns(section):
            # on ne connait pas toutes les colonnes : check_section le
            # signale. Sans aucune vue (INLINE, AUTOGENERATE), il n'y a rien
            # a declarer et on analyse quand meme.
            return None
        with self.lock:
            try:
                self._declare_views(views)
                schema = self.spark.sql(sql).schema  # rien n'est execute
                # Types des colonnes produites, tels que Spark les ecrira :
                # fill_conf.py s'en sert pour le schema d'un fichier relu par
                # un autre script. Surs seulement si toutes les colonnes lues
                # sont typees (sinon une colonne recopiee vaut STRING par
                # defaut).
                section["output_types"] = {
                    f.name: f.dataType.simpleString().upper()
                    for f in schema.fields
                    if f.name != "_qlik_order"
                }
                section["output_types_sure"] = all(
                    set(v["columns"]) - {"_qlik_order"} <= set(v.get("types") or {})
                    for v in views.values()
                )
                return None
            except Exception as exc:
                msg = spark_message(exc)
                all_typed = all(
                    set(v["columns"]) - {"_qlik_order"} <= set(v.get("types") or {})
                    for v in views.values()
                )
                if any(k in msg for k in TYPE_ERRORS) and not all_typed:
                    # types incomplets, on ne conclut pas
                    return None
                return "analyse Spark : " + msg[:300]


def get_parser() -> SparkChecker:
    """Renvoie le verificateur Spark.

    Pas besoin du socle ici : on ne lit ni n'ecrit rien, une session locale
    minimale suffit pour parser et analyser. Sans pyspark on s'arrete : les
    types des tables seraient perdus, et les sorties ecrites en STRING.

    Returns:
        Le verificateur.
    """
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise missing_library(
            "pyspark", "controle des requetes et calcul des types"
        ) from exc
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    # memes reglages que la session du socle
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.caseSensitive", "true")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.conf.set("spark.sql.analyzer.maxIterations", "10000")
    spark.sparkContext.setLogLevel("ERROR")
    return SparkChecker(spark)


def is_table_from(code: str, pos: int) -> bool:
    """Dit si le FROM / JOIN trouve a pos introduit vraiment une table.

    En Spark SQL, FROM sert aussi a l'interieur de certaines fonctions :
    extract(YEAROFWEEK FROM col), trim(BOTH FROM col), substring(s FROM 2)...
    Le nom qui suit est alors une colonne, pas une vue. On regarde la
    parenthese ouvrante la plus proche : s'il n'y a pas de SELECT entre elle
    et le FROM, on est dans les arguments d'une fonction. Un FROM au premier
    niveau, ou un JOIN, introduit toujours une table."""
    if not re.match(r"FROM\b", code[pos:], re.I):
        return True
    depth = 0
    for k in range(pos - 1, -1, -1):
        if code[k] == ")":
            depth += 1
        elif code[k] == "(":
            if depth == 0:
                return bool(re.search(r"\bSELECT\b", code[k:pos], re.I))
            depth -= 1
    return True


# Mots qui peuvent suivre une table sans etre son alias.
NOT_ALIASES = {
    "where",
    "group",
    "order",
    "having",
    "limit",
    "union",
    "join",
    "left",
    "right",
    "inner",
    "full",
    "cross",
    "outer",
    "semi",
    "anti",
    "on",
    "using",
    "lateral",
    "window",
    "except",
    "intersect",
    "minus",
    "natural",
    "select",
}


def closes_a_source(code: str, close: int) -> bool:
    """Dit si la parenthese fermante a close termine une source de donnees :
    sous-requete (SELECT, WITH), lignes de VALUES ou fonction-table apres
    FROM / JOIN (range(...)). Sinon c'est une expression, et le nom qui suit
    est celui d'une colonne.

    Args:
        code: la requete.
        close: position de la parenthese fermante.

    Returns:
        Vrai pour une source de donnees.
    """
    depth = 0
    for k in range(close - 1, -1, -1):
        if code[k] == ")":
            depth += 1
        elif code[k] == "(":
            if depth:
                depth -= 1
                continue
            inner = code[k + 1 : close]
            before = code[:k].rstrip()
            return bool(
                re.match(r"\s*(SELECT|WITH|VALUES)\b", inner, re.I)
                or re.search(r"(\bVALUES|,)$", before, re.I)
                and re.search(r"\bVALUES\b", code[:k], re.I)
                or re.search(r"\b(FROM|JOIN)\s+[A-Za-z_]\w*$", before, re.I)
            )
    return False


def unknown_prefixes(code: str, known: set[str]) -> list[str]:
    """Prefixes x de x.colonne qui ne designent rien dans la requete.

    Un prefixe doit etre une CTE, une vue, ou un alias pose dans la
    requete : FROM t a, JOIN t AS a, (sous-requete) a, VALUES ... AS v(...).
    Le modele invente parfois un prefixe (pos._qlik_order) : sans vue en
    entree, Spark ne le voit pas, et avec il n'en fait qu'un avertissement.

    Args:
        code: la requete, sans commentaires ni chaines.
        known: les CTE et les vues, en minuscules.

    Returns:
        Les references fautives (pos._qlik_order...), dans l'ordre.
    """
    words = r"[A-Za-z_]\w*|`(?:``|[^`])*`"
    defined = set(known)
    # alias apres une table, une sous-requete ou une fonction-table
    for m in re.finditer(
        rf"(?:\b(?:FROM|JOIN)\s+(?:{words})(?:\.(?:{words}))*|\))\s+"
        rf"(?:AS\s+)?({words})",
        code,
        re.I,
    ):
        name = m.group(1).strip("`").lower()
        if name in NOT_ALIASES:
            continue
        if m.group(0).startswith(")") and not closes_a_source(code, m.start()):
            continue  # ") AS x" d'une expression : un nom de colonne
        defined.add(name)
    # alias de LATERAL VIEW explode(...) t AS c
    for m in re.finditer(rf"\bLATERAL\s+VIEW\s+[^)]*\)\s+({words})", code, re.I):
        defined.add(m.group(1).strip("`").lower())
    bad: list[str] = []
    for m in re.finditer(rf"(?<![\w.`])({words})\.({words}|\*)", code):
        before = code[: m.start()].rstrip()
        if re.search(r"\b(?:FROM|JOIN)$", before, re.I):
            continue  # base.table : nom qualifie d'une table
        prefix = m.group(1).strip("`").lower()
        ref = m.group(0)
        if prefix not in defined and ref not in bad:
            bad.append(ref)
    return bad


def check_section(
    section: dict, query_path: Path, parser: SparkChecker | None = None
) -> tuple[list[str], list[str]]:
    """Controle une requete traduite.

    Args:
        section: la section du manifest.
        query_path: son query.sql.
        parser: le verificateur Spark, ou None pour les seuls controles
            statiques.

    Returns:
        (erreurs, avertissements).
    """
    errors: list[str] = []
    warnings: list[str] = []
    if not query_path.exists() or not query_path.read_text(encoding="utf-8").strip():
        return ["query.sql absent ou vide"], []
    raw = query_path.read_text(encoding="utf-8")
    if "TODO(model)" in raw:
        left = re.findall(r"TODO\(model\):\s*(l\.\d+|h\d+)", raw)
        errors.append(
            f"{raw.count('TODO(model)')} bloc(s) TODO(model) "
            f"restant(s) : {', '.join(left) or '?'}"
        )
    code = strip_sql_strings(strip_sql_comments(raw))
    code_no_idents = strip_sql_strings(strip_sql_comments(raw), idents=True)
    if code.strip().rstrip(";").count(";"):
        errors.append("plusieurs instructions : une seule requete attendue")
    for kw in FORBIDDEN:
        if re.search(rf"\b{kw}\b", code, re.I):
            errors.append(f"instruction interdite : {kw}")
    if re.search(r"```", raw):
        errors.append("balises ``` dans le fichier : SQL seul attendu")
    # Reflexe Qlik : 'l''ete'. En Spark SQL, '' accole deux chaines et
    # l'apostrophe disparait (on obtient "lete"). Il faut ecrire "l'ete" ou
    # 'l\'ete'.
    if re.search(r"\w''\w", strip_sql_comments(raw)):
        errors.append(
            "apostrophe doublee '' dans une chaine : en Spark SQL elle "
            'disparait ; ecrire "l\'ete" (guillemets doubles)'
        )

    # Noms de fonctions de date qui ressemblent a Spark sans en etre : le
    # modele les ecrit par analogie avec AddMonths ou d'autres SQL.
    for bad in re.findall(
        r"\b(add_month|month_add|addmonths?|dateadd|"
        r"date_add_months|add_years?|addyears)\s*\(",
        code_no_idents,
        re.I,
    ):
        errors.append(
            f"fonction {bad}() inconnue de Spark : AddMonths(d, n) "
            "s'ecrit add_months(d, n), AddYears(d, n) "
            "add_months(d, 12 * n)"
        )

    # vues et CTE lues par la requete
    ctes = {m.lower() for m in re.findall(r"(\w+)\s+AS\s*\(", code_no_idents, re.I)}
    views = {v.lower() for v in section.get("views", {})}
    allowed = ctes | views | {v + FILE_VIEW_SUFFIX for v in views}
    unknown = []
    # Hors mode ANSI, "FROM t WHERE (x)" est lu comme l'alias WHERE avec une
    # colonne renommee en x : le filtre disparait sans erreur.
    if re.search(
        r"\bFROM\s+[\w`.]+\s+WHERE\s*\(\s*[\w`.]+\s*\)",
        code_no_idents.replace("``", "x"),
        re.I,
    ):
        errors.append(
            "'FROM table WHERE (colonne)' : Spark lit WHERE comme "
            "un alias de table et ignore le filtre. Ecrire "
            "'WHERE colonne' ou 'WHERE ((colonne))'"
        )
    for m in re.finditer(
        r"\b(?:FROM|JOIN)\s+([A-Za-z_]\w*)(\s*\()?", code_no_idents, re.I
    ):
        if m.group(2):
            continue  # fonction-table (range(...), explode...)
        if not is_table_from(code_no_idents, m.start()):
            continue  # FROM d'une fonction : extract(... FROM col)...
        name = m.group(1).lower()
        if (
            name not in allowed
            and name not in ("values", "lateral")
            and m.group(1) not in unknown
        ):
            unknown.append(m.group(1))
    if unknown:
        errors.append(
            f"table ou vue inconnue : {', '.join(unknown)} (vues "
            f"autorisees : {', '.join(sorted(section.get('views', {}))) or 'aucune'}"
            " + les CTE de la requete)"
        )

    if re.search(r"\*\s*EXCEPT\s*\(", code_no_idents, re.I):
        # Spark 3.5 repond "syntax error at or near <colonne>", peu parlant
        errors.append(
            "SELECT * EXCEPT (...) n'existe pas en Spark 3.5 (Databricks, "
            "Spark 4) : lister les colonnes gardees"
        )
    if re.search(r"\bmonotonically_increasing_id\s*\(", code_no_idents, re.I):
        errors.append(
            "monotonically_increasing_id() interdit : Spark le refuse dans un "
            "agregat ou une jointure, et il renumerote les lignes. Trier sur "
            "l'ORDER BY du script, ou sur _qlik_order d'une vue de fichier"
        )
    bad = unknown_prefixes(code, allowed)
    if bad:
        errors.append(
            f"prefixe inconnu : {', '.join(bad)} (ni CTE, ni vue, ni alias "
            "defini dans la requete)"
        )

    # colonnes de sortie
    cols = section.get("columns") or []
    if cols and "*" not in cols and "?" not in cols:
        if re.search(r"\bSELECT\s+\*\s+FROM\s+[\w`]+\s*$", code, re.I):
            # SELECT * final : les colonnes recopiees (LOAD *, RESIDENT) ne
            # sont ecrites nulle part, on demande a Spark ce qui sort
            produced = parser.columns_of(section, raw) if parser else None
            missing = (
                [c for c in cols if c not in produced] if produced is not None else []
            )
        else:
            missing = [
                c
                for c in cols
                if not re.search(r"(?<![\w])" + re.escape(c) + r"(?![\w])", code)
            ]
        if missing:
            errors.append(f"colonnes de sortie absentes : {missing}")

    # chaque instruction Qlik doit etre citee en "-- l.<n>"
    refs = {int(n) for n in re.findall(r"--\s*l\.(\d+)", raw)}
    lines = section.get("statement_lines", [])
    unref = [n for n in lines if n not in refs]
    if lines and len(unref) / len(lines) > MAX_UNREFERENCED:
        errors.append(
            f"{len(unref)}/{len(lines)} instructions Qlik sans "
            f"commentaire '-- l.<n>' : {unref[:10]}"
        )
    elif unref:
        warnings.append(f"instructions sans commentaire '-- l.<n>' : {unref}")
    # On lance l'analyse Spark meme s'il reste des TODO(model) : autant
    # remonter tout de suite les autres erreurs.
    if parser is not None and not [e for e in errors if "TODO(model)" not in e]:
        problem = parser.parse(raw) or parser.analyze(section, raw)
        if (
            problem
            and not columns_sure(section)
            and any(k in problem for k in KNOWLEDGE_ERRORS)
        ):
            # Colonnes amont deduites du script : la colonne existe peut-etre.
            # Meme regle a la traduction et au controle de migrate.py.
            warnings.append(
                f"{problem} (colonnes amont deduites du script : a confirmer, "
                "non bloquant)"
            )
        elif problem:
            errors.append(problem)
        elif unknown_columns(section):
            warnings.append(
                "non analysee par Spark : colonnes inconnues pour "
                + ", ".join(unknown_columns(section))
                + " (schema a ajouter dans conf/schema, ou fill_conf.py)"
            )
    if "TODO" in raw.replace("TODO(model)", ""):
        warnings.append("TODO laisse dans la requete : a relire")
    return sorted(set(errors), key=errors.index), warnings


def main(argv: list[str] | None = None) -> int:
    """Point d'entree en ligne de commande.

    Args:
        argv: les arguments ; par defaut ceux de la ligne de commande.

    Returns:
        Le code retour du programme.
    """
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("workdir", type=Path, help="work/<script>")
    p.add_argument("--only", help="id d'une table")
    p.add_argument(
        "--parse",
        action="store_true",
        help="valider aussi la syntaxe avec le parseur Spark",
    )
    p.add_argument(
        "--mark",
        action="store_true",
        help="passer en escalade les tables validees que le controle "
        "refuse (utilise par migrate.py avant l'assemblage)",
    )
    args = p.parse_args(argv)
    args.workdir = work_dir(args.workdir)
    parser = get_parser() if args.parse else None
    mpath = args.workdir / "manifest.json"
    manifest = json.loads(mpath.read_text(encoding="utf-8"))
    failed, changed = 0, False
    for sec in manifest["sections"]:
        if sec["status"] == "skip" or (args.only and sec["id"] != args.only):
            continue
        errors, warnings = check_section(
            sec, args.workdir / sec["id"] / "query.sql", parser
        )
        if (
            not errors
            and sec["status"] in ("escalade", "erreur_modele", "todo")
            and args.only
        ):
            sec["status"] = "ok"  # corrigee a la main, et validee
            changed = True
        if errors and args.mark and sec["status"] in ("deterministic", "ok"):
            # La requete avait ete acceptee mais Spark la refuse. C'est souvent
            # un cas que le traducteur gere mal : on la repasse en escalade
            # avant qu'elle n'arrive dans le job.
            # Completee par le modele et pas retouchee depuis : migrate.py la
            # fera retraduire une fois. Une requete corrigee a la main, ou
            # deja relancee, attend une correction.
            query = args.workdir / sec["id"] / "query.sql"
            if (
                sec["status"] == "ok"
                and sec.get("query_sha") == query_sha(query)
                and not sec.get("auto_retried")
            ):
                sec["auto_retry"] = True
            sec["status"] = "escalade"
            sec.setdefault("todos", []).append("controle : " + errors[0][:200])
            changed = True
            dropped = cached_answers_dropped(
                args.workdir.parent / "expressions.json", sec
            )
            if dropped:
                print(
                    f"[!] {sec['id']} : {dropped} reponse(s) du modele retiree(s) "
                    "de expressions.json"
                )
            journal.update(
                args.workdir.parent / "journal.csv",
                {
                    "date": dt.datetime.now().strftime("%Y-%m-%d %H:%M"),
                    "script": manifest["script"],
                    "section": sec["id"],
                    "status": "escalade",
                    "problem": "controle refuse (traduction a verifier) : "
                    + " | ".join(errors)[:400],
                },
            )
        if args.mark and not errors:
            # le controle de migrate.py n'affiche que les erreurs, sauf ce
            # qui dit qu'une table n'a pas pu etre controlee pour de bon
            for w in warnings:
                if w.startswith("non analysee") or "non bloquant" in w:
                    print(f"[!] {sec['id']} : {w[:300]}")
            continue
        print(f"{'KO' if errors else 'OK'} {sec['id']} ({sec['status']})")
        for e in errors:
            print(f"    ERREUR  {e}")
        for w in warnings:
            print(f"    info    {w}")
        failed += bool(errors)
    if changed or parser:
        # avec --parse, les types de sortie calcules par Spark sont gardes
        mpath.write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
        )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
