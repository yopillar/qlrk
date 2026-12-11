"""Traduction Qlik vers Spark SQL, sans le modele.

Ca se passe a deux niveaux :
  - les expressions : If, &, arithmetique, comparaisons et fonctions Qlik
    courantes, traduites en expressions Spark SQL natives (pas d'UDF)
  - les instructions : LOAD (champs, WHERE, GROUP BY, DISTINCT, FIRST, LOAD
    empiles), FROM fichier / RESIDENT / INLINE / SQL SELECT simple, JOIN,
    KEEP, CONCATENATE, DROP FIELD, ApplyMap. Chacune donne une CTE.

Des qu'on n'est pas sur de la traduction, on leve Untranslatable. La CTE
concernee devient un bloc "TODO(model)" que le modele completera, et le
reste de la requete est deja ecrit.
"""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from prepare import Inst

# Ordre de lecture d'un fichier : read_input l'ajoute a la vue in_..., les
# tables ne le portent pas. Il ne sert qu'aux fonctions d'ordre (Peek,
# Previous...) et au premier element d'un mapping lu dans un fichier.
ORD = "_qlik_order"

# Fonctions dont le resultat depend de l'ordre des lignes : seules elles ont
# besoin d'un ordre (ORDER BY du script, sinon l'ordre de lecture du fichier)
ORDER_DEPENDENT = re.compile(
    r"\b(Peek|Previous|RowNo|RecNo|FirstValue|LastValue)\s*\("
    r"|\bFIRST\s+\d+|\bNOT\s+Exists\s*\(",
    re.I,
)

# Vue creee par read_input a cote de chaque entree <vue> : <vue>__file, une
# ligne, file_time = date de modification du fichier (FileTime() de Qlik).
FILE_VIEW_SUFFIX = "__file"


# Au-dela de ce nombre de colonnes, les prompts ne listent que celles que le
# code Qlik utilise. Une table de 300 colonnes, repetee dans les faits, le
# brouillon et chaque trou, faisait passer un prompt de 2 000 a 45 000
# tokens, et depasser la taille maximale d'un argument de ligne de commande.
FEW_COLUMNS = 30


def used_columns(columns: list[str], code: str) -> list[str]:
    """Colonnes de la liste citees dans un bout de code Qlik ou SQL, dans
    l'ordre de la liste. La comparaison ignore la casse, mais on renvoie les
    noms tels qu'ils sont dans la liste."""
    words = {
        w.lower()
        for t in re.findall(
            r"\[([^\]]+)\]|\"([^\"]+)\"|`([^`]+)`|([^\W\d][\w.]*)", code
        )
        for w in t
        if w
    }
    return [c for c in columns if c.lower() in words]


def safe_where(cond: str) -> str:
    """Condition a ecrire apres WHERE, protegee d'un piege de Spark.

    Hors mode ANSI, WHERE n'est pas un mot reserve : "FROM t WHERE (x)"
    est lu comme l'alias de table WHERE avec une colonne renommee en x. Sur
    une table d'une colonne, le filtre disparait sans erreur ; sinon Spark
    se plaint d'un nombre de colonnes (ASSIGNMENT_ARITY_MISMATCH). Le cas se
    presente avec un trou a completer, (/*TODO(model):h1*/ true), ou une
    reponse du modele reduite a un nom de colonne. Une paire de parentheses
    en plus suffit a l'eviter."""
    c = cond.strip()
    if c.startswith("(") and _closing(c, 0) == len(c) - 1:
        return f"({c})"
    return c


def _closing(text: str, start: int) -> int:
    """Position de la parenthese qui ferme text[start] (ou -1)."""
    depth = 0
    for k in range(start, len(text)):
        if text[k] == "(":
            depth += 1
        elif text[k] == ")":
            depth -= 1
            if depth == 0:
                return k
    return -1


def columns_text(columns: list[str], code: str, extra: str = "") -> str:
    """Liste de colonnes pour un prompt : complete si elle est courte, sinon
    reduite a celles que le code utilise, avec le nombre des autres."""
    if len(columns) <= FEW_COLUMNS:
        return ", ".join(columns + ([extra] if extra else []))
    used = used_columns(columns, code)
    rest = len(columns) - len(used)
    return ", ".join(used + ([extra] if extra else [])) + (
        f" (+ {rest} other columns not used here: they exist, keep them with "
        "`*` and never list them)"
    )


class Untranslatable(Exception):
    """Levee quand on ne sait pas traduire un element Qlik a coup sur."""


# ==========================================================================
# Noms SQL
# ==========================================================================

SQL_RESERVED = {
    "ALL",
    "AND",
    "ANY",
    "AS",
    "ASC",
    "BETWEEN",
    "BY",
    "CASE",
    "CAST",
    "CROSS",
    "CURRENT",
    "DATE",
    "DESC",
    "DISTINCT",
    "ELSE",
    "END",
    "EXCEPT",
    "FALSE",
    "FOR",
    "FROM",
    "FULL",
    "GROUP",
    "HAVING",
    "IN",
    "INNER",
    "INTERSECT",
    "INTERVAL",
    "INTO",
    "IS",
    "JOIN",
    "LEFT",
    "LIKE",
    "LIMIT",
    "NATURAL",
    "NOT",
    "NULL",
    "ON",
    "OR",
    "ORDER",
    "OUTER",
    "RIGHT",
    "SELECT",
    "SEMI",
    "TABLE",
    "THEN",
    "TIME",
    "TIMESTAMP",
    "TO",
    "TRUE",
    "UNION",
    "USING",
    "VALUES",
    "WHEN",
    "WHERE",
    "WITH",
    "YEAR",
    "MONTH",
    "DAY",
    "USER",
    "ROW",
    "ROWS",
    "RANGE",
    "WINDOW",
    "OVER",
    "PARTITION",
    "ANTI",
    "LATERAL",
}


def ident(name: str) -> str:
    """Nom de colonne SQL : tel quel s'il est simple, entre backticks
    sinon."""
    if (
        re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)
        and name.upper() not in SQL_RESERVED
    ):
        return name
    return "`" + name.replace("`", "``") + "`"


def view_name(name: str) -> str:
    """Nom de vue ou de CTE sans risque (ASCII seulement). Un nom avec des
    caracteres non ASCII recoit un petit suffixe pour rester unique, et le
    nom Qlik est rappele en commentaire."""
    v = re.sub(r"[^A-Za-z0-9_]", "_", name).strip("_")
    if not v or not re.fullmatch(r"[A-Za-z0-9_]+", name):
        h = hashlib.sha1(name.encode()).hexdigest()[:6]
        v = f"{v or 't'}_{h}"
    if v[0].isdigit():
        v = "t_" + v
    if v.upper() in SQL_RESERVED:
        v = v + "_t"
    return v


def sql_string(value: str) -> str:
    """Litteral Spark SQL.

    Attention a l'apostrophe : en Qlik on la double ('l''ete'), mais en
    Spark ca donne deux chaines collees ("lete"). On passe donc en
    guillemets doubles, plus lisibles et sans echappement, et on ne garde
    l'antislash que si on n'a pas le choix."""
    v = value.replace("\\", "\\\\")
    if "'" in value and '"' not in value:
        return '"' + v + '"'
    return "'" + v.replace("'", "\\'") + "'"


# ==========================================================================
# Expressions
# ==========================================================================

TOKEN = re.compile(
    r"""
    (?P<ws>\s+)
  | (?P<str>'(?:[^']|'')*')
  | (?P<num>\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)
  | (?P<field>\[[^\]]*\]|"[^"]*")
  | (?P<var>\$\()
  | (?P<op><=|>=|<>|=|<|>|\+|-|\*|/|&|\(|\)|,)
  | (?P<word>[^\W\d][\w.#%@$]*|[%@#][\w.#%@$]*)
""",
    re.X,
)

KEYWORDS = {
    "AND",
    "OR",
    "NOT",
    "XOR",
    "LIKE",
    "PRECEDES",
    "FOLLOWS",
    "DISTINCT",
    "BITAND",
    "BITOR",
    "BITXOR",
    "BITNOT",
}


# Un jeton d'expression : (genre, texte), par exemple ("word", "Sum").
Token = tuple[str, str]
# Jeton renvoye quand on lit au-dela de la fin de l'expression.
END: Token = ("end", "fin de l'expression")


def tokenize_expr(text: str) -> list[Token]:
    """Decoupe une expression Qlik en jetons, sans les espaces."""
    out: list[Token] = []
    pos = 0
    while pos < len(text):
        m = TOKEN.match(text, pos)
        if not m:
            raise Untranslatable(f"caractere non reconnu '{text[pos : pos + 10]}'")
        pos = m.end()
        kind = m.lastgroup
        val = m.group()
        if kind == "ws":
            continue
        if kind == "var":
            raise Untranslatable("variable $(...) non resolue dans l'expression")
        if kind == "word" and val.upper() in KEYWORDS:
            kind, val = "kw", val.upper()
        position = re.fullmatch(r"\[?@(\d+)\]?", val)
        if kind in ("word", "field") and position:
            kind, val = "word", positional_column(int(position.group(1)))
        out.append((kind or "", val))
    return out


def positional_column(n: int) -> str:
    """Colonne n (a partir de 1) d'un fichier sans en-tete. Qlik la nomme @n ;
    on prend le nom que Spark lui donne quand il lit un CSV sans en-tete,
    _c0 pour @1 : il n'a pas besoin de backticks, et c'est aussi ce que le
    socle obtiendrait s'il lisait le fichier sans schema."""
    return f"_c{n - 1}"


@dataclass
class ExprCtx:
    """Ce qu'il faut savoir pour traduire une expression."""

    qualifier: str = ""  # alias de la source ("s")
    applymap: Callable[..., Any] | None = None  # callback (map, key, default)
    date_format: str | None = None  # DateFormat du script
    timestamp_format: str | None = None
    # DecimalSep et ThousandSep du script : comment Qlik lit un nombre ecrit
    # en texte ("1 200,50" en francais)
    decimal_sep: str | None = None
    thousand_sep: str | None = None
    # RecNo()/RowNo() d'un AUTOGENERATE
    recno: str | None = None
    # IterNo() d'un AUTOGENERATE ... WHILE
    iterno: str | None = None
    # RowNo() quand il differe de RecNo()
    rowno: str | None = None
    # ORDER BY du LOAD, pour RowNo/RecNo
    order_by: str | None = None
    in_where: bool = False
    exists: Callable[..., Any] | None = None  # callback Exists(champ, valeur)
    column_types: dict[str, Any] = field(default_factory=dict)  # types de conf/schema
    order_key: str | None = None  # cle d'ordre (FirstValue...)
    # champ du LOAD en cours (pour Peek)
    output_field: Callable[..., Any] | None = None
    peek_table: Callable[..., Any] | None = None  # Peek('f', n, 'T')
    noofrows: Callable[..., Any] | None = None  # NoOfRows('T')
    file_time: Callable[..., Any] | None = None  # FileTime() / FileTime('f')
    aggregate_used: bool = False  # Sum/Min/Max... dans le LOAD
    fieldvalue: str | None = None  # champ lu par FieldValue()
    technical: bool = False  # AutoNumber/Hash utilises


class Bool(str):
    """Expression SQL booleenne (comparaison, AND, IsNull...).

    negated : la meme condition niee, quand elle a une forme lisible
    (x IS NOT NULL plutot que NOT (x IS NULL)) ; None sinon.
    """

    negated: str | None = None


def condition(text: str, negated: str | None = None) -> Bool:
    """Une condition, avec sa forme niee lisible si elle en a une.

    Args:
        text: la condition.
        negated: la meme condition niee, ou None.

    Returns:
        La condition.
    """
    out = Bool(text)
    out.negated = negated
    return out


# NOT a = b est a <> b, NOT a > b est a <= b... y compris avec NULL : les
# deux formes valent alors NULL.
NEGATED_OP = {"=": "<>", "<>": "=", "<": ">=", ">": "<=", "<=": ">", ">=": "<"}


def negate(cond: str) -> Bool:
    """NOT d'une condition, sous sa forme la plus lisible : x IS NOT NULL,
    a <> b, x NOT LIKE ..., v NOT IN (...), et NOT NOT c redonne c.

    Args:
        cond: la condition.

    Returns:
        La condition niee.
    """
    negated = getattr(cond, "negated", None)
    if negated is not None:
        return condition(negated, cond)
    return condition(f"(NOT {cond})", cond)


class DateSql(str):
    """Expression SQL de type DATE (Date(), MakeDate(), Today()...)."""


class TsSql(DateSql):
    """Expression SQL de type TIMESTAMP (Timestamp(), Now()...)."""


class StrField(str):
    """Colonne declaree en texte dans conf/schema. Qlik, au chargement,
    prend pour une date un texte au format DateFormat, et pour un nombre un
    texte ecrit avec DecimalSep et ThousandSep. Spark ne le fait pas, il
    faut le lui dire."""


# Type d'une colonne calculee par le script dont l'expression n'a pas de
# type connu : on ne la devine pas d'apres son nom.
COMPUTED = "computed"


class GuessedTs(TsSql):
    """Colonne au type inconnu dont le nom dit une date (DateFin, dt_cmd).
    Traitee comme un horodatage, sans CAST : les fonctions employees pour les
    dates (CAST AS DATE, hour, datediff, + INTERVAL) prennent aussi bien une
    date, un horodatage ou un texte ISO, et la colonne recopiee telle quelle
    garde son type."""


class NumSql(str):
    """Expression SQL numerique (calcul, somme...) : un texte qu'on lui
    compare est lu comme un nombre."""


DATE_TYPES = ("date",)
TS_TYPES = ("timestamp", "datetime")
STR_TYPES = ("string", "str", "text", "varchar", "char")
NUM_TYPES = ("double", "float", "decimal", "bigint", "int", "integer", "smallint")


# formats Qlik que la lecture d'une constante sait faire, en strptime
QLIK_STRPTIME = {
    "YYYY": "%Y",
    "YY": "%y",
    "MM": "%m",
    "M": "%m",
    "DD": "%d",
    "D": "%d",
    "hh": "%H",
    "h": "%H",
    "mm": "%M",
    "ss": "%S",
}


def constant_date(text: str, fmt: str, with_time: bool) -> str | None:
    """Date#('31/12/2024', 'DD/MM/YYYY') d'un texte ecrit dans le script : lu
    a la traduction, il devient DATE'2024-12-31' (ou TIMESTAMP'...'), au
    lieu d'etre relu par Spark a chaque ligne. Le separateur peut differer
    de celui du format ('01-01-2025' pour DD/MM/YYYY).

    Args:
        text: le texte.
        fmt: le format Qlik.
        with_time: Timestamp# (horodatage) plutot que Date#.

    Returns:
        La date en SQL ; NULL si le texte ne suit pas le format ; None si
        le format n'est pas de ceux qu'on sait lire ici (Spark le lira).
    """
    import datetime as dt

    parts = re.findall(
        r"YYYY|YY|MMMM|MMM|MM|M|DDDD|DDD|DD|D|hh|h|mm|ss|[^A-Za-z]+|[A-Za-z]+", fmt
    )
    if any(p.isalpha() and p not in QLIK_STRPTIME for p in parts):
        return None  # MMM, TT, fff... : laisse a Spark
    pattern = "".join(QLIK_STRPTIME.get(p, p) for p in parts)
    loose = re.sub(r"[-./]", "/", pattern)
    value = None
    for candidate, txt in (
        (pattern, text.strip()),
        (loose, re.sub(r"[-./]", "/", text.strip())),
    ):
        try:
            value = dt.datetime.strptime(txt, candidate)
            break
        except ValueError:
            continue
        except re.error:
            return None  # format que strptime ne sait pas lire : Spark le lira
    if value is None:
        return (
            TsSql("CAST(NULL AS TIMESTAMP)")
            if with_time
            else DateSql("CAST(NULL AS DATE)")
        )
    if with_time:
        return TsSql(f"TIMESTAMP'{value:%Y-%m-%d %H:%M:%S}'")
    return DateSql(f"DATE'{value:%Y-%m-%d}'")


def text_to_timestamp(sql: str, fmt: str) -> str:
    """try_to_timestamp d'un texte, tolerant comme la lecture de Qlik : avec
    d/M/yyyy, "1/2/2024" se lit comme "01/02/2024", et une heure en trop est
    coupee si le format n'en a pas. Le socle est en timeParserPolicy=
    CORRECTED : un texte qui ne suit pas le format donne NULL, sans erreur.

    Args:
        sql: le texte.
        fmt: le format Spark (deja converti depuis Qlik).

    Returns:
        L'horodatage, NULL si le texte n'a pas ce format.
    """
    lenient = re.sub(
        r"(?<![dMHhms])(dd|MM|HH|hh|mm|ss)(?![dMHhms])", lambda m: m.group(1)[0], fmt
    )
    text = str(sql) if isinstance(sql, StrField) else f"CAST({sql} AS STRING)"
    if " " not in fmt:
        # une date suivie d'une heure : on garde la date
        text = f"substring_index({text}, ' ', 1)"
    return f"try_to_timestamp({text}, {sql_string(lenient)})"


def parse_date(sql: str, ctx: ExprCtx) -> DateSql:
    """Convertit un texte en date avec le DateFormat du script (ISO a
    defaut)."""
    fmt = None
    if ctx.date_format:
        try:
            fmt = qlik_format_to_spark(ctx.date_format)
        except Untranslatable:
            fmt = None
    if not fmt or fmt == "yyyy-MM-dd":
        return DateSql(f"try_cast({sql} AS DATE)")
    return DateSql(
        f"COALESCE(CAST({text_to_timestamp(sql, fmt)} AS DATE), "
        f"try_cast({sql} AS DATE))"
    )


ROUNDING = ("floor", "ceil", "round", "frac")
QLIK_DAY_ZERO = "DATE'1899-12-30'"  # le jour 0 des dates Qlik


def const_number(tokens: list[Token]) -> float | None:
    """La valeur d'un nombre constant ecrit n ou n/m (1/24 pour une heure).

    Args:
        tokens: les jetons de l'argument.

    Returns:
        Le nombre, None s'il n'est pas constant.
    """
    text = "".join(str(v) for _, v in tokens).replace(" ", "")
    m = re.fullmatch(r"\(?(\d+(?:\.\d+)?)(?:/(\d+(?:\.\d+)?))?\)?", text)
    if not m or (m.group(2) is not None and float(m.group(2)) == 0):
        return None
    return float(m.group(1)) / float(m.group(2) or 1)


def day_seconds(x: str) -> str:
    """Secondes ecoulees depuis minuit."""
    return f"(hour({x}) * 3600 + minute({x}) * 60 + second({x}))"


def date_diff(left: DateSql, right: DateSql) -> str:
    """date - date en Qlik : des jours, avec decimales s'il y a une heure.
    En Spark, date - date donne un intervalle, que floor() refuse.

    Args:
        left: la date de fin.
        right: la date de debut.

    Returns:
        Un entier (deux dates) ou un nombre de jours.
    """
    if not isinstance(left, TsSql) and not isinstance(right, TsSql):
        return NumSql(f"datediff({left}, {right})")
    # jours puis secondes du jour : exact, et sans fuseau horaire
    return NumSql(
        f"(datediff(CAST({left} AS DATE), CAST({right} AS DATE)) + "
        f"({day_seconds(left)} - {day_seconds(right)}) / 86400D)"
    )


def whole_days(n: str) -> bool:
    """Dit si n est un nombre de jours sans decimales : un entier ecrit, un
    datediff, un Floor, ou une colonne (une duree en jours, le plus souvent)."""
    text = str(n).strip()
    if re.fullmatch(r"\(?\s*-?\s*\d+\s*\)?", text):
        return True
    if re.fullmatch(r"\(?\s*-?\s*\d*\.\d+\s*\)?", text):
        return False
    if not isinstance(n, NumSql):
        return True
    return text.startswith(
        ("datediff(", "floor(", "ceil(", "round(")
    ) and not re.search(r" / | \* ", text)


def shift_date(d: DateSql, op: str, n: str) -> str:
    """date +/- n jours, comme Qlik : n peut avoir des decimales (une heure
    vaut 1/24) et le resultat a alors une heure. Spark refuse date + 1.5 et
    horodatage + 1.

    Args:
        d: la date ou l'horodatage.
        op: + ou -.
        n: le nombre de jours.

    Returns:
        Une date, ou un horodatage.
    """
    literal_int = re.fullmatch(r"\d+", str(n).strip())
    m = re.fullmatch(r"\(?\s*(\d+(?:\.\d+)?)\s*(?:/\s*(\d+(?:\.\d+)?))?\s*\)?", str(n))
    const = (
        float(m.group(1)) / float(m.group(2) or 1) if m and m.group(2) != "0" else None
    )
    if not isinstance(d, TsSql) and literal_int:
        # meme ecriture que pour un horodatage ; une date reste une date
        return DateSql(f"({d} {op} INTERVAL {str(n).strip()} DAYS)")
    if not isinstance(d, TsSql) and whole_days(n):
        return DateSql(f"({d} {op} CAST({as_value(n)} AS INT))")
    ts = d if isinstance(d, TsSql) else f"CAST({d} AS TIMESTAMP)"
    if literal_int:
        return TsSql(f"({ts} {op} INTERVAL {str(n).strip()} DAYS)")
    if const is not None and float(const * 86400).is_integer():
        # 1/24 : une heure, ecrite en secondes
        return TsSql(f"({ts} {op} INTERVAL {int(const * 86400)} SECONDS)")
    # jours entiers puis secondes : timestampadd prend un INT, que
    # n * 86400 depasse au-dela de 68 ans
    v, sign = as_value(n), "-" if op == "-" else ""
    return TsSql(
        f"timestampadd(SECOND, CAST({sign}round(({v} - floor({v})) * 86400) AS INT), "
        f"timestampadd(DAY, CAST({sign}floor({v}) AS INT), {ts}))"
    )


# DateFin, date_cmd, dt_fin, DT_CREA, et en suffixe ColDate, CreationDate
DATE_NAME = re.compile(
    r"(?i:(^|[_ .`])(date|dt)([_ `]|$)|(^|[.`])date)|(?<=[a-z0-9])Date"
)


def looks_like_date(sql: str) -> bool:
    """Colonne au type inconnu dont le nom dit une date (DateFin, dt_cmd) :
    la meme regle que fill_conf.py pour deviner un schema."""
    return (
        type(sql) in (str, StrField)
        and bool(re.fullmatch(r"[\w.`# ]+", sql))
        and bool(DATE_NAME.search(sql))
    )


def maybe_date(sql: str, ctx: ExprCtx) -> str:
    """Une valeur au type inconnu qui doit etre une date (Floor(x) dans
    Date(), colonne nommee comme une date) devient une date ; toute autre
    valeur est rendue telle quelle."""
    sql = dated(sql, ctx)
    if looks_like_date(sql):
        return as_timestamp(sql, ctx)
    return sql


FLIPPED = {">": "<", "<": ">", ">=": "<=", "<=": ">=", "=": "=", "<>": "<>"}


def date_vs_number(d: DateSql, op: str, n: str) -> str:
    """Date comparee a un nombre. En Qlik, le nombre de la date est compare :
    des jours depuis le 30/12/1899. Spark refuse de comparer une date a un
    nombre.

    ColDate > 0 sert a dire "date renseignee" : toute vraie date est apres
    le 30/12/1899, et NULL ne passe pas. C'est donc IS NOT NULL.

    Args:
        d: la date.
        op: l'operateur, la date a gauche.
        n: le nombre.

    Returns:
        La condition.
    """
    if str(n).strip("() ") == "0" and op in (">", ">=", "<>"):
        return condition(f"({d} IS NOT NULL)", f"({d} IS NULL)")
    target = as_value(shift_date(DateSql(QLIK_DAY_ZERO), "+", n))
    return condition(f"({d} {op} {target})", f"({d} {NEGATED_OP[op]} {target})")


def round_date(n: str, x: DateSql, step: float | None) -> str:
    """Floor, Ceil, Round et Frac d'une date ou d'un horodatage. En Qlik une
    date est un nombre de jours, l'heure en est la partie decimale : Floor
    garde le jour, Floor(x, 1/24) l'heure, Frac l'heure seule.

    Args:
        n: floor, ceil, round ou frac.
        x: la date ou l'horodatage.
        step: le pas en jours (1 sans 2e argument).

    Returns:
        Une date, un horodatage, ou un nombre pour Frac.
    """
    ts = isinstance(x, TsSql)
    secs = day_seconds(x)
    if n == "frac":
        return NumSql(f"({secs} / 86400D)" if ts else "0")
    if step is None or step <= 0:
        raise Untranslatable(f"{n}() d'une date avec un pas non constant")
    day = f"CAST({x} AS DATE)" if ts else str(x)
    if step == 1:
        if not ts:
            return DateSql(x)
        if n == "floor":
            return DateSql(day)
        if n == "round":
            return DateSql(f"CAST({x} + INTERVAL 12 HOURS AS DATE)")
        return DateSql(
            f"CASE WHEN {x} = CAST({day} AS TIMESTAMP) "
            f"THEN {day} ELSE date_add({day}, 1) END"
        )
    if step > 1 and step == int(step):
        # pas en jours, compte depuis le jour 0 de Qlik
        k = int(step)
        days = f"datediff({day}, {QLIK_DAY_ZERO})"
        if ts:
            days = f"({days} + {secs} / 86400D)"
        return DateSql(
            f"date_add({QLIK_DAY_ZERO}, CAST({n}({days} / {k}) * {k} AS INT))"
        )
    s = round(step * 86400)
    if s < 1 or abs(s - step * 86400) > 1e-6:
        raise Untranslatable(f"{n}() d'une date avec un pas de {step} jour")
    if not ts:
        return DateSql(x)
    # pas en heures, minutes ou secondes, compte depuis minuit
    return TsSql(
        f"timestampadd(SECOND, CAST({n}({secs} / {s}) * {s} AS BIGINT), "
        f"CAST({day} AS TIMESTAMP))"
    )


def dated(sql: str, ctx: ExprCtx) -> str:
    """Floor(x) d'un x au type inconnu, quand le contexte dit que c'est une
    date (Date(), comparaison avec une date) : x est lu comme horodatage puis
    arrondi au jour. Toute autre valeur est rendue telle quelle.

    Args:
        sql: la valeur.
        ctx: le contexte.

    Returns:
        La date, ou sql.
    """
    rounded = getattr(sql, "rounded", None)
    if rounded is None:
        return sql
    func, x = rounded
    return round_date(func, as_timestamp(x, ctx), 1.0)


def as_timestamp(sql: str, ctx: ExprCtx) -> TsSql:
    """Une valeur lue comme horodatage, pour Date(Floor(x)) : texte au format
    du script (TimestampFormat, sinon DateFormat), ou date et horodatage.

    Args:
        sql: la valeur, de type inconnu ou texte.
        ctx: le contexte, avec les formats du script.

    Returns:
        Un horodatage.
    """
    if not isinstance(sql, StrField):
        return TsSql(f"CAST({sql} AS TIMESTAMP)")
    day = f"CAST({parse_date(sql, ctx)} AS TIMESTAMP)"
    try:
        fmt = qlik_format_to_spark(ctx.timestamp_format or "")
    except Untranslatable:
        return TsSql(day)
    if not ctx.timestamp_format:
        return TsSql(day)
    return TsSql(f"COALESCE({text_to_timestamp(sql, fmt)}, {day})")


def as_date(sql: str, ctx: ExprCtx) -> str:
    """Argument d'une fonction de date : si c'est du texte, on le convertit
    d'abord."""
    return parse_date(sql, ctx) if isinstance(sql, StrField) else sql


def as_number(sql: str, ctx: ExprCtx) -> str:
    """Colonne texte utilisee dans un calcul : on la lit comme Qlik, avec
    les separateurs du script. Sans eux, Spark donne NULL pour "1 200,50".

    Args:
        sql: l'expression.
        ctx: le contexte, avec DecimalSep et ThousandSep.

    Returns:
        Le nombre, ou l'expression telle quelle si ce n'est pas un texte ou
        si le script garde les separateurs par defaut.
    """
    dec = ctx.decimal_sep if ctx.decimal_sep not in (None, ".") else None
    thousand = ctx.thousand_sep or None
    if not isinstance(sql, StrField) or not (dec or thousand):
        return sql
    out = f"CAST({sql} AS STRING)"
    if thousand:
        # un espace dans Qlik couvre aussi les espaces insecables
        pattern = (
            r"[ \u00a0\u202f]" if thousand.strip() == "" else regex_escape(thousand)
        )
        out = f"regexp_replace({out}, {sql_string(pattern)}, '')"
    if dec:
        out = f"replace({out}, {sql_string(dec)}, '.')"
    return NumSql(f"try_cast({out} AS DOUBLE)")


class Shown(str):
    """Expression SQL qui porte aussi le texte que Qlik affiche."""


def with_display(sql: str, text: str) -> str:
    """Attache a une expression le texte que Qlik affiche pour elle :
    Num(x, '00') vaut x dans un calcul, mais "05" dans une concatenation.

    Args:
        sql: l'expression (nombre, date...).
        text: l'expression SQL de son texte affiche.

    Returns:
        La meme expression, de meme type, avec son texte.
    """
    out = sql if type(sql) is not str else Shown(sql)
    out.display = text  # type: ignore[attr-defined]
    return out


def shown(sql: str) -> str:
    """Texte d'une expression dans une concatenation ou un Dual.

    Args:
        sql: l'expression.

    Returns:
        Son texte affiche s'il est connu, sinon la valeur en texte.
    """
    text = getattr(sql, "display", None)
    return text if text else f"CAST({as_value(sql)} AS STRING)"


def concat_part(sql: str) -> str:
    """Un morceau d'une concatenation : son texte affiche s'il est connu
    (Num(x, '00')), sinon la valeur telle quelle."""
    text = getattr(sql, "display", None)
    return text if text else as_value(sql)


def display_format(n: str, x: str, fmt: str) -> str | None:
    """Texte affiche par Num(x, fmt) ou Date(x, fmt), pour les formats
    simples ; None sinon (on garde alors la valeur).

    Args:
        n: "num", "date" ou "timestamp".
        x: l'expression.
        fmt: le format Qlik.

    Returns:
        L'expression SQL du texte, ou None.
    """
    if n == "num":
        m = re.fullmatch(r"(0+)(?:\.(0+))?", fmt)
        if not m:
            return None
        width, decimals = len(m.group(1)), len(m.group(2) or "")
        if not decimals:
            return f"lpad(CAST(CAST(round({x}) AS BIGINT) AS STRING), {width}, '0')"
        return f"format_string('%0{width + decimals + 1}.{decimals}f', CAST({x} AS DOUBLE))"
    try:
        return f"date_format({x}, {sql_string(qlik_format_to_spark(fmt))})"
    except Untranslatable:
        return None


def as_value(sql: str) -> str:
    """Booleen utilise comme valeur. En Qlik, vrai vaut -1 et faux vaut 0."""
    return f"CASE WHEN {sql} THEN -1 ELSE 0 END" if isinstance(sql, Bool) else sql


def value_family(sql: str) -> str:
    """Sorte connue d'une valeur : texte, nombre ou date ; "" si inconnue."""
    if isinstance(sql, StrField) or re.fullmatch(r"'[^']*'", str(sql).strip()):
        return "text"
    if isinstance(sql, NumSql):
        return "number"
    if isinstance(sql, DateSql) and not isinstance(sql, GuessedTs):
        return "date"
    return ""


def alt_sql(args: list[str], ctx: ExprCtx) -> str:
    """Alt(x, ..., sinon) : le premier argument qui a une valeur numerique,
    sinon le dernier. Un texte qui ne se lit pas comme un nombre ('abc',
    '') est saute, pas seulement NULL : COALESCE ne suffit pas. Un nombre
    ou une date (un nombre pour Qlik) est NULL ou valide.

    Args:
        args: les arguments traduits ; au moins un texte avant le dernier.
        ctx: le contexte (separateurs du script).

    Returns:
        Un nombre si le dernier argument n'est pas un texte, sinon le texte
        de l'argument retenu.
    """
    *tried, other = args
    text_result = isinstance(other, StrField) or bool(
        re.fullmatch(r"'(?:[^'\\]|\\.)*'|\"[^\"]*\"", str(other).strip())
    )
    if not text_result:
        # resultat numerique : le premier nombre lisible
        nums = [number_of(x, ctx) if isinstance(x, StrField) else x for x in tried]
        return NumSql(f"COALESCE({', '.join(map(str, nums + [other]))})")
    whens = []
    for x in tried:
        test = number_of(x, ctx) if isinstance(x, StrField) else x
        whens.append(f"WHEN {as_value(test)} IS NOT NULL THEN {x}")
    return f"CASE {' '.join(whens)} ELSE {other} END"


def number_of(sql: str, ctx: ExprCtx) -> str:
    """Un texte lu comme un nombre, avec les separateurs du script ; NULL
    s'il n'en est pas un."""
    num = as_number(sql, ctx)
    return num if num is not sql else NumSql(f"try_cast({sql} AS DOUBLE)")


def single_case(sql: str) -> bool:
    """Dit si sql est un seul CASE WHEN ... END, sans rien autour.

    Args:
        sql: l'expression.

    Returns:
        True pour CASE WHEN ... END entier.
    """
    text = str(sql).strip()
    if not (text.startswith("CASE WHEN ") and text.endswith(" END")):
        return False
    level = 0
    words = [t for k, t, _ in _sql_tokens(text) if k == "word"]
    for n, w in enumerate(words):
        level += (w.upper() == "CASE") - (w.upper() == "END")
        if level == 0 and n < len(words) - 1:
            return False  # CASE ... END + autre chose
    return level == 0


class Ranked(str):
    """Match, MixMatch, WildMatch : le rang de la valeur trouvee (0 sinon).
    En condition, c'est un simple IN ou LIKE (positive), et sa negation
    (negative), qui garde une valeur NULL comme Qlik."""

    positive: str = ""
    negative: str = ""


def as_cond(sql: str) -> str:
    """Valeur utilisee comme condition. En Qlik, tout nombre non nul est
    vrai."""
    if isinstance(sql, Bool):
        return sql
    if getattr(sql, "positive", ""):
        return condition(sql.positive, sql.negative)  # type: ignore[attr-defined]
    return Bool(f"(({sql}) <> 0)")


class ExprParser:
    """Analyse descendante, par priorite croissante : or, and, not,
    comparaison, &, + -, * /, unaire, primaire. Chaque regle renvoie
    directement du SQL."""

    def __init__(self, text: str, ctx: ExprCtx) -> None:
        """Prepare l'analyse du texte, dans le contexte donne."""
        self.t = tokenize_expr(text)
        self.i = 0
        self.ctx = ctx

    # -- outils
    def peek(self, k: int = 0) -> Token:
        """Jeton a k positions du jeton courant, sans avancer."""
        j = self.i + k
        return self.t[j] if j < len(self.t) else END

    def take(self) -> Token:
        """Jeton courant, en avancant d'un cran."""
        tok = self.peek()
        self.i += 1
        return tok

    def expect(self, val: str) -> None:
        """Consomme le jeton attendu, ou abandonne la traduction."""
        kind, v = self.take()
        if v != val:
            raise Untranslatable(f"'{val}' attendu, trouve '{v}'")

    def parse(self) -> str:
        """Traduit toute l'expression en SQL."""
        sql = self.p_or()
        if self.i != len(self.t):
            raise Untranslatable(f"reste non compris : '{self.peek()[1]}'")
        return sql

    # -- regles
    def p_or(self) -> str:
        """OR et XOR."""
        left = self.p_and()
        while self.peek() == ("kw", "OR") or self.peek() == ("kw", "XOR"):
            op = self.take()[1]
            right = self.p_and()
            left = Bool(
                f"({as_cond(left)} OR {as_cond(right)})"
                if op == "OR"
                else f"({as_cond(left)} <> {as_cond(right)})"
            )
        return left

    def p_and(self) -> str:
        """AND."""
        left = self.p_not()
        while self.peek() == ("kw", "AND"):
            self.take()
            left = Bool(f"({as_cond(left)} AND {as_cond(self.p_not())})")
        return left

    def p_not(self) -> str:
        """NOT."""
        if self.peek() == ("kw", "NOT"):
            self.take()
            return negate(as_cond(self.p_not()))
        return self.p_cmp()

    def p_cmp(self) -> str:
        """Comparaisons et LIKE."""
        left = self.p_concat()
        kind, v = self.peek()
        if kind == "op" and v in ("=", "<>", "<", ">", "<=", ">="):
            self.take()
            right = self.p_concat()
            # texte nomme comme une date (DateFin) compare a un nombre : Qlik
            # le lit en date, puis compare son nombre de jours
            if (
                looks_like_date(left)
                and isinstance(left, StrField)
                and is_numeric(right)
            ):
                left = as_timestamp(left, self.ctx)
            elif (
                looks_like_date(right)
                and isinstance(right, StrField)
                and is_numeric(left)
            ):
                right = as_timestamp(right, self.ctx)
            # texte compare a un nombre : Qlik lit le texte comme un nombre
            if isinstance(left, StrField) and is_numeric(right):
                left = as_number(left, self.ctx)
            elif isinstance(right, StrField) and is_numeric(left):
                right = as_number(right, self.ctx)
            # Floor(x) compare a une date : x est une date
            if isinstance(right, DateSql):
                left = dated(left, self.ctx)
            if isinstance(left, DateSql):
                right = dated(right, self.ctx)
            # date comparee a un texte : Qlik lit le texte comme une date
            # (avec son heure si l'autre cote en a une)
            if isinstance(left, DateSql) and isinstance(right, StrField):
                read = as_timestamp if isinstance(left, TsSql) else parse_date
                right = read(right, self.ctx)
            elif isinstance(right, DateSql) and isinstance(left, StrField):
                read = as_timestamp if isinstance(right, TsSql) else parse_date
                left = read(left, self.ctx)
            if isinstance(left, DateSql) and is_numeric(right):
                return date_vs_number(left, v, right)
            if isinstance(right, DateSql) and is_numeric(left):
                return date_vs_number(right, FLIPPED[v], left)
            a, b = as_value(left), as_value(right)
            return condition(f"({a} {v} {b})", f"({a} {NEGATED_OP[v]} {b})")
        if (kind, v) == ("kw", "LIKE"):
            self.take()
            pk, pv = self.take()
            if pk != "str":
                raise Untranslatable("LIKE avec un motif non litteral")
            pat = pv[1:-1].replace("''", "'")
            pat = (
                pat.replace("%", "\\%")
                .replace("_", "\\_")
                .replace("*", "%")
                .replace("?", "_")
            )
            # le LIKE de Qlik : jokers * et ?, et pas sensible a la casse
            # LIKE de Qlik : insensible a la casse, c'est ILIKE en Spark
            a, b = as_value(left), sql_string(pat)
            return condition(f"({a} ILIKE {b})", f"({a} NOT ILIKE {b})")
        if kind == "kw" and v in ("PRECEDES", "FOLLOWS"):
            raise Untranslatable(f"operateur {v}")
        return left

    def p_concat(self) -> str:
        """Concatenation avec &."""
        parts = [self.p_add()]
        while self.peek() == ("op", "&"):
            self.take()
            parts.append(self.p_add())
        if len(parts) == 1:
            return parts[0]
        # avec & en Qlik, un null se comporte comme une chaine vide ; une
        # valeur formatee (Num(x, '00'), Date(d, 'YYYY-MM')) donne son texte
        # concat_ws convertit lui-meme nombres et dates en texte : pas de CAST
        return "concat_ws('', " + ", ".join(concat_part(p) for p in parts) + ")"

    def p_add(self) -> str:
        """Addition et soustraction, dates comprises."""
        left = self.p_mul()
        while self.peek() in (("op", "+"), ("op", "-")):
            op = self.take()[1]
            right = self.p_mul()
            if any(isinstance(x, DateSql) or looks_like_date(x) for x in (left, right)):
                # Un cote au type inconnu est peut-etre une date : Floor(x)
                # dans un calcul de dates, colonne nommee DateFin... Sans
                # cela, DateFin - DateDebut donnerait un intervalle en Spark.
                left, right = maybe_date(left, self.ctx), maybe_date(right, self.ctx)
            if op == "-" and isinstance(left, DateSql) and isinstance(right, StrField):
                right = parse_date(right, self.ctx)
            if op == "-" and isinstance(left, StrField) and isinstance(right, DateSql):
                left = parse_date(left, self.ctx)
            if op == "-" and isinstance(left, DateSql) and isinstance(right, DateSql):
                # en Qlik une date est un nombre de jours : date - date donne
                # des jours (Spark donnerait un intervalle)
                left = date_diff(left, right)
            elif isinstance(left, DateSql) and not isinstance(right, DateSql):
                left = shift_date(left, op, right)
            elif op == "+" and isinstance(right, DateSql):
                left = shift_date(right, op, left)
            else:
                left = arith(left, op, right, self.ctx)
        return left

    def p_mul(self) -> str:
        """Multiplication et division."""
        left = self.p_unary()
        while self.peek() in (("op", "*"), ("op", "/")):
            op = self.take()[1]
            right = self.p_unary()
            left = arith(left, op, right, self.ctx)
        return left

    def p_unary(self) -> str:
        """Signe + ou - devant une valeur."""
        if self.peek() == ("op", "-"):
            self.take()
            value = as_number(self.p_unary(), self.ctx)
            # -1 plutot que (- 1)
            plain = re.fullmatch(r"\d+(\.\d+)?", str(value).strip())
            out = f"-{value}" if plain else f"(- {as_value(value)})"
            return NumSql(out) if known_number(value) else out
        if self.peek() == ("op", "+"):
            self.take()
        return self.p_primary()

    def p_primary(self) -> str:
        """Nombre, chaine, champ, parentheses ou appel de fonction."""
        kind, v = self.take()
        if kind == "num":
            return v
        if kind == "str":
            return sql_string(v[1:-1].replace("''", "'"))
        if kind == "field":
            return self.field(v[1:-1])
        if (kind, v) == ("op", "("):
            inner = self.p_or()
            self.expect(")")
            return inner
        if kind == "word":
            if self.peek() == ("op", "("):
                return self.call(v)
            return self.field(v)
        raise Untranslatable(f"element inattendu '{v}'")

    def field(self, name: str) -> str:
        """Colonne, typee si conf/schema donne son type."""
        q = f"{self.ctx.qualifier}." if self.ctx.qualifier else ""
        sql = q + ident(name)
        t = str(self.ctx.column_types.get(name, "")).lower().split("(")[0]
        if t in TS_TYPES:
            return TsSql(sql)
        if t in DATE_TYPES:
            return DateSql(sql)
        if t in STR_TYPES:
            return StrField(sql)
        if t in NUM_TYPES:
            return NumSql(sql)
        if t == COMPUTED:
            return sql  # calculee par le script, de type inconnu
        if not t and looks_like_date(name):
            return GuessedTs(sql)
        return sql

    def call(self, name: str) -> str:
        """Appel de fonction Qlik, traduit avec ses arguments."""
        self.expect("(")
        args: list[str] = []
        raw: list[list[Token]] = []
        distinct = False
        if self.peek() == ("kw", "DISTINCT"):
            self.take()
            distinct = True
        if self.peek() != ("op", ")"):
            while True:
                start = self.i
                args.append(self.p_or())
                raw.append(self.t[start : self.i])
                if self.peek() == ("op", ","):
                    self.take()
                    if self.peek() == ("op", ")"):
                        # Qlik accepte un argument vide, If(c, x, ) : on met
                        # NULL
                        args.append("NULL")
                        raw.append([])
                        break
                    continue
                break
        self.expect(")")
        n = name.lower()
        if n == "if" and args:  # la condition, puis les valeurs
            args = [as_cond(args[0])] + [as_value(a) for a in args[1:]]
        else:
            args = [as_value(a) for a in args]
        return translate_function(name, args, raw, distinct, self.ctx)


def literal(raw_tokens: list[Token]) -> str | None:
    """Valeur de l'argument quand c'est juste une chaine litterale."""
    if len(raw_tokens) == 1 and raw_tokens[0][0] == "str":
        return raw_tokens[0][1][1:-1].replace("''", "'")
    return None


def number(raw_tokens: list[Token]) -> str | None:
    """Valeur de l'argument quand c'est juste un nombre litteral."""
    if len(raw_tokens) == 1 and raw_tokens[0][0] == "num":
        return raw_tokens[0][1]
    return None


def signed_int(raw_tokens: list[Token]) -> int | None:
    """Entier litteral, negatif ou non (-1)."""
    if len(raw_tokens) == 1 and raw_tokens[0][0] == "num":
        return int(float(raw_tokens[0][1]))
    if (
        len(raw_tokens) == 2
        and raw_tokens[0] == ("op", "-")
        and raw_tokens[1][0] == "num"
    ):
        return -int(float(raw_tokens[1][1]))
    return None


def regex_class(chars: str) -> str:
    """Classe de caracteres pour une regex Java, echappee."""
    return "".join("\\" + c if c in "\\]^-[" else c for c in chars)


def regex_escape(text: str) -> str:
    """Texte echappe pour une regex Java."""
    return "".join("\\" + c if c in ".$|()[]{}^?*+\\" else c for c in text)


QLIK_DATE_TOKENS = [
    ("YYYY", "yyyy"),
    ("YY", "yy"),
    ("MMMM", "MMMM"),
    ("MMM", "MMM"),
    ("MM", "MM"),
    ("M", "M"),
    ("DD", "dd"),
    ("D", "d"),
    ("WWWW", "EEEE"),
    ("WWW", "EEE"),
    ("hh", "HH"),
    ("h", "H"),
    ("mm", "mm"),
    ("m", "m"),
    ("ss", "ss"),
    ("s", "s"),
    ("fff", "SSS"),
    ("ff", "SS"),
    ("f", "S"),
    ("TT", "a"),
]


def qlik_format_to_spark(fmt: str) -> str:
    """Traduit un format de date Qlik en motif Spark. Une lettre qu'on ne
    connait pas fait echouer la traduction."""
    out, i = [], 0
    twelve = "TT" in fmt
    while i < len(fmt):
        for q, s in QLIK_DATE_TOKENS:
            if fmt.startswith(q, i):
                if q in ("hh", "h") and twelve:
                    s = s.lower()
                out.append(s)
                i += len(q)
                break
        else:
            c = fmt[i]
            if c.isalpha():
                raise Untranslatable(f"format de date Qlik '{fmt}' non gere")
            out.append(c if c not in "'" else "''")
            i += 1
    return "".join(out)


DATE_ARG_FUNCTIONS = {
    "year",
    "month",
    "day",
    "weekday",
    "week",
    "weekyear",
    "monthstart",
    "yearstart",
    "monthend",
    "addmonths",
    "addyears",
}

# Fonctions qui lisent des nombres : un texte en argument est lu avec les
# separateurs du script. Pas Min ni Max, qui servent aussi aux dates.
NUMBER_ARG_FUNCTIONS = {
    "sum",
    "avg",
    "round",
    "floor",
    "ceil",
    "fabs",
    "mod",
    "div",
    "frac",
    "sign",
    "sqrt",
    "exp",
    "log",
    "log10",
    "pow",
    "rangesum",
    "rangeavg",
    "rangemin",
    "rangemax",
}


def known_number(sql: str) -> bool:
    """Dit si une valeur est surement un nombre : un litteral, une colonne
    typee en nombre, ou un calcul sur des nombres. Une colonne au type
    inconnu n'en est pas un : c'est souvent une date relue par RESIDENT."""
    return is_numeric(sql)


def arith(left: str, op: str, right: str, ctx: ExprCtx) -> str:
    """Calcul a + b, a * b... Le resultat n'est un nombre que si ses deux
    termes en sont. Sinon son type reste inconnu : x + 1, avec x une date
    relue, est une date en Spark, et Date(x + 1) un simple CAST AS DATE.

    Args:
        left: le terme de gauche.
        op: l'operateur.
        right: le terme de droite.
        ctx: le contexte (separateurs du script).

    Returns:
        Le calcul.
    """
    a, b = as_number(left, ctx), as_number(right, ctx)
    out = f"({as_value(a)} {op} {as_value(b)})"
    return NumSql(out) if known_number(a) and known_number(b) else out


def is_numeric(sql: str) -> bool:
    """Dit si une expression SQL est un nombre : un litteral, ou un calcul.

    Args:
        sql: l'expression.

    Returns:
        True pour un nombre.
    """
    return isinstance(sql, NumSql) or bool(
        re.fullmatch(r"\(?\s*-?\s*\d+(\.\d+)?\s*\)?", str(sql))
    )


def translate_function(
    name: str, a: list[str], raw: list[list[Token]], distinct: bool, ctx: ExprCtx
) -> str:
    """Traduit un appel de fonction Qlik et garde le type date du resultat.

    Args:
        name: le nom de la fonction Qlik.
        a: les arguments, deja traduits en SQL.
        raw: les jetons Qlik de chaque argument.
        distinct: DISTINCT devant les arguments (Count(DISTINCT x)).
        ctx: le contexte de l'expression.

    Returns:
        L'expression Spark SQL.
    """
    n = name.lower()
    if n in ("num", "date", "timestamp") and len(a) >= 2 and raw:
        # la valeur d'abord, puis le texte que le format affiche
        value = translate_function(name, a[:1], raw[:1], distinct, ctx)
        fmt = literal(raw[1])
        text = display_format(n, value, fmt) if fmt else None
        return with_display(value, text) if text else value
    if n in DATE_ARG_FUNCTIONS and a:
        a = [as_date(a[0], ctx)] + a[1:]
    vals = a[1:] if n == "if" else a
    if n in ROUNDING + ("if", "alt", "coalesce", "rangemax", "rangemin") and (
        any(isinstance(x, DateSql) for x in vals)
        or (vals and all(looks_like_date(x) for x in vals))
    ):
        # texte nomme comme une date a cote d'une date : Qlik le lit en date
        a = [as_timestamp(x, ctx) if looks_like_date(x) else x for x in a]
    elif n in ROUNDING and a and isinstance(a[0], StrField) and looks_like_date(a[0]):
        a = [as_timestamp(a[0], ctx)] + a[1:]
    original = list(a)
    if n in NUMBER_ARG_FUNCTIONS:
        a = [as_number(x, ctx) for x in a]
    if n in ROUNDING and 1 <= len(a) <= 2 and isinstance(a[0], DateSql):
        # Spark refuse floor() sur une date : on dit ce que Qlik fait
        step = const_number(raw[1]) if len(a) == 2 and len(raw) == 2 else 1.0
        return round_date(n, a[0], step)
    if n in ("date", "timestamp") and len(a) == 1:
        # Date(Floor(x)) : le type de x n'est pas toujours connu (colonne lue
        # par RESIDENT), mais Date() dit que x est une date
        a = [dated(a[0], ctx)]
    if n in ("date", "timestamp") and len(a) == 1 and is_numeric(a[0]):
        # un nombre Qlik : des jours depuis le 30/12/1899
        if n == "date":
            if re.fullmatch(r"\d+", str(a[0]).strip()):
                return DateSql(f"date_add({QLIK_DAY_ZERO}, {str(a[0]).strip()})")
            days = a[0] if whole_days(a[0]) else f"floor({as_value(a[0])})"
            return DateSql(f"date_add({QLIK_DAY_ZERO}, CAST({days} AS INT))")
        return shift_date(DateSql(QLIK_DAY_ZERO), "+", NumSql(as_value(a[0])))
    if n == "date" and a and isinstance(a[0], StrField):
        return parse_date(a[0], ctx)
    if n == "timestamp" and a and isinstance(a[0], TsSql):
        return a[0]  # deja un timestamp : le format ne change rien
    if n == "date" and a and isinstance(a[0], DateSql):
        # Date() n'est qu'un format d'affichage : dans un calcul, la valeur
        # garde son heure, comme dans Qlik. Un champ qui n'est que Date(...)
        # est affiche en date (voir display_date).
        return a[0]
    sql = _translate_function(name, a, raw, distinct, ctx)
    values = a[1:] if n == "if" else a
    if n in ("if", "alt", "coalesce", "rangemax", "rangemin") and values:
        # If, Alt, RangeMax de dates restent des dates : sans ce type, une
        # difference plus loin donnerait un intervalle en Spark
        known = [v for v in values if str(v).strip().upper() != "NULL"]
        if known and all(isinstance(v, DateSql) for v in known):
            return (TsSql if any(isinstance(v, TsSql) for v in known) else DateSql)(sql)
        if known and all(known_number(v) for v in known):
            return NumSql(sql)  # If(cond, 1, 0) est un nombre
    if n in NUMBER_ARG_FUNCTIONS:
        out = NumSql(sql)
        if n in ROUNDING and len(original) == 1:
            if not isinstance(original[0], NumSql):
                # retenu pour Date(Floor(x)), qui garde le jour de x
                out.rounded = (n, original[0])  # type: ignore[attr-defined]
        return out
    # Min, Max, FirstValue... d'une date restent des dates. Sans ce typage,
    # le calendrier classique (Min/Max d'une date, LET vMin = Peek(...), puis
    # AUTOGENERATE vMax - vMin + 1) faisait date - date en Spark, qui donne
    # un intervalle, et le + 1 plantait.
    if (
        n in ("min", "max", "firstvalue", "lastvalue", "only", "previous")
        and a
        and isinstance(a[0], DateSql)
    ):
        return type(a[0])(sql)
    if n == "peek" and raw:
        # la valeur a le type de la colonne lue, s'il est connu
        t = str(ctx.column_types.get(literal(raw[0]) or "", "")).lower()
        t = t.split("(")[0]
        if t in TS_TYPES:
            return TsSql(sql)
        if t in DATE_TYPES:
            return DateSql(sql)
    if n in ("timestamp", "timestamp#", "now", "filetime"):
        return TsSql(sql)
    if n in (
        "date",
        "date#",
        "makedate",
        "today",
        "addmonths",
        "addyears",
        "monthstart",
        "yearstart",
        "monthend",
    ):
        return DateSql(sql)
    return sql


# Jointures d'une table avec elle-meme (champ calcule ligne a ligne)
# gardees en vraie jointure : au pire 2^n relectures de ce qui precede.
MAX_SELF_JOINS = 2


def _over(sql: str, part: str, where_sql: str | None) -> str | None:
    """Met chaque agregat (sum, min, max, avg, count) d'une expression en
    fenetre sur la cle ; avec un WHERE, l'agregat ne compte que les lignes
    retenues.

    Args:
        sql: l'expression traduite.
        part: les colonnes de la cle, pour PARTITION BY.
        where_sql: la condition du WHERE, ou None.

    Returns:
        L'expression en fenetre, ou None si un agregat n'est pas reconnu.
    """
    out, pos = "", 0
    for m in re.finditer(r"\b(sum|min|max|avg|count)\(", sql):
        if m.start() < pos:
            return None
        end = _matching_paren(sql, m.end() - 1)
        arg = sql[m.end() : end]
        if re.search(r"\b(sum|min|max|avg|count)\(", arg) or arg.upper().startswith(
            "DISTINCT"
        ):
            return None
        if where_sql:
            arg = f"if({where_sql}, {'1' if arg.strip() == '*' else arg}, NULL)"
        out += sql[pos : m.start()] + f"{m.group(1)}({arg}) OVER (PARTITION BY {part})"
        pos = end + 1
    if not out:
        return None
    return out + sql[pos:]


AGGREGATES = {
    "sum",
    "min",
    "max",
    "avg",
    "count",
    "maxstring",
    "minstring",
    "only",
    "concat",
    "firstvalue",
    "lastvalue",
    "firstsortedvalue",
}


def _translate_function(
    name: str, a: list[str], raw: list[list[Token]], distinct: bool, ctx: ExprCtx
) -> str:
    """Traduction d'une fonction Qlik, sans s'occuper du type du resultat."""
    n = name.lower()
    if n in AGGREGATES:
        ctx.aggregate_used = True
    k = len(a)

    def need(*counts: int) -> None:
        """Verifie le nombre d'arguments."""
        if k not in counts:
            raise Untranslatable(f"{name}() avec {k} argument(s)")

    simple = {
        "upper": "upper",
        "lower": "lower",
        "trim": "trim",
        "ltrim": "ltrim",
        "rtrim": "rtrim",
        "len": "length",
        "capitalize": "initcap",
        "fabs": "abs",
        "sqrt": "sqrt",
        "exp": "exp",
        "log": "ln",
        "log10": "log10",
        "chr": "char",
        "ord": "ascii",
        "year": "year",
        "day": "dayofmonth",
        "hour": "hour",
        "minute": "minute",
        "second": "second",
        "monthend": "last_day",
        "sign": "sign",
    }
    if n in simple:
        need(1)
        return f"{simple[n]}({a[0]})"
    if n == "if":
        need(2, 3)
        other = a[2] if k == 3 else "NULL"
        if single_case(other):
            # If(c1, x, If(c2, y, z)) : un seul CASE, une ligne par cas
            return f"CASE WHEN {a[0]} THEN {a[1]} {str(other)[len('CASE ') :]}"
        if other == "NULL":
            return f"CASE WHEN {a[0]} THEN {a[1]} END"
        return f"CASE WHEN {a[0]} THEN {a[1]} ELSE {other} END"
    if n == "alt" and len(a) > 1 and any(isinstance(x, StrField) for x in a[:-1]):
        return alt_sql(a, ctx)
    if n in ("alt", "coalesce"):
        return f"COALESCE({', '.join(a)})"
    if n in ("interval", "time"):
        need(1, 2)
        # le format ne sert qu'a l'affichage : la valeur ne change pas
        return a[0]
    if n == "age":
        need(2)
        # annees revolues a la date a[0]
        return NumSql(
            f"CAST(floor(months_between({as_date(a[0], ctx)}, "
            f"{as_date(a[1], ctx)}) / 12) AS INT)"
        )
    if n in ("left", "right"):
        need(2)
        return f"{n}({a[0]}, {a[1]})"
    if n == "mid":
        need(2, 3)
        return f"substring({', '.join(a)})"
    if n == "index":
        need(2, 3)
        if k == 2:
            return f"instr({a[0]}, {a[1]})"
        sub, occ = (
            literal(raw[1]),
            number(raw[2])
            or (
                "-" + raw[2][1][1]
                if len(raw[2]) == 2
                and raw[2][0] == ("op", "-")
                and raw[2][1][0] == "num"
                else None
            ),
        )
        if sub is None or occ is None:
            # motif ou rang calcules : meme calcul, sans expression reguliere
            # (instr n'a que 2 arguments en Spark 3.5)
            s_, m_, k_ = a[0], a[1], a[2]
            count = (
                f"((length({s_}) - length(replace({s_}, {m_}, ''))) div length({m_}))"
            )
            return (
                f"CASE WHEN {k_} = 0 THEN 0 "
                f"WHEN {k_} > 0 THEN CASE WHEN {count} >= {k_} "
                f"THEN length(substring_index({s_}, {m_}, {k_})) + 1 ELSE 0 END "
                f"ELSE CASE WHEN {count} >= - {k_} THEN length({s_}) - "
                f"length(substring_index({s_}, {m_}, {k_})) - length({m_}) + 1 "
                f"ELSE 0 END END"
            )
        nth = int(float(occ))
        count = f"(size(split({a[0]}, {sql_string(regex_escape(sub))})) - 1)"
        if nth == 0:
            return "0"
        if nth > 0:  # position de la n-ieme occurrence
            pos = f"length(substring_index({a[0]}, {a[1]}, {nth})) + 1"
        else:  # n-ieme occurrence en partant de la fin
            pos = (
                f"length({a[0]}) - length(substring_index({a[0]}, {a[1]}, "
                f"{nth})) - length({a[1]}) + 1"
            )
        return f"CASE WHEN {count} >= {abs(nth)} THEN {pos} ELSE 0 END"
    if n == "replace":
        need(3)
        return f"replace({a[0]}, {a[1]}, {a[2]})"
    if n == "repeat":
        need(2)
        return f"repeat({a[0]}, {a[1]})"
    if n == "substringcount":
        need(2)
        return (
            f"((length({a[0]}) - length(replace({a[0]}, {a[1]}, ''))) "
            f"div length({a[1]}))"
        )
    if n == "textbetween":
        if k != 3:
            raise Untranslatable("TextBetween avec une n-ieme occurrence")
        rest = f"substr({a[0]}, instr({a[0]}, {a[1]}) + length({a[1]}))"
        return (
            f"CASE WHEN instr({a[0]}, {a[1]}) > 0 AND instr({rest}, {a[2]}) > 0 "
            f"THEN substring_index({rest}, {a[2]}, 1) END"
        )
    if n == "class":
        need(2, 3)
        # Qlik renvoie un dual (borne basse, "3000 <= x < 4000") : on garde
        # le texte, comme pour Dual
        label = a[2] if k == 3 else "'x'"
        low = f"(floor({a[0]} / {a[1]}) * {a[1]})"
        return (
            f"concat(CAST({low} AS STRING), ' <= ', {label}, ' < ', "
            f"CAST({low} + {a[1]} AS STRING))"
        )
    if n == "subfield":
        need(3)
        sep = literal(raw[1])
        if sep is None:
            raise Untranslatable("SubField avec separateur non litteral")
        return f"element_at(split({a[0]}, {sql_string(regex_escape(sep))}), {a[2]})"
    if n in ("purgechar", "keepchar"):
        need(2)
        chars = literal(raw[1])
        if chars is None or chars == "":
            raise Untranslatable(f"{name} avec liste non litterale")
        neg = "^" if n == "keepchar" else ""
        return (
            f"regexp_replace({a[0]}, "
            f"{sql_string('[' + neg + regex_class(chars) + ']')}, '')"
        )
    if n == "text":
        need(1)
        return f"CAST({a[0]} AS STRING)"
    if n == "num#":
        need(1)
        return f"CAST({a[0]} AS DOUBLE)"
    if n == "num":
        need(1, 2, 3, 4)
        # Les autres arguments ne servent qu'a l'affichage. Une date reste
        # une date (on renvoie a[0] avec son type) : les regles de
        # l'arithmetique font deja date - date = jours et date +/- n = date,
        # comme Qlik avec ses valeurs numeriques.
        return a[0]
    if n in ("date#", "timestamp#"):
        fmt = (
            literal(raw[1])
            if k >= 2
            else (ctx.date_format if n == "date#" else ctx.timestamp_format)
        )
        if k > 2 or fmt is None:
            raise Untranslatable(f"{name} sans format litteral")
        x = a[0]
        constant = literal(raw[0]) if raw and len(raw[0]) == 1 else None
        if constant is not None and raw[0][0][0] == "str":
            # un texte ecrit dans le script : lu ici, une fois pour toutes
            known = constant_date(constant, fmt, with_time=n == "timestamp#")
            if known is not None:
                return known
        if isinstance(x, DateSql) and not isinstance(x, GuessedTs):
            # Deja une date ou un horodatage : rien a lire. Le relire en
            # texte donnerait 2024-01-30, que le format dd/MM/yyyy ne lit pas.
            if n == "date#":
                return x if not isinstance(x, TsSql) else f"CAST({x} AS DATE)"
            return x if isinstance(x, TsSql) else f"CAST({x} AS TIMESTAMP)"
        is_text = isinstance(x, StrField) or (
            constant is not None and raw[0][0][0] == "str"
        )
        ts = text_to_timestamp(StrField(x) if is_text else x, qlik_format_to_spark(fmt))
        if not is_text:
            # type inconnu : un texte au format, ou deja une date
            ts = f"COALESCE({ts}, CAST({x} AS TIMESTAMP))"
        return f"CAST({ts} AS DATE)" if n == "date#" else ts
    if n == "date":
        need(1, 2)
        # le format d'affichage est ignore
        return f"CAST({a[0]} AS DATE)"
    if n == "timestamp":
        need(1, 2)
        return f"CAST({a[0]} AS TIMESTAMP)"
    if n in ("today", "now"):
        return "current_date()" if n == "today" else "current_timestamp()"
    if n == "filetime":
        need(0, 1)
        path = literal(raw[0]) if k else None
        if k and path is None:
            raise Untranslatable("FileTime() avec un chemin non litteral")
        if ctx.file_time is None:
            raise Untranslatable("FileTime() hors d'un LOAD ... FROM fichier")
        return str(ctx.file_time(path))
    if n == "month":
        need(1)
        # [!] en Qlik c'est une valeur duale (texte + nombre)
        return f"month({a[0]})"
    if n == "weekday":
        need(1)
        return f"((dayofweek({a[0]}) + 5) % 7)"
    if n == "week":
        need(1)
        return f"weekofyear({a[0]})"
    if n == "weekyear":
        need(1)
        return f"extract(YEAROFWEEK FROM {a[0]})"  # annee de la semaine ISO
    if n == "isnum":
        need(1)
        return Bool(f"(try_cast(CAST({a[0]} AS STRING) AS DOUBLE) IS NOT NULL)")
    if n == "istext":
        need(1)
        return Bool(
            f"({a[0]} IS NOT NULL AND try_cast(CAST({a[0]} AS STRING) "
            "AS DOUBLE) IS NULL)"
        )
    if n == "exists":
        need(1, 2)
        field_name = (
            literal(raw[0])
            if raw[0] and raw[0][0][0] == "str"
            else (raw[0][0][1].strip('[]"') if len(raw[0]) == 1 else None)
        )
        if field_name is None or ctx.exists is None:
            raise Untranslatable("Exists() avec un nom de champ non litteral")
        value = (
            a[1]
            if k == 2
            else f"{ctx.qualifier + '.' if ctx.qualifier else ''}{ident(field_name)}"
        )
        value_tokens = [v.lower() for _, v in raw[1]] if k == 2 else None
        found = ctx.exists(field_name, value, value_tokens)
        return found if isinstance(found, Bool) else Bool(found)
    if n == "makedate":
        need(1, 2, 3)
        m = a[1] if k > 1 else "1"
        d = a[2] if k > 2 else "1"
        return f"make_date({a[0]}, {m}, {d})"
    if n in ("addmonths", "addyears"):
        # Qlik AddMonths(date, n, mode) et Spark add_months(date, n) ne se
        # recouvrent qu'en partie. Communs : fin de mois ramenee au dernier
        # jour (31/01 + 1 mois donne 28/02), n negatif. Differences :
        #   - le mode 1 de Qlik compte depuis la fin du mois (28/02 + 1 mois
        #     donne 31/03) : add_months ne le connait pas ;
        #   - add_months renvoie toujours une date et perd l'heure d'un
        #     horodatage : on ne traduit pas dans ce cas plutot que de la
        #     perdre sans le dire ;
        #   - le nom Spark est add_months, au pluriel. add_month, month_add
        #     ou dateadd n'existent pas (check.py les refuse).
        need(2, 3)
        if isinstance(a[0], TsSql):
            raise Untranslatable(
                f"{name}() sur un horodatage : add_months perdrait l'heure"
            )
        months = a[1] if n == "addmonths" else f"12 * ({a[1]})"
        mode = a[2].strip() if k == 3 else "0"
        if mode == "0":
            return f"add_months({a[0]}, {months})"
        if mode == "1":
            # meme ecart avec le dernier jour du mois qu'au depart
            return (
                f"date_sub(last_day(add_months({a[0]}, {months})), "
                f"datediff(last_day({a[0]}), {a[0]}))"
            )
        raise Untranslatable(f"{name}() avec un mode non constant ({mode})")
    if n in ("monthstart", "yearstart"):
        need(1)
        return f"trunc({a[0]}, {'MM' if n == 'monthstart' else 'YYYY'!r})"
    if n in ("floor", "ceil"):
        need(1, 2)
        if k == 1:
            return f"{n}({a[0]})"
        # en Qlik le 2e argument est le pas
        return f"({n}({a[0]} / {a[1]}) * {a[1]})"
    if n in ("daystart", "dayend"):
        need(1)
        x = a[0] if isinstance(a[0], DateSql) else as_timestamp(a[0], ctx)
        start = f"CAST(CAST({x} AS DATE) AS TIMESTAMP)"
        if n == "daystart":
            return TsSql(start)
        # comme Qlik : la derniere milliseconde du jour
        return TsSql(f"({start} + INTERVAL 1 DAY - INTERVAL 1 MILLISECOND)")
    if n == "frac":
        need(1)
        # Frac(-1.4) vaut 0.6 en Qlik
        return f"({a[0]} - floor({a[0]}))"
    if n == "rangesum":
        # RangeSum ignore les nulls (comptes comme 0)
        return "(" + " + ".join(f"COALESCE({x}, 0)" for x in a) + ")"
    if n in ("rangemax", "rangemin"):
        return f"{'greatest' if n == 'rangemax' else 'least'}({', '.join(a)})"
    if n == "round":
        need(1, 2)
        if k == 1:
            return f"round({a[0]})"
        # En Qlik le 2e argument est le pas. Un pas de 0.01, 0.1, 10... est
        # un nombre de decimales : round(x, 2), sans le 1.2300000000000002
        # que donne round(x / 0.01) * 0.01 en double.
        step = const_number(raw[1]) if len(raw) > 1 else None
        if step:
            digits = -math.log10(step)
            if abs(digits - round(digits)) < 1e-9 and abs(digits) <= 9:
                return f"round({a[0]}, {round(digits)})"
        return f"(round({a[0]} / {a[1]}) * {a[1]})"
    if n == "mod":
        need(2)
        return f"pmod({a[0]}, {a[1]})"
    if n == "daynumberofyear":
        need(1)
        return f"dayofyear({as_date(a[0], ctx)})"
    if n == "quarterstart":
        need(1)
        return DateSql(f"trunc({as_date(a[0], ctx)}, 'QUARTER')")
    if n in ("even", "odd"):
        need(1)
        # vrai ou faux pour un entier, NULL sinon, comme Qlik
        rest = "0" if n == "even" else "1"
        return Bool(
            f"(CASE WHEN {a[0]} = floor({a[0]}) THEN pmod({a[0]}, 2) = {rest} END)"
        )
    if n == "div":
        need(2)
        return f"CAST({a[0]} / {a[1]} AS BIGINT)"
    if n == "pow":
        need(2)
        return f"power({a[0]}, {a[1]})"
    if n == "dual":
        need(2)
        # Parquet n'a qu'un type par colonne : on garde le texte (a valider),
        # tel que Qlik l'affiche (Date(d, 'YYYY-MM') donne "2024-01")
        return shown(a[0]) if getattr(a[0], "display", None) else a[0]
    if n == "null":
        return "NULL"
    if n == "isnull":
        need(1)
        return condition(f"({a[0]} IS NULL)", f"({a[0]} IS NOT NULL)")
    if n in ("match", "mixmatch", "wildmatch"):
        if k < 2:
            raise Untranslatable(f"{name} sans valeur")
        whens: list[str] = []
        tests: list[str] = []
        subject = str(a[0]) if n in ("match", "wildmatch") else f"lower({a[0]})"
        for rank, (sql, r) in enumerate(zip(a[1:], raw[1:]), 1):
            lit = literal(r)
            if n == "match":
                wanted = str(sql)
            elif lit is not None:
                # en minuscules des la traduction : 'a', pas lower('A')
                wanted = sql_string(lit.lower())
            else:
                wanted = f"lower({sql})"
            if n == "wildmatch":
                if lit is None:
                    raise Untranslatable("WildMatch avec motif non litteral")
                like = (
                    lit.replace("%", "\\%")
                    .replace("_", "\\_")
                    .replace("*", "%")
                    .replace("?", "_")
                )
                test = f"{subject} ILIKE {sql_string(like)}"
            else:
                test = f"{subject} = {wanted}"
            whens.append(f"WHEN {test} THEN {rank}")
            tests.append(test if n == "wildmatch" else wanted)
        out = Ranked("CASE " + " ".join(whens) + " ELSE 0 END")
        # en condition : x IN (...) ; NULL n'est jamais trouve, et NOT le
        # garde, comme Qlik
        if n == "wildmatch" and len(tests) == 1:
            out.positive = f"({tests[0]})"
            out.negative = (
                f"({a[0]} IS NULL OR {tests[0].replace(' ILIKE ', ' NOT ILIKE ', 1)})"
            )
        elif n == "wildmatch":
            found = " OR ".join(tests)
            out.positive = f"({found})"
            out.negative = f"({a[0]} IS NULL OR NOT ({found}))"
        elif len(tests) == 1:
            out.positive = f"({subject} = {tests[0]})"
            out.negative = f"({a[0]} IS NULL OR {subject} <> {tests[0]})"
        else:
            values = ", ".join(tests)
            out.positive = f"({subject} IN ({values}))"
            out.negative = f"({a[0]} IS NULL OR {subject} NOT IN ({values}))"
        return out
    if n == "pick":
        if k < 2:
            raise Untranslatable("Pick sans valeur")
        picks = " ".join(f"WHEN {rank} THEN {v}" for rank, v in enumerate(a[1:], 1))
        return f"CASE {a[0]} {picks} END"
    if n in ("sum", "min", "max", "avg", "count"):
        need(1)
        return f"{n}({'DISTINCT ' if distinct else ''}{a[0]})"
    if n in ("maxstring", "minstring"):
        need(1)
        return f"{n[:3]}({a[0]})"
    if n == "only":
        need(1)
        return f"CASE WHEN count(DISTINCT {a[0]}) = 1 THEN min({a[0]}) END"
    if n == "concat":
        need(1, 2)
        sep = a[1] if k == 2 else "''"
        return (
            f"concat_ws({sep}, array_sort(collect_list("
            f"{'DISTINCT ' if distinct else ''}CAST({a[0]} AS STRING))))"
        )
    if n == "previous":
        need(1, 2)
        if ctx.in_where or not ctx.order_by:
            raise Untranslatable("Previous() dans un WHERE")
        lag = int(number(raw[1]) or 1) if k == 2 else 1
        return f"lag({a[0]}, {lag}) OVER (ORDER BY {ctx.order_by})"
    if n == "peek":
        need(1, 2, 3)
        fname = literal(raw[0])
        row = signed_int(raw[1]) if k >= 2 else -1
        if fname is None or row is None:
            raise Untranslatable("Peek() avec champ ou ligne non litteral")
        if k == 3:
            table = literal(raw[2])
            if table is None or ctx.peek_table is None:
                raise Untranslatable("Peek() avec table non litterale")
            return ctx.peek_table(fname, row, table)
        # table en cours : valeur du champ sur la ligne precedente du resultat
        if row >= 0 or ctx.in_where or ctx.output_field is None:
            raise Untranslatable(f"Peek('{fname}', {row}) sur la table en cours")
        return f"lag({ctx.output_field(fname)}, {-row}) OVER (ORDER BY {ctx.order_by})"
    if n == "noofrows":
        need(1)
        table = literal(raw[0])
        if table is None or ctx.noofrows is None:
            raise Untranslatable("NoOfRows() avec table non litterale")
        return ctx.noofrows(table)
    if n in ("firstvalue", "lastvalue"):
        need(1)
        if not ctx.order_key:
            raise Untranslatable(f"{name}() apres un ORDER BY ... DESC")
        # premiere / derniere valeur non nulle dans l'ordre de chargement
        fn = "min_by" if n == "firstvalue" else "max_by"
        return f"{fn}({a[0]}, CASE WHEN {a[0]} IS NOT NULL THEN {ctx.order_key} END)"
    if n in ("recno", "rowno", "iterno"):
        if n == "iterno":
            if ctx.iterno is None:
                raise Untranslatable("IterNo() hors AUTOGENERATE ... WHILE")
            return ctx.iterno
        if n == "rowno" and ctx.rowno is not None:
            return ctx.rowno
        # AUTOGENERATE : on sait faire exactement
        if ctx.recno is not None:
            return ctx.recno
        if ctx.in_where:
            raise Untranslatable(f"{name}() dans un WHERE")
        # ordre du LOAD ... ORDER BY s'il y en a un, sinon ordre de
        # chargement de la source
        if not ctx.order_by:
            raise Untranslatable(f"{name}() sans ordre connu")
        return f"row_number() OVER (ORDER BY {ctx.order_by})"
    if n == "fieldvalue":
        need(2)
        if ctx.fieldvalue is None or literal(raw[0]) != ctx.fieldvalue:
            raise Untranslatable("FieldValue() hors AUTOGENERATE FieldValueCount()")
        return "__fv"
    if n in ("autonumber", "autonumberhash128", "autonumberhash256"):
        if k == 0:
            raise Untranslatable(f"{name}() sans argument")
        # Qlik numerote 1, 2, 3... dans l'ordre de chargement. On met a la place
        # une cle technique stable (meme combinaison, meme valeur, dans toutes
        # les tables). Les valeurs ne sont pas celles de Qlik, d'ou l'exclusion
        # de ces colonnes dans verify.py.
        ctx.technical = True
        vals = a[:1] if n == "autonumber" else a
        return "xxhash64(" + ", ".join(f"CAST({v} AS STRING)" for v in vals) + ")"
    if n in ("hash128", "hash160", "hash256"):
        if k == 0:
            raise Untranslatable(f"{name}() sans argument")
        ctx.technical = True
        joined = (
            "concat_ws(char(31), "
            + ", ".join(f"COALESCE(CAST({v} AS STRING), '')" for v in a)
            + ")"
        )
        return {
            "hash128": f"md5({joined})",
            "hash160": f"sha1({joined})",
            "hash256": f"sha2({joined}, 256)",
        }[n]
    if n == "applymap":
        need(2, 3)
        mname = literal(raw[0])
        if mname is None or ctx.applymap is None:
            raise Untranslatable("ApplyMap avec nom de mapping non litteral")
        return ctx.applymap(mname, a[1], a[2] if k == 3 else None)
    raise Untranslatable(f"fonction {name}() non geree par le traducteur")


def expr(text: str, ctx: ExprCtx) -> str:
    """Expression utilisee comme valeur (champ, GROUP BY, argument)."""
    return as_value(ExprParser(text, ctx).parse())


def cond(text: str, ctx: ExprCtx) -> str:
    """Expression utilisee comme condition (WHERE)."""
    return as_cond(ExprParser(text, ctx).parse())


# ==========================================================================
# Decoupage d'une instruction LOAD
# ==========================================================================


def _scan(text: str) -> Iterator[tuple[int, int]]:
    """Parcourt le texte en donnant (position, profondeur), en sautant les
    chaines, les crochets et les guillemets."""
    depth, quote = 0, None
    for i, ch in enumerate(text):
        if quote:
            if (quote == "[" and ch == "]") or (quote != "[" and ch == quote):
                quote = None
            continue
        if ch in "'\"[":
            quote = ch
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        yield i, depth


def find_keywords(text: str, words: tuple[str, ...]) -> list[tuple[int, str]]:
    """Positions des mots-cles au premier niveau, hors chaines et
    parentheses."""
    found, upper = [], text.upper()
    for i, depth in _scan(text):
        if depth != 0 or (i > 0 and (text[i - 1].isalnum() or text[i - 1] in "_#.$")):
            continue
        for w in words:
            end = i + len(w)
            if upper.startswith(w, i) and (
                end >= len(text) or not (text[end].isalnum() or text[end] in "_#")
            ):
                found.append((i, w))
                break
    return found


def _select_list(sql: str) -> tuple[str, list[str], str] | None:
    """Decoupe une requete simple en (SELECT, colonnes, reste a partir du
    FROM). None si elle ne commence pas par SELECT ou n'a pas de FROM."""
    m = re.match(r"SELECT\s+(DISTINCT\s+)?", sql, re.I)
    if not m:
        return None
    depth_at = dict(_scan(sql))
    for f in re.finditer(r"\sFROM\b", sql[m.end() :], re.I):
        pos = m.end() + f.start()
        if depth_at.get(pos, 0) == 0:
            body = sql[m.end() : pos].strip()
            return m.group(0), [x.strip() for x in split_top(body)], sql[pos:].lstrip()
    return None


def _item_name(item: str) -> str | None:
    """Nom de la colonne produite par un element de SELECT (x AS nom,
    a.nom, nom) ; None pour une etoile."""
    m = re.search(r"\bAS\s+(`[^`]+`|\w+)\s*$", item, re.I)
    name = m.group(1) if m else item.split(".")[-1].strip()
    if name == "*":
        return None
    return name.strip("`")


def drop_from_select(sql: str, dropped: set[str]) -> str | None:
    """Retire des colonnes de la liste d'un SELECT, pour un DROP FIELD.

    Args:
        sql: la requete de la CTE.
        dropped: les colonnes a retirer.

    Returns:
        La requete sans ces colonnes, ou None si elle ne s'y prete pas
        (etoile, DISTINCT qui changerait de sens, UNION...).
    """
    parts = _select_list(sql)
    if parts is None or "DISTINCT" in parts[0].upper():
        return None
    head, items, rest = parts
    if re.search(r"\bUNION\b|\bLATERAL\b", rest, re.I):
        return None
    names = [_item_name(x) for x in items]
    if None in names:
        return None
    keep = [x for x, n in zip(items, names) if n not in dropped]
    if not keep or len(keep) == len(items):
        return None
    return "SELECT " + ",\n       ".join(keep) + "\n" + rest


def common_keys(left: list[str], right: list[str]) -> list[tuple[str, str]]:
    """Champs communs a deux tables, cle implicite d'un JOIN ou d'un KEEP :
    (nom a gauche, nom a droite). Qlik joint sur les champs de meme nom,
    casse comprise. Une difference de casse vient le plus souvent du schema
    connu du kit (SQL SELECT en majuscules, en-tete de fichier) plutot que
    du script : on joint quand meme, chaque cote avec son nom exact (valide
    meme avec spark.sql.caseSensitive), et le rapport le signale.

    Args:
        left: les colonnes de la table de gauche.
        right: les colonnes de la table jointe.

    Returns:
        Les paires de noms, dans l'ordre des colonnes jointes.
    """
    by_lower = {c.lower(): c for c in left}
    return [(by_lower[c.lower()], c) for c in right if c.lower() in by_lower]


def display_date(qlik: str, sql: str) -> str:
    """Champ qui n'est que Date(x) : ce que Qlik affiche et exporte, le jour
    sans l'heure. Ailleurs, Date() garde la valeur entiere.

    Args:
        qlik: l'expression Qlik du champ.
        sql: sa traduction.

    Returns:
        La traduction, en date si x a une heure.
    """
    m = re.match(r"\s*Date\s*\(", qlik, re.I)
    if not m or not isinstance(sql, TsSql):
        return sql
    text = qlik.rstrip()
    closes = [i for i, depth in _scan(text) if depth == 0 and text[i] == ")"]
    if not closes or closes[0] != len(text) - 1:
        return sql
    return DateSql(f"CAST({sql} AS DATE)")


def split_top(s: str, sep: str = ",") -> list[str]:
    """Decoupe sur sep au premier niveau, hors chaines et parentheses."""
    parts, last = [], 0
    for i, depth in _scan(s):
        if depth == 0 and s[i] == sep:
            parts.append(s[last:i])
            last = i + 1
    parts.append(s[last:])
    return [p.strip() for p in parts if p.strip()]


@dataclass
class Segment:
    """Un LOAD d'une pile de LOAD : champs, source et clauses."""

    fields: list[tuple[str, str | None]]  # (expression Qlik, alias)
    distinct: bool = False
    # ('file'|'resident'|'inline'|'sql'|'autogen', ...)
    source: tuple[str, str] | None = None
    where: str | None = None
    group_by: list[str] = field(default_factory=list)
    order_by: str | None = None
    has_while: bool = False
    while_cond: str | None = None


CLAUSES = (
    "FROM",
    "RESIDENT",
    "INLINE",
    "AUTOGENERATE",
    "EXTENSION",
    "WHERE",
    "WHILE",
    "GROUP BY",
    "ORDER BY",
)


def parse_fields(text: str) -> list[tuple[str, str | None]]:
    """Liste des champs d'un LOAD : (expression Qlik, alias ou None)."""
    out: list[tuple[str, str | None]] = []
    for part in split_top(text):
        m = None
        for pos, _ in reversed(find_keywords(part, ("AS",))):
            m = pos
            break
        if m is not None:
            alias = part[m + 2 :].strip()
            # AS [Nom], AS "Nom" ou AS 'Nom' : Qlik accepte les trois
            if len(alias) >= 2 and alias[0] == alias[-1] == "'":
                alias = alias[1:-1].strip()
            else:
                alias = alias.strip('[]"')
            if not alias:
                raise Untranslatable(f"alias vide : {part[:40]}")
            out.append((part[:m].strip(), alias))
        else:
            out.append((part.strip(), None))
    return out


def parse_segment(text: str) -> Segment:
    """Decoupe "LOAD [DISTINCT] champs [FROM|RESIDENT|INLINE...] [WHERE]
    [GROUP BY]"."""
    body = re.sub(r"^\s*LOAD\b", "", text, flags=re.I).strip()
    distinct = False
    m = re.match(r"DISTINCT\b", body, re.I)
    if m:
        distinct, body = True, body[m.end() :].strip()
    # Un champ peut s'appeler comme un mot-cle ("..., Resident" ou "... AS
    # Resident"). Dans ce cas ce n'est pas une clause.
    kws = [
        (pos, kw)
        for pos, kw in find_keywords(body, CLAUSES)
        if not re.search(r"(\bAS|,)\s*$", body[:pos], re.I)
        and not re.match(r"\s*(,|$)", body[pos + len(kw) :])
    ]
    end_fields = kws[0][0] if kws else len(body)
    seg = Segment(parse_fields(body[:end_fields]), distinct)
    for k, (pos, kw) in enumerate(kws):
        nxt = kws[k + 1][0] if k + 1 < len(kws) else len(body)
        arg = body[pos + len(kw) : nxt].strip().rstrip(";").strip()
        if kw == "FROM":
            seg.source = ("file", arg)
        elif kw == "RESIDENT":
            seg.source = ("resident", arg.strip('[]"'))
        elif kw == "INLINE":
            seg.source = ("inline", arg)
        elif kw in ("AUTOGENERATE", "EXTENSION"):
            seg.source = ("autogen", arg)
        elif kw == "WHERE":
            seg.where = arg
        elif kw == "WHILE":
            seg.has_while, seg.while_cond = True, arg
        elif kw == "GROUP BY":
            seg.group_by = split_top(arg)
        elif kw == "ORDER BY":
            seg.order_by = arg
    return seg


def split_statement(text: str) -> tuple[list[Segment], str | None, int | None]:
    """Decoupe une instruction LOAD en segments (du haut vers le bas), plus
    le SQL SELECT final et le FIRST n s'il y en a. Le label et les prefixes
    sont ignores ici."""
    first = None
    fm = re.search(r"\bFIRST\s+(\d+)\b", text[:200], re.I)
    loads = find_keywords(text, ("LOAD",))
    sqls = find_keywords(text, ("SQL",))
    if fm and loads and fm.start() < loads[0][0]:
        first = int(fm.group(1))
    sql_text = None
    if sqls and (not loads or sqls[-1][0] > loads[-1][0]):
        sql_text = text[sqls[-1][0] + 3 :].strip().rstrip(";").strip()
        text = text[: sqls[-1][0]]
    segs = []
    for k, (pos, _) in enumerate(loads):
        nxt = loads[k + 1][0] if k + 1 < len(loads) else len(text)
        segs.append(parse_segment(text[pos:nxt].strip().rstrip(";")))
    return segs, sql_text, first


def inline_fields(line: str, delim: str) -> list[str]:
    """Champs d'une ligne d'INLINE. Comme dans Qlik, une valeur entre
    apostrophes ou guillemets perd ses guillemets ('I' est I, 'l''autre'
    est l'autre) et peut contenir le separateur ; sinon elle est prise telle
    quelle, espaces autour en moins.

    Args:
        line: la ligne.
        delim: le separateur.

    Returns:
        Les valeurs de la ligne.
    """
    fields: list[str] = []
    i, n = 0, len(line)
    while True:
        while i < n and line[i] in " \t" and line[i] != delim:
            i += 1
        if i < n and line[i] in "'\"":
            quote, i, value = line[i], i + 1, ""
            while i < n:
                if line[i] == quote:
                    if i + 1 < n and line[i + 1] == quote:
                        value, i = value + quote, i + 2
                        continue
                    i += 1
                    break
                value, i = value + line[i], i + 1
            end = line.find(delim, i)
            end = n if end < 0 else end
            # texte apres le guillemet fermant ('a' b) : garde tel quel
            value += line[i:end].rstrip()
        else:
            end = line.find(delim, i)
            end = n if end < 0 else end
            value = line[i:end].strip()
        fields.append(value)
        if end >= n:
            return fields
        i = end + len(delim)


def inline_values(arg: str) -> tuple[list[str], list[list[str]]]:
    """Lit le contenu d'un INLINE [ ... ] (avec ses options eventuelles) et
    renvoie l'en-tete et les lignes."""
    m = re.match(r"\[(.*)\]\s*(\((.*)\))?\s*$", arg, re.S) or re.match(
        r"\"(.*)\"\s*(\((.*)\))?\s*$", arg, re.S
    )
    if not m:
        raise Untranslatable("INLINE non reconnu")
    delim = ","
    if m.group(3):
        dm = re.search(r"delimiter\s+is\s+'([^']*)'", m.group(3), re.I)
        if dm:
            delim = {"\\t": "\t", "tab": "\t"}.get(dm.group(1).lower(), dm.group(1))
    lines = [line.strip() for line in m.group(1).strip().splitlines() if line.strip()]
    if len(lines) < 1:
        raise Untranslatable("INLINE vide")
    rows = [inline_fields(line, delim) for line in lines]
    header, data = rows[0], rows[1:]
    if any(len(r) != len(header) for r in data):
        raise Untranslatable("INLINE avec un nombre de colonnes irregulier")
    return header, data


# Valeur d'INLINE que Qlik lit comme un nombre. Un zero en tete (007, 01000)
# laisse la valeur en texte : c'est un code, on garde ses zeros.
INLINE_INT = re.compile(r"-?(0|[1-9]\d{0,17})")
INLINE_DOUBLE = re.compile(r"-?(0|[1-9]\d*)\.\d+")


def inline_type(values: list[str]) -> str | None:
    """Type d'une colonne d'INLINE d'apres ses valeurs, comme Qlik les lit.

    Args:
        values: les valeurs de la colonne.

    Returns:
        BIGINT si toutes sont des entiers, DOUBLE si ce sont des nombres a
        point, None (texte) sinon, ou si la colonne est vide.
    """
    filled = [v for v in values if v != ""]
    if not filled:
        return None
    if all(INLINE_INT.fullmatch(v) for v in filled):
        return "BIGINT"
    if all(INLINE_INT.fullmatch(v) or INLINE_DOUBLE.fullmatch(v) for v in filled):
        return "DOUBLE"
    return None


def values_sql(header: list[str], data: list[list[str]]) -> str:
    """Requete qui renvoie les lignes d'un INLINE.

    Les colonnes de nombres sont converties : Qlik lit 99 comme un nombre.
    Laissees en texte, elles passaient en STRING toute colonne a laquelle on
    les ajoutait (CONCATENATE) et tout ApplyMap qui les utilisait.

    Args:
        header: les noms des colonnes.
        data: les lignes, en texte.

    Returns:
        La requete.
    """
    if not data:  # INLINE avec juste l'en-tete : table vide
        return (
            "SELECT "
            + ", ".join(f"CAST(NULL AS STRING) AS {ident(h)}" for h in header)
            + " WHERE false"
        )
    rows = ",\n  ".join("(" + ", ".join(sql_string(v) for v in r) + ")" for r in data)
    cols = ", ".join(ident(h) for h in header)
    select = []
    for k, h in enumerate(header):
        t = inline_type([r[k] for r in data])
        select.append(f"CAST({ident(h)} AS {t}) AS {ident(h)}" if t else ident(h))
    return f"SELECT {', '.join(select)}\nFROM VALUES\n  {rows}\nAS t({cols})"


# ==========================================================================
# Section : chaine de CTE
# ==========================================================================


@dataclass
class Cte:
    """Une CTE de la requete d'une section."""

    name: str
    sql: str
    comment: str
    columns: list[str] | None


@dataclass
class SectionContext:
    """Ce que prepare.py sait de la section et dont le traducteur a
    besoin."""

    final_table: str
    table_view: Callable[[str], str | None]  # cle de table amont -> nom de vue
    # chemin Qlik -> nom de vue (et enregistre l'entree)
    input_view: Callable[[str], str]
    file_schema: Callable[[str], list[str] | None]  # chemin Qlik -> colonnes
    mapping_insts: Callable[[str], list[Inst]]  # cle de mapping -> ses instructions
    table_name: Callable[[str], str]  # cle -> nom Qlik (pour KEEP)
    graph_schema: Callable[[str], list[str] | None]  # colonnes du graphe
    # vues amont qui contiennent le champ
    tables_with_field: Callable[[str], list[str]] = lambda f: []
    # types de conf/schema, par colonne
    column_types: dict[str, Any] = field(default_factory=dict)
    date_format: str | None = None
    timestamp_format: str | None = None
    decimal_sep: str | None = None
    thousand_sep: str | None = None
    # version d'une table dont celle-ci repart (lue puis modifiee)
    table_base: Callable[[str], str | None] = lambda t: None
    # tables calculees dans cette section (vide : toutes)
    section_tables: set[str] = field(default_factory=set)
    # colonnes d'une table d'une section deja traduite (plus sures que le
    # graphe, qui ne connait pas toujours celles d'un LOAD *)
    table_columns: Callable[[str], list[str] | None] = lambda t: None


class SectionTranslator:
    """Traduit les instructions d'une section en une chaine de CTE."""

    def __init__(self, ctx: SectionContext) -> None:
        """Section vide au depart."""
        self.ctx = ctx
        self.ctes: list[Cte] = []
        self.cur: dict[str, str] = {}  # table -> CTE courante
        self.cols: dict[str, list[str] | None] = {}
        self.notes: list[str] = []
        self.self_joins = 0  # tables jointes a elles-memes, voir self_join
        self.needs_order = False  # le LOAD en cours a une fonction d'ordre
        self.order_source = False  # et lit un fichier : ordre de lecture
        self.todos: list[str] = []
        self.holes: list[dict[str, Any]] = []  # expressions laissees au modele
        self.todo_code: list[str] = []  # code Qlik laisse au modele
        self.derived_types: dict[str, str] = {}  # colonnes calculees en date
        self.map_types: dict[str, type] = {}  # type des valeurs d'un mapping
        self.map_keys: dict[str, str] = {}  # sorte des cles d'un mapping
        self.counter: dict[str, int] = {}
        self.mapping_ctes: dict[str, str] = {}  # mapping -> sa CTE
        self.peek_ctes: dict[tuple[str, int, str], str] = {}  # Peek -> sa CTE
        self.technical: list[str] = []  # colonnes AutoNumber / Hash
        self.autogen_bottom: str | None = None  # "recno", "fieldvalue", "while"
        self.autogen_field: str | None = None
        self.dedup_field: str | None = None
        self.current_where: str | None = None
        # poses par load() pour l'instruction en cours
        self.current_file: str | None = None  # fichier du LOAD ... FROM
        self.current_inst: Inst
        self.current_fields: list[tuple[str, str | None]]
        self.in_where: bool

    # -- outils
    def new_name(self, table: str) -> str:
        """Nom de la prochaine CTE de la table (ventes_1, ventes_2...)."""
        base = view_name(table).lower()
        self.counter[base] = self.counter.get(base, 0) + 1
        return f"{base}_{self.counter[base]}"

    def add(self, table: str, sql: str, comment: str, columns: list[str] | None) -> str:
        """Ajoute une CTE, qui devient la version en cours de la table."""
        name = self.new_name(table)
        self.ctes.append(Cte(name, sql, comment, columns))
        self.cur[table] = name
        self.cols[name] = columns
        return name

    def source_of(self, table: str) -> tuple[str, list[str] | None]:
        """Renvoie la CTE de la section pour cette table, ou a defaut la
        vue de la table amont."""
        if table in self.cur:
            return self.cur[table], self.cols[self.cur[table]]
        view = self.ctx.table_view(table)
        if view is None:
            raise Untranslatable(
                f"RESIDENT {table} : table introuvable dans "
                "le script (creee dynamiquement ou dans un "
                "include ?)"
            )
        # colonnes deduites du script, sinon celles que la traduction de la
        # table a produites (un LOAD *, x FROM fichier n'est connu que la)
        return view, self.ctx.graph_schema(table) or self.ctx.table_columns(table)

    # -- instructions
    def translate(self, inst: Inst, text: str) -> None:
        """Traduit une instruction, ou la laisse au modele."""
        line = inst.stmt.first_line
        try:
            if inst.kind == "load":
                if "mapping" in inst.constructs:
                    return
                self.load(inst, text, line)
            elif inst.kind == "drop_field":
                self.drop_field(inst, line)
            elif inst.kind in ("store", "drop"):
                return
            elif inst.kind == "rename" and inst.renames:
                self.rename_field(inst, line)
            elif inst.kind == "rename" and inst.target:
                self.notes.append(f"-- l.{line} : RENAME TABLE (rien a traduire)")
            elif inst.kind == "rename":
                raise Untranslatable("RENAME FIELD USING : renommage par un mapping")
            else:
                raise Untranslatable(f"instruction {inst.kind}")
        except Untranslatable as exc:
            # le code Qlik des instructions laissees au modele : il sert a ne
            # mettre dans le prompt que les colonnes qu'elles utilisent
            self.todo_code.append(text)
            self.placeholder(inst, line, str(exc))

    # Une expression qu'on ne sait pas traduire ne bloque pas toute
    # l'instruction : on ne laisse au modele que cet endroit-la. La question
    # est minuscule, et la reponse peut passer en cache.
    HOLE_EXCLUDED = ("Exists", "expression sans alias", "dans un WHERE")

    def hole(
        self,
        qlik: str,
        kind: str,
        reason: str,
        ectx: ExprCtx,
        alias: str | None = None,
        columns: list[str] | None = None,
        group: bool = False,
    ) -> str:
        """Laisse une expression au modele et renvoie sa marque TODO."""
        if any(x in reason for x in self.HOLE_EXCLUDED):
            raise Untranslatable(reason)
        hid = f"h{len(self.holes) + 1}"
        line = self.current_inst.stmt.first_line
        self.holes.append(
            {
                "id": hid,
                "line": line,
                "qlik": qlik.strip(),
                "kind": kind,
                "reason": reason,
                "alias": alias,
                "qualifier": ectx.qualifier,
                "columns": columns,
                "order_by": ectx.order_by,
                "aggregate": group,
            }
        )
        self.todos.append(f"l.{line} : {reason} (expression {hid})")
        if kind == "condition":
            return Bool(f"(/*TODO(model):{hid}*/ true)")
        return f"(/*TODO(model):{hid}*/ NULL)"

    def placeholder(self, inst: Inst, line: int, reason: str) -> None:
        """CTE a ecrire par le modele, pour une instruction non traduite."""
        table = inst.target or self.ctx.final_table
        src: str | None
        if table in self.cur:
            src = self.cur[table]
        elif inst.sources:
            src = self.ctx.input_view(inst.sources[0])
        elif inst.resident:
            try:
                src = self.source_of(inst.resident)[0]
            except Untranslatable:
                src = None
        else:
            src = None
        self.todos.append(f"l.{line} : {reason}")
        # Si le graphe connait les colonnes attendues, on les ecrit : la
        # requete finale reste explicite et check.py peut les verifier.
        cols = (
            None
            if {"join", "keep", "concatenate"} & inst.constructs
            else self.ctx.graph_schema(table)
        )
        must = columns_text(cols, "\n".join(self.todo_code)) if cols else ""
        body = (
            f"-- TODO(model): l.{line} : {reason}\n"
            f"-- (code Qlik complet dans le prompt)\n"
            + (f"-- must produce: {must}\n" if cols else "")
            + (f"SELECT * FROM {src}" if src else "SELECT NULL AS todo")
        )
        self.add(table, body, f"l.{line} : a traduire par le modele", cols)

    def segment_sql(
        self,
        seg: Segment,
        src: str,
        src_cols: list[str] | None,
        line: int,
        first: int | None,
        top: bool = True,
    ) -> tuple[str, list[str] | None]:
        """SELECT d'un LOAD de la pile, lu depuis src (top : le LOAD du
        dessus de la pile)."""
        if seg.has_while and self.autogen_bottom != "while":
            raise Untranslatable("WHILE sur une table (IterNo par ligne)")
        txt = " ".join(e for e, _ in seg.fields) + " " + (seg.where or "")
        joins: list[str] = []
        mapped: dict[tuple[str, str], str] = {}
        use_q = "applymap" in txt.lower()
        q = "s" if use_q else ""

        def applymap(mname: str, key_sql: str, default_sql: str | None) -> str:
            """ApplyMap : jointure sur le mapping, ajoutee une seule fois."""
            sig = (mname, key_sql)
            if sig not in mapped:
                alias = f"m{len(mapped) + 1}"
                mapped[sig] = alias
                cte = self.mapping_cte(mname)
                # Meme sorte de cle des deux cotes : une simple egalite. Sinon
                # on compare les textes, comme Qlik ('001' et 1 different).
                same = value_family(key_sql) and value_family(
                    key_sql
                ) == self.map_keys.get(mname)
                on = (
                    f"{key_sql} = {alias}.map_key"
                    if same
                    else f"CAST({key_sql} AS STRING) = CAST({alias}.map_key AS STRING)"
                )
                joins.append(f"LEFT JOIN {cte} {alias}\n  ON {on}")
            alias = mapped[sig]
            out = f"COALESCE({alias}.map_value, {default_sql or key_sql})"
            # un mapping de dates donne des dates
            return self.map_types.get(mname, str)(out)

        ectx = self.base_ectx(q, applymap)
        pre = f"{q}." if q else ""
        ord_src = f"{pre}{ORD}"
        if self.autogen_bottom:
            ectx.recno = f"{pre}__recno"
            ectx.fieldvalue = self.autogen_field
        if self.autogen_bottom == "while":
            ectx.recno, ectx.rowno, ectx.iterno = "1", f"{pre}__iter", f"{pre}__iter"
        # Ordre des lignes, pour les seules fonctions qui en dependent (Peek,
        # Previous, RowNo, FirstValue, FIRST n...) : l'ORDER BY du script ;
        # sinon le numero de ligne d'un AUTOGENERATE, ou l'ordre de lecture
        # d'un fichier ; sinon un tri sur les colonnes, signale.
        order_items = (
            [self.order_item(o, ectx) for o in split_top(seg.order_by)]
            if seg.order_by
            else []
        )
        if not order_items:
            if self.autogen_bottom == "while":
                order_items = [f"{pre}__iter"]
            elif self.autogen_bottom:
                order_items = [f"{pre}__recno"]
            elif self.order_source:
                order_items = [ord_src]
            elif src_cols and self.needs_order:
                order_items = [f"{pre}{ident(c)}" for c in src_cols]
                self.current_inst.warnings.append(
                    "ORDRE NON GARANTI : Qlik suit l'ordre de chargement, que "
                    "Spark ne garde pas apres un RESIDENT. Tri sur les colonnes "
                    "de la table : ajouter un ORDER BY au script pour un "
                    "resultat identique a Qlik"
                )
        ectx.order_by = ", ".join(order_items) or None
        ectx.order_key = (
            None
            if not order_items or any(i.endswith(" DESC") for i in order_items)
            else (
                order_items[0].removesuffix(" ASC")
                if len(order_items) == 1
                else "array("
                + ", ".join(
                    f"CAST({i.removesuffix(' ASC')} AS STRING)" for i in order_items
                )
                + ")"
            )
        )
        exprs = {(a_ or e).strip('[]"'): e for e, a_ in seg.fields if e != "*"}

        def output_field(name: str) -> str:
            """Expression d'un champ de ce LOAD (pour un Peek sur la table
            en cours)."""
            e = exprs.get(name)
            if e is None:
                if "*" in [x for x, _ in seg.fields] or not exprs:
                    return f"{pre}{ident(name)}"
                raise Untranslatable(f"Peek('{name}') : champ absent du LOAD")
            if re.search(r"\b(Peek|Previous)\s*\(", e, re.I):
                raise Untranslatable(
                    f"Peek('{name}') recursif (cumul) : a traduire par le modele"
                )
            return expr(e, ectx)

        ectx.output_field = output_field
        ectx.exists = self.exists_sql
        self.dedup_field = None
        star = any(e == "*" for e, _ in seg.fields)
        # L'ordre change (ORDER BY, GROUP BY, DISTINCT, dedoublonnage), il faut
        # donc le recalculer : on liste les colonnes au lieu de mettre "*".
        reorder = bool(seg.order_by or seg.group_by or seg.distinct)
        fields = seg.fields
        if star and reorder:
            if src_cols is None:
                raise Untranslatable(
                    "LOAD * avec ORDER BY / GROUP BY / DISTINCT "
                    ": colonnes de la source inconnues"
                )
            fields = []
            for e, a_ in seg.fields:
                fields += (
                    [(f"[{c}]", None) for c in src_cols] if e == "*" else [(e, a_)]
                )
            star = False
        select: list[str] = []
        values: list[str] = []
        out_cols: list[str] | None = []
        for e, alias in fields:
            if e == "*":
                select.append(f"{q}.*" if q else "*")
                if src_cols is None or out_cols is None:
                    out_cols = None
                else:
                    out_cols += src_cols
                continue
            ectx.technical = False
            try:
                sql = display_date(e, expr(e, ectx))
            except Untranslatable as exc:
                sql = self.hole(
                    e, "value", str(exc), ectx, alias or e, src_cols, bool(seg.group_by)
                )
            values.append(sql)
            if ectx.technical and (alias or e):
                self.technical.append(alias or e.strip('[]"'))
            if alias and isinstance(sql, DateSql):
                self.derived_types[alias] = (
                    "timestamp" if isinstance(sql, TsSql) else "date"
                )
            elif alias:
                # Colonne calculee par le script : son type est celui de son
                # expression, jamais devine d'apres son nom (ColDate_F, un
                # indicateur 0/1, n'est pas une date).
                self.derived_types[alias] = (
                    "double" if isinstance(sql, NumSql) else COMPUTED
                )
            if alias is None:
                if not re.fullmatch(r"\[[^\]]+\]|\"[^\"]+\"|[^\W\d][\w.#%@$]*", e):
                    raise Untranslatable(f"expression sans alias : {e[:40]}")
                name = e.strip('[]"')
            else:
                name = alias
            # s.Site AS Site : l'alias ne sert a rien, Spark garde le nom
            same = str(sql) in (ident(name), f"{q}.{ident(name)}" if q else "")
            select.append(str(sql) if same else f"{sql} AS {ident(name)}")
            if out_cols is not None:
                out_cols.append(name)
        # Etoile aux colonnes connues : listees, plus lisible. Sauf si le
        # modele doit completer ce LOAD : son prompt resterait enorme.
        if src_cols and not any("TODO(model)" in str(x) for x in select):
            star_at = [k for k, x in enumerate(select) if x in ("*", f"{q}.*")]
            for k in reversed(star_at):
                select[k : k + 1] = [f"{pre}{ident(c)}" for c in src_cols]
        where_sql = None
        if seg.where:
            ectx.in_where = self.in_where = True
            self.current_where = seg.where
            try:
                where_sql = cond(seg.where, ectx)
            except Untranslatable as exc:
                where_sql = self.hole(
                    seg.where, "condition", str(exc), ectx, None, src_cols
                )
            ectx.in_where = self.in_where = False
        # colonne d'ordre du resultat
        group_sql = [
            g_
            for g_ in (expr(g, ectx) for g in seg.group_by)
            if not re.fullmatch(r"-?\d+(\.\d+)?", g_.strip("() "))
        ]
        # DISTINCT : un SELECT DISTINCT (avec un agregat, le GROUP BY suffit)
        select_distinct = seg.distinct and not (seg.group_by or ectx.aggregate_used)
        if self.order_source and not top:
            # LOAD empile sur un fichier : l'ordre de lecture monte au LOAD du
            # dessus, qui en a besoin
            select.append(ord_src)
        source = src
        if self.dedup_field:
            # WHERE NOT Exists(champ) alors que ce LOAD charge justement ce
            # champ : Qlik garde la 1re ligne de chaque valeur, dans l'ordre de
            # chargement.
            if joins or star:
                raise Untranslatable(
                    "NOT Exists sur la meme table avec ApplyMap ou LOAD * : a traduire"
                )
            alias_ = q or "w"
            key = self.dedup_field if q else f"{alias_}.{self.dedup_field}"
            source = (
                f"(SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY "
                f"{key} ORDER BY {ectx.order_by or 1}) "
                f"AS __rn\n  FROM {src} {alias_} WHERE "
                f"{safe_where(where_sql)}) d "
                f"WHERE __rn = 1)"
            )
            where_sql = None
        sql = (
            ("SELECT DISTINCT " if select_distinct else "SELECT ")
            + ",\n       ".join(select)
            + f"\nFROM {source}"
            + (f" {q}" if q else "")
        )
        for j in joins:
            sql += "\n" + j
        if where_sql:
            sql += f"\nWHERE {safe_where(where_sql)}"
        if group_sql:
            # un champ par ligne, alignes comme ceux du SELECT
            sql += "\nGROUP BY " + ",\n         ".join(group_sql)
        if first:
            order = f"\nORDER BY {ectx.order_by}" if ectx.order_by else ""
            sql += f"{order}\nLIMIT {first}"
        return sql, out_cols

    def base_ectx(
        self, q: str = "", applymap: Callable[..., Any] | None = None
    ) -> ExprCtx:
        """Contexte d'expression qui a acces aux tables (pour Peek et
        NoOfRows)."""
        ectx = ExprCtx(q, applymap, self.ctx.date_format, self.ctx.timestamp_format)
        ectx.decimal_sep, ectx.thousand_sep = (
            self.ctx.decimal_sep,
            self.ctx.thousand_sep,
        )
        ectx.peek_table = self.peek_table_sql
        ectx.noofrows = self.noofrows_sql
        ectx.file_time = self.file_time_sql
        ectx.column_types = {**self.derived_types, **self.ctx.column_types}
        return ectx

    def file_time_sql(self, path: str | None) -> str:
        """FileTime() : date de modification du fichier lu par le LOAD.

        read_input la met dans la vue <entree>__file. FileTime('f') n'est
        traduit que si f est le fichier du LOAD : un autre fichier n'est
        peut-etre declare nulle part dans conf/io.yml.

        Args:
            path: le fichier donne a FileTime, ou None.

        Returns:
            Une sous-requete qui renvoie le TIMESTAMP.
        """
        if self.current_file is None:
            raise Untranslatable("FileTime() hors d'un LOAD ... FROM fichier")

        def stem(p: str) -> str:
            """Nom du fichier, sans dossier, extension ni casse."""
            return re.split(r"[\\/]", p)[-1].rsplit(".", 1)[0].lower()

        if path is not None and stem(path) != stem(self.current_file):
            raise Untranslatable(
                f"FileTime('{path}') : autre fichier que celui du LOAD"
            )
        view = self.ctx.input_view(self.current_file)
        return f"(SELECT file_time FROM {view}{FILE_VIEW_SUFFIX})"

    def table_ref(self, name: str) -> str:
        """CTE ou vue de la table lue par Peek ou NoOfRows."""
        key = getattr(self.current_inst, "table_refs", {}).get(name, name)
        if key in self.cur:
            return self.cur[key]
        view = self.ctx.table_view(key)
        if view is None:
            raise Untranslatable(f"table {name} introuvable")
        return view

    def peek_table_sql(self, field_name: str, row: int, table: str) -> str:
        """Peek('champ', n, 'T') : n-ieme ligne de T (en partant de la fin
        si n est negatif)."""
        src = self.table_ref(table)
        key = (field_name, row, src)
        if key not in self.peek_ctes:
            # une CTE d'une ligne, ecrite une fois, que chaque usage lit
            if row >= 0:
                order, offset = "", row
            else:
                order, offset = " DESC", -row - 1
            # Qlik lit la n-ieme ligne dans l'ordre de chargement, que Spark ne
            # garde pas : tri sur les colonnes de la table (une seule ligne,
            # comme un Min/Max, donne le meme resultat)
            key = getattr(self.current_inst, "table_refs", {}).get(table, table)
            cols = (
                self.cols.get(src) if src in self.cols else self.ctx.table_columns(key)
            )
            sort = (
                "\nORDER BY " + ", ".join(f"{ident(c)}{order}" for c in cols)
                if cols
                else ""
            )
            body = (
                f"SELECT {ident(field_name)}\nFROM {src}{sort}\n"
                f"LIMIT 1{f' OFFSET {offset}' if offset else ''}"
            )
            base = "peek_" + view_name(field_name).lower()
            taken = {c.name for c in self.ctes}
            name, k = base, 1
            while name in taken:
                k += 1
                name = f"{base}_{k}"
            cte = Cte(name, body, f"Peek('{field_name}', {row}, '{table}')", None)
            # apres la table lue si c'est une CTE de la requete, sinon en tete
            if src in taken:
                self.ctes.append(cte)
            else:
                top = sum(1 for c in self.ctes if c.name.startswith(("map_", "peek_")))
                self.ctes.insert(top, cte)
            self.cols[name] = [field_name]
            self.peek_ctes[key] = name
        return f"(SELECT {ident(field_name)} FROM {self.peek_ctes[key]})"

    def noofrows_sql(self, table: str) -> str:
        """NoOfRows('T') : nombre de lignes de T."""
        return f"(SELECT count(*) FROM {self.table_ref(table)})"

    def order_item(self, item: str, ectx: ExprCtx) -> str:
        """Un element d'ORDER BY, avec son sens."""
        m = re.match(r"(.*?)\s+(ASC|DESC)\s*$", item, re.I | re.S)
        e, direction = (m.group(1), " " + m.group(2).upper()) if m else (item, "")
        return expr(e, ectx) + direction

    def exists_sql(
        self, field_name: str, value: str, value_tokens: list[str] | None = None
    ) -> str:
        """Exists(champ, valeur) : la valeur est-elle deja dans ce champ,
        dans les tables chargees avant cette instruction ?"""
        inst = self.current_inst
        keys = getattr(inst, "exists_tables", {}).get(field_name, [])
        # Est-ce que le LOAD en cours produit lui-meme ce champ ? Sinon, la
        # table cible n'est qu'une source de valeurs deja chargees, comme les
        # autres.
        self_loaded = field_name in [
            (a or e).strip('[]"') for e, a in self.current_fields if e != "*"
        ]
        if self_loaded:
            # WHERE Exists(f) alors que la table charge aussi f : une ligne ne
            # passe que si f existe deja, donc les lignes chargees n'apportent
            # aucune valeur nouvelle. Ca revient a une semi-jointure sur les
            # tables precedentes. Avec NOT (ou une autre valeur que f), c'est
            # un dedoublonnage dans l'ordre de chargement, et la il n'y a pas
            # d'equivalent sur.
            where = self.current_where or ""
            negated = re.search(
                r"\bNOT\s+Exists\s*\(\s*[\['\"]?" + re.escape(field_name), where, re.I
            )
            plain_value = value.split(".")[-1] == ident(field_name)
            if value_tokens is not None and not plain_value:
                # Exists(f, expr) quand ce LOAD definit f comme expr ("expr AS
                # f")
                for e_, a_ in self.current_fields:
                    if (a_ or "").strip('[]"') == field_name and [
                        v.lower() for _, v in tokenize_expr(e_)
                    ] == value_tokens:
                        plain_value = True
            if not plain_value or not self.in_where:
                raise Untranslatable(
                    f"Exists({field_name}, ...) sur un champ "
                    "charge par la meme instruction"
                )
            if negated:
                if re.search(r"\bOR\b", where, re.I):
                    raise Untranslatable(f"NOT Exists({field_name}) combine avec OR")
                self.dedup_field = value  # 1re ligne par valeur
            # Une table creee par ce LOAD n'a pas encore de lignes. Pour un
            # CONCATENATE en revanche, celles deja chargees comptent.
            if not {"concatenate", "join"} & inst.constructs:
                keys = [k_ for k_ in keys if k_ != inst.target]
        sources = []
        for key in keys:
            if key in self.cur:
                sources.append(self.cur[key])
            else:
                view = self.ctx.table_view(key)
                if view is None:
                    raise Untranslatable(
                        f"Exists({field_name}) : table {key} non disponible"
                    )
                sources.append(view)
        if not sources:
            return "false"  # champ jamais charge jusqu'ici
        # NOT Exists : en Qlik une valeur NULL n'existe jamais, la ligne
        # passe. En SQL, NOT (NULL IN (...)) vaut NULL et la perdrait, comme
        # une liste qui contient NULL : d'ou les deux gardes.
        text = getattr(inst, "clean_text", "") or ""
        negated = re.search(
            r"\bNOT\s+Exists\s*\(\s*[\['\"]?" + re.escape(field_name), text, re.I
        )
        col = ident(field_name)
        not_null = f" WHERE {col} IS NOT NULL" if negated else ""
        union = " UNION ALL ".join(
            f"SELECT {col} FROM {src}{not_null}" for src in dict.fromkeys(sources)
        )
        constant = re.fullmatch(r"'(?:[^']|'')*'|-?\d+(\.\d+)?", value.strip())
        if negated and not constant:
            # forme niee : v IS NULL OR v NOT IN (...), sans le NOT devant
            return condition(
                f"({value} IS NOT NULL AND {value} IN ({union}))",
                f"({value} IS NULL OR {value} NOT IN ({union}))",
            )
        return condition(f"({value} IN ({union}))", f"({value} NOT IN ({union}))")

    def mapping_cte(self, mname: str) -> str:
        """CTE d'un mapping, ecrite une seule fois et lue par chaque ApplyMap.

        En tete de la requete si le mapping lit un fichier, sinon juste
        avant la table qui l'utilise : elle doit suivre la table qu'elle lit.

        Args:
            mname: le nom du mapping.

        Returns:
            Le nom de la CTE (map_<mapping>).
        """
        if mname in self.mapping_ctes:
            return self.mapping_ctes[mname]
        body, src = self.mapping_sql(mname)
        name = "map_" + view_name(mname).lower()
        inst = self.ctx.mapping_insts(mname)[0]
        cte = Cte(name, body, f"l.{inst.stmt.first_line} : mapping {mname}", None)
        known = {c.name for c in self.ctes}
        reads_cte = any(re.search(rf"\b{re.escape(n)}\b", src) for n in known)
        if reads_cte:
            self.ctes.append(cte)
        else:
            maps = sum(1 for c in self.ctes if c.name.startswith("map_"))
            self.ctes.insert(maps, cte)
        self.cols[name] = ["map_key", "map_value"]
        self.mapping_ctes[mname] = name
        return name

    def mapping_sql(self, mname: str) -> tuple[str, str]:
        """Requete (map_key, map_value) d'une table de mapping, et sa
        source."""
        insts = [i for i in self.ctx.mapping_insts(mname) if i.kind == "load"]
        if len(insts) != 1:
            raise Untranslatable(f"mapping {mname} defini en plusieurs fois")
        segs, sql_text, _ = split_statement(insts[0].clean_text)
        if len(segs) != 1 or sql_text:
            raise Untranslatable(f"mapping {mname} trop complexe")
        seg = segs[0]
        src, cols = self.base_source(insts[0], seg, None)
        exprs = [e for e, _ in seg.fields]
        # meme contexte que le reste : types, DecimalSep, Peek...
        ectx = self.base_ectx()
        if exprs == ["*"]:
            if not cols or len(cols) < 2:
                raise Untranslatable(f"colonnes du mapping {mname} inconnues")
            k, v = ident(cols[0]), ident(cols[1])
        elif len(exprs) >= 2:
            k, v = expr(exprs[0], ectx), expr(exprs[1], ectx)
            if isinstance(v, DateSql):
                self.map_types[mname] = type(v)
            if value_family(k):
                self.map_keys[mname] = value_family(k)
        else:
            raise Untranslatable(f"mapping {mname} sans 2 colonnes")
        where = ""
        if seg.where:
            # une condition, pas une valeur : WHERE (x <> 'a'), et non le
            # CASE WHEN ... THEN -1 ELSE 0 END que Spark refuse en filtre
            where = " WHERE " + safe_where(cond(seg.where, ectx))
        group = ""
        if seg.group_by:
            group = " GROUP BY " + ",\n           ".join(
                expr(g, ectx) for g in seg.group_by
            )
        group_line = f"\n  {group.strip()}" if group else ""
        where_line = f"\n  {where.strip()}" if where else ""
        # Cle en double : Qlik garde la premiere valeur chargee. Lu dans un
        # fichier sans agregat, c'est l'ordre de lecture ; sinon, la plus
        # petite valeur (identique a Qlik quand les cles sont uniques).
        from_file = seg.source is not None and seg.source[0] == "file"
        # source sur plusieurs lignes (INLINE) : decalee sous son FROM
        parts = src.split("\n")
        inner = (
            parts[0] + "".join("\n    " + x for x in parts[1:-1]) + "\n  " + parts[-1]
            if len(parts) > 1
            else src
        )
        if from_file and not (seg.group_by or ectx.aggregate_used):
            return (
                "SELECT map_key, min_by(map_value, __o) AS map_value\n"
                "FROM (\n"
                f"  SELECT {k} AS map_key, {v} AS map_value, {ORD} AS __o\n"
                f"  FROM {inner}{where_line}\n"
                ")\n"
                "GROUP BY map_key"
            ), src
        return (
            "SELECT map_key, min(map_value) AS map_value\n"
            "FROM (\n"
            f"  SELECT {k} AS map_key, {v} AS map_value\n"
            f"  FROM {inner}{where_line}{group_line}\n"
            ")\n"
            "GROUP BY map_key"
        ), src

    def base_source(
        self, inst: Inst, seg: Segment, sql_text: str | None
    ) -> tuple[str, list[str] | None]:
        """Source du segment le plus bas : vue, CTE ou VALUES."""
        if sql_text is not None:
            return self.sql_select(inst, sql_text)
        if seg.source is None:
            raise Untranslatable("LOAD sans source")
        kind, arg = seg.source
        if kind == "file":
            if not inst.sources:
                raise Untranslatable("source de fichier non resolue")
            if len(inst.sources) > 1:
                raise Untranslatable("plusieurs sources dans une instruction")
            return self.ctx.input_view(inst.sources[0]), self.ctx.file_schema(
                inst.sources[0]
            )
        if kind == "resident":
            return self.source_of(inst.resident or arg)
        if kind == "inline":
            header, data = inline_values(arg)
            return f"(\n{values_sql(header, data)}\n)", header
        if kind == "autogen":
            return self.autogenerate(arg, seg)
        raise Untranslatable(f"source {kind}")

    def autogenerate(self, arg: str, seg: Segment) -> tuple[str, list[str] | None]:
        """AUTOGENERATE n donne range(1, n + 1). AUTOGENERATE
        FieldValueCount(f) avec FieldValue(f, RecNo()) donne les valeurs
        distinctes du champ f."""
        if seg.has_while:
            return self.autogenerate_while(arg, seg)
        if re.match(r"EXTENSION\b", arg, re.I):
            raise Untranslatable("EXTENSION")
        fm = re.fullmatch(r"FieldValueCount\s*\(\s*'([^']+)'\s*\)", arg.strip(), re.I)
        if fm:
            field_name = fm.group(1)
            sources = [
                self.cur[t]
                for t in self.cur
                if field_name in (self.cols[self.cur[t]] or [])
            ]
            sources += self.ctx.tables_with_field(field_name)
            if not sources:
                raise Untranslatable(
                    f"FieldValueCount('{field_name}') : aucune "
                    "table connue ne contient ce champ"
                )
            union = "\n  UNION ALL\n  ".join(
                f"SELECT {ident(field_name)} AS __fv FROM {src}"
                for src in dict.fromkeys(sources)
            )
            self.autogen_bottom, self.autogen_field = "fieldvalue", field_name
            # Valeurs distinctes du champ, toutes tables confondues. RecNo()
            # les numerote dans l'ordre trie, alors que Qlik suit l'ordre de
            # chargement.
            return (
                "(\n  SELECT __fv, __recno FROM (\n"
                f"  SELECT __fv, row_number() OVER (ORDER BY __fv) AS "
                f"__recno FROM (\n  SELECT DISTINCT __fv FROM (\n  {union}"
                f"\n  )\n  )\n  )\n)"
            ), []
        calendar = self.calendar_source(arg, seg)
        if calendar:
            return calendar, []
        if re.fullmatch(r"\d+", arg.strip()):
            n = arg.strip()
        else:
            toks = tokenize_expr(arg)
            for k, (kind, val) in enumerate(toks):
                nxt = toks[k + 1] if k + 1 < len(toks) else (None, None)
                if kind in ("word", "field") and nxt != ("op", "("):
                    # sans table source, un nom est forcement une variable Qlik
                    raise Untranslatable(
                        f"AUTOGENERATE {arg[:40]} : variable {val} non resolue"
                    )
            n = f"CAST({expr(arg, self.base_ectx())} AS INT)"
        self.autogen_bottom = "recno"
        if re.fullmatch(r"\d+", n):
            return (f"(SELECT CAST(id AS INT) AS __recno FROM range(1, {n} + 1))"), []
        # Borne calculee (variable LET, sous-requete) : range() veut une
        # constante, sequence() accepte une expression.
        return (f"(SELECT explode(sequence(1, {n})) AS __recno)"), []

    def calendar_source(self, arg: str, seg: Segment) -> str | None:
        """Le calendrier de Qlik : AUTOGENERATE fin - debut + 1, avec
        debut + RecNo() - 1 dans les champs, debut et fin des dates. En Spark,
        c'est la suite des jours, sequence(debut, fin) : chaque champ lit
        directement le jour, __jour, au lieu de debut + RecNo() - 1.

        Args:
            arg: l'argument d'AUTOGENERATE.
            seg: le LOAD, dont les champs sont reecrits si c'est un calendrier.

        Returns:
            La source (une ligne par jour), ou None si ce n'est pas ce motif.
        """
        m = re.fullmatch(r"(.+?)\s*\+\s*1", arg.strip(), re.S)
        if not m:
            return None
        body, depth = m.group(1), 0
        for k, ch in enumerate(body):
            depth += (ch == "(") - (ch == ")")
            if ch != "-" or depth:
                continue
            hi, lo = body[:k].strip(), body[k + 1 :].strip()
            if not hi or not lo:
                continue
            day = re.compile(
                r"\s*".join(map(re.escape, lo.split()))
                + r"\s*\+\s*RecNo\s*\(\s*\)\s*-\s*1(?![\w.])",
                re.I,
            )
            if not any(day.search(e) for e, _ in seg.fields):
                continue
            try:
                first, last = expr(lo, self.base_ectx()), expr(hi, self.base_ectx())
            except Untranslatable:
                return None
            if not all(
                isinstance(x, DateSql) and not isinstance(x, TsSql)
                for x in (first, last)
            ):
                return None
            seg.fields = [(day.sub("__jour", e), a_) for e, a_ in seg.fields]
            self.derived_types["__jour"] = "date"
            self.autogen_bottom = "recno"
            if not any(re.search(r"\bRecNo\s*\(", e, re.I) for e, _ in seg.fields):
                return f"(SELECT explode(sequence({first}, {last})) AS __jour)"
            return (
                f"(SELECT __jour, __n + 1 AS __recno\n"
                f"  FROM (SELECT posexplode(sequence({first}, {last})) AS (__n, __jour)))"
            )
        return None

    # garde-fou sur le nombre d'iterations d'un WHILE (100 000 jours, soit un
    # calendrier de plus de 270 ans)
    WHILE_CAP = 100_000

    def autogenerate_while(
        self, arg: str, seg: Segment
    ) -> tuple[str, list[str] | None]:
        """AUTOGENERATE 1 WHILE <condition sur IterNo()>.

        Une ligne par iteration, jusqu'a la premiere iteration ou la
        condition est fausse. C'est le comportement exact de Qlik : on
        s'arrete meme si la condition redevient vraie plus loin."""
        if arg.strip() != "1":
            raise Untranslatable(
                f"AUTOGENERATE {arg.strip()} WHILE : une seule ligne source attendue"
            )
        toks = tokenize_expr(seg.while_cond or "")
        for k, (kind, val) in enumerate(toks):
            nxt = toks[k + 1] if k + 1 < len(toks) else (None, None)
            if kind in ("word", "field") and nxt != ("op", "("):
                # sans table source, un nom est une variable qu'on n'a pas
                # resolue
                raise Untranslatable(f"WHILE : '{val}' non resolu")
        cap = self.WHILE_CAP
        # range() renvoie des BIGINT, et Spark refuse date + BIGINT
        # contexte qui lit les tables : le calendrier classique compare
        # IterNo() a Peek('MaxDate', 0, 'Bornes')
        outer, inner = self.base_ectx(), self.base_ectx()
        outer.iterno, inner.iterno = "CAST(g.id AS INT)", "CAST(r.id AS INT)"
        c_outer = cond(seg.while_cond or "", outer)
        c_inner = cond(seg.while_cond or "", inner)
        self.autogen_bottom = "while"
        return (
            f"(\n  -- WHILE Qlik : jusqu'a la premiere iteration fausse "
            f"(au plus {cap})\n"
            f"  SELECT CAST(g.id AS INT) AS __iter "
            f"FROM range(1, {cap + 1}) g\n"
            f"  WHERE g.id < COALESCE((SELECT min(r.id) FROM range(1, "
            f"{cap + 1}) r\n                       WHERE NOT {c_inner}), "
            f"{cap + 1})\n"
            f"    AND {c_outer}\n)"
        ), []

    def sql_select(self, inst: Inst, sql_text: str) -> tuple[str, list[str] | None]:
        """SQL SELECT simple (colonnes et alias) sur une source."""
        m = re.fullmatch(
            r"SELECT\s+(.*?)\s+FROM\s+([\w.\[\]\"]+)\s*", sql_text, re.I | re.S
        )
        if not m or not inst.sources:
            raise Untranslatable(
                "SQL SELECT complexe (jointure, WHERE, "
                "sous-requete) : dialecte a reprendre"
            )
        view = self.ctx.input_view(inst.sources[-1])
        cols_sql: list[str] = []
        cols: list[str] = []
        for part in split_top(m.group(1)):
            pm = re.fullmatch(r"([\w\[\]\"]+)(?:\s+AS\s+([\w\[\]\"]+))?", part, re.I)
            if part.strip() == "*":
                return view, self.ctx.file_schema(inst.sources[-1])
            if not pm:
                raise Untranslatable(
                    "SQL SELECT avec expressions : dialecte a reprendre"
                )
            src = pm.group(1).strip('[]"')
            dst = (pm.group(2) or pm.group(1)).strip('[]"')
            cols_sql.append(ident(src) + ("" if src == dst else f" AS {ident(dst)}"))
            cols.append(dst)
        return (f"(SELECT {', '.join(cols_sql)} FROM {view})", cols)

    def load(self, inst: Inst, text: str, line: int) -> None:
        """LOAD, avec ses LOAD empiles, JOIN, KEEP ou CONCATENATE."""
        segs, sql_text, first = split_statement(text)
        # Une fonction d'ordre (Peek, Previous, RowNo...) : sans ORDER BY, on
        # prend l'ordre de lecture du fichier, si le LOAD lit un fichier
        self.needs_order = bool(ORDER_DEPENDENT.search(text))
        self.order_source = (
            self.needs_order
            and bool(segs)
            and segs[-1].source is not None
            and segs[-1].source[0] == "file"
            and len(inst.sources) == 1
        )
        self.current_inst = inst
        self.current_file = inst.sources[0] if len(inst.sources) == 1 else None
        self.current_fields = [f for sg in segs for f in sg.fields]
        self.current_where, self.in_where = None, False
        self.autogen_bottom, self.autogen_field = None, None
        if not segs and sql_text is None:
            raise Untranslatable("LOAD non reconnu")
        if self.self_join(inst, segs, line):
            return
        if not segs:  # "T: SQL SELECT ... ;" sans LOAD
            src, cols = self.sql_select(inst, sql_text or "")
            segs_sql = [(f"SELECT * FROM {src}", cols)]
        else:
            self.autogen_bottom = self.autogen_field = None
            src, cols = self.base_source(inst, segs[-1], sql_text)
            segs_sql = []
            for k, seg in enumerate(reversed(segs)):
                top = k == len(segs) - 1
                # segment du dessus : il lit le resultat de celui du dessous
                if k > 0:
                    self.autogen_bottom = self.autogen_field = None
                    sub = segs_sql[-1]
                    src, cols = "(\n" + _indent(sub[0], 2) + "\n)", sub[1]
                segs_sql.append(
                    self.segment_sql(seg, src, cols, line, first if top else None, top)
                )
                # RecNo/IterNo d'un AUTOGENERATE n'existent que dans le segment
                # le plus bas
                self.autogen_bottom, self.autogen_field = None, None
        sql, columns = segs_sql[-1]
        if "crosstable" in inst.constructs:
            sql, columns = self.crosstable(inst, sql, columns)
        target = inst.target
        if target is None:
            raise Untranslatable("LOAD sans table cible")
        kind = self.describe(inst)
        if {"join", "concatenate"} & inst.constructs:
            self.seed(target)
        if {"join", "keep"} & inst.constructs:
            tmp = self.add(
                f"{target}_joined", sql, f"l.{line} : {kind} (table jointe)", columns
            )
            self.join(inst, target, tmp, columns, line, kind)
        elif "concatenate" in inst.constructs and target in self.cur:
            tmp = self.add(
                f"{target}_added", sql, f"l.{line} : {kind} (lignes ajoutees)", columns
            )
            # LOAD DISTINCT concatene : Qlik dedoublonne toute la table obtenue
            self.concat(target, tmp, columns, line, any(sg.distinct for sg in segs))
        else:
            self.add(target, sql, f"l.{line} : {kind}", columns)

    def self_join(self, inst: Inst, segs: list[Segment], line: int) -> bool:
        """JOIN (T) LOAD cles, nouveaux champs RESIDENT T : T jointe a
        elle-meme pour lui ajouter des champs.

        Une vraie jointure relit deux fois tout ce qui precede T, et chaque
        jointure de ce genre double encore le travail. On lit donc T une
        seule fois, avec une fenetre sur la cle, sans changer le resultat
        de Qlik :
        - GROUP BY sur la cle : sum(x) OVER (PARTITION BY cle) ;
        - DISTINCT et champs calcules sur la cle seule : une colonne de plus ;
        - sinon (champ calcule ligne a ligne), une vraie jointure pour les
          MAX_SELF_JOINS premieres, puis le champ calcule sur la ligne
          elle-meme (identique a Qlik si la cle est unique, signale).
        Une cle vide ne trouve rien, comme dans Qlik.

        Returns:
            True si l'instruction est traduite ici ; sinon la jointure
            classique s'en charge.
        """
        target = inst.target
        how = next(
            (x.split(":")[1] for x in inst.constructs if x.startswith("join:")), ""
        )
        if (
            target is None
            or "keep" in inst.constructs
            or how not in ("left", "inner")
            or len(segs) != 1
            or "crosstable" in inst.constructs
            or self.needs_order
        ):
            return False
        seg = segs[0]
        if (
            seg.source is None
            or seg.source[0] != "resident"
            or seg.has_while
            or seg.order_by
            or any(e == "*" for e, _ in seg.fields)
        ):
            return False
        text = " ".join(e for e, _ in seg.fields) + " " + (seg.where or "")
        if re.search(r"\b(ApplyMap|Exists|Peek|Previous|NoOfRows)\s*\(", text, re.I):
            return False
        self.seed(target)
        if target not in self.cur:
            return False
        left = self.cur[target]
        left_cols = self.cols[left]
        try:
            src, _ = self.source_of(inst.resident or seg.source[1])
        except Untranslatable:
            return False
        seeded = (
            next(c for c in self.ctes if c.name == left).sql == f"SELECT * FROM {src}"
        )
        if left_cols is None or (src != left and not seeded):
            return False
        ectx = self.base_ectx()
        keys: list[str] = []
        added: list[tuple[str, str, str]] = []  # (nom, SQL, expression Qlik)
        try:
            for e, alias in seg.fields:
                name = (alias or e).strip('[]"')
                if name in left_cols:
                    # une cle doit etre le champ lui-meme, pas un calcul
                    if e.strip('[]"') != name or name in keys:
                        return False
                    keys.append(name)
                    continue
                if alias is None or any(name == n for n, _, _ in added):
                    return False
                sql = display_date(e, expr(e, ectx))
                if isinstance(sql, DateSql):
                    kind = "timestamp" if isinstance(sql, TsSql) else "date"
                else:
                    kind = "double" if isinstance(sql, NumSql) else COMPUTED
                self.derived_types[name] = kind
                added.append((name, str(sql), e))
            where_sql = cond(seg.where, ectx) if seg.where else None
        except Untranslatable:
            return False
        if not keys or not added:
            return False
        part = ", ".join(ident(k) for k in keys)
        not_null = " AND ".join(f"{ident(k)} IS NOT NULL" for k in keys)
        names = [n for n, _, _ in added]
        cols = left_cols + names
        what = f"l.{line} : {self.describe(inst)} sur {', '.join(keys)}, sans relire"
        if seg.group_by:
            # GROUP BY sur la cle : un agregat par cle, donc une fenetre
            # simple. Seuls Sum, Min, Max, Avg, Count (sans DISTINCT) existent
            # en fenetre.
            if (
                how != "left"
                or sorted(g.strip('[]"') for g in seg.group_by) != sorted(keys)
                or re.search(r"\bDISTINCT\b", text, re.I)
            ):
                return False
            used = {m.lower() for m in re.findall(r"\b(\w+)\s*\(", text)} & AGGREGATES
            if not used <= {"sum", "min", "max", "avg", "count"}:
                return False
            windowed = []
            for name, sql, _ in added:
                win = _over(sql, part, where_sql)
                if win is None:
                    return False
                guard = not_null
                if where_sql:
                    # aucune ligne retenue pour la cle : Qlik ne trouve rien
                    guard += f" AND count(if({where_sql}, 1, NULL)) OVER (PARTITION BY {part}) > 0"
                windowed.append(f"CASE WHEN {guard} THEN {win} END AS {ident(name)}")
            sql = "SELECT *,\n       " + ",\n       ".join(windowed) + f"\nFROM {left}"
            self.add(target, sql, f"{what} (total par cle)", cols)
            return True
        others = [c for c in left_cols if c not in keys]
        on_keys_only = not any(
            re.search(rf"(?<![\w.]){re.escape(c)}(?!\w)", q)
            for _, _, q in added
            for c in others
        )
        if seg.distinct and on_keys_only and not where_sql:
            # Champs calcules sur la cle seule, une ligne par cle : une
            # colonne de plus
            if how == "left":
                plain = [
                    f"CASE WHEN {not_null} THEN {v} END AS {ident(n)}"
                    for n, v, _ in added
                ]
                sql = "SELECT *,\n       " + ",\n       ".join(plain) + f"\nFROM {left}"
            else:
                plain = [f"{v} AS {ident(n)}" for n, v, _ in added]
                sql = (
                    "SELECT *,\n       "
                    + ",\n       ".join(plain)
                    + f"\nFROM {left}\nWHERE {not_null}"
                )
            self.add(target, sql, f"{what} (champs de la cle)", cols)
            return True
        # Cas general (champ calcule ligne a ligne) : les premieres restent
        # une vraie jointure, juste dans tous les cas. Au-dela, chacune
        # doublerait encore les relectures : le champ est calcule sur la
        # ligne elle-meme, ce qui ne donne le resultat de Qlik que si la cle
        # est unique et non vide (Qlik multiplie les lignes d'une cle en
        # double). Le rapport le signale.
        self.self_joins += 1
        if self.self_joins <= MAX_SELF_JOINS:
            return False
        keyset = ", ".join(keys)
        name = self.ctx.table_name(target)
        inst.warnings.append(
            f"{name} jointe a elle-meme : "
            f"champs calcules sur la ligne, sans jointure, au-dela de "
            f"{MAX_SELF_JOINS} jointures de ce genre (chacune doublerait les "
            f"relectures). Identique a Qlik si la cle {keyset} est unique et "
            f"non vide dans {name}"
        )
        values = [
            f"CASE WHEN {where_sql} THEN {v} END AS {ident(n)}"
            if where_sql and how == "left"
            else f"{v} AS {ident(n)}"
            for n, v, _ in added
        ]
        sql = "SELECT *,\n       " + ",\n       ".join(values) + f"\nFROM {left}"
        if how == "inner":
            sql += f"\nWHERE {not_null}" + (
                f" AND {safe_where(where_sql)}" if where_sql else ""
            )
        self.add(target, sql, f"{what} (champs calcules sur la ligne)", cols)
        return True

    def crosstable(
        self, inst: Inst, sql: str, columns: list[str] | None
    ) -> tuple[str, list[str]]:
        """CROSSTABLE (attribut, donnee, n) : une ligne par colonne apres les
        n premieres, avec son nom et sa valeur, dans l'ordre de Qlik (ligne
        par ligne, puis colonne par colonne).

        Args:
            inst: le LOAD.
            sql: la requete du LOAD, avant le CROSSTABLE.
            columns: ses colonnes.

        Returns:
            La requete depivotee et ses colonnes.
        """
        if inst.crosstable is None:
            raise Untranslatable("CROSSTABLE non reconnu")
        attr, data, n = inst.crosstable
        if columns is None or len(columns) <= n:
            raise Untranslatable("CROSSTABLE : colonnes inconnues")
        keep, pivot = columns[:n], columns[n:]
        stack = ", ".join(
            f"{sql_string(c)}, {ident(c)}, {k}" for k, c in enumerate(pivot, 1)
        )
        select = [ident(c) for c in keep] + [
            f"__attr AS {ident(attr)}",
            f"__data AS {ident(data)}",
        ]
        out = (
            f"SELECT {', '.join(select)}\nFROM (\n{_indent(sql, 2)}\n) x\n"
            f"LATERAL VIEW stack({len(pivot)}, {stack}) st AS __attr, __data, __k"
        )
        return out, keep + [attr, data]

    def describe(self, inst: Inst) -> str:
        """Commentaire de la CTE : JOIN, CONCATENATE, source..."""
        name = self.ctx.table_name(inst.target or "")
        parts = []
        for c in ("join", "keep", "concatenate"):
            for x in inst.constructs:
                if x.startswith(c + ":"):
                    parts.append(f"{x.split(':')[1].upper()} {c.upper()} dans {name}")
        if "concatenate" in inst.constructs and not parts:
            parts.append(f"CONCATENATE dans {name}")
        if not parts:
            parts.append(name)
        if inst.sources:
            parts.append(
                "depuis " + ", ".join(re.split(r"[\\/]", s)[-1] for s in inst.sources)
            )
        if inst.resident:
            parts.append(f"RESIDENT {self.ctx.table_name(inst.resident)}")
        return " ".join(parts)

    def join(
        self,
        inst: Inst,
        target: str,
        right: str,
        right_cols: list[str] | None,
        line: int,
        kind: str,
    ) -> None:
        """JOIN de la table chargee (right) dans target."""
        how = next(
            x.split(":")[1] for x in inst.constructs if x.startswith(("join:", "keep:"))
        )
        if "keep" in inst.constructs:
            self.keep(inst, target, right, right_cols, line, how)
            return
        if target not in self.cur:
            raise Untranslatable(f"JOIN dans {target} absente de la section")
        left = self.cur[target]
        left_cols = self.cols[left]
        if left_cols is None or right_cols is None:
            raise Untranslatable(
                "JOIN : colonnes d'une des tables inconnues, cle implicite incalculable"
            )
        pairs = common_keys(left_cols, right_cols)
        keys = [lk for lk, _ in pairs]
        joined = {rk for _, rk in pairs}
        sql_how = {
            "outer": "FULL OUTER JOIN",
            "left": "LEFT JOIN",
            "right": "RIGHT JOIN",
            "inner": "INNER JOIN",
        }[how]
        added = [f"b.{ident(c)}" for c in right_cols if c not in joined]
        if how in ("left", "inner"):
            # les colonnes de gauche, dans leur ordre, puis les nouvelles,
            # chacune avec l'alias de sa table
            select = [f"a.{ident(c)}" for c in left_cols] + added
        else:
            right_of = dict(pairs)
            select = [
                f"COALESCE(a.{ident(c)}, b.{ident(right_of[c])}) AS {ident(c)}"
                if c in right_of
                else f"a.{ident(c)}"
                for c in left_cols
            ]
            select += added
        cols = left_cols + [c for c in right_cols if c not in joined]
        name = self.ctx.table_name(target)
        if pairs:
            on = " AND ".join(f"a.{ident(lk)} = b.{ident(rk)}" for lk, rk in pairs)
            sql = (
                f"SELECT {', '.join(select)}\nFROM {left} a\n{sql_how} "
                f"{right} b ON {on}"
            )
            comment = f"l.{line} : {kind} sur {', '.join(keys)}"
            case = [f"{lk} / {rk}" for lk, rk in pairs if lk != rk]
            if case:
                inst.warnings.append(
                    f"{kind} : jointure sur {', '.join(case)}, noms de casse "
                    "differente. Qlik ne joint que des noms identiques : si le "
                    "script les ecrit vraiment ainsi, Qlik fait un produit "
                    "cartesien ; sinon corriger le nom dans le schema"
                )
        else:
            sql = f"SELECT {', '.join(select)}\nFROM {left} a\nCROSS JOIN {right} b"
            comment = (
                f"l.{line} : {kind} SANS champ commun : produit "
                "cartesien, comme dans Qlik"
            )
            inst.warnings.append(
                f"{kind} : aucun champ de meme nom des deux cotes, produit "
                f"cartesien (comme dans Qlik). Champs de {name} : "
                f"{', '.join(left_cols)} ; champs joints : {', '.join(right_cols)}"
            )
        self.add(target, sql, comment, cols)

    def keep(
        self,
        inst: Inst,
        target: str,
        right: str,
        right_cols: list[str] | None,
        line: int,
        how: str,
    ) -> None:
        """KEEP : une jointure qui sert de filtre, les deux tables restent."""
        m = re.search(
            r"\bKEEP\s*\(\s*(\[[^\]]+\]|\"[^\"]+\"|[^\s)]+)\s*\)", inst.clean_text, re.I
        )
        if not m:
            raise Untranslatable("KEEP sans table cible explicite")
        other_name = m.group(1).strip('[]"')
        other_key = inst.keep_other or other_name
        other = (
            other_key
            if other_key in self.cur
            else next(
                (t for t in self.cur if self.ctx.table_name(t) == other_name), None
            )
        )
        if other is not None:
            other_src, other_cols = self.cur[other], self.cols[self.cur[other]]
        elif how == "left":
            view = self.ctx.table_view(other_key)
            if view is None:
                raise Untranslatable(f"KEEP ({other_name}) : table introuvable")
            other_src, other_cols = (
                view,
                self.ctx.graph_schema(other_key) or self.ctx.table_columns(other_key),
            )
        else:
            raise Untranslatable(
                f"{how.upper()} KEEP sur une table d'une autre section"
            )
        if other_cols is None or right_cols is None:
            raise Untranslatable("KEEP : colonnes inconnues, cle incalculable")
        pairs = common_keys(right_cols, other_cols)
        keys = [k for k, _ in pairs]
        if not keys:
            raise Untranslatable("KEEP sans champ commun")
        on = " AND ".join(f"x.{ident(k)} = y.{ident(o)}" for k, o in pairs)
        back = " AND ".join(f"x.{ident(o)} = y.{ident(k)}" for k, o in pairs)
        kl = ", ".join(keys)
        # la table chargee par le KEEP est filtree sur l'autre (LEFT, INNER)
        if how in ("left", "inner"):
            self.add(
                target,
                f"SELECT x.* FROM {right} x\nLEFT SEMI JOIN {other_src} y ON {on}",
                f"l.{line} : {how.upper()} KEEP ({other_name}) sur {kl}",
                right_cols,
            )
        else:
            self.add(
                target,
                f"SELECT * FROM {right}",
                f"l.{line} : RIGHT KEEP ({other_name}) : chargee telle quelle",
                right_cols,
            )
        # l'autre table est filtree sur la table chargee (INNER, RIGHT)
        if how in ("inner", "right"):
            assert other is not None  # sinon on a deja abandonne plus haut
            self.add(
                other,
                f"SELECT x.* FROM {other_src} x\nLEFT SEMI JOIN "
                f"{self.cur[target]} y ON {back}",
                f"l.{line} : {how.upper()} KEEP : {other_name} filtree sur {kl}",
                other_cols,
            )

    def concat(
        self,
        target: str,
        added: str,
        added_cols: list[str] | None,
        line: int,
        distinct: bool = False,
    ) -> None:
        """CONCATENATE : lignes de added ajoutees a target. Avec un LOAD
        DISTINCT, Qlik dedoublonne toute la table obtenue, lignes deja chargees
        comprises."""
        base = self.cur[target]
        base_cols = self.cols[base]
        if base_cols is None or added_cols is None:
            raise Untranslatable(
                "CONCATENATE : colonnes inconnues, alignement impossible"
            )
        cols = base_cols + [c for c in added_cols if c not in base_cols]

        def side(have: list[str], part: int) -> str:
            """Colonnes d'un cote de l'UNION, NULL pour celles qui manquent."""
            return ", ".join(
                ident(c) if c in have else f"NULL AS {ident(c)}" for c in cols
            )

        sql = (
            f"SELECT {side(base_cols, 0)} FROM {base}\nUNION ALL\n"
            f"SELECT {side(added_cols, 1)} FROM {added}"
        )
        if distinct:
            sql = f"SELECT DISTINCT *\nFROM (\n{_indent(sql, 2)}\n)"
        self.add(
            target,
            sql,
            f"l.{line} : CONCATENATE dans {self.ctx.table_name(target)}",
            cols,
        )

    def seed(self, table: str) -> None:
        """Version d'une table qui repart de la precedente (lue par une autre
        table, puis modifiee) : on commence par relire celle-ci.

        Args:
            table: la cle de la version.
        """
        base = self.ctx.table_base(table)
        if table in self.cur or not base:
            return
        view = self.ctx.table_view(base)
        if view is None:
            raise Untranslatable(f"version precedente de {table} introuvable")
        self.add(
            table,
            f"SELECT * FROM {view}",
            f"{self.ctx.table_name(table)} telle qu'elle etait avant (lue par "
            "une autre table)",
            self.ctx.table_columns(base) or self.ctx.graph_schema(base),
        )

    def own_keys(self, inst: Inst) -> list[str]:
        """Tables touchees par l'instruction qui sont calculees dans cette
        section (un DROP FIELD peut en toucher d'autres, ailleurs)."""
        mine = self.ctx.section_tables
        return [k for k in inst.keys if not mine or k in mine]

    def drop_field(self, inst: Inst, line: int) -> None:
        """DROP FIELD : nouvelle CTE sans les champs supprimes."""
        for key in self.own_keys(inst):
            self.seed(key)
        if "resolved" in inst.constructs and not self.own_keys(inst):
            # aucune table encore chargee n'a ces champs ici : rien a faire
            self.notes.append(f"-- l.{line} : DROP FIELD sans effet ici")
            return
        targets = (
            [k for k in self.own_keys(inst) if k in self.cur]
            if inst.keys
            else [inst.target]
            if inst.target
            else [
                t
                for t in self.cur
                if set(inst.fields) & set(self.cols[self.cur[t]] or [])
            ]
        )
        if not targets:
            raise Untranslatable("DROP FIELD sur une table inconnue")
        for t in targets:
            known = self.cols.get(self.cur.get(t, ""))
            if known is None:
                raise Untranslatable("DROP FIELD : colonnes inconnues")
            keep = [c for c in known if c not in inst.fields]
            prev = self.cur[t]
            last = next((c for c in self.ctes if c.name == prev), None)
            # La CTE precedente n'est lue par personne d'autre : on lui retire
            # les colonnes, plutot qu'une CTE de plus qui reliste le reste.
            folded = (
                drop_from_select(last.sql, set(known) - set(keep))
                if last is not None
                and not any(
                    re.search(rf"\b{re.escape(prev)}\b", c.sql)
                    for c in self.ctes
                    if c is not last
                )
                and list(self.cur.values()).count(prev) == 1
                else None
            )
            if last is not None and folded is not None:
                last.sql = folded
                last.columns = keep
                # une ligne de commentaire par instruction : le controle
                # verifie que chacune est citee en "-- l.<n>"
                last.comment += f"\n-- l.{line} : DROP FIELD {', '.join(inst.fields)}"
                self.cols[prev] = keep
                continue
            self.add(
                t,
                f"SELECT {', '.join(ident(c) for c in keep)}\nFROM {prev}",
                f"l.{line} : DROP FIELD {', '.join(inst.fields)}",
                keep,
            )

    def rename_field(self, inst: Inst, line: int) -> None:
        """RENAME FIELD : nouvelle CTE ou les champs changent de nom, dans
        chaque table qui les a."""
        names = dict(inst.renames)
        for key in self.own_keys(inst):
            self.seed(key)
        targets = [
            t for t in self.cur if set(names) & set(self.cols[self.cur[t]] or [])
        ]
        if not targets and any(self.cols[self.cur[t]] is None for t in self.cur):
            # le champ est peut-etre dans une table aux colonnes inconnues
            raise Untranslatable("RENAME FIELD : colonnes inconnues")
        for t in targets:
            known = self.cols.get(self.cur.get(t, ""))
            if known is None:
                raise Untranslatable("RENAME FIELD : colonnes inconnues")
            select = [
                f"{ident(c)} AS {ident(names[c])}" if c in names else ident(c)
                for c in known
            ]
            self.add(
                t,
                f"SELECT {', '.join(select)} FROM {self.cur[t]}",
                f"l.{line} : RENAME FIELD "
                + ", ".join(f"{a} TO {b}" for a, b in inst.renames),
                [names.get(c, c) for c in known],
            )

    # -- assemblage
    def render(
        self, header: str, condensed: bool = False
    ) -> tuple[str, list[str] | None]:
        """Renvoie la requete complete.

        Avec condensed=True, c'est la version pour le prompt : les CTE deja
        traduites sont reduites a leurs colonnes. Le modele ne renvoie que
        les CTE TODO, il a juste besoin de savoir ce qu'il peut lire."""
        final = self.cur.get(self.ctx.final_table)
        if final is None:
            raise Untranslatable("table finale non produite")
        cols = self.cols[final]
        out = [header, "WITH"]
        # Version pour le prompt : en entier, seulement ce que le modele doit
        # ecrire ; ce qu'il lit, avec ses colonnes ; tout le reste, juste son
        # nom.
        statement = [c for c in self.ctes if "TODO(model): l." in c.sql]
        todo = statement or [c for c in self.ctes if "TODO(model)" in c.sql]
        todo_text = "\n".join([c.sql for c in todo] + self.todo_code)
        read = {
            c.name
            for c in self.ctes
            if re.search(rf"\b{re.escape(c.name)}\b", todo_text)
        }
        for k, c in enumerate(self.ctes):
            body = _indent(pretty_sql(c.sql), 2)
            if condensed and c not in todo:
                if c.name in read:
                    known = (
                        columns_text(c.columns, todo_text)
                        if c.columns is not None
                        else "unknown (see the Qlik code)"
                    )
                    body = f"  -- already translated; columns: {known}\n  ..."
                else:
                    body = "  -- already translated, not read by your CTEs\n  ..."
            sep = "," if k < len(self.ctes) - 1 else ""
            out.append(f"-- {c.comment}\n{c.name} AS (\n{body}\n){sep}")
        out += self.notes
        last = next(c for c in self.ctes if c.name == final)
        # La derniere CTE produit deja ces colonnes, dans cet ordre : un
        # SELECT * suffit. La liste ne reste que s'il y a un doublon a ecarter
        # ou une partie que le modele ecrit (ses colonnes ne sont pas sures).
        # Avec a.* ou *, les colonnes et leur ordre viennent de l'etoile :
        # la liste garde l'ordre attendu.
        star = re.search(
            r"(?:\bSELECT\s+(?:DISTINCT\s+)?|[\w`]\.|,\s*)\*(?=\s*(?:,|FROM\b|$))",
            last.sql,
            re.I | re.M,
        )
        exact = (
            cols is not None
            and len(set(cols)) == len(cols)
            and "TODO(model)" not in last.sql
            and not star
        )
        if cols:
            cols = list(dict.fromkeys(cols))
        others = [c for c in self.ctes if c is not last]
        if (
            exact
            and self.ctes[-1] is last
            and not any("TODO(model)" in c.sql for c in self.ctes)
            and not any(re.search(rf"\b{re.escape(final)}\b", c.sql) for c in others)
        ):
            # La derniere CTE donne deja les colonnes attendues : elle devient
            # la requete finale, sans "SELECT * FROM" derriere. Plus de WITH
            # s'il ne reste qu'elle.
            done = out[2 : 1 + len(self.ctes)]
            if done:
                done[-1] = done[-1].removesuffix(",")
                head = [header, "WITH", *done, *self.notes, ""]
            else:
                head = [header.rstrip("\n"), *self.notes]
            tail = f"-- {last.comment}\n{pretty_sql(last.sql)}\n"
            return "\n".join(head) + "\n" + tail, cols
        sel = ",\n       ".join(ident(c) for c in cols) if cols and not exact else "*"
        if condensed and cols and len(cols) > FEW_COLUMNS:
            # le SELECT final est ecrit par l'outil, pas par le modele
            sel = f"...  -- {len(cols)} columns, listed by the tool"
        # une ligne vide entre la derniere CTE et la requete finale
        out.append(f"\nSELECT {sel}\nFROM {final}")
        return "\n".join(out) + "\n", cols


# Priorite des operateurs Spark SQL, de la plus faible a la plus forte. Les
# comparaisons et les predicats (IS, IN, LIKE...) n'ont pas d'associativite
# sure : une parenthese entre deux d'entre eux reste.
OR_P, AND_P, NOT_P, CMP_P, ADD_P, MUL_P, NEG_P, ATOM_P = 2, 3, 4, 5, 7, 8, 9, 100
BINARY_P = {
    "=": CMP_P,
    "==": CMP_P,
    "<>": CMP_P,
    "!=": CMP_P,
    "<": CMP_P,
    ">": CMP_P,
    "<=": CMP_P,
    ">=": CMP_P,
    "<=>": CMP_P,
    "+": ADD_P,
    "-": ADD_P,
    "||": ADD_P,
    "*": MUL_P,
    "/": MUL_P,
    "%": MUL_P,
}
PREDICATE_WORDS = {"IS", "IN", "LIKE", "RLIKE", "ILIKE", "BETWEEN"}
# mots qui ouvrent ou ferment une expression entiere, comme une virgule
OPENING_WORDS = {"WHEN", "THEN", "ELSE", "WHERE", "ON", "HAVING", "SELECT", "CASE"}
CLOSING_WORDS = {
    "THEN",
    "WHEN",
    "ELSE",
    "END",
    "AS",
    "FROM",
    "WHERE",
    "GROUP",
    "ORDER",
    "LIMIT",
    "ON",
    "LEFT",
    "RIGHT",
    "INNER",
    "FULL",
    "CROSS",
    "JOIN",
    "UNION",
    "HAVING",
    "ASC",
    "DESC",
    "NULLS",
}
# mots qui sont des valeurs (ou en font partie), pas des operateurs
VALUE_WORDS = {
    "NULL",
    "TRUE",
    "FALSE",
    "DATE",
    "TIMESTAMP",
    "INTERVAL",
    "DAY",
    "DAYS",
    "HOUR",
    "HOURS",
    "MINUTE",
    "MINUTES",
    "SECOND",
    "SECONDS",
    "MONTH",
    "MONTHS",
    "YEAR",
    "YEARS",
    "WEEK",
    "WEEKS",
    "MILLISECOND",
    "MILLISECONDS",
}
# mots qui font d'une parenthese autre chose qu'un groupe : sous-requete,
# liste, fenetre...
NOT_A_GROUP = {
    "SELECT",
    "FROM",
    "AS",
    "WITH",
    "VALUES",
    "OVER",
    "PARTITION",
    "BY",
    "DISTINCT",
    "UNION",
    "JOIN",
    "ALL",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "ORDER",
    "GROUP",
    "LIMIT",
    "ROWS",
    "RANGE",
    "WHERE",
    "ON",
}
SQL_TOKEN = re.compile(
    r"""(?P<ws>\s+)|(?P<comment>--[^\n]*|/\*.*?\*/)
    |(?P<str>'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*")|(?P<bt>`(?:[^`]|``)*`)
    |(?P<num>(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?[DLSYBF]?)
    |(?P<word>[A-Za-z_][A-Za-z0-9_]*)|(?P<op><=>|<=|>=|<>|!=|==|\|\||->|::|.)""",
    re.S | re.X,
)


def _sql_tokens(sql: str) -> list[tuple[str, str, int]]:
    """Jetons d'un texte SQL : (sorte, texte, position), sans les blancs."""
    return [
        (m.lastgroup or "op", m.group(), m.start())
        for m in SQL_TOKEN.finditer(sql)
        if m.lastgroup != "ws"
    ]


def _is_value_end(tok: tuple[str, str, int] | None) -> bool:
    """Le jeton termine-t-il une valeur ? Sinon un - qui suit est unaire."""
    if tok is None:
        return False
    kind, text, _ = tok
    if kind in ("str", "bt", "num"):
        return True
    if kind == "word":
        up = text.upper()
        return (
            up in VALUE_WORDS
            or up == "END"
            or (
                up not in OPENING_WORDS
                and up not in PREDICATE_WORDS
                and up not in ("AND", "OR", "NOT")
            )
        )
    return text in (")", "]")


def _inner_priority(toks: list[tuple[str, str, int]]) -> int | None:
    """Priorite la plus faible au niveau 0 d'un groupe, ou None si ce n'est
    pas une expression a regrouper (liste, sous-requete, trou du modele)."""
    best, depth, k, between = ATOM_P, 0, 0, False
    if not toks:
        return None
    while k < len(toks):
        kind, text, _ = toks[k]
        up = text.upper() if kind == "word" else text
        if text in ("{", "}", ";") or (kind == "comment" and depth == 0):
            return None  # un trou du modele garde ses parentheses
        if text in ("(", "["):
            depth += 1
        elif text in (")", "]"):
            depth -= 1
        elif depth == 0:
            if kind == "op" and text == ",":
                return None
            if kind == "word":
                if up == "CASE":
                    # CASE ... END : une seule valeur
                    level = 1
                    while level and k + 1 < len(toks):
                        k += 1
                        w = toks[k][1].upper() if toks[k][0] == "word" else ""
                        level += (w == "CASE") - (w == "END")
                    k += 1
                    continue
                if up in NOT_A_GROUP:
                    return None
                if up == "OR":
                    best = min(best, OR_P)
                elif up == "AND":
                    if between:
                        between = False
                    else:
                        best = min(best, AND_P)
                elif up == "NOT":
                    nxt = toks[k + 1][1].upper() if k + 1 < len(toks) else ""
                    prev = toks[k - 1][1].upper() if k else ""
                    best = min(
                        best, CMP_P if nxt in PREDICATE_WORDS or prev == "IS" else NOT_P
                    )
                elif up in PREDICATE_WORDS:
                    between = between or up == "BETWEEN"
                    best = min(best, CMP_P)
            elif kind == "op" and text in BINARY_P:
                if text in ("-", "+") and not _is_value_end(toks[k - 1] if k else None):
                    best = min(best, NEG_P)
                else:
                    best = min(best, BINARY_P[text])
            elif kind == "op" and text not in (".",):
                return None  # operateur inconnu : on ne touche a rien
        k += 1
    return best


def _left_need(prev: tuple[str, str, int] | None, before: tuple | None) -> int | None:
    """Priorite qu'il faut au groupe pour perdre ses parentheses, vu ce qui
    le precede ; None si la parenthese ouvre un appel ou une liste."""
    if prev is None:
        return 0
    kind, text, _ = prev
    if text in ("(", ","):
        return 0
    if kind == "word":
        up = text.upper()
        if up in OPENING_WORDS:
            return 0
        if up == "OR":
            return OR_P
        if up == "AND":
            return AND_P
        if up == "NOT" or up in PREDICATE_WORDS - {"IN"}:
            # NOT (a = b) reste lisible comme ca
            return CMP_P
        return None  # f(...), IN (...), EXISTS (...)...
    if kind == "op" and text in BINARY_P:
        if text in ("-", "+") and not _is_value_end(before):
            return NEG_P
        return BINARY_P[text]
    return None


def _right_need(nxt: tuple[str, str, int] | None) -> int | None:
    """Comme _left_need, vu ce qui suit le groupe."""
    if nxt is None:
        return 0
    kind, text, _ = nxt
    if text in (")", ","):
        return 0
    if kind == "word":
        up = text.upper()
        if up in CLOSING_WORDS:
            return 0
        if up == "OR":
            return OR_P
        if up == "AND":
            return AND_P
        if up in PREDICATE_WORDS or up == "NOT":
            return CMP_P
        return None
    if kind == "op" and text in BINARY_P:
        return BINARY_P[text]
    return None


def tidy_parens(sql: str) -> str:
    """Enleve les parentheses que la priorite des operateurs rend inutiles :
    a + b * 2, a > 0 AND b > 0, WHERE x > 0, CASE WHEN a = 1 THEN... Le sens
    ne change jamais : une parenthese ne part que si l'ordre d'evaluation
    reste le meme, et un trou laisse au modele garde les siennes.

    Args:
        sql: le texte SQL.

    Returns:
        Le meme SQL, avec moins de parentheses.
    """
    while True:
        toks = _sql_tokens(sql)
        stack, pairs = [], []
        for k, (_, text, _) in enumerate(toks):
            if text == "(":
                stack.append(k)
            elif text == ")" and stack:
                pairs.append((len(stack), stack.pop(), k))
        removed = False
        for _, i, j in sorted(pairs, key=lambda p: (-p[0], p[1])):
            inner = _inner_priority(toks[i + 1 : j])
            prev = toks[i - 1] if i else None
            left = _left_need(prev, toks[i - 2] if i > 1 else None)
            right = _right_need(toks[j + 1] if j + 1 < len(toks) else None)
            if inner is None or left is None or right is None:
                continue
            # a AND b au milieu de OR : les parentheses aident a lire
            mixed = inner == AND_P and OR_P in (left, right)
            if (
                not mixed
                and inner > left
                and (inner > right if right == CMP_P else inner >= right)
            ):
                a, b = toks[i][2], toks[j][2]
                body = sql[a + 1 : b]
                glue_a = (
                    " " if a and (sql[a - 1].isalnum() or sql[a - 1] in "_`'") else ""
                )
                tail = sql[b + 1 : b + 2]
                glue_b = " " if tail and (tail.isalnum() or tail in "_`'") else ""
                sql = sql[:a] + glue_a + body + glue_b + sql[b + 1 :]
                removed = True
                break
        if not removed:
            return sql


def _case_spans(sql: str) -> list[tuple[int, int, list[int]]]:
    """CASE ... END les plus exterieurs : (debut, fin, positions des WHEN et
    du ELSE de ce CASE)."""
    spans: list[tuple[int, int, list[int]]] = []
    clauses: list[int] = []
    level, start, depth, base_depth = 0, 0, 0, 0
    for kind, text, pos in _sql_tokens(sql):
        up = text.upper() if kind == "word" else ""
        if text == "(":
            depth += 1
        elif text == ")":
            depth -= 1
        if up == "CASE":
            if level == 0:
                start, base_depth, clauses = pos, depth, []
            level += 1
        elif up == "END" and level:
            level -= 1
            if level == 0:
                spans.append((start, pos + 3, clauses))
        elif up in ("WHEN", "ELSE") and level == 1 and depth == base_depth:
            clauses.append(pos)
    return spans


def _format_cases(sql: str) -> str:
    """Un CASE par ligne de WHEN : CASE, puis chaque WHEN et le ELSE sur sa
    ligne, puis END, aligne sur CASE. Deux CASE relies par un operateur
    (CASE ... END + CASE ...) vont l'un sous l'autre."""
    op = re.compile(r" *(\+|-|\*|/|\|\||AND|OR) *", re.I)
    while True:
        # une paire a la fois, positions recalculees apres chaque coupure ;
        # une paire coupee ne correspond plus (saut de ligne entre les deux)
        spans = _case_spans(sql)
        pairs = [
            (s1, e1, s2)
            for (s1, e1, _), (s2, _, _) in zip(spans, spans[1:])
            if s2 >= e1 and op.fullmatch(sql[e1:s2])
        ]
        if not pairs:
            break
        s1, e1, s2 = pairs[0]
        line_start = sql.rfind("\n", 0, s1) + 1
        before = sql[line_start:s1]
        # CASE deja place apres son operateur (+ CASE) : le suivant s'aligne
        # sur l'operateur, pas sur le CASE
        if re.fullmatch(r" *(\+|-|\*|/|\|\||AND|OR) ", before, re.I):
            base = " " * (len(before) - len(before.lstrip()))
        else:
            base = " " * len(before)
        sql = sql[:e1] + "\n" + base + sql[e1:s2].strip() + " " + sql[s2:]
    for start, end, clauses in reversed(_case_spans(sql)):
        if not clauses:
            continue
        line_start = sql.rfind("\n", 0, start) + 1
        base = " " * (start - line_start)
        head = sql[start : clauses[0]].strip()  # CASE (ou CASE x pour Pick)
        bounds = clauses + [end - 3]
        # retours a la ligne seulement : un texte 'a  b' garde ses espaces
        parts = [
            re.sub(r"\s*\n\s*", " ", sql[a:b]).strip()
            for a, b in zip(bounds, bounds[1:])
        ]
        body = "".join(f"\n{base}  {part}" for part in parts)
        sql = sql[:start] + head + body + f"\n{base}END" + sql[end:]
    return sql


SUBQUERY_BREAKS = ("FROM", "WHERE", "GROUP", "ORDER", "LEFT", "INNER", "UNION")


def _first_cut(line: str) -> tuple[int, str] | None:
    """Premier endroit ou couper une ligne trop longue : le FROM, le WHERE...
    d'une sous-requete assez longue (alignes sous son SELECT), ou un AND d'un
    WHERE. None s'il n'y en a pas."""
    toks = _sql_tokens(line)
    stripped = line.lstrip()
    margin = len(line) - len(stripped)
    first_word = stripped.split(" ", 1)[0].upper()
    # un WHERE, ou sa suite deja coupee (AND ..., OR ...)
    where = first_word in ("WHERE", "AND", "OR")
    and_indent = " " * (margin + 2 if first_word == "WHERE" else margin)
    selects: dict[int, int] = {}  # profondeur -> indice du jeton SELECT
    opens: list[int] = []
    depth = level_case = 0
    for k, (kind, text, pos) in enumerate(toks):
        up = text.upper() if kind == "word" else ""
        if text == "(":
            depth += 1
            opens.append(pos)
        elif text == ")":
            selects.pop(depth, None)
            depth -= 1
            if opens:
                opens.pop()
        elif up == "CASE":
            level_case += 1
        elif up == "END":
            level_case -= 1
        elif up == "SELECT":
            selects[depth] = k
        elif up in SUBQUERY_BREAKS and depth in selects:
            first = toks[selects[depth]]
            # sous-requete courte, une seule colonne : on la laisse sur une ligne
            close = _matching_paren(line, opens[-1]) if opens and depth else len(line)
            listed = line[first[2] : pos]
            if "," in listed or close - first[2] > 40:
                return pos, " " * first[2]
        elif (
            where
            and up in ("AND", "OR")
            and depth == 0
            and not level_case
            and pos > margin
        ):
            return pos, and_indent
    return None


def _matching_paren(text: str, open_pos: int) -> int:
    """Position de la parenthese qui ferme celle de open_pos."""
    depth = 0
    for _kind, tok, pos in _sql_tokens(text[open_pos:]):
        if tok == "(":
            depth += 1
        elif tok == ")":
            depth -= 1
            if depth == 0:
                return open_pos + pos
    return len(text)


def _break_long_lines(sql: str, width: int = 88) -> str:
    """Coupe les lignes trop longues, une coupe a la fois (les colonnes sont
    recalculees apres chaque coupe) : FROM, WHERE, GROUP BY... d'une
    sous-requete alignes sous son SELECT, et un WHERE a chaque AND."""
    lines = sql.split("\n")
    k = 0
    while k < len(lines):
        line = lines[k]
        # une ligne qui commence par AND vient d'un WHERE deja coupe : on le
        # coupe a chacun de ses AND, meme court
        cont = line.lstrip().split(" ", 1)[0].upper() in ("AND", "OR")
        cut = _first_cut(line) if len(line) > width or cont else None
        if cut is None:
            k += 1
            continue
        pos, indent = cut
        lines[k : k + 1] = [line[:pos].rstrip(), indent + line[pos:]]
    return "\n".join(lines)


def _one_column_per_line(sql: str) -> str:
    """Un SELECT ecrit sur une ligne (SELECT a, b FROM t) : une colonne par
    ligne, alignees, et le FROM sur sa propre ligne."""
    out = []
    for line in sql.split("\n"):
        m = re.match(r"( *)(SELECT (?:DISTINCT )?)(.+)$", line)
        if not m or line.rstrip().endswith(","):
            out.append(line)
            continue
        indent, head, rest = m.groups()
        parts = _select_list(head + rest)
        # sans FROM sur la ligne, toute la suite est la liste des colonnes
        items = [x.strip() for x in (split_top(rest) if parts is None else parts[1])]
        tail = "" if parts is None else parts[2]
        if len(items) < 2 or any(not x for x in items):
            out.append(line)
            continue
        pad = "\n" + indent + " " * len(head)
        text = indent + head + ("," + pad).join(items)
        if tail:
            text += "\n" + indent + tail
        out.append(text)
    return "\n".join(out)


def pretty_sql(sql: str) -> str:
    """Mise en page lisible d'une requete : parentheses inutiles enlevees,
    une colonne par ligne, CASE sur plusieurs lignes, lignes trop longues
    coupees."""
    return _break_long_lines(_format_cases(_one_column_per_line(tidy_parens(sql))))


def _indent(text: str, n: int) -> str:
    """Decale chaque ligne non vide de n espaces."""
    return "\n".join(
        " " * n + line if line.strip() else line for line in text.splitlines()
    )


def translate_section(
    insts: list[Inst], texts: list[str], ctx: SectionContext, header: str
) -> tuple[
    str,
    list[str],
    list[str] | None,
    list[str],
    str,
    list[dict[str, Any]],
    dict[str, str],
]:
    """Renvoie (sql, todos, colonnes finales, colonnes techniques, version
    courte pour le prompt, expressions laissees au modele)."""
    tr = SectionTranslator(ctx)
    for inst, text in zip(insts, texts):
        tr.translate(inst, text)
    try:
        sql, cols = tr.render(header)
        short = tr.render(header, condensed=True)[0]
    except Untranslatable as exc:
        tr.todos.append(str(exc))
        sql, cols = header + f"-- TODO(model): {exc}\n", None
        short = sql
    return (
        sql,
        tr.todos,
        cols,
        list(dict.fromkeys(tr.technical)),
        short,
        tr.holes,
        tr.derived_types,
    )
