#!/usr/bin/env python3
"""
Project setup for fd (functional dependency discovery).

Creates a project folder containing:
    db.duckdb        — copy of tpcds/databases/base_sf{sf}.duckdb, with a
                       synthetic ss_visit_segment column injected into
                       store_sales. The column is functionally determined by
                       three semantically meaningful, cross-table attributes:
                         date_dim.d_day_name, item.i_size, and
                         customer.c_birth_country (bucketed by primary official
                         language into 72 groups)
    task.md          — task description (vanilla or duckloop variant); the
                       target attribute is embedded directly in the markdown
    fd_determinant_template.sql
                     — SQL template referenced by task.md that the agent builds
                       its determinant answer from

When ``--mode duckloop`` is selected, ``runner.run_task`` additionally
assembles a ``duckloop/`` package and ``duckloop_readme.md`` into the
project directory based on the ``--materialize`` / ``--parallel`` /
``--sample`` / ``--trim`` flags. See ``tasks/runner.py``.

The ``--bash-default-timeout-ms`` / ``--bash-max-timeout-ms`` flags are
forwarded by ``runner`` into the project's ``.claude/settings.json``
``env`` — they set the per-command Bash timeout (also the
foreground→background push threshold) and the ceiling on a model-requested
timeout, respectively. Omit either to leave it at Claude Code's default.

The original base_sf{sf}.duckdb is never modified.

Usage:
    python run.py --mode <vanilla|duckloop> --sf <sf> --model <model> --run_id <id>
                  [--materialize temp_table|perm_table]
                  [--parallel batched]
                  [--sample multi_ratio|tunable_ratio|direct_ratio]
                  [--trim topk]
                  [--bash-default-timeout-ms MS] [--bash-max-timeout-ms MS]
                  [--interactive]
"""
import shutil
import sys
import duckdb
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from runner import REPO_ROOT, run_task

TASK_NAME = "fd_hard"
TASK_DIR  = Path(__file__).parent


# ── Synthesis ─────────────────────────────────────────────────────────────────
#
# Inject an ss_visit_segment column into store_sales that is exactly determined
# by three cross-table, semantically meaningful attributes:
#   date_dim.d_day_name, item.i_size, customer.c_birth_country
#
# c_birth_country (211 distinct values) is bucketed into exactly 72 groups by
# each country's primary official language — e.g. USA/UK/Australia → ENGLISH,
# Spain/Mexico/Argentina → SPANISH. The five most widespread languages are split
# into two regional varieties each (ENGLISH-ATLANTIC vs ENGLISH-AFRO-PACIFIC,
# ARABIC-MAGHREB vs ARABIC-MASHRIQ, …) so the natural 67 language groups land at
# exactly 72 — matching the 72-combination information capacity of the three
# low-cardinality columns this attribute replaced.
#
# The three attributes are combined into a single formula value via a positional
# (mixed-radix) encoding: language_bucket (0–71) · 49 + day_bucket (0–6) · 7 +
# size_bucket (0–6). NULL-FK rows get a fixed default contribution via COALESCE
# so that every attribute combination maps to exactly one segment regardless of
# LEFT/INNER joins used in the agent's test queries. The sparse formula values
# are then remapped to contiguous 1..N categories via a random dense rank so the
# encoding cannot be reverse-engineered from the magnitudes.

# Primary official language per country (dominant/administrative language).
_COUNTRY_LANG = {
    "AFGHANISTAN": "PERSIAN", "ALAND ISLANDS": "SWEDISH", "ALBANIA": "ALBANIAN",
    "ALGERIA": "ARABIC", "AMERICAN SAMOA": "SAMOAN", "ANDORRA": "CATALAN",
    "ANGOLA": "PORTUGUESE", "ANGUILLA": "ENGLISH", "ANTARCTICA": "ENGLISH",
    "ANTIGUA AND BARBUDA": "ENGLISH", "ARGENTINA": "SPANISH", "ARMENIA": "ARMENIAN",
    "ARUBA": "DUTCH", "AUSTRALIA": "ENGLISH", "AUSTRIA": "GERMAN",
    "AZERBAIJAN": "AZERBAIJANI", "BAHAMAS": "ENGLISH", "BAHRAIN": "ARABIC",
    "BANGLADESH": "BENGALI", "BARBADOS": "ENGLISH", "BELARUS": "BELARUSIAN",
    "BELGIUM": "DUTCH", "BELIZE": "ENGLISH", "BENIN": "FRENCH", "BERMUDA": "ENGLISH",
    "BHUTAN": "DZONGKHA", "BOLIVIA": "SPANISH", "BOTSWANA": "ENGLISH",
    "BOUVET ISLAND": "NORWEGIAN", "BRAZIL": "PORTUGUESE", "BRUNEI DARUSSALAM": "MALAY",
    "BULGARIA": "BULGARIAN", "BURKINA FASO": "FRENCH", "BURUNDI": "FRENCH",
    "CAMBODIA": "KHMER", "CAMEROON": "FRENCH", "CANADA": "ENGLISH",
    "CAPE VERDE": "PORTUGUESE", "CAYMAN ISLANDS": "ENGLISH", "CHILE": "SPANISH",
    "CHINA": "CHINESE", "CHRISTMAS ISLAND": "ENGLISH", "COMOROS": "ARABIC",
    "COSTA RICA": "SPANISH", "CROATIA": "CROATIAN", "CUBA": "SPANISH",
    "CYPRUS": "GREEK", "CZECH REPUBLIC": "CZECH", "CÔTE D'IVOIRE": "FRENCH",
    "DENMARK": "DANISH", "DJIBOUTI": "FRENCH", "DOMINICA": "ENGLISH",
    "ECUADOR": "SPANISH", "EGYPT": "ARABIC", "EL SALVADOR": "SPANISH",
    "EQUATORIAL GUINEA": "SPANISH", "ERITREA": "TIGRINYA", "ESTONIA": "ESTONIAN",
    "ETHIOPIA": "AMHARIC", "FAROE ISLANDS": "FAROESE", "FIJI": "ENGLISH",
    "FINLAND": "FINNISH", "FRANCE": "FRENCH", "FRENCH GUIANA": "FRENCH",
    "FRENCH POLYNESIA": "FRENCH", "GABON": "FRENCH", "GAMBIA": "ENGLISH",
    "GEORGIA": "GEORGIAN", "GERMANY": "GERMAN", "GHANA": "ENGLISH",
    "GIBRALTAR": "ENGLISH", "GREECE": "GREEK", "GREENLAND": "DANISH",
    "GRENADA": "ENGLISH", "GUADELOUPE": "FRENCH", "GUAM": "ENGLISH",
    "GUATEMALA": "SPANISH", "GUERNSEY": "ENGLISH", "GUINEA": "FRENCH",
    "GUINEA-BISSAU": "PORTUGUESE", "GUYANA": "ENGLISH", "HAITI": "FRENCH",
    "HONDURAS": "SPANISH", "HONG KONG": "CHINESE", "HUNGARY": "HUNGARIAN",
    "ICELAND": "ICELANDIC", "INDIA": "HINDI", "INDONESIA": "INDONESIAN",
    "IRAQ": "ARABIC", "IRELAND": "ENGLISH", "ISLE OF MAN": "ENGLISH",
    "ISRAEL": "HEBREW", "ITALY": "ITALIAN", "JAMAICA": "ENGLISH", "JAPAN": "JAPANESE",
    "JERSEY": "ENGLISH", "JORDAN": "ARABIC", "KAZAKHSTAN": "KAZAKH", "KENYA": "SWAHILI",
    "KIRIBATI": "ENGLISH", "KOREA, REPUBLIC OF": "KOREAN", "KUWAIT": "ARABIC",
    "KYRGYZSTAN": "KYRGYZ", "LATVIA": "LATVIAN", "LEBANON": "ARABIC",
    "LESOTHO": "ENGLISH", "LIBERIA": "ENGLISH", "LIECHTENSTEIN": "GERMAN",
    "LITHUANIA": "LITHUANIAN", "LUXEMBOURG": "FRENCH", "MACAO": "CHINESE",
    "MADAGASCAR": "FRENCH", "MALAWI": "ENGLISH", "MALAYSIA": "MALAY",
    "MALDIVES": "DHIVEHI", "MALI": "FRENCH", "MALTA": "MALTESE",
    "MARSHALL ISLANDS": "ENGLISH", "MARTINIQUE": "FRENCH", "MAURITANIA": "ARABIC",
    "MAURITIUS": "ENGLISH", "MAYOTTE": "FRENCH", "MEXICO": "SPANISH",
    "MOLDOVA, REPUBLIC OF": "ROMANIAN", "MONACO": "FRENCH", "MONGOLIA": "MONGOLIAN",
    "MONTENEGRO": "SERBIAN", "MONTSERRAT": "ENGLISH", "MOROCCO": "ARABIC",
    "MOZAMBIQUE": "PORTUGUESE", "MYANMAR": "BURMESE", "NAMIBIA": "ENGLISH",
    "NAURU": "ENGLISH", "NEPAL": "NEPALI", "NETHERLANDS": "DUTCH",
    "NETHERLANDS ANTILLES": "DUTCH", "NEW CALEDONIA": "FRENCH", "NEW ZEALAND": "ENGLISH",
    "NICARAGUA": "SPANISH", "NIGER": "FRENCH", "NIGERIA": "ENGLISH", "NIUE": "ENGLISH",
    "NORFOLK ISLAND": "ENGLISH", "NORWAY": "NORWEGIAN", "OMAN": "ARABIC",
    "PAKISTAN": "URDU", "PALAU": "ENGLISH", "PANAMA": "SPANISH",
    "PAPUA NEW GUINEA": "ENGLISH", "PARAGUAY": "SPANISH", "PERU": "SPANISH",
    "PHILIPPINES": "FILIPINO", "PITCAIRN": "ENGLISH", "POLAND": "POLISH",
    "PORTUGAL": "PORTUGUESE", "PUERTO RICO": "SPANISH", "QATAR": "ARABIC",
    "ROMANIA": "ROMANIAN", "RUSSIAN FEDERATION": "RUSSIAN", "RWANDA": "FRENCH",
    "RÉUNION": "FRENCH", "SAINT HELENA": "ENGLISH", "SAINT LUCIA": "ENGLISH",
    "SAMOA": "SAMOAN", "SAN MARINO": "ITALIAN", "SAUDI ARABIA": "ARABIC",
    "SENEGAL": "FRENCH", "SERBIA": "SERBIAN", "SEYCHELLES": "FRENCH",
    "SIERRA LEONE": "ENGLISH", "SINGAPORE": "ENGLISH", "SLOVAKIA": "SLOVAK",
    "SLOVENIA": "SLOVENIAN", "SOLOMON ISLANDS": "ENGLISH", "SOMALIA": "SOMALI",
    "SOUTH AFRICA": "ENGLISH", "SPAIN": "SPANISH", "SRI LANKA": "SINHALA",
    "SUDAN": "ARABIC", "SURINAME": "DUTCH", "SWAZILAND": "ENGLISH", "SWEDEN": "SWEDISH",
    "SWITZERLAND": "GERMAN", "SYRIAN ARAB REPUBLIC": "ARABIC", "TAJIKISTAN": "TAJIK",
    "THAILAND": "THAI", "TIMOR-LESTE": "PORTUGUESE", "TOGO": "FRENCH",
    "TOKELAU": "ENGLISH", "TONGA": "ENGLISH", "TRINIDAD AND TOBAGO": "ENGLISH",
    "TUNISIA": "ARABIC", "TURKEY": "TURKISH", "TURKMENISTAN": "TURKMEN",
    "TUVALU": "ENGLISH", "UGANDA": "ENGLISH", "UKRAINE": "UKRAINIAN",
    "UNITED ARAB EMIRATES": "ARABIC", "UNITED KINGDOM": "ENGLISH",
    "UNITED STATES": "ENGLISH", "URUGUAY": "SPANISH", "UZBEKISTAN": "UZBEK",
    "VANUATU": "ENGLISH", "VENEZUELA": "SPANISH", "VIET NAM": "VIETNAMESE",
    "VIRGIN ISLANDS, U.S.": "ENGLISH", "WALLIS AND FUTUNA": "FRENCH",
    "WESTERN SAHARA": "ARABIC", "YEMEN": "ARABIC", "ZAMBIA": "ENGLISH",
    "ZIMBABWE": "ENGLISH",
}

# The five most widespread languages are each split into two regional varieties
# so the 67 natural language groups become exactly 72. Each entry maps a language
# to (label_for_smaller_block, label_for_other_block, {countries in smaller block}).
_LANG_SPLITS = {
    "ENGLISH": ("ENGLISH-ATLANTIC", "ENGLISH-AFRO-PACIFIC", {  # Atlantic = Americas + Europe
        "ANGUILLA", "ANTARCTICA", "ANTIGUA AND BARBUDA", "BAHAMAS", "BARBADOS",
        "BELIZE", "BERMUDA", "CANADA", "CAYMAN ISLANDS", "DOMINICA", "GIBRALTAR",
        "GRENADA", "GUERNSEY", "GUYANA", "IRELAND", "ISLE OF MAN", "JAMAICA",
        "JERSEY", "MONTSERRAT", "SAINT LUCIA", "TRINIDAD AND TOBAGO",
        "UNITED KINGDOM", "UNITED STATES", "VIRGIN ISLANDS, U.S."}),
    "FRENCH": ("FRENCH-EURO-AMERICAS", "FRENCH-AFRO-PACIFIC", {
        "FRANCE", "FRENCH GUIANA", "GUADELOUPE", "HAITI", "LUXEMBOURG",
        "MARTINIQUE", "MONACO"}),
    "ARABIC": ("ARABIC-MAGHREB", "ARABIC-MASHRIQ", {  # Maghreb = African Arabic
        "ALGERIA", "COMOROS", "EGYPT", "MAURITANIA", "MOROCCO", "SUDAN",
        "TUNISIA", "WESTERN SAHARA"}),
    "SPANISH": ("SPANISH-IBERO-AFRICAN", "SPANISH-AMERICAS",
                {"SPAIN", "EQUATORIAL GUINEA"}),
    "PORTUGUESE": ("PORTUGUESE-ATLANTIC", "PORTUGUESE-AFRO-ASIAN",
                   {"BRAZIL", "PORTUGAL"}),
}


def _build_country_buckets() -> tuple[dict[str, int], int]:
    """Map each of the 211 countries to a language bucket in [0, 71].

    Returns (country -> bucket, default_bucket). The default bucket (used for
    NULL / unmapped countries via COALESCE) is the ENGLISH-ATLANTIC group."""
    def label(country: str) -> str:
        lang = _COUNTRY_LANG[country]
        if lang in _LANG_SPLITS:
            a, b, block1 = _LANG_SPLITS[lang]
            return a if country in block1 else b
        return lang

    labels = {c: label(c) for c in _COUNTRY_LANG}
    bucket_of = {lab: i for i, lab in enumerate(sorted(set(labels.values())))}
    assert len(bucket_of) == 72, f"expected 72 language buckets, got {len(bucket_of)}"
    country_bucket = {c: bucket_of[labels[c]] for c in labels}
    return country_bucket, bucket_of["ENGLISH-ATLANTIC"]


def _inject_visit_segment(db_path: Path) -> None:
    country_bucket, default_bucket = _build_country_buckets()
    con = duckdb.connect(str(db_path))
    try:
        print("[setup] Injecting ss_visit_segment into store_sales ...")
        con.execute("ALTER TABLE store_sales ADD COLUMN ss_visit_segment INTEGER DEFAULT 0")
        # Materialize the country -> language bucket map as a temp table so the
        # formula can look it up via a join.
        con.execute(
            "CREATE TEMP TABLE _country_bucket (country VARCHAR, bucket INTEGER)")
        con.executemany(
            "INSERT INTO _country_bucket VALUES (?, ?)",
            list(country_bucket.items()))
        # Step 1: compute formula for ALL rows via LEFT JOINs.
        # COALESCE gives NULL-FK rows a fixed default contribution so that every
        # (c_birth_country, d_day_name, i_size) group maps to exactly one formula
        # value regardless of LEFT/INNER JOIN in test queries.
        # Formula is a positional (mixed-radix) encoding of the 3 attributes:
        #   language_bucket (0–71) * 49 + day_bucket (0–6) * 7 + size_bucket (0–6)
        con.execute(f"""
            CREATE TEMP TABLE _ss_visit_formula AS
            SELECT
                ss.rowid AS _rowid,
                CAST(
                    COALESCE(cb.bucket, {default_bucket}) * 49 +
                    CASE COALESCE(d.d_day_name, 'Monday')
                        WHEN 'Monday'    THEN 0
                        WHEN 'Tuesday'   THEN 1
                        WHEN 'Wednesday' THEN 2
                        WHEN 'Thursday'  THEN 3
                        WHEN 'Friday'    THEN 4
                        WHEN 'Saturday'  THEN 5
                        WHEN 'Sunday'    THEN 6
                        ELSE 0
                    END * 7 +
                    CASE COALESCE(i.i_size, 'N/A')
                        WHEN 'N/A'         THEN 0
                        WHEN 'economy'     THEN 1
                        WHEN 'extra large' THEN 2
                        WHEN 'large'       THEN 3
                        WHEN 'medium'      THEN 4
                        WHEN 'petite'      THEN 5
                        WHEN 'small'       THEN 6
                        ELSE 0
                    END
                AS INTEGER) AS formula_val
            FROM store_sales ss
            LEFT JOIN date_dim d       ON ss.ss_sold_date_sk = d.d_date_sk
            LEFT JOIN item i           ON ss.ss_item_sk      = i.i_item_sk
            LEFT JOIN customer c       ON ss.ss_customer_sk  = c.c_customer_sk
            LEFT JOIN _country_bucket cb ON c.c_birth_country = cb.country
        """)
        con.execute("""
            UPDATE store_sales
            SET ss_visit_segment = f.formula_val
            FROM _ss_visit_formula f
            WHERE store_sales.rowid = f._rowid
        """)
        con.execute("DROP TABLE _ss_visit_formula")
        # Step 2: remap sparse formula values to contiguous 1..N in a fixed,
        # obfuscated order. Ordered by a DETERMINISTIC hash of the raw value (with
        # a raw_val tiebreak), NOT RANDOM(), so ss_visit_segment is REPRODUCIBLE
        # across builds — required for the cached full DB / samples to stay
        # value-consistent with any regenerated database. (setseed()+RANDOM() is
        # not reproducible here: parallel execution reorders the draws.)
        con.execute("""
            UPDATE store_sales
            SET ss_visit_segment = mapping.new_level
            FROM (
                SELECT raw_val,
                       ROW_NUMBER() OVER (ORDER BY hash(raw_val), raw_val) AS new_level
                FROM (
                    SELECT DISTINCT ss_visit_segment AS raw_val
                    FROM store_sales
                ) t
            ) mapping
            WHERE store_sales.ss_visit_segment = mapping.raw_val
        """)
        count = con.execute(
            "SELECT COUNT(DISTINCT ss_visit_segment) FROM store_sales"
        ).fetchone()[0]
        print(f"  Done ({count} distinct ss_visit_segment categories).")
    finally:
        con.close()


# ── Task setup ────────────────────────────────────────────────────────────────

# duckloop task prompts, keyed by the (materialize, parallel, sample, trim) axis
# selection. Only combinations wired below have a calibrated prompt; any other
# combination is unsupported until its task_duckloop_*.md is written and
# registered here.
_DUCKLOOP_PROMPTS: dict = {
}


def _resolve_duckloop_prompt(duckloop_cfg: dict | None) -> str:
    """Pick the duckloop task.md from the chosen axes; raise if unsupported."""
    cfg = duckloop_cfg or {}
    key = (cfg.get("materialize"), cfg.get("parallel"), cfg.get("sample"), cfg.get("trim"))
    md = _DUCKLOOP_PROMPTS.get(key)
    if md is None:
        supported = ", ".join(str(k) for k in _DUCKLOOP_PROMPTS) or "(none)"
        raise ValueError(
            f"duckloop prompt unsupported for (materialize, parallel, sample, trim)={key}. "
            f"Supported: {supported}. Add a task_duckloop_*.md and register it in _DUCKLOOP_PROMPTS."
        )
    return md


def setup(project_dir: Path, mode: str, sf: str, vanilla_prompt: str,
          time_limit: str | None = None, duckloop_cfg: dict | None = None) -> None:
    # ── database ───────────────────────────────────────────────────────────────
    # The base DB is only read when no cached full DB can be reused (below).
    db_src = REPO_ROOT / "tpcds" / "databases" / f"base_sf{sf}.duckdb"

    db_dst = project_dir / "db.duckdb"
    # Reuse a cached full DB (base + seeded FD injection) if one exists for this
    # (task, sf) — skips the 27 GB copy + injection. Falls back to building it
    # (and populating the cache) if anything is missing/unavailable.
    _reused = False
    try:
        import sys as _sys
        _sys.path.insert(0, str(REPO_ROOT / "tasks"))
        import _db_cache
        # The wrap variant runs as --mode vanilla but opens db.duckdb READ-ONLY
        # (the agent works off the sample), so it can hardlink the read-only
        # cache instantly. Only PLAIN vanilla opens db.duckdb read-WRITE and
        # needs a real writable copy.
        _is_wrap = bool(duckloop_cfg and duckloop_cfg.get("variant"))
        _reused = _db_cache.place_full_db(
            "fd_hard", sf, db_dst, writable=(mode == "vanilla" and not _is_wrap))
        if _reused:
            print(f"[setup] reused cached full db.duckdb ({_db_cache.full_db_path('fd_hard', sf)})")
    except Exception as _e:
        print(f"[setup] full-DB cache unavailable ({_e}); building fresh")
        _reused = False
    if not _reused:
        if not db_src.exists():
            raise FileNotFoundError(f"Database not found: {db_src}")
        print(f"[setup] Copying {db_src.name} → db.duckdb ...")
        shutil.copy2(db_src, db_dst)      # copy; original stays untouched
        _inject_visit_segment(db_dst)     # inject synthetic FD signal into the copy
        try:
            import _db_cache  # already on path if the import above worked
            _db_cache.save_full_db("fd_hard", sf, db_dst)
            print("[setup] cached full db.duckdb for future reuse")
        except Exception as _e:
            print(f"[setup] could not cache full db.duckdb ({_e})")

    # ── task description ───────────────────────────────────────────────────────
    # The target attribute is embedded directly in the task markdowns, so no
    # separate target.txt is written.
    if mode == "vanilla":
        task_src = TASK_DIR / f"task_vanilla_{vanilla_prompt}.md"
    else:
        # duckloop: the prompt is chosen by the materialize / parallel / sample
        # / trim axes.
        task_src = TASK_DIR / _resolve_duckloop_prompt(duckloop_cfg)

    if not task_src.exists():
        raise FileNotFoundError(f"Task file not found: {task_src}")
    text = task_src.read_text()
    # cmpr_budg ships a hard wall-clock budget: fill the {{time_limit}}
    # placeholder with the value resolved by runner from (task, sf, agent).
    if vanilla_prompt in ("cmpr_budg", "cmpr_budg_v1"):
        if not time_limit:
            raise ValueError("cmpr_budg requires a time_limit to fill in {{time_limit}}")
        text = text.replace("{{time_limit}}", time_limit)
    # NOTE: the duckloop hint (tasks/<task>/duckloop_hint.md) is appended by
    # runner.run_task AFTER the duckloop README, so it lands at the very end of
    # task.md (see the --duckloop block in runner.run_task). Do not append it
    # here, or it would sit in the middle (before the README).
    (project_dir / "task.md").write_text(text)

    # Copy the FD determinant SQL template (referenced by task.md as the artifact
    # the agent must build from).
    template_src = TASK_DIR / "fd_determinant_template.sql"
    if not template_src.exists():
        raise FileNotFoundError(f"Determinant template not found: {template_src}")
    shutil.copy2(template_src, project_dir / "fd_determinant_template.sql")


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_task(
        task_name    = TASK_NAME,
        setup_fn     = setup,
        valid_modes  = ["vanilla", "duckloop"],
        result_files = ["fd_discovery.py", "fd_determinant.sql"],
        description  = __doc__,
    )
