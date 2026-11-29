"""
Entity Extraction for iPhone Model (iPhone 3 -> 17 Pro Max) and iOS Version (iOS 15 -> 28 Beta)
including Crosspost Text Recovery and Normalization.
"""
import json
import re
import unicodedata
from typing import Tuple
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

from config.pipeline_config import DomainTaxonomyConfig
from nlp.issue_classification.issue_classifier import classify_feature_and_issue

OTHER_MODEL = "Other / Unspecified"
OTHER_IOS = "iOS Unspecified"

_VALID_MODEL_NUMBERS = {4, 5, 6, 7, 8, 11, 12, 13, 14, 15, 16, 17}
_MODEL_SUFFIX = {"promax": " Pro Max", "pro": " Pro", "plus": " Plus", "mini": " Mini", "air": " Air", None: ""}
_CANON_MODEL_RE = re.compile(r"iphone(\d{1,2}|xr|xs|x|se)(promax|pro|plus|mini|air)?")
_CANON_IOS_RE = re.compile(r"ios(\d{1,2})((?:\.\d+)*)(beta)?")
_VALID_IOS_MAJOR = {15, 16, 17, 18, 26, 27}


def _fold_label(text: str) -> str:
    normalized = unicodedata.normalize("NFKD", text)
    stripped = "".join(ch for ch in normalized if not unicodedata.combining(ch))
    return re.sub(r"\s+", "", stripped.lower())


def canonical_model_label(raw: str | None) -> str:
    """Normalize spacing/casing variants and drop non-existent iPhone generations."""
    if not raw or raw == OTHER_MODEL:
        return OTHER_MODEL
    match = _CANON_MODEL_RE.fullmatch(_fold_label(raw))
    if not match:
        return OTHER_MODEL
    ident, suffix = match.group(1), match.group(2)
    if ident.isdigit():
        num = int(ident)
        if num not in _VALID_MODEL_NUMBERS:
            return OTHER_MODEL
        base = f"iPhone {num}"
    else:
        base = f"iPhone {ident.upper()}"
    return base + _MODEL_SUFFIX[suffix]


def canonical_ios_label(raw: str | None) -> str:
    """Normalize iOS version spacing/casing and drop out-of-range major versions."""
    if not raw or raw == OTHER_IOS:
        return OTHER_IOS
    match = _CANON_IOS_RE.fullmatch(_fold_label(raw))
    if not match:
        return OTHER_IOS
    major = int(match.group(1))
    if major not in _VALID_IOS_MAJOR:
        return OTHER_IOS
    minor = match.group(2) or ""
    beta = " Beta" if match.group(3) else ""
    return f"iOS {major}{minor}{beta}"


def extract_and_enrich_record(
    title: str,
    selftext: str,
    crosspost_json: str,
    taxonomy_cfg: DomainTaxonomyConfig
) -> Tuple[str, str, str, str, str, bool]:
    """
    Toan tu hop nhat ngu nghia Tang Silver:
    1. Khoi phuc van ban tu crosspost_parent_list neu selftext rong/bi go.
    2. Lam sach HTML entities, URL, Markdown.
    3. Trich xuat iPhone Model & iOS Version bang Regex the he dong.
    4. Anh xa Feature Category & Issue Taxonomy.
    """
    model_pattern = re.compile(taxonomy_cfg.iphone_model_regex)
    ios_pattern = re.compile(taxonomy_cfg.ios_version_regex)
    invalid_markers = {"[deleted]", "[removed]", ""}

    t_str = (title or "").strip()
    s_str = (selftext or "").strip()
    recovered_crosspost = False

    if s_str.lower() in invalid_markers and crosspost_json:
        try:
            cp_list = json.loads(crosspost_json) if isinstance(crosspost_json, str) else crosspost_json
            if isinstance(cp_list, list) and len(cp_list) > 0:
                parent_text = (cp_list[0].get("selftext") or "").strip()
                if parent_text.lower() not in invalid_markers:
                    s_str = parent_text
                    recovered_crosspost = True
        except Exception:
            pass

    is_body_valid = s_str.lower() not in invalid_markers
    raw_combined = f"{t_str}. {s_str}" if is_body_valid else t_str

    clean_txt = re.sub(r"https?://\S+|www\.\S+", " ", raw_combined)
    clean_txt = re.sub(r"(&amp;|&lt;|&gt;|~~|\*\*|__)", " ", clean_txt)
    clean_txt = re.sub(r"\s+", " ", clean_txt).strip()

    iphone_model = OTHER_MODEL
    for model_match in model_pattern.finditer(clean_txt):
        candidate = canonical_model_label(model_match.group(1))
        if candidate != OTHER_MODEL:
            iphone_model = candidate
            break

    ios_version = OTHER_IOS
    for ios_match in ios_pattern.finditer(clean_txt):
        candidate = canonical_ios_label(ios_match.group(1))
        if candidate != OTHER_IOS:
            ios_version = candidate
            break

    detected_feature, detected_issue = classify_feature_and_issue(clean_txt, taxonomy_cfg)

    return (clean_txt, iphone_model, ios_version, detected_feature, detected_issue, recovered_crosspost)


def create_text_recovery_and_taxonomy_udf(taxonomy_cfg: DomainTaxonomyConfig):
    """Dong goi ham extract_and_enrich_record thanh PySpark UDF."""
    def _udf_wrapper(title: str, selftext: str, crosspost_json: str):
        res = extract_and_enrich_record(title, selftext, crosspost_json, taxonomy_cfg)
        return (res[0], res[1], res[2], res[3], res[4], str(res[5]))

    return_schema = StructType([
        StructField("clean_text", StringType(), True),
        StructField("iphone_model", StringType(), True),
        StructField("ios_version", StringType(), True),
        StructField("feature_category", StringType(), True),
        StructField("issue_category", StringType(), True),
        StructField("crosspost_recovered", StringType(), True)
    ])
    return F.udf(_udf_wrapper, return_schema)
