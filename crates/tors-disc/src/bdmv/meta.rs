use std::collections::{HashMap, HashSet};

use quick_xml::events::Event;
use quick_xml::Reader;

use crate::fs::DiscFs;

/// Safety cap for individual `BDMV/META/DL/bdmt_*.xml` metadata files.
pub const MAX_BDMT_FILE_SIZE: u64 = 256 * 1024;

/// Parsed Blu-ray disc metadata from `BDMV/META/DL/bdmt_*.xml`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BdmvMeta {
    /// Map of lowercase ISO-639-2 language code (e.g. `"rus"`, `"eng"`) to cleaned disc title.
    pub titles_by_lang: HashMap<String, String>,
    /// All ISO-639-2 language codes advertised by `bdmt_<lang>.xml` filenames on disc
    /// (populated from `list_dir` even when files are not downloaded).
    pub available_langs: Vec<String>,
}

impl BdmvMeta {
    /// Reads `BDMV/META/DL/bdmt_*.xml` from `fs` with minimal network I/O.
    ///
    /// Returns `Default::default()` immediately when `BDMV/META/DL` does not exist.
    /// When more than 3 localized metadata files exist, only `bdmt_rus.xml` and
    /// `bdmt_eng.xml` are fetched (falling back to the first file if neither exists).
    pub async fn read_from_fs(fs: &dyn DiscFs) -> Self {
        let Ok(names) = fs.list_dir("BDMV/META/DL").await else {
            return Self::default();
        };

        let mut candidates: Vec<(String, String)> = Vec::new();
        for name in names {
            if let Some(lang) = parse_bdmt_lang(&name) {
                candidates.push((lang, name));
            }
        }
        if candidates.is_empty() {
            return Self::default();
        }
        candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        let mut seen = HashSet::new();
        let mut available_langs = Vec::with_capacity(candidates.len());
        let mut unique_files: Vec<(String, String)> = Vec::with_capacity(candidates.len());
        for (lang, name) in candidates {
            if seen.insert(lang.clone()) {
                available_langs.push(lang.clone());
                unique_files.push((lang, name));
            }
        }

        let to_read: Vec<(String, String)> = if unique_files.len() <= 3 {
            unique_files
        } else {
            let mut picked: Vec<(String, String)> = unique_files
                .iter()
                .filter(|(l, _)| l == "rus" || l == "eng")
                .cloned()
                .collect();
            if picked.is_empty() {
                picked.push(unique_files[0].clone());
            }
            picked
        };

        let mut titles_by_lang = HashMap::new();
        for (lang, name) in to_read {
            let rel = format!("BDMV/META/DL/{name}");
            let Ok(bytes) = fs.read_file(&rel, MAX_BDMT_FILE_SIZE).await else {
                continue;
            };
            if let Some(title) = parse_bdmt_xml(&bytes) {
                titles_by_lang.insert(lang, title);
            }
        }

        Self {
            titles_by_lang,
            available_langs,
        }
    }
}

/// Extracts the 3-letter lowercase language code from `bdmt_<lang>.xml`.
fn parse_bdmt_lang(filename: &str) -> Option<String> {
    let base = filename.rsplit('/').next().unwrap_or(filename);
    let lower = base.to_ascii_lowercase();
    let stem = lower.strip_prefix("bdmt_")?.strip_suffix(".xml")?;
    if stem.len() == 3 && stem.bytes().all(|b| b.is_ascii_alphabetic()) {
        Some(stem.to_string())
    } else {
        None
    }
}

/// Parses the disc title (`<di:title><di:name>...</di:name></di:title>`) from a
/// Blu-ray `bdmt_*.xml` file, handling UTF-8, UTF-16 BOM, XML namespaces, entities,
/// placeholder rejection, and ALL-CAPS normalization.
pub fn parse_bdmt_xml(data: &[u8]) -> Option<String> {
    if data.is_empty() {
        return None;
    }

    let decoded = decode_xml_bytes(data);
    let mut reader = Reader::from_str(&decoded);
    reader.config_mut().trim_text(false);

    let mut title_depth: usize = 0;
    let mut in_name = false;
    let mut name_buf = String::new();
    let mut found_raw: Option<String> = None;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let local = e.local_name();
                let name = local.into_inner();
                if name.eq_ignore_ascii_case("title") {
                    title_depth += 1;
                } else if title_depth > 0 && name.eq_ignore_ascii_case("name") {
                    in_name = true;
                    name_buf.clear();
                }
            }
            Ok(Event::Text(t)) => {
                if in_name {
                    name_buf.push_str(&t.xml10_content());
                }
            }
            Ok(Event::CData(c)) => {
                if in_name {
                    name_buf.push_str(&c);
                }
            }
            Ok(Event::GeneralRef(r)) => {
                if in_name {
                    if let Some(resolved) = resolve_xml_ref(&r) {
                        name_buf.push_str(&resolved);
                    }
                }
            }
            Ok(Event::End(e)) => {
                let local = e.local_name();
                let name = local.into_inner();
                if in_name && name.eq_ignore_ascii_case("name") {
                    in_name = false;
                    let candidate = name_buf.trim();
                    if !candidate.is_empty() {
                        found_raw = Some(candidate.to_string());
                        break;
                    }
                } else if name.eq_ignore_ascii_case("title") {
                    title_depth = title_depth.saturating_sub(1);
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return None,
            _ => {}
        }
    }

    let raw = found_raw?;
    clean_bdmt_title(&raw)
}

fn decode_xml_bytes(data: &[u8]) -> String {
    if let Some((enc, bom_len)) = encoding_rs::Encoding::for_bom(data) {
        let (cow, _, _) = enc.decode(&data[bom_len..]);
        return cow.into_owned();
    }
    String::from_utf8_lossy(data).into_owned()
}

fn resolve_xml_ref(name: &str) -> Option<String> {
    match name {
        "amp" => Some("&".to_string()),
        "lt" => Some("<".to_string()),
        "gt" => Some(">".to_string()),
        "quot" => Some("\"".to_string()),
        "apos" => Some("'".to_string()),
        s if s.starts_with("#x") || s.starts_with("#X") => u32::from_str_radix(&s[2..], 16)
            .ok()
            .and_then(char::from_u32)
            .map(|c| c.to_string()),
        s if s.starts_with('#') => s[1..]
            .parse::<u32>()
            .ok()
            .and_then(char::from_u32)
            .map(|c| c.to_string()),
        _ => None,
    }
}

fn clean_bdmt_title(raw: &str) -> Option<String> {
    // Strip trademark/registered symbols, normalize backtick apostrophes, and collapse whitespace.
    let mut s = raw
        .replace(['\u{2122}', '\u{00AE}', '\u{00A9}'], "")
        .replace('`', "'")
        .replace(['\r', '\n', '\t'], " ");
    s = collapse_spaces(&s);

    // Strip common Blu-ray / 4K UHD edition suffixes (ASCII hyphen, en-dash, em-dash).
    let lower_suffixes = [
        " - 4k ultra hd blu-ray",
        " \u{2013} 4k ultra hd blu-ray",
        " \u{2014} 4k ultra hd blu-ray",
        " - 4k ultra hd",
        " \u{2013} 4k ultra hd",
        " \u{2014} 4k ultra hd",
        " - ultra hd blu-ray",
        " \u{2013} ultra hd blu-ray",
        " \u{2014} ultra hd blu-ray",
        " - ultra hd",
        " \u{2013} ultra hd",
        " \u{2014} ultra hd",
        " - uhd blu-ray",
        " \u{2013} uhd blu-ray",
        " \u{2014} uhd blu-ray",
        " - blu-ray disc",
        " \u{2013} blu-ray disc",
        " \u{2014} blu-ray disc",
        " - blu-ray",
        " \u{2013} blu-ray",
        " \u{2014} blu-ray",
        " - bluray",
        " \u{2013} bluray",
        " \u{2014} bluray",
        " - 4k uhd",
        " \u{2013} 4k uhd",
        " \u{2014} 4k uhd",
        " [blu-ray]",
        " [bluray]",
        " (blu-ray)",
        " (bluray)",
        " (4k ultra hd)",
        " [4k ultra hd]",
        " 4k ultra hd",
        " blu-ray disc",
        " blu-ray",
    ];
    loop {
        let lower = s.to_lowercase();
        let mut stripped = false;
        for suf in lower_suffixes {
            if lower.ends_with(suf) && s.len() > suf.len() {
                let cut = s.len() - suf.len();
                if s.is_char_boundary(cut) {
                    s = s[..cut].trim().to_string();
                    stripped = true;
                    break;
                }
            }
        }
        if !stripped {
            break;
        }
    }

    s = s
        .trim_matches(|c: char| c.is_whitespace() || matches!(c, '-' | '\u{2013}' | '\u{2014}' | '_' | '|'))
        .to_string();
    s = collapse_spaces(&s);
    if s.is_empty() {
        return None;
    }

    // Reject underscore-only internal disc volume codes like "AC_S1_P1_D1" or "MFXT_9007_1".
    if !s.contains(' ') && s.contains('_') {
        let parts: Vec<&str> = s.split('_').filter(|p| !p.is_empty()).collect();
        let short_or_code = parts.len() >= 2
            && parts.iter().all(|p| {
                p.len() <= 4 || p.bytes().all(|b| b.is_ascii_digit())
            });
        if short_or_code {
            return None;
        }
    }

    // Drop placeholder / boilerplate disc names.
    let upper = s.to_uppercase();
    let placeholders = [
        "BDMV",
        "DISC",
        "DISK",
        "VOLUME",
        "UNTITLED",
        "DEFAULT",
        "MY_DISC",
        "MY DISC",
        "DVD_VIDEO",
        "DVD VIDEO",
        "BLU-RAY",
        "BLURAY",
        "BLU-RAY DISC",
        "MAIN MOVIE",
        "MOVIE",
        "FEATURE",
        "NO TITLE",
        "NONE",
        "N/A",
    ];
    if placeholders.contains(&upper.as_str()) {
        return None;
    }
    if s.chars().all(|c| c.is_ascii_digit() || c.is_whitespace() || c == '-' || c == '_') {
        return None;
    }

    if is_all_caps_title(&s) {
        s = to_smart_title_case(&s);
    }

    Some(s)
}

fn collapse_spaces(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) fn is_all_caps_title(s: &str) -> bool {
    let char_count = s.chars().count();
    let word_count = s.split_whitespace().count();
    if char_count < 6 {
        return false;
    }
    if word_count < 2 && char_count < 8 {
        return false;
    }
    let mut has_cased_alpha = 0usize;
    for ch in s.chars() {
        // Never Title-Case CJK/Japanese/Korean mixed titles (e.g. "星のカービィ HDリマスター版").
        if is_cjk_or_kana(ch) {
            return false;
        }
        if ch.is_alphabetic() {
            if ch.is_lowercase() {
                return false;
            }
            if ch.is_uppercase() {
                has_cased_alpha += 1;
            }
        }
    }
    has_cased_alpha >= 4
}

fn is_cjk_or_kana(ch: char) -> bool {
    matches!(
        ch as u32,
        0x3040..=0x30FF // Hiragana + Katakana
            | 0x3400..=0x4DBF // CJK Extension A
            | 0x4E00..=0x9FFF // CJK Unified Ideographs
            | 0xAC00..=0xD7AF // Hangul
            | 0xFF66..=0xFF9F // Halfwidth Katakana
    )
}

pub(crate) fn to_smart_title_case(s: &str) -> String {
    const KEEP_UPPER: &[&str] = &[
        "II", "III", "IV", "VI", "VII", "VIII", "IX", "XI", "XII", "USA", "U.S.", "U.S.A.", "UK",
        "U.K.", "FBI", "CIA", "UN", "TV", "HD", "3D", "4K", "UHD", "DC", "ID", "NY", "LA", "DJ",
        "AI", "SFX", "SWAT", "NASA",
    ];
    const MINOR_WORDS: &[&str] = &[
        "a", "an", "the", "of", "in", "on", "at", "to", "for", "and", "or", "by", "vs", "vs.",
    ];

    let words: Vec<&str> = s.split_whitespace().collect();
    let total = words.len();
    words
        .into_iter()
        .enumerate()
        .map(|(idx, w)| {
            let trimmed =
                w.trim_matches(|c: char| matches!(c, '(' | ')' | '[' | ']' | ':' | ',' | '!' | ';'));
            let upper = trimmed.to_uppercase();
            if KEEP_UPPER.contains(&upper.as_str()) {
                return w.to_string();
            }
            let lower = w.to_lowercase();
            if idx > 0 && idx + 1 < total && MINOR_WORDS.contains(&lower.as_str()) {
                return lower;
            }
            // Capitalize first alphabetic character and after word-splitting punctuation
            // (handles "STEINS;GATE" -> "Steins;Gate", "(THE" -> "(The", "SPIDER-MAN" -> "Spider-Man").
            let mut out = String::with_capacity(w.len());
            let mut cap_next = true;
            for ch in w.chars() {
                if cap_next && ch.is_alphabetic() {
                    for uc in ch.to_uppercase() {
                        out.push(uc);
                    }
                    cap_next = false;
                } else if matches!(ch, '-' | ';' | ':' | '/') {
                    out.push(ch);
                    cap_next = true;
                } else {
                    for lc in ch.to_lowercase() {
                        out.push(lc);
                    }
                }
            }
            out
        })
        .collect::<Vec<_>>()
        .join(" ")
}
