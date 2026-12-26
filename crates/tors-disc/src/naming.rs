use std::collections::{HashMap, HashSet};

use crate::bdmv::meta::{is_all_caps_title, to_smart_title_case};
use crate::types::{format_duration, normalize_path};

/// UI language for human-readable virtual disc labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LabelLang {
    Ru,
    En,
}

/// Detected semantic role of a virtual playlist/title entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PlaylistRole {
    MainFeature,
    ExtendedCut,
    TheatricalCut,
    AlternateCut,
    Episode(usize),
    Bonus,
    ScreenPass,
}

/// Returns `true` if `s` contains any Cyrillic character.
pub fn contains_cyrillic(s: &str) -> bool {
    s.chars().any(|c| ('\u{0400}'..='\u{04FF}').contains(&c))
}

/// Strips filesystem-forbidden characters and normalizes whitespace for a virtual filename part.
pub fn sanitize_filename_part(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            ':' => out.push_str(" - "),
            '/' | '\\' | '|' => out.push(' '),
            '*' | '?' | '"' | '<' | '>' => {}
            '\r' | '\n' | '\t' => out.push(' '),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    let collapsed = out.split_whitespace().collect::<Vec<_>>().join(" ");
    // Collapse accidental double separators like "- -"
    let mut cleaned = collapsed.replace("- -", "-");
    while cleaned.contains("  ") {
        cleaned = cleaned.replace("  ", " ");
    }
    cleaned
        .trim_matches(|c: char| c.is_whitespace() || matches!(c, '-' | '_' | '.'))
        .trim()
        .to_string()
}

/// Returns `true` if a path segment looks like a generic multi-disc folder name
/// (`Disc 1`, `Disk 2`, `BD1`, `DVD 2`, `CD1`, `Part 1`, `Volume 1`, `D1`, `S01D01`).
fn is_generic_disc_segment(seg: &str) -> bool {
    let cleaned = seg
        .trim()
        .to_ascii_lowercase()
        .replace(['.', '_', '-'], " ");
    let compact: String = cleaned.chars().filter(|c| !c.is_whitespace()).collect();
    if compact.is_empty() {
        return true;
    }
    for prefix in [
        "disc", "disk", "dvd", "cd", "bd", "part", "pt", "vol", "volume", "d",
    ] {
        if let Some(rest) = compact.strip_prefix(prefix) {
            if !rest.is_empty()
                && rest.len() <= 3
                && rest.bytes().all(|b| b.is_ascii_digit())
            {
                return true;
            }
        }
    }
    // e.g. S01D01 / S1D2
    if let Some(after_s) = compact.strip_prefix('s') {
        if let Some((season, disc)) = after_s.split_once('d') {
            if !season.is_empty()
                && !disc.is_empty()
                && season.len() <= 2
                && disc.len() <= 2
                && season.bytes().all(|b| b.is_ascii_digit())
                && disc.bytes().all(|b| b.is_ascii_digit())
            {
                return true;
            }
        }
    }
    matches!(
        compact.as_str(),
        "bdmv" | "bdrom" | "avchd" | "videots" | "video_ts" | "disc" | "disk" | "dvd" | "bluray" | "main"
    )
}

fn strip_disc_ext(s: &str) -> &str {
    let lower = s.to_ascii_lowercase();
    for ext in [".iso", ".img", ".mdf", ".nrg"] {
        if lower.ends_with(ext) && s.len() > ext.len() {
            return &s[..s.len() - ext.len()];
        }
    }
    s
}

fn strip_brackets(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut square_depth = 0usize;
    let mut curly_depth = 0usize;
    for ch in s.chars() {
        match ch {
            '[' => {
                square_depth += 1;
                out.push(' ');
            }
            ']' => {
                if square_depth > 0 {
                    square_depth -= 1;
                    out.push(' ');
                }
            }
            '{' => {
                curly_depth += 1;
                out.push(' ');
            }
            '}' => {
                if curly_depth > 0 {
                    curly_depth -= 1;
                    out.push(' ');
                }
            }
            _ if square_depth == 0 && curly_depth == 0 => out.push(ch),
            _ => {}
        }
    }
    out
}

fn is_year_token(tok: &str) -> Option<u32> {
    let t = tok.trim_matches(|c: char| matches!(c, '(' | ')' | '[' | ']' | ',' | '.'));
    if t.len() == 4 && t.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(y) = t.parse::<u32>() {
            if (1920..=2035).contains(&y) {
                return Some(y);
            }
        }
    }
    None
}

fn is_season_token(tok: &str) -> Option<String> {
    let t = tok.trim_matches(|c: char| matches!(c, '(' | ')' | '[' | ']' | ',' | '.'));
    let upper = t.to_ascii_uppercase();
    if let Some(rest) = upper.strip_prefix('S') {
        if (1..=2).contains(&rest.len()) && rest.bytes().all(|b| b.is_ascii_digit()) {
            return Some(upper);
        }
        if let Some((season, disc)) = rest.split_once('D') {
            if (1..=2).contains(&season.len())
                && (1..=2).contains(&disc.len())
                && season.bytes().all(|b| b.is_ascii_digit())
                && disc.bytes().all(|b| b.is_ascii_digit())
            {
                return Some(format!("S{season}"));
            }
        }
    }
    None
}

fn is_technical_stop_token(tok: &str) -> bool {
    let t = tok
        .trim_matches(|c: char| matches!(c, '(' | ')' | '[' | ']' | ',' | ';'))
        .to_ascii_lowercase();
    if t.is_empty() {
        return false;
    }
    matches!(
        t.as_str(),
        "2160p"
            | "1080p"
            | "1080i"
            | "720p"
            | "576p"
            | "576i"
            | "480p"
            | "480i"
            | "4k"
            | "uhd"
            | "complete"
            | "bluray"
            | "blu-ray"
            | "bdmv"
            | "bdremux"
            | "remux"
            | "bdrip"
            | "brrip"
            | "bd25"
            | "bd50"
            | "bd66"
            | "bd100"
            | "dvd"
            | "dvd5"
            | "dvd9"
            | "dvdrip"
            | "dvdr"
            | "video_ts"
            | "pal"
            | "ntsc"
            | "iso"
            | "untouched"
            | "custom"
            | "repack"
            | "proper"
            | "hybrid"
            | "disc1"
            | "disc2"
            | "disc3"
            | "disc4"
            | "disk1"
            | "disk2"
            | "d1"
            | "d2"
            | "d3"
            | "d4"
            | "hevc"
            | "h265"
            | "x265"
            | "h264"
            | "x264"
            | "avc"
            | "vc-1"
            | "vc1"
            | "mpeg2"
            | "mpeg-2"
            | "hdr"
            | "hdr10"
            | "hdr10+"
            | "dv"
            | "dovi"
            | "dolby"
            | "sdr"
            | "10bit"
            | "8bit"
            | "dts"
            | "dts-hd"
            | "dtshd"
            | "truehd"
            | "atmos"
            | "ac3"
            | "eac3"
            | "ddp"
            | "lpcm"
            | "pcm"
            | "flac"
            | "aac"
            | "5.1"
            | "7.1"
            | "2.0"
            | "rus"
            | "eng"
            | "ukr"
            | "jpn"
            | "multi"
            | "dub"
            | "sub"
            | "subs"
            | "eur"
            | "usa"
            | "cee"
            | "rus-eng"
            | "web-dl"
            | "webdl"
            | "webrip"
            | "hdtv"
            | "xvid"
            | "divx"
            | "mvo"
            | "avo"
            | "dvo"
    )
}

fn is_edition_token(tok: &str) -> bool {
    let t = tok
        .trim_matches(|c: char| matches!(c, '(' | ')' | '[' | ']' | ','))
        .to_ascii_lowercase();
    matches!(
        t.as_str(),
        "extended"
            | "theatrical"
            | "unrated"
            | "directors"
            | "director's"
            | "remastered"
            | "criterion"
            | "imax"
    )
}

/// Cleans a torrent directory or `.iso` path into a human-readable disc title
/// like `"Black Hawk Down (2001)"` or `"Chernobyl (2019) S01"`.
pub fn clean_disc_title(source: &str) -> Option<String> {
    let norm = normalize_path(source);
    let trimmed = norm.trim_matches('/');
    if trimmed.is_empty() {
        return None;
    }

    let without_ext = strip_disc_ext(trimmed);
    let parts: Vec<&str> = without_ext
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if parts.is_empty() {
        return None;
    }

    let mut chosen = parts[parts.len() - 1];
    if is_generic_disc_segment(chosen) {
        // Walk up to parent directory if the leaf is just "Disc 1" / "BD1" etc.
        if let Some(parent) = parts.iter().rev().skip(1).find(|p| !is_generic_disc_segment(p)) {
            chosen = parent;
        } else {
            return None;
        }
    }

    let no_brackets = strip_brackets(chosen);
    let mut normalized = no_brackets.replace('_', " ");
    let dot_count = normalized.chars().filter(|&c| c == '.').count();
    if !normalized.contains(' ') || dot_count >= 2 {
        normalized = normalized.replace('.', " ");
    }

    let raw_tokens: Vec<&str> = normalized.split_whitespace().collect();
    if raw_tokens.is_empty() {
        return None;
    }

    let mut title_tokens: Vec<String> = Vec::new();
    let mut year_token: Option<u32> = None;
    let mut season_token: Option<String> = None;

    for (idx, &tok) in raw_tokens.iter().enumerate() {
        if let Some(st) = is_season_token(tok) {
            if !title_tokens.is_empty() {
                season_token = Some(st);
                break;
            }
        }

        if idx > 0 && !title_tokens.is_empty() {
            if let Some(y) = is_year_token(tok) {
                let is_release_year = if idx + 1 >= raw_tokens.len() {
                    true
                } else {
                    let next = raw_tokens[idx + 1];
                    is_technical_stop_token(next)
                        || is_season_token(next).is_some()
                        || is_edition_token(next)
                        || next.eq_ignore_ascii_case("season")
                        || next.starts_with('(')
                        || next.starts_with('-')
                };
                if is_release_year {
                    year_token = Some(y);
                    // Preserve season token immediately following the year (e.g. "Chernobyl 2019 S01")
                    if let Some(&next) = raw_tokens.get(idx + 1) {
                        if let Some(st) = is_season_token(next) {
                            season_token = Some(st);
                        }
                    }
                    break;
                }
            }

            if is_technical_stop_token(tok) {
                break;
            }

            if is_edition_token(tok) && year_token.is_some() {
                break;
            }
            if tok.eq_ignore_ascii_case("extended")
                || tok.eq_ignore_ascii_case("theatrical")
                || tok.eq_ignore_ascii_case("remastered")
            {
                if raw_tokens
                    .get(idx + 1)
                    .is_some_and(|n| is_technical_stop_token(n) || n.eq_ignore_ascii_case("cut"))
                {
                    break;
                }
            }
        }

        let trimmed_tok = tok.trim_matches(|c: char| matches!(c, ',' | ';'));
        if !trimmed_tok.is_empty() {
            // Skip stray leading/trailing "-" tokens only when separating tags.
            if trimmed_tok == "-" && title_tokens.is_empty() {
                continue;
            }
            title_tokens.push(trimmed_tok.to_string());
        }
    }

    // Remove trailing standalone dashes from title tokens.
    while title_tokens.last().is_some_and(|t| t == "-") {
        title_tokens.pop();
    }

    let mut base = sanitize_filename_part(&title_tokens.join(" "));
    if base.is_empty() {
        return None;
    }

    let upper = base.to_uppercase();
    if matches!(
        upper.as_str(),
        "BDMV"
            | "BDROM"
            | "AVCHD"
            | "VIDEO_TS"
            | "VIDEO TS"
            | "DVD"
            | "DISC"
            | "DISK"
            | "UNTITLED"
            | "BLURAY"
            | "BLU-RAY"
    ) {
        return None;
    }

    if is_all_caps_title(&base) {
        base = to_smart_title_case(&base);
    }

    if let Some(y) = year_token {
        base = format!("{base} ({y})");
    }
    if let Some(st) = season_token {
        base = format!("{base} {st}");
    }

    Some(base)
}

/// Resolves the disc title and UI label language using `bdmt_*.xml` metadata,
/// `STN_table` / IFO audio languages, and fallback folder/ISO title.
///
/// Rules:
/// - If `bdmt_*.xml` provides titles:
///   - Single language on disc -> keep original language title.
///   - Multiple languages -> prefer `rus`, else `eng`, else first available.
/// - Otherwise fall back to `clean_disc_title(title_source)`.
/// - Label language (`Ru` / `En`):
///   - Prefer Russian if `bdmt_rus.xml` or a `rus` audio track is present.
///   - Otherwise if there is only one language (or no language metadata) and the
///     chosen title contains Cyrillic, use Russian.
///   - Otherwise English.
pub fn resolve_title_and_lang(
    meta_titles: &HashMap<String, String>,
    meta_langs: &[String],
    audio_langs: &[String],
    title_source: &str,
) -> (Option<String>, LabelLang) {
    let has_rus = meta_langs.iter().any(|l| l.eq_ignore_ascii_case("rus"))
        || audio_langs.iter().any(|l| l.eq_ignore_ascii_case("rus"));

    let mut distinct_langs: HashSet<String> = HashSet::new();
    for l in meta_langs {
        distinct_langs.insert(l.to_ascii_lowercase());
    }
    for l in audio_langs {
        let low = l.to_ascii_lowercase();
        if !matches!(low.as_str(), "und" | "zxx" | "mis") {
            distinct_langs.insert(low);
        }
    }
    let has_many_langs = distinct_langs.len() > 1;

    let title_raw = if !meta_titles.is_empty() {
        if meta_langs.len() == 1 {
            meta_titles.values().next().cloned()
        } else if let Some(rus) = meta_titles.get("rus") {
            Some(rus.clone())
        } else if let Some(eng) = meta_titles.get("eng") {
            Some(eng.clone())
        } else {
            let mut keys: Vec<&String> = meta_titles.keys().collect();
            keys.sort();
            keys.first().and_then(|k| meta_titles.get(*k)).cloned()
        }
    } else {
        None
    };

    let disc_title = title_raw
        .map(|t| sanitize_filename_part(&t))
        .filter(|t| !t.is_empty())
        .or_else(|| clean_disc_title(title_source));

    let title_is_ru = disc_title.as_deref().is_some_and(contains_cyrillic);
    let label_lang = if has_rus || (!has_many_langs && title_is_ru) {
        LabelLang::Ru
    } else {
        LabelLang::En
    };

    (disc_title, label_lang)
}

/// Returns localized role label text.
pub fn role_label(role: PlaylistRole, lang: LabelLang) -> &'static str {
    match (role, lang) {
        (PlaylistRole::MainFeature, LabelLang::Ru) => "Фильм",
        (PlaylistRole::MainFeature, LabelLang::En) => "Movie",
        (PlaylistRole::ExtendedCut, LabelLang::Ru) => "Расширенная версия",
        (PlaylistRole::ExtendedCut, LabelLang::En) => "Extended Cut",
        (PlaylistRole::TheatricalCut, LabelLang::Ru) => "Театральная версия",
        (PlaylistRole::TheatricalCut, LabelLang::En) => "Theatrical Cut",
        (PlaylistRole::AlternateCut, LabelLang::Ru) => "Альтернативная версия",
        (PlaylistRole::AlternateCut, LabelLang::En) => "Alternate Cut",
        (PlaylistRole::Bonus, LabelLang::Ru) => "Бонус",
        (PlaylistRole::Bonus, LabelLang::En) => "Bonus",
        (PlaylistRole::Episode(_), LabelLang::Ru) => "Серия",
        (PlaylistRole::Episode(_), LabelLang::En) => "Episode",
        (PlaylistRole::ScreenPass, _) => "[ScreenPass]",
    }
}

/// Formats a human-readable virtual filename (basename only, without parent directory).
pub fn format_virtual_filename(
    disc_title: Option<&str>,
    role: PlaylistRole,
    mpls_num: i32,
    video_spec: Option<&str>,
    duration_sec: f64,
    lang: LabelLang,
    ext: &str,
) -> String {
    let mut param_parts: Vec<String> = Vec::with_capacity(2);
    if let Some(vs) = video_spec {
        if !vs.is_empty() {
            param_parts.push(vs.to_string());
        }
    }
    if duration_sec > 0.0 && duration_sec.is_finite() {
        param_parts.push(format_duration(duration_sec));
    }
    let params = param_parts.join(", ");

    let head = match (disc_title, role) {
        (Some(title), PlaylistRole::MainFeature) => title.to_string(),
        (None, PlaylistRole::MainFeature) => role_label(role, lang).to_string(),
        (Some(title), PlaylistRole::Episode(n)) => {
            format!("{title} - {} {n:02}", role_label(role, lang))
        }
        (None, PlaylistRole::Episode(n)) => format!("{} {n:02}", role_label(role, lang)),
        (Some(title), PlaylistRole::ScreenPass) => {
            format!("{title} [ScreenPass] #{mpls_num:05}")
        }
        (None, PlaylistRole::ScreenPass) => format!("[ScreenPass] #{mpls_num:05}"),
        (Some(title), r) => format!("{title} - {}", role_label(r, lang)),
        (None, r) => role_label(r, lang).to_string(),
    };

    if params.is_empty() {
        format!("{head}{ext}")
    } else {
        format!("{head} ({params}){ext}")
    }
}

/// Appends short disambiguators (` #1`, ` #2`, ...) before the file extension ONLY
/// when two or more formatted filenames collide (case-insensitive).
pub fn disambiguate_names(names: &mut [String], skip_indices: &[bool]) {
    let mut counts: HashMap<String, usize> = HashMap::new();
    for (idx, name) in names.iter().enumerate() {
        if skip_indices.get(idx).copied().unwrap_or(false) {
            continue;
        }
        *counts.entry(name.to_lowercase()).or_insert(0) += 1;
    }

    let mut seen: HashMap<String, usize> = HashMap::new();
    let mut used: HashSet<String> = names.iter().map(|n| n.to_lowercase()).collect();

    for (idx, name) in names.iter_mut().enumerate() {
        if skip_indices.get(idx).copied().unwrap_or(false) {
            continue;
        }
        let key = name.to_lowercase();
        if counts.get(&key).copied().unwrap_or(0) <= 1 {
            continue;
        }
        let next_num = seen.entry(key).or_insert(0);
        let (stem, ext) = match name.rfind('.') {
            Some(dot) if dot > 0 => (&name[..dot], &name[dot..]),
            _ => (name.as_str(), ""),
        };
        loop {
            *next_num += 1;
            let candidate = format!("{stem} #{}{ext}", *next_num);
            if used.insert(candidate.to_lowercase()) {
                *name = candidate;
                break;
            }
        }
    }
}
