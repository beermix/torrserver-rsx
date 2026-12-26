//! External subtitle matching and SRT/ASS/SSA -> WebVTT conversion.
//!
//! Port of TorrServer `server/subs/match.go` and `server/subs/convert.go`,
//! using `encoding_rs::WINDOWS_1251` for legacy cp1251 decoding/encoding.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::LazyLock;

use encoding_rs::WINDOWS_1251;
use regex::Regex;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Subtitle files are small (kilobytes); anything larger is ignored.
pub const MAX_SUB_SIZE: i64 = 2 << 20;

/// Describes a torrent file. `index` must match the file index used by `/play/:hash/:id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileInfo {
    pub index: i32,
    pub path: String,
    pub size: i64,
}

/// An external subtitle track found for a particular video file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Track {
    #[serde(rename = "index")]
    pub file_index: i32,
    pub name: String,
    pub title: String,
    pub lang: String,
    pub format: String,
    #[serde(skip)]
    dir: String,
}

#[derive(Debug, Error)]
pub enum SubsError {
    #[error("unsupported subtitle format {0:?}")]
    UnsupportedFormat(String),
    #[error("no dialogue lines found")]
    NoDialogueLines,
    #[error("unsupported encoding {0:?} (supported: utf8, windows-1251)")]
    UnsupportedEncoding(String),
}

const SUB_EXT: &[&str] = &["srt", "ass", "ssa", "vtt"];
const VIDEO_EXT: &[&str] = &["mkv", "mp4", "avi", "m4v", "ts", "mov", "webm"];
const AUDIO_EXT: &[&str] = &[
    "mka", "aac", "ac3", "eac3", "dts", "flac", "mp3", "ogg", "opus", "wav", "m4a", "thd",
];

const DIR_STOP_WORDS: &[&str] = &[
    "subs",
    "sub",
    "subtitles",
    "subtitle",
    "субтитры",
    "субтитр",
];

static RE_SE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)s(\d{1,2})[ ._-]?e(\d{1,3})").expect("re_se"));
static RE_X: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:^|[^0-9a-z])(\d{1,2})x(\d{1,3})(?:[^0-9a-z]|$)").expect("re_x"));
static RE_NUM: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?:^|[\s._\[(-])(\d{1,3})(?:[\s._\])-]|$)").expect("re_num"));
static RE_CODEC_BEFORE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)[xh]\.$").expect("re_codec_before"));
static RE_DECIMAL_BEFORE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\d\.$").expect("re_decimal_before"));
static RE_DECIMAL_AFTER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\.\d").expect("re_decimal_after"));

static RE_SRT_TIME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(\d{2}:\d{2}:\d{2}),(\d{3})").expect("re_srt_time"));
static RE_ASS_TAGS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\{[^}]*\}").expect("re_ass_tags"));

fn lang_token(word: &str) -> Option<&'static str> {
    match word {
        "ru" | "rus" | "russian" | "рус" | "русский" | "русские" => Some("ru"),
        "en" | "eng" | "english" | "англ" | "английский" | "английские" => Some("en"),
        "ja" | "jpn" | "jap" | "japanese" | "японский" | "японские" => Some("ja"),
        _ => None,
    }
}

fn posix_ext_lower(p: &str) -> String {
    let base = posix_base(p);
    match base.rfind('.') {
        Some(dot) if dot + 1 < base.len() => base[dot + 1..].to_ascii_lowercase(),
        _ => String::new(),
    }
}

fn posix_base(p: &str) -> &str {
    match p.rfind('/') {
        Some(idx) => &p[idx + 1..],
        None => p,
    }
}

fn posix_dir(p: &str) -> &str {
    match p.rfind('/') {
        Some(0) => "/",
        Some(idx) => &p[..idx],
        None => ".",
    }
}

fn strip_ext(name: &str) -> &str {
    match name.rfind('.') {
        Some(dot) => &name[..dot],
        None => name,
    }
}

/// Reports whether the path looks like a video file by subtitle-matcher rules.
pub fn is_video(p: &str) -> bool {
    VIDEO_EXT.contains(&posix_ext_lower(p).as_str())
}

/// Returns the subtitle tracks that belong to the given video file.
pub fn match_subs(video: &FileInfo, files: &[FileInfo]) -> Vec<Track> {
    let video_dir = posix_dir(&video.path);
    let video_base = strip_ext(posix_base(&video.path));

    let mut video_bases: Vec<&str> = Vec::new();
    let mut audio_dirs: HashSet<&str> = HashSet::new();
    let mut video_dirs: HashSet<&str> = HashSet::new();

    for f in files {
        let dir = posix_dir(&f.path);
        let ext = posix_ext_lower(&f.path);
        if VIDEO_EXT.contains(&ext.as_str()) {
            video_bases.push(strip_ext(posix_base(&f.path)));
            video_dirs.insert(dir);
        } else if AUDIO_EXT.contains(&ext.as_str()) {
            audio_dirs.insert(dir);
        }
    }

    let several = video_bases.len() > 1;
    let by_number = several && unique_episode(video_base, &video_bases);

    let mut out: Vec<Track> = Vec::new();
    for f in files {
        let ext = posix_ext_lower(&f.path);
        if !SUB_EXT.contains(&ext.as_str()) || f.size > MAX_SUB_SIZE {
            continue;
        }
        let dir = posix_dir(&f.path);
        // Subtitles in an audio-only folder belong to that audio (e.g. signs for a dub).
        if audio_dirs.contains(dir) && !video_dirs.contains(dir) {
            continue;
        }
        if !related(video_dir, dir) {
            continue;
        }
        if several && !same_episode(video_base, strip_ext(posix_base(&f.path)), by_number) {
            continue;
        }
        let name = posix_base(&f.path).to_string();
        out.push(Track {
            file_index: f.index,
            name,
            title: String::new(),
            lang: lang_of(&f.path).to_string(),
            format: ext,
            dir: dir_label(dir),
        });
    }

    let mut names: HashMap<String, usize> = HashMap::new();
    for t in &out {
        *names.entry(t.name.clone()).or_insert(0) += 1;
    }
    for t in &mut out {
        if names.get(&t.name).copied().unwrap_or(0) > 1 && !t.dir.is_empty() {
            t.title = format!("{} - {}", t.dir, t.name);
        } else {
            t.title = t.name.clone();
        }
    }

    out.sort_by(|a, b| a.lang.cmp(&b.lang).then_with(|| a.title.cmp(&b.title)));
    out
}

/// Turns a folder path into a short label (e.g. `"Show/Subs [Exmel & Reddog]"` -> `"Exmel & Reddog"`).
pub fn dir_label(dir: &str) -> String {
    let name = posix_base(dir);
    if name == "." || name == "/" {
        return String::new();
    }
    let replaced: String = name
        .chars()
        .map(|c| match c {
            '[' | ']' | '{' | '}' | '_' => ' ',
            other => other,
        })
        .collect();
    let kept: Vec<&str> = replaced
        .split_whitespace()
        .filter(|w| {
            let lower = w.trim_matches(['.', ',', ':', ';', '-']).to_lowercase();
            !DIR_STOP_WORDS.contains(&lower.as_str())
        })
        .collect();
    kept.join(" ")
        .trim_matches([' ', '.', ',', ':', ';', '-'])
        .to_string()
}

fn related(a: &str, b: &str) -> bool {
    if a == "." || b == "." || a == b {
        return true;
    }
    b.starts_with(&format!("{a}/")) || a.starts_with(&format!("{b}/"))
}

fn same_episode(video_base: &str, sub_base: &str, by_number: bool) -> bool {
    if has_name_prefix(sub_base, video_base) {
        return true;
    }
    if !by_number {
        return false;
    }
    match (episode_of(video_base), episode_of(sub_base)) {
        (Some((vs, ve)), Some((ss, se))) => same_episode_number(vs, ve, ss, se),
        _ => false,
    }
}

fn has_name_prefix(name: &str, prefix: &str) -> bool {
    let name = name.to_lowercase();
    let prefix = prefix.to_lowercase();
    if !name.starts_with(&prefix) {
        return false;
    }
    if name.len() == prefix.len() {
        return true;
    }
    let last = prefix.chars().next_back();
    let next = name[prefix.len()..].chars().next();
    match (last, next) {
        (Some(l), Some(n)) => !is_word_char(l) || !is_word_char(n),
        _ => true,
    }
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric()
}

fn same_episode_number(s1: i32, e1: i32, s2: i32, e2: i32) -> bool {
    e1 == e2 && (s1 < 0 || s2 < 0 || s1 == s2)
}

fn unique_episode(video: &str, videos: &[&str]) -> bool {
    let Some((s, e)) = episode_of(video) else {
        return false;
    };
    let count = videos
        .iter()
        .filter(|other| {
            episode_of(other).is_some_and(|(s2, e2)| same_episode_number(s, e, s2, e2))
        })
        .count();
    count == 1
}

/// Extracts `(season, episode)` from a filename stem. Season is `-1` when unspecified.
pub fn episode_of(name: &str) -> Option<(i32, i32)> {
    if let Some(caps) = RE_SE.captures(name) {
        let s = caps.get(1)?.as_str().parse::<i32>().ok()?;
        let e = caps.get(2)?.as_str().parse::<i32>().ok()?;
        return Some((s, e));
    }
    if let Some(caps) = RE_X.captures(name) {
        let s = caps.get(1)?.as_str().parse::<i32>().ok()?;
        let e = caps.get(2)?.as_str().parse::<i32>().ok()?;
        return Some((s, e));
    }

    // Standalone numbers; pick the last one not belonging to a codec ("x.265") or decimal ("5.1").
    let all: Vec<_> = RE_NUM.captures_iter(name).collect();
    for caps in all.into_iter().rev() {
        let m = caps.get(1)?;
        let before = &name[..m.start()];
        let after = &name[m.end()..];
        if RE_CODEC_BEFORE.is_match(before)
            || RE_DECIMAL_BEFORE.is_match(before)
            || RE_DECIMAL_AFTER.is_match(after)
        {
            continue;
        }
        let e = m.as_str().parse::<i32>().ok()?;
        return Some((-1, e));
    }
    None
}

/// Detects the language of a subtitle file path (`"ru"`, `"en"`, `"ja"`, or `"und"`).
pub fn lang_of(p: &str) -> &'static str {
    for seg in p.split('/').rev() {
        for word in split_words_lower(seg) {
            if let Some(l) = lang_token(&word) {
                return l;
            }
        }
    }
    if p.chars().any(is_cyrillic) {
        return "ru";
    }
    "und"
}

fn is_cyrillic(c: char) -> bool {
    matches!(c, '\u{0400}'..='\u{04FF}' | '\u{0500}'..='\u{052F}')
}

fn split_words_lower(name: &str) -> Vec<String> {
    name.to_lowercase()
        .split(|c: char| !c.is_alphabetic())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

// --- Subtitle conversion & encoding ---------------------------------------

/// Converts `srt`, `ass`, `ssa`, or `vtt` bytes to WebVTT text.
pub fn to_vtt(raw: &[u8], format: &str) -> Result<String, SubsError> {
    let text = decode(raw).replace("\r\n", "\n").replace('\r', "\n");
    let fmt = format.trim_start_matches('.').to_ascii_lowercase();
    match fmt.as_str() {
        "vtt" => {
            if text.starts_with("WEBVTT") {
                Ok(text)
            } else {
                Ok(format!("WEBVTT\n\n{text}"))
            }
        }
        "srt" => Ok(format!(
            "WEBVTT\n\n{}",
            RE_SRT_TIME.replace_all(&text, "$1.$2")
        )),
        "ass" | "ssa" => ass_to_vtt(&text),
        _ => Err(SubsError::UnsupportedFormat(format.to_string())),
    }
}

struct Cue {
    start_ms: i64,
    end_ms: i64,
    text: String,
}

fn ass_to_vtt(text: &str) -> Result<String, SubsError> {
    let mut in_events = false;
    let mut fields: Vec<String> = Vec::new();
    let mut i_start: Option<usize> = None;
    let mut i_end: Option<usize> = None;
    let mut i_text: Option<usize> = None;
    let mut cues: Vec<Cue> = Vec::new();

    for raw_line in text.split('\n') {
        let line = raw_line.trim();
        if line.starts_with('[') {
            in_events = line.eq_ignore_ascii_case("[Events]");
            continue;
        }
        if !in_events {
            continue;
        }

        if let Some(rest) = line.strip_prefix("Format:") {
            fields = rest.split(',').map(|s| s.trim().to_string()).collect();
            i_start = None;
            i_end = None;
            i_text = None;
            for (i, f) in fields.iter().enumerate() {
                if f.eq_ignore_ascii_case("start") {
                    i_start = Some(i);
                } else if f.eq_ignore_ascii_case("end") {
                    i_end = Some(i);
                } else if f.eq_ignore_ascii_case("text") {
                    i_text = Some(i);
                }
            }
        } else if let Some(rest) = line.strip_prefix("Dialogue:") {
            let (Some(is), Some(ie), Some(it)) = (i_start, i_end, i_text) else {
                continue;
            };
            if fields.is_empty() {
                continue;
            }
            // Text is the last field and may contain commas.
            let parts: Vec<&str> = rest.splitn(fields.len(), ',').collect();
            if parts.len() < fields.len() {
                continue;
            }
            let (Some(s), Some(e)) = (parse_ass_time(parts[is]), parse_ass_time(parts[ie])) else {
                continue;
            };
            let cleaned = clean_ass_text(parts[it]);
            if e <= s || cleaned.is_empty() {
                continue;
            }
            cues.push(Cue {
                start_ms: s,
                end_ms: e,
                text: cleaned,
            });
        }
    }

    if cues.is_empty() {
        return Err(SubsError::NoDialogueLines);
    }

    cues.sort_by_key(|c| c.start_ms);

    let mut out = String::from("WEBVTT\n\n");
    for c in cues {
        let _ = writeln!(out, "{} --> {}\n{}\n", fmt_time(c.start_ms), fmt_time(c.end_ms), c.text);
    }
    Ok(out)
}

/// Parses `"0:01:23.45"` into milliseconds.
fn parse_ass_time(s: &str) -> Option<i64> {
    let mut parts = s.trim().split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let sec_cs = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let (sec_s, cs_s) = sec_cs.split_once('.')?;
    let sec: i64 = sec_s.parse().ok()?;
    let cs: i64 = cs_s.parse().ok()?;
    Some(((h * 60 + m) * 60 + sec) * 1000 + cs * 10)
}

fn fmt_time(ms: i64) -> String {
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        ms / 3_600_000,
        (ms / 60_000) % 60,
        (ms / 1_000) % 60,
        ms % 1_000
    )
}

fn clean_ass_text(s: &str) -> String {
    if s.contains(r"\p1") {
        return String::new();
    }
    let s = RE_ASS_TAGS.replace_all(s, "");
    let s = s
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace(r"\N", "\n")
        .replace(r"\n", "\n")
        .replace(r"\h", " ");
    let mut collapsed = s;
    while collapsed.contains("\n\n") {
        collapsed = collapsed.replace("\n\n", "\n");
    }
    collapsed.trim().to_string()
}

/// Decodes subtitle bytes to UTF-8: strips UTF-8 BOM and falls back to Windows-1251
/// via `encoding_rs::WINDOWS_1251` when the data is not UTF-8.
pub fn decode(b: &[u8]) -> String {
    let b = b.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(b);
    if let Ok(s) = std::str::from_utf8(b) {
        return s.to_string();
    }
    // Mostly valid UTF-8 with stray invalid bytes: keep UTF-8 with U+FFFD instead of cp1251 mojibake.
    if mostly_utf8(b) {
        return String::from_utf8_lossy(b).into_owned();
    }
    let (decoded, _, _) = WINDOWS_1251.decode(b);
    decoded.into_owned()
}

/// Reports whether the vast majority of bytes >= 0x80 form valid multi-byte UTF-8 sequences.
fn mostly_utf8(b: &[u8]) -> bool {
    let mut good = 0usize;
    let mut bad = 0usize;
    let mut i = 0usize;
    while i < b.len() {
        if b[i] < 0x80 {
            i += 1;
            continue;
        }
        let width = utf8_seq_len(b[i]);
        if width > 1 && i + width <= b.len() && std::str::from_utf8(&b[i..i + width]).is_ok() {
            good += width;
            i += width;
        } else {
            bad += 1;
            i += 1;
        }
    }
    good > 0 && bad * 10 <= good
}

fn utf8_seq_len(lead: u8) -> usize {
    match lead {
        0xC2..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF4 => 4,
        _ => 1,
    }
}

/// Encodes UTF-8 text into `"utf-8"` or `"windows-1251"` (`cp1251`, `win1251`, `1251`).
/// Characters missing in Windows-1251 are replaced with `'?'`.
pub fn encode(text: &str, encoding: &str) -> Result<(Vec<u8>, &'static str), SubsError> {
    let norm = encoding.trim().replace('_', "-").to_ascii_lowercase();
    match norm.as_str() {
        "" | "utf8" | "utf-8" => Ok((text.as_bytes().to_vec(), "utf-8")),
        "windows-1251" | "cp1251" | "win1251" | "1251" => {
            let mut out = Vec::with_capacity(text.len());
            for ch in text.chars() {
                if ch.is_ascii() {
                    out.push(ch as u8);
                } else {
                    let mut buf = [0u8; 4];
                    let s = ch.encode_utf8(&mut buf);
                    let (enc, _, had_errors) = WINDOWS_1251.encode(s);
                    if had_errors {
                        out.push(b'?');
                    } else {
                        out.extend_from_slice(&enc);
                    }
                }
            }
            Ok((out, "windows-1251"))
        }
        _ => Err(SubsError::UnsupportedEncoding(encoding.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fi(index: i32, path: &str, size: i64) -> FileInfo {
        FileInfo {
            index,
            path: path.into(),
            size,
        }
    }

    #[test]
    fn test_match_single_video() {
        let files = vec![
            fi(1, "Show/ep01.mkv", 1 << 30),
            fi(2, "Show/ep01.rus.srt", 50_000),
            fi(3, "Show/ep01.eng.ass", 60_000),
        ];
        let got = match_subs(&files[0], &files);
        assert_eq!(got.len(), 2);
        assert_eq!((got[0].file_index, got[0].lang.as_str(), got[0].format.as_str()), (3, "en", "ass"));
        assert_eq!((got[1].file_index, got[1].lang.as_str(), got[1].format.as_str()), (2, "ru", "srt"));
    }

    #[test]
    fn test_match_episodes_in_subfolder() {
        let files = vec![
            fi(1, "Show/Show - 01.mkv", 1 << 30),
            fi(2, "Show/Show - 02.mkv", 1 << 30),
            fi(3, "Show/Subs/Show - 01.rus.ass", 40_000),
            fi(4, "Show/Subs/Show - 02.rus.ass", 40_000),
        ];
        let got = match_subs(&files[1], &files);
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].file_index, got[0].lang.as_str()), (4, "ru"));
    }

    #[test]
    fn test_match_name_prefix_ends_at_word() {
        let files = vec![
            fi(1, "Show/Show - 1.mkv", 1 << 30),
            fi(2, "Show/Show - 1.srt", 50_000),
            fi(3, "Show/Show - 10.mkv", 1 << 30),
            fi(4, "Show/Show - 10.srt", 50_000),
            fi(5, "Show/Show - 11.mkv", 1 << 30),
            fi(6, "Show/Show - 11.rus.srt", 50_000),
        ];
        for (idx, want) in [(0, 2), (2, 4), (4, 6)] {
            let got = match_subs(&files[idx], &files);
            assert_eq!(got.len(), 1, "for {}", files[idx].path);
            assert_eq!(got[0].file_index, want);
        }

        let alien = vec![
            fi(1, "Alien.mkv", 1 << 30),
            fi(2, "Aliens.mkv", 1 << 30),
            fi(3, "Alien.eng.srt", 50_000),
            fi(4, "Aliens.eng.srt", 50_000),
        ];
        let got = match_subs(&alien[0], &alien);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].file_index, 3);
    }

    #[test]
    fn test_match_skips_huge_files() {
        let files = vec![
            fi(1, "movie.mkv", 1 << 30),
            fi(2, "movie.srt", MAX_SUB_SIZE + 1),
        ];
        assert!(match_subs(&files[0], &files).is_empty());
    }

    #[test]
    fn test_lang_detection() {
        let cases = [
            ("Show/Russian subs/ep01.srt", "ru"),
            ("Show/ep01.eng.srt", "en"),
            ("Show/Subs/English/ep01.srt", "en"),
            ("Show/ep01.srt", "und"),
            ("Субтитры/ep01.srt", "ru"),
            ("Show/Субтитры/Show - 01.srt", "ru"),
            ("Сериал/Subs/ep01.srt", "ru"),
            ("Show/ep01.субтитры.srt", "ru"),
            ("Субтитры/en/ep01.srt", "en"),
            ("Субтитры/ep01.eng.srt", "en"),
            ("Субтитры/Английские/ep01.srt", "en"),
            ("English/Субтитры/ep01.srt", "en"),
            ("Сериал.ENG/Subs/ep01.srt", "en"),
        ];
        for (p, want) in cases {
            assert_eq!(lang_of(p), want, "lang_of({p:?})");
        }
    }

    #[test]
    fn test_is_video() {
        assert!(is_video("Show/ep01.mkv"));
        assert!(is_video("Show/EP01.MP4"));
        assert!(!is_video("Show/ep01.rus.srt"));
        assert!(!is_video("Show/readme.txt"));
    }

    #[test]
    fn test_match_batch_with_codec_in_name() {
        let suffix = " (BD 1920x1080 x.265-10Bit Flac)";
        let mut files = Vec::new();
        let mut videos = Vec::new();
        for ep in 1..=12 {
            let mut name = format!("[Moozzi2] Kandagawa Jet Girls - {ep:02}");
            if ep == 12 {
                name.push_str(" END");
            }
            let v = fi(ep, &format!("{name}{suffix}.mkv"), 1 << 30);
            videos.push(v.clone());
            files.push(v);
        }
        for ep in 1..=12 {
            let name = format!("[Moozzi2] Kandagawa Jet Girls - {ep:02}");
            files.push(fi(
                12 + ep,
                &format!("Ru Subs/TiredGirl & ElSwanko/{name}{suffix}.[TiredGirl & ElSwanko].ass"),
                30_000,
            ));
        }
        for (i, v) in videos.iter().enumerate() {
            let got = match_subs(v, &files);
            assert_eq!(got.len(), 1, "episode {}", i + 1);
            assert_eq!(got[0].file_index, 12 + (i as i32) + 1);
        }
    }

    #[test]
    fn test_episode_of_ignores_codecs_and_decimals() {
        let cases = [
            ("[Moozzi2] Kandagawa Jet Girls - 03 (BD 1920x1080 x.265-10Bit Flac)", 3),
            ("Show - 04 [BDRip 1920x1080 x264 FLAC 2.0]", 4),
            ("Show - 05 (H.264 5.1)", 5),
            ("Mob Psycho 100 - 02", 2),
        ];
        for (name, want) in cases {
            assert_eq!(episode_of(name), Some((-1, want)), "episode_of({name:?})");
        }
    }

    #[test]
    fn test_match_ignores_ambiguous_episode_numbers() {
        let files = vec![
            fi(1, "Alpha - 10.mkv", 1 << 30),
            fi(2, "Beta - 10.mkv", 1 << 30),
            fi(3, "Alpha - 10.rus.srt", 10_000),
            fi(4, "Beta - 10.rus.srt", 10_000),
        ];
        let got = match_subs(&files[0], &files);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].file_index, 3);
    }

    #[test]
    fn test_match_skips_subtitles_in_audio_only_folders() {
        let files = vec![
            fi(1, "Show - 01.mkv", 1 << 30),
            fi(2, "Sound [Dub]/Show - 01.mka", 30 << 20),
            fi(3, "Sound [Dub]/Show - 01.ass", 20_000),
            fi(4, "Subs [Group]/Show - 01.ass", 40_000),
        ];
        let got = match_subs(&files[0], &files);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].file_index, 4);

        let flat = vec![
            fi(1, "Movie/Movie.mkv", 1 << 30),
            fi(2, "Movie/Movie.rus.ac3", 100 << 20),
            fi(3, "Movie/Movie.rus.srt", 90_000),
        ];
        let got_flat = match_subs(&flat[0], &flat);
        assert_eq!(got_flat.len(), 1);
        assert_eq!(got_flat[0].file_index, 3);
    }

    #[test]
    fn test_track_titles() {
        let files = vec![
            fi(1, "Show 01.mkv", 1 << 30),
            fi(2, "Subs [DJATOM & Jarly]/Show 01.ass", 40_000),
            fi(3, "Subs [Exmel & Reddog]/Show 01.ass", 40_000),
            fi(4, "Subs [Exmel & Reddog]/Show 01.rus.srt", 40_000),
        ];
        let got = match_subs(&files[0], &files);
        let titles: HashMap<i32, &str> = got
            .iter()
            .map(|t| (t.file_index, t.title.as_str()))
            .collect();
        assert_eq!(titles.get(&2), Some(&"DJATOM & Jarly - Show 01.ass"));
        assert_eq!(titles.get(&3), Some(&"Exmel & Reddog - Show 01.ass"));
        assert_eq!(titles.get(&4), Some(&"Show 01.rus.srt"));
    }

    #[test]
    fn test_dir_label() {
        let cases = [
            ("Show/Subs [Exmel & Reddog]", "Exmel & Reddog"),
            ("Show/Ru Subs", "Ru"),
            ("Show/Subs", ""),
            ("Show/Субтитры", ""),
            ("Show/[Fansub] Rus", "Fansub Rus"),
            ("Show/Sub_Rus", "Rus"),
            ("Show/Subs - Exmel", "Exmel"),
            (".", ""),
        ];
        for (dir, want) in cases {
            assert_eq!(dir_label(dir), want, "dir_label({dir:?})");
        }
    }

    #[test]
    fn test_srt_to_vtt() {
        let input = "1\n00:00:01,000 --> 00:00:02,500\nHello\n";
        let want = "WEBVTT\n\n1\n00:00:01.000 --> 00:00:02.500\nHello\n";
        assert_eq!(to_vtt(input.as_bytes(), "srt").unwrap(), want);
    }

    #[test]
    fn test_ass_to_vtt() {
        let input = "[Script Info]\nTitle: x\n\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\nDialogue: 0,0:00:01.00,0:00:02.50,Default,,0,0,0,,{\\i1}Hello, world{\\i0}\\Nsecond\nComment: 0,0:00:03.00,0:00:04.00,Default,,0,0,0,,skip\n";
        let want = "WEBVTT\n\n00:00:01.000 --> 00:00:02.500\nHello, world\nsecond\n\n";
        assert_eq!(to_vtt(input.as_bytes(), "ass").unwrap(), want);
    }

    #[test]
    fn test_ass_without_dialogue() {
        assert!(to_vtt(b"[Events]\nFormat: Start, End, Text\n", "ass").is_err());
    }

    #[test]
    fn test_cp1251() {
        let mut input = b"1\n00:00:01,000 --> 00:00:02,000\n".to_vec();
        input.extend_from_slice(&[0xCF, 0xF0, 0xE8, 0xE2, 0xE5, 0xF2]);
        input.push(b'\n');
        let got = to_vtt(&input, "srt").unwrap();
        assert!(got.contains("Привет"), "got={got:?}");
    }

    #[test]
    fn test_cp1251_ukrainian() {
        let cp = [
            0xAF, 0xE6, 0xE0, 0xEA, 0x20, 0xB3, 0x20, 0xBA, 0xED, 0xEE, 0xF2, 0x2C, 0x20, 0xB4,
            0xE0, 0xED, 0xEE, 0xEA,
        ];
        assert_eq!(decode(&cp), "Їжак і єнот, ґанок");
        let (enc, cs) = encode("Їжак і єнот, ґанок", "cp1251").unwrap();
        assert_eq!(cs, "windows-1251");
        assert_eq!(enc, cp);
    }

    #[test]
    fn test_unsupported_format() {
        assert!(to_vtt(b"x", "sub").is_err());
    }

    #[test]
    fn test_utf8_with_stray_byte() {
        let mut input = "1\n00:00:01,000 --> 00:00:02,000\nПривет, мир"
            .as_bytes()
            .to_vec();
        input.push(0xFF);
        input.push(b'\n');
        let got = to_vtt(&input, "srt").unwrap();
        assert!(got.contains("Привет, мир"), "got={got:?}");
    }

    #[test]
    fn test_encode() {
        let (b, cs) = encode("Привет", "").unwrap();
        assert_eq!((cs, b.as_slice()), ("utf-8", "Привет".as_bytes()));

        let want = [0xCF, 0xF0, 0xE8, 0xE2, 0xE5, 0xF2];
        for name in ["windows-1251", "CP1251"] {
            let (b, cs) = encode("Привет", name).unwrap();
            assert_eq!(cs, "windows-1251");
            assert_eq!(b, want);
        }

        assert_eq!(decode(&want), "Привет");

        let (b, _) = encode("a→b", "cp1251").unwrap();
        assert_eq!(b, b"a?b");

        assert!(encode("x", "koi8-r").is_err());
    }
}
