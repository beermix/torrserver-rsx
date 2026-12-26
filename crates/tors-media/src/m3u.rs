//! M3U playlist generator matching TorrServer `server/web/api/m3u.go`.

use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};

use crate::filetypes::{MediaFileStat, get_mime_type, is_external_track};

/// Percent-encoding set matching Go `url.PathEscape`.
const PATH_ESCAPE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'/')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    .add(b'\\')
    .add(b'^')
    .add(b'|')
    .add(b'[')
    .add(b']')
    .add(b'+');

/// Lightweight torrent descriptor consumed by the M3U generator.
#[derive(Debug, Clone)]
pub struct M3uTorrent {
    pub hash: String,
    pub title: String,
    pub poster: String,
    pub category: String,
    pub files: Vec<MediaFileStat>,
}

/// Computes the base URL for external media players, mirroring Go `mediaBaseURL`.
/// When served over TLS with a self-signed generated cert and plain HTTP still serves
/// media, returns `http://<host>:<http_port>` so players like VLC don't fail TLS.
pub fn media_base_url(
    is_tls: bool,
    request_scheme: &str,
    request_host: &str,
    http_port: &str,
    plain_http_serves_media: bool,
    is_generated_cert: bool,
) -> String {
    if is_tls && !http_port.is_empty() && plain_http_serves_media && is_generated_cert {
        let host_only = split_host_only(request_host);
        return if host_only.contains(':') && !host_only.starts_with('[') {
            format!("http://[{host_only}]:{http_port}")
        } else {
            format!("http://{host_only}:{http_port}")
        };
    }
    format!("{request_scheme}://{request_host}")
}

fn split_host_only(host_port: &str) -> &str {
    if let Some(rest) = host_port.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &rest[..end];
        }
        return rest;
    }
    match host_port.rfind(':') {
        Some(idx) => &host_port[..idx],
        None => host_port,
    }
}

/// Sanitizes a playlist download filename (strips slashes and ensures `.m3u` / `.m3u8` suffix).
pub fn sanitize_playlist_filename(raw: &str, fallback_name: &str) -> String {
    let cleaned = raw
        .replace(['/', '\\'], "")
        .replace(['\r', '\n', '"'], "")
        .trim()
        .to_string();
    let mut name = if cleaned.is_empty() {
        let fb = fallback_name
            .replace(['/', '\\', '\r', '\n', '"'], "_")
            .trim()
            .to_string();
        if fb.is_empty() {
            "playlist.m3u".to_string()
        } else {
            format!("{fb}.m3u")
        }
    } else {
        cleaned
    };
    let lower = name.to_ascii_lowercase();
    if !lower.ends_with(".m3u") && !lower.ends_with(".m3u8") {
        name.push_str(".m3u");
    }
    name
}

/// Escapes a path segment similarly to Go `url.PathEscape`.
pub fn path_escape(segment: &str) -> String {
    utf8_percent_encode(segment, PATH_ESCAPE_SET).to_string()
}

/// Extracts the base filename from a torrent path (handling `/` and `\` separators).
pub fn base_name(path: &str) -> &str {
    let b = match path.rfind(['/', '\\']) {
        Some(idx) => &path[idx + 1..],
        None => path,
    };
    if b.is_empty() { path } else { b }
}

fn strip_ext(name: &str) -> &str {
    match name.rfind('.') {
        Some(dot) => &name[..dot],
        None => name,
    }
}

/// Generates a full `#EXTM3U` playlist for a single torrent.
///
/// Virtual disc entries (e.g. `BDMV/Title 01.m2ts` or `VIDEO_TS/Title 01.vob`) work
/// transparently because `files` carries the exact resolved `MediaFileStat` IDs and paths.
pub fn generate_m3u(
    hash: &str,
    files: &[MediaFileStat],
    host: &str,
    from_last: bool,
    start_index: Option<i32>,
    viewed_file_indices: &[i32],
) -> String {
    format!(
        "#EXTM3U\n{}",
        generate_m3u_entries(hash, files, host, from_last, start_index, viewed_file_indices)
    )
}

/// Generates M3U body entries (without the leading `#EXTM3U\n`).
pub fn generate_m3u_entries(
    hash: &str,
    files: &[MediaFileStat],
    host: &str,
    from_last: bool,
    start_index: Option<i32>,
    viewed_file_indices: &[i32],
) -> String {
    let mut m3u = String::new();
    let mut from = 0usize;

    if let Some(id) = start_index {
        if let Some(pos) = files.iter().position(|f| f.id == id) {
            from = pos;
        }
    } else if from_last
        && let Some(pos) = search_last_played(files, viewed_file_indices)
    {
        from = pos;
    }

    let host = host.trim_end_matches('/');

    for f in files.iter().skip(from) {
        if get_mime_type(&f.path) == "*/*" {
            continue;
        }
        let fn_name = base_name(&f.path);
        m3u.push_str("#EXTINF:0,");
        m3u.push_str(fn_name);
        m3u.push('\n');

        let namesakes = find_file_namesakes(files, f);
        if !namesakes.is_empty() {
            m3u.push_str("#EXTVLCOPT:input-slave=");
            for ns in namesakes {
                let sname = base_name(&ns.path);
                m3u.push_str(&format!(
                    "{host}/stream/{}?link={hash}&index={}&play#",
                    path_escape(sname),
                    ns.id
                ));
            }
            m3u.push('\n');
        }

        m3u.push_str(&format!(
            "{host}/stream/{}?link={hash}&index={}&play\n",
            path_escape(fn_name),
            f.id
        ));
    }

    m3u
}

/// Generates `/playlistall/all.m3u` with optional category/search filtering and `MergeAllM3U`.
pub fn generate_all_m3u(
    torrents: &[M3uTorrent],
    host: &str,
    category: Option<&str>,
    search: Option<&str>,
    merge_all: bool,
) -> (String, String) {
    let host = host.trim_end_matches('/');
    let cat_filter = category.unwrap_or("").trim();
    let search_lower = search.unwrap_or("").trim().to_lowercase();

    let mut list = String::from("#EXTM3U\n");
    let mut hash_accum = String::new();

    for tr in torrents {
        if cat_filter == "uncategorized" {
            if !tr.category.is_empty() {
                continue;
            }
        } else if !cat_filter.is_empty() && tr.category != cat_filter {
            continue;
        }

        if !search_lower.is_empty() && !tr.title.to_lowercase().contains(&search_lower) {
            continue;
        }

        if merge_all {
            list.push_str(&generate_m3u_entries(
                &tr.hash, &tr.files, host, false, None, &[],
            ));
        } else {
            list.push_str("#EXTINF:0");
            if !tr.poster.is_empty() {
                list.push_str(" tvg-logo=\"");
                list.push_str(&tr.poster);
                list.push('"');
            }
            list.push_str(" type=\"playlist\",");
            list.push_str(&tr.title);
            list.push('\n');
            // fn=file.m3u fixes forkplayer bug with trailing .m3u in link
            list.push_str(&format!(
                "{host}/stream/{}.m3u?link={}&m3u&fn=file.m3u\n",
                path_escape(&tr.title),
                tr.hash
            ));
        }
        hash_accum.push_str(&tr.hash);
    }

    (list, hash_accum)
}

/// Finds external audio/subtitle tracks whose path contains `file`'s stem as a whole token.
/// Mirrors Go `findFileNamesakes`.
pub fn find_file_namesakes<'a>(
    files: &'a [MediaFileStat],
    file: &MediaFileStat,
) -> Vec<&'a MediaFileStat> {
    let stem = strip_ext(base_name(&file.path));
    if stem.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for f in files {
        if !is_external_track(&f.path) {
            continue;
        }
        if f.id == file.id && f.path == file.path {
            continue;
        }
        if contains_name(&f.path, stem) {
            out.push(f);
        }
    }
    out
}

/// Reports whether `name` appears in `path` without a letter or digit immediately following it.
/// Mirrors Go `containsName`.
pub fn contains_name(path: &str, name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let mut offset = 0usize;
    while let Some(rel) = path[offset..].find(name) {
        let start = offset + rel;
        let end = start + name.len();
        if end == path.len() {
            return true;
        }
        let next = path[end..].chars().next();
        if let Some(ch) = next
            && !ch.is_alphanumeric()
        {
            return true;
        }
        // Advance by one UTF-8 character.
        let step = path[start..].chars().next().map_or(1, char::len_utf8);
        offset = start + step;
    }
    false
}

/// Returns the position in `files` of the highest viewed `file_index`, if present.
pub fn search_last_played(files: &[MediaFileStat], viewed_file_indices: &[i32]) -> Option<usize> {
    let last_id = *viewed_file_indices.iter().max()?;
    files.iter().position(|f| f.id == last_id)
}

/// Computes the quoted SHA-1 ETag header value matching Go `sendM3U`.
pub fn compute_etag(hash: &str, name: &str, m3u: &str) -> Option<String> {
    if hash.is_empty() {
        return None;
    }
    let mut input = String::with_capacity(hash.len() + name.len() + m3u.len() + 2);
    input.push_str(hash);
    input.push('/');
    input.push_str(name);
    input.push('\n');
    input.push_str(m3u);
    Some(format!("\"{}\"", sha1_hex(input.as_bytes())))
}

/// Minimal pure-Rust RFC 3174 SHA-1 hex digest (zero external deps).
fn sha1_hex(data: &[u8]) -> String {
    let mut h0: u32 = 0x67452301;
    let mut h1: u32 = 0xEFCDAB89;
    let mut h2: u32 = 0x98BADCFE;
    let mut h3: u32 = 0x10325476;
    let mut h4: u32 = 0xC3D2E1F0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 80];
    for chunk in msg.chunks_exact(64) {
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    format!("{h0:08x}{h1:08x}{h2:08x}{h3:08x}{h4:08x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stat(id: i32, path: &str) -> MediaFileStat {
        MediaFileStat {
            id,
            path: path.into(),
            length: 1000,
        }
    }

    #[test]
    fn test_media_base_url() {
        assert_eq!(
            media_base_url(true, "https", "192.168.1.2:8091", "8090", true, true),
            "http://192.168.1.2:8090"
        );
        assert_eq!(
            media_base_url(true, "https", "[fe80::1]:8091", "8090", true, true),
            "http://[fe80::1]:8090"
        );
        assert_eq!(
            media_base_url(true, "https", "192.168.1.2:8091", "8090", false, true),
            "https://192.168.1.2:8091"
        );
        assert_eq!(
            media_base_url(true, "https", "tv.example.com:8091", "8090", true, false),
            "https://tv.example.com:8091"
        );
        assert_eq!(
            media_base_url(false, "http", "192.168.1.2:8090", "8090", true, true),
            "http://192.168.1.2:8090"
        );
    }

    #[test]
    fn test_find_file_namesakes_needs_whole_name() {
        let files = vec![
            stat(1, "Show/Show S01E1.mkv"),
            stat(2, "Show/Show S01E10.mkv"),
            stat(3, "Show/Show S01E11.mkv"),
            stat(4, "Show/Show S01E1.rus.mka"),
            stat(5, "Show/Sound/Show S01E1 [Studio].mka"),
            stat(6, "Show/Subs/Show S01E1/English.srt"),
            stat(7, "Show/Фильм.mkv"),
            stat(8, "Show/Фильмы.mkv"),
            stat(9, "Show/Фильм.ru.srt"),
        ];
        let names = |i: usize| -> Vec<&str> {
            find_file_namesakes(&files, &files[i])
                .into_iter()
                .map(|f| f.path.as_str())
                .collect()
        };
        assert_eq!(
            names(0),
            vec![
                "Show/Show S01E1.rus.mka",
                "Show/Sound/Show S01E1 [Studio].mka",
                "Show/Subs/Show S01E1/English.srt",
            ]
        );
        assert!(names(1).is_empty());
        assert_eq!(names(6), vec!["Show/Фильм.ru.srt"]);
    }

    #[test]
    fn test_find_file_namesakes_only_tracks() {
        let files = vec![
            stat(1, "Movie.2020/Movie.2020.mkv"),
            stat(2, "Movie.2020/Movie.2020.nfo"),
            stat(3, "Movie.2020/Movie.2020.rus.MKA"),
            stat(4, "Movie.2020/Sample/sample.mkv"),
            stat(5, "Movie.2020/Subs/English.srt"),
            stat(6, "Movie.2020/cover.jpg"),
        ];
        let got: Vec<&str> = find_file_namesakes(&files, &files[0])
            .into_iter()
            .map(|f| f.path.as_str())
            .collect();
        assert_eq!(
            got,
            vec!["Movie.2020/Movie.2020.rus.MKA", "Movie.2020/Subs/English.srt"]
        );
    }

    #[test]
    fn test_generate_m3u_from_last_and_virtual_disc() {
        let files = vec![
            MediaFileStat { id: 10_000_001, path: "BDMV/Title 01.m2ts".into(), length: 100 },
            MediaFileStat { id: 10_000_002, path: "BDMV/Title 02.m2ts".into(), length: 200 },
            MediaFileStat { id: 10_000_003, path: "BDMV/Title 02.rus.srt".into(), length: 10 },
        ];
        let m3u = generate_m3u("deadbeef", &files, "http://127.0.0.1:8090", true, None, &[10_000_002]);
        assert!(m3u.starts_with("#EXTM3U\n"));
        assert!(!m3u.contains("Title 01.m2ts"));
        assert!(m3u.contains("#EXTINF:0,Title 02.m2ts\n"));
        assert!(m3u.contains("#EXTVLCOPT:input-slave=http://127.0.0.1:8090/stream/Title%2002.rus.srt?link=deadbeef&index=10000003&play#\n"));
        assert!(m3u.contains("http://127.0.0.1:8090/stream/Title%2002.m2ts?link=deadbeef&index=10000002&play\n"));
    }

    #[test]
    fn test_merge_all_m3u() {
        let torrs = vec![M3uTorrent {
            hash: "aaaa".into(),
            title: "My Show".into(),
            poster: "http://img/p.jpg".into(),
            category: "tv".into(),
            files: vec![stat(1, "ep1.mkv")],
        }];
        let (unmerged, h) = generate_all_m3u(&torrs, "http://h:8090", Some("tv"), None, false);
        assert_eq!(h, "aaaa");
        assert!(unmerged.contains("tvg-logo=\"http://img/p.jpg\" type=\"playlist\",My Show"));
        assert!(unmerged.contains("&m3u&fn=file.m3u"));

        let (merged, _) = generate_all_m3u(&torrs, "http://h:8090", None, Some("show"), true);
        assert!(merged.contains("#EXTINF:0,ep1.mkv"));
        assert!(merged.contains("link=aaaa&index=1&play"));
    }

    #[test]
    fn test_etag_and_sha1() {
        assert_eq!(
            sha1_hex(b"abc"),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        let t1 = compute_etag("08ada5a7", "movie.m3u", "#EXTM3U\nhttp://h/stream/a.mkv\n").unwrap();
        let t2 = compute_etag("08ada5a7", "movie.m3u", "#EXTM3U\nhttp://h/stream/b.mkv\n").unwrap();
        assert_ne!(t1, t2);
        assert!(t1.starts_with('"') && t1.ends_with('"'));
    }

    #[test]
    fn test_sanitize_playlist_filename() {
        assert_eq!(sanitize_playlist_filename("/my/list", "x"), "mylist.m3u");
        assert_eq!(sanitize_playlist_filename("", "Show/1"), "Show_1.m3u");
        assert_eq!(sanitize_playlist_filename("a.m3u8", "x"), "a.m3u8");
    }
}
