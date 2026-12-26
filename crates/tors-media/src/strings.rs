//! String formatting and natural sorting helpers.
//!
//! Port of TorrServer `server/utils/strings.go`.

use std::cmp::Ordering;

const KB: f64 = 1024.0;
const MB: f64 = KB * 1024.0;
const GB: f64 = MB * 1024.0;
const TB: f64 = GB * 1024.0;
const PB: f64 = TB * 1024.0;
const EB: f64 = PB * 1024.0;

/// Formats a byte count using TorrServer's `utils.Format` convention (`"0"`, `"512B"`, `"1.50GB"`).
pub fn format_bytes(b: f64) -> String {
    let (value, multiple) = if b >= EB {
        (b / EB, "EB")
    } else if b >= PB {
        (b / PB, "PB")
    } else if b >= TB {
        (b / TB, "TB")
    } else if b >= GB {
        (b / GB, "GB")
    } else if b >= MB {
        (b / MB, "MB")
    } else if b >= KB {
        (b / KB, "KB")
    } else if b == 0.0 {
        return "0".to_string();
    } else {
        return format!("{}B", b as i64);
    };
    format!("{value:.2}{multiple}")
}

/// Returns the longest common byte prefix of `first` and `second`.
pub fn common_prefix<'a>(first: &'a str, second: &str) -> &'a str {
    let min_len = first.len().min(second.len());
    let fb = first.as_bytes();
    let sb = second.as_bytes();
    let mut i = 0;
    while i < min_len && fb[i] == sb[i] {
        i += 1;
    }
    // Back off to a valid UTF-8 char boundary if we split a multi-byte sequence.
    while i > 0 && !first.is_char_boundary(i) {
        i -= 1;
    }
    &first[..i]
}

/// Parses a leading decimal integer prefix from `s`, returning `None` if `s` does not
/// start with ASCII digits or overflows `i64`.
pub fn number_prefix(s: &str) -> Option<i64> {
    let end = s.bytes().take_while(|b| b.is_ascii_digit()).count();
    if end == 0 {
        return None;
    }
    s[..end].parse::<i64>().ok()
}

/// Returns `true` if `first` sorts before `second` using TorrServer's natural
/// numeric comparison (`utils.CompareStrings`).
pub fn compare_strings_lt(first: &str, second: &str) -> bool {
    let mut prefix_len = common_prefix(first, second).len();
    let fb = first.as_bytes();
    // Start at the first digit of a number the common prefix ends in ("1" of "1" and "10").
    while prefix_len > 0 && fb[prefix_len - 1].is_ascii_digit() {
        prefix_len -= 1;
    }
    let rest1 = &first[prefix_len..];
    let rest2 = &second[prefix_len..];
    match (number_prefix(rest1), number_prefix(rest2)) {
        (Some(n1), Some(n2)) => {
            if n1 == n2 {
                rest1 < rest2
            } else {
                n1 < n2
            }
        }
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => rest1 < rest2,
    }
}

/// Natural numeric [`Ordering`] matching Go `utils.CompareStrings`.
pub fn compare_strings(first: &str, second: &str) -> Ordering {
    if first == second {
        Ordering::Equal
    } else if compare_strings_lt(first, second) {
        Ordering::Less
    } else {
        Ordering::Greater
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compare_strings_sorts_numbers_naturally() {
        let want = vec![
            "Show/Episode 1.mp4",
            "Show/Episode 2.mp4",
            "Show/Episode 3.mp4",
            "Show/Episode 9.mp4",
            "Show/Episode 10.mp4",
            "Show/Episode 11.mp4",
            "Show/Episode 12.mp4",
            "Show/Episode 20.mp4",
            "Show/Episode 21.mp4",
        ];
        let mut got = want.clone();
        got.reverse();
        got.sort_by(|a, b| compare_strings(a, b));
        assert_eq!(got, want);
    }

    #[test]
    fn test_compare_strings_pairs() {
        let tests = [
            ("Episode 1.mp4", "Episode 10.mp4", true),
            ("Episode 10.mp4", "Episode 1.mp4", false),
            ("Episode 2.mp4", "Episode 10.mp4", true),
            ("Episode 10.mp4", "Episode 2.mp4", false),
            ("S01E01.mkv", "S01E02.mkv", true),
            ("1.mkv", "10.mkv", true),
            ("10.mkv", "1.mkv", false),
            ("Episode 1a.mkv", "Episode 1b.mkv", true),
            ("Episode 1b.mkv", "Episode 1a.mkv", false),
            ("a.mkv", "b.mkv", true),
            ("a.mkv", "a.mkv", false),
        ];
        for (a, b, want) in tests {
            assert_eq!(
                compare_strings_lt(a, b),
                want,
                "compare_strings_lt({a:?}, {b:?})"
            );
        }
    }

    #[test]
    fn test_format_bytes() {
        assert_eq!(format_bytes(0.0), "0");
        assert_eq!(format_bytes(512.0), "512B");
        assert_eq!(format_bytes(1024.0), "1.00KB");
        assert_eq!(format_bytes(1.5 * 1024.0 * 1024.0), "1.50MB");
        assert_eq!(format_bytes(2.0 * GB), "2.00GB");
    }

    #[test]
    fn test_common_prefix_utf8() {
        assert_eq!(common_prefix("Фильм 1", "Фильм 2"), "Фильм ");
        assert_eq!(common_prefix("Привет", "Прибор"), "При");
    }
}
