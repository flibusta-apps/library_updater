use ammonia::Builder;
use maplit::hashset;
use std::borrow::Cow;
use std::fs::File;
use std::io::{self, BufRead};
use std::path::Path;

/// Reads UTF-8 lines without buffering more than `max_bytes` of any line
/// (including its terminator) before rejecting the input.
pub fn read_lines(
    filename: impl AsRef<Path>,
    max_bytes: usize,
) -> io::Result<impl Iterator<Item = io::Result<String>>> {
    Ok(bounded_lines(
        io::BufReader::with_capacity(1024 * 1024, File::open(filename)?),
        max_bytes,
    ))
}

fn bounded_lines(
    mut reader: impl BufRead,
    max_bytes: usize,
) -> impl Iterator<Item = io::Result<String>> {
    let mut done = false;
    std::iter::from_fn(move || {
        if done {
            return None;
        }
        let result = (|| {
            let mut line = Vec::new();
            loop {
                let bytes = reader.fill_buf()?;
                if bytes.is_empty() {
                    if line.is_empty() {
                        return Ok(None);
                    }
                    break;
                }
                let newline = bytes.iter().position(|&b| b == b'\n');
                let len = newline.map_or(bytes.len(), |i| i + 1);
                if len > max_bytes - line.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("dump line exceeds {max_bytes} bytes"),
                    ));
                }
                line.extend_from_slice(&bytes[..len]);
                reader.consume(len);
                if newline.is_some() {
                    line.pop();
                    if line.last() == Some(&b'\r') {
                        line.pop();
                    }
                    break;
                }
            }
            String::from_utf8(line)
                .map(Some)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
        })();
        done = !matches!(result, Ok(Some(_)));
        result.transpose()
    })
}

#[test]
fn bounded_lines_reject_overlong_lines_and_keep_endings_compatible() {
    let reader = io::BufReader::with_capacity(2, &b"abc\r\nlast"[..]);
    let lines = bounded_lines(reader, 5)
        .collect::<io::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(lines, ["abc", "last"]);

    let reader = io::BufReader::with_capacity(2, &b"12345\nnext\n"[..]);
    let mut lines = bounded_lines(reader, 5);
    assert_eq!(
        lines.next().unwrap().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert!(lines.next().is_none());
}

/// Unescape a MySQL/MariaDB string literal (as produced by dump `INSERT`
/// statements) into the literal text it represents. This is the single
/// place responsible for undoing dump-level backslash escaping; callers
/// must not additionally hand-roll `.replace("\\\"", ...)` etc.
///
/// Handles every escape sequence MySQL/MariaDB recognizes in string
/// literals (see the MySQL manual's "String Literals" section):
/// `\0`, `\'`, `\"`, `\b`, `\n`, `\r`, `\t`, `\Z`, `\\`. `\%` and `\_` are
/// left with the backslash intact (they are only meaningful to `LIKE`
/// pattern matching, and MySQL itself preserves the backslash for these
/// two in non-pattern contexts). Any other `\<char>` sequence has the
/// backslash dropped and the character kept as-is, matching MySQL's
/// documented behavior ("For all other escape sequences, backslash is
/// ignored"). A trailing, unpaired backslash at the end of the string is
/// kept as a literal backslash.
pub fn unescape_mysql_string(s: &str) -> Cow<'_, str> {
    if !s.contains('\\') {
        return Cow::Borrowed(s);
    }

    let mut result = String::with_capacity(s.len());
    let mut chars = s.chars();

    while let Some(c) = chars.next() {
        if c != '\\' {
            result.push(c);
            continue;
        }

        match chars.next() {
            Some('0') => result.push('\0'),
            Some('\'') => result.push('\''),
            Some('"') => result.push('"'),
            Some('b') => result.push('\u{8}'),
            Some('n') => result.push('\n'),
            Some('r') => result.push('\r'),
            Some('t') => result.push('\t'),
            Some('Z') => result.push('\u{1a}'),
            Some('\\') => result.push('\\'),
            Some(other @ ('%' | '_')) => {
                result.push('\\');
                result.push(other);
            }
            Some(other) => result.push(other),
            None => result.push('\\'),
        }
    }

    Cow::Owned(result)
}

/// Clean up a name-like field (author name, book title, sequence name)
/// parsed from a dump. Unescapes MySQL string-literal escapes (see
/// `unescape_mysql_string`) and folds literal newlines to spaces so
/// multi-line garbage in these fields renders sanely.
///
/// Deliberately does **not** delete `;` or fold `ё`→`е`: the stored value
/// must match the source dump byte-for-byte aside from documented
/// unescaping. Search-time normalization (e.g. `ё`→`е` folding for typo
/// tolerance) belongs in the search-indexing service (Meilisearch), not
/// in the canonical Postgres store.
pub fn remove_wrong_chars(s: &str) -> Cow<'_, str> {
    let unescaped = unescape_mysql_string(s);
    if unescaped.contains('\n') {
        Cow::Owned(unescaped.replace('\n', " "))
    } else {
        unescaped
    }
}

/// Normalize a BCP-47-ish language tag from a dump to its primary
/// subtag, lowercased (e.g. `ru-RU` -> `ru`, `ru_RU` -> `ru`, `RU` -> `ru`).
/// Dump values have been observed using `-`, `_` and `~` as subtag
/// separators; splitting (rather than deleting the separator) avoids
/// collapsing `ru-RU` into the nonsensical `ruru`, which would never
/// match a whitelist of primary subtags like `ru`/`be`/`uk`.
pub fn parse_lang(s: &str) -> String {
    s.split(['-', '_', '~'])
        .next()
        .unwrap_or("")
        .trim()
        .to_lowercase()
}

/// Collapse literal `\r\n`, `\r`, `\n`, `\t` two-character sequences that
/// survive `unescape_mysql_string` unchanged.
///
/// After `unescape_mysql_string` runs, a backslash can only remain in the
/// output in three cases: an escaped literal backslash (`\\` -> `\`),
/// `\%`/`\_` (kept intact, MySQL `LIKE`-pattern escapes), or a trailing
/// unpaired backslash at the very end of the string. Every other
/// `\<char>` sequence has its backslash consumed and dropped during that
/// pass. So if `\r`, `\n`, or `\t` (backslash immediately followed by one
/// of those letters) is still present afterward, it cannot be a
/// mis-handled single escape - it can only be what's left of a *doubly*
/// escaped backslash (dump literal `\\r` -> one unescape pass -> literal
/// `\r`) coming from an upstream source that escaped its own already-escaped
/// text a second time before generating the dump. Folding these to real
/// whitespace trades away the vanishingly rare case of an annotation
/// intentionally discussing the two-character sequence "\r"/"\n"/"\t" as
/// prose, in exchange for fixing what is otherwise visibly broken text for
/// every annotation from that source.
fn collapse_double_escaped_whitespace(s: &str) -> Cow<'_, str> {
    if !s.contains('\\') {
        return Cow::Borrowed(s);
    }

    let fixed = s
        .replace("\\r\\n", "\n")
        .replace("\\r", "\n")
        .replace("\\n", "\n")
        .replace("\\t", "\t");

    Cow::Owned(fixed)
}

pub fn fix_annotation_text(text: &str) -> String {
    let unescaped = unescape_mysql_string(text);
    let unescaped = collapse_double_escaped_whitespace(&unescaped);
    let mut temp_text = unescaped
        .replace("<br>", "\n")
        .replace("&nbsp;", " ")
        .replace("\u{00A0}", " ");

    while temp_text.contains("  ") {
        temp_text = temp_text.replace("  ", " ");
    }

    let tags = hashset!["a"];
    Builder::new().tags(tags).clean(&temp_text).to_string()
}

#[cfg(test)]
mod tests {
    use crate::utils::{
        collapse_double_escaped_whitespace, fix_annotation_text, parse_lang, remove_wrong_chars,
        unescape_mysql_string,
    };
    use std::borrow::Cow;

    // --- unescape_mysql_string ---

    #[test]
    fn unescape_leaves_plain_text_unchanged() {
        assert_eq!(unescape_mysql_string("hello world"), "hello world");
    }

    #[test]
    fn unescape_handles_double_quote() {
        assert_eq!(unescape_mysql_string("a\\\"b"), "a\"b");
    }

    #[test]
    fn unescape_handles_single_quote() {
        assert_eq!(unescape_mysql_string("a\\'b"), "a'b");
    }

    #[test]
    fn unescape_handles_newline() {
        assert_eq!(unescape_mysql_string("a\\nb"), "a\nb");
    }

    #[test]
    fn unescape_handles_carriage_return() {
        assert_eq!(unescape_mysql_string("a\\rb"), "a\rb");
    }

    #[test]
    fn unescape_handles_tab() {
        assert_eq!(unescape_mysql_string("a\\tb"), "a\tb");
    }

    #[test]
    fn unescape_handles_nul() {
        assert_eq!(unescape_mysql_string("a\\0b"), "a\0b");
    }

    #[test]
    fn unescape_handles_backspace_and_ctrl_z() {
        assert_eq!(unescape_mysql_string("a\\bb"), "a\u{8}b");
        assert_eq!(unescape_mysql_string("a\\Zb"), "a\u{1a}b");
    }

    #[test]
    fn unescape_handles_literal_backslash() {
        assert_eq!(unescape_mysql_string("a\\\\b"), "a\\b");
    }

    #[test]
    fn unescape_keeps_backslash_for_percent_and_underscore() {
        assert_eq!(unescape_mysql_string("a\\%b"), "a\\%b");
        assert_eq!(unescape_mysql_string("a\\_b"), "a\\_b");
    }

    #[test]
    fn unescape_drops_backslash_for_unknown_escape() {
        assert_eq!(unescape_mysql_string("a\\xb"), "axb");
    }

    #[test]
    fn unescape_keeps_trailing_unpaired_backslash() {
        assert_eq!(unescape_mysql_string("a\\"), "a\\");
    }

    #[test]
    fn unescape_handles_adjacent_escapes() {
        assert_eq!(unescape_mysql_string("\\n\\t\\\"\\'"), "\n\t\"'");
    }

    #[test]
    fn unescape_handles_empty_string() {
        assert_eq!(unescape_mysql_string(""), "");
    }

    // --- remove_wrong_chars ---

    #[test]
    fn remove_wrong_chars_preserves_semicolon() {
        assert_eq!(remove_wrong_chars("Foo; Bar"), "Foo; Bar");
    }

    #[test]
    fn remove_wrong_chars_preserves_yo() {
        assert_eq!(remove_wrong_chars("Ёжик в тумане"), "Ёжик в тумане");
        assert_eq!(remove_wrong_chars("ёлка"), "ёлка");
    }

    #[test]
    fn remove_wrong_chars_folds_literal_newline_to_space() {
        assert_eq!(remove_wrong_chars("Foo\nBar"), "Foo Bar");
    }

    #[test]
    fn remove_wrong_chars_unescapes_quotes() {
        assert_eq!(remove_wrong_chars("O\\'Brien"), "O'Brien");
        assert_eq!(remove_wrong_chars("say \\\"hi\\\""), "say \"hi\"");
    }

    // --- corpus / allocation-strategy regression guard (Spec 14.3) ---

    #[test]
    fn unescape_and_remove_wrong_chars_corpus() {
        // (input, expected unescape_mysql_string output, expected remove_wrong_chars output)
        let cases: &[(&str, &str, &str)] = &[
            ("", "", ""),
            ("hello world", "hello world", "hello world"),
            ("a\\\"b", "a\"b", "a\"b"),
            ("a\\'b", "a'b", "a'b"),
            ("a\\0b", "a\0b", "a\0b"),
            ("a\\bb", "a\u{8}b", "a\u{8}b"),
            ("a\\nb", "a\nb", "a b"),
            ("a\\rb", "a\rb", "a\rb"),
            ("a\\tb", "a\tb", "a\tb"),
            ("a\\Zb", "a\u{1a}b", "a\u{1a}b"),
            ("a\\\\b", "a\\b", "a\\b"),
            ("a\\%b", "a\\%b", "a\\%b"),
            ("a\\_b", "a\\_b", "a\\_b"),
            ("a\\xb", "axb", "axb"),
            ("a\\", "a\\", "a\\"),
            ("Foo\nBar", "Foo\nBar", "Foo Bar"),
            ("a\\n\\tb\nc", "a\n\tb\nc", "a \tb c"),
            (
                "Ёжик в тумане; ёлка",
                "Ёжик в тумане; ёлка",
                "Ёжик в тумане; ёлка",
            ),
            ("\\n\\t\\\"\\'", "\n\t\"'", " \t\"'"),
        ];

        for (input, expected_unescape, expected_remove) in cases {
            assert_eq!(
                unescape_mysql_string(input),
                *expected_unescape,
                "unescape_mysql_string mismatch for input {input:?}"
            );
            assert_eq!(
                remove_wrong_chars(input),
                *expected_remove,
                "remove_wrong_chars mismatch for input {input:?}"
            );
        }

        // Fast-path (no backslash, no literal newline) inputs must be
        // zero-allocation: Cow::Borrowed all the way through.
        let clean_inputs: &[&str] = &[
            "",
            "hello world",
            "Ёжик в тумане; ёлка",
            "plain ascii text with no escapes",
        ];
        for input in clean_inputs {
            assert!(
                matches!(unescape_mysql_string(input), Cow::Borrowed(_)),
                "expected Cow::Borrowed for unescape_mysql_string({input:?})"
            );
            assert!(
                matches!(remove_wrong_chars(input), Cow::Borrowed(_)),
                "expected Cow::Borrowed for remove_wrong_chars({input:?})"
            );
        }
    }

    // --- parse_lang ---

    #[test]
    fn parse_lang_passthrough_lowercase() {
        assert_eq!(parse_lang("ru"), "ru");
        assert_eq!(parse_lang("be"), "be");
        assert_eq!(parse_lang("uk"), "uk");
    }

    #[test]
    fn parse_lang_uppercase_is_lowercased() {
        assert_eq!(parse_lang("RU"), "ru");
    }

    #[test]
    fn parse_lang_hyphenated_subtag_takes_primary() {
        assert_eq!(parse_lang("ru-RU"), "ru");
    }

    #[test]
    fn parse_lang_underscore_subtag_takes_primary() {
        assert_eq!(parse_lang("ru_RU"), "ru");
    }

    #[test]
    fn parse_lang_tilde_suffix_takes_primary() {
        assert_eq!(parse_lang("ru~1"), "ru");
    }

    #[test]
    fn parse_lang_empty_string() {
        assert_eq!(parse_lang(""), "");
    }

    #[test]
    fn test_fix_annotation_text_remove_extra_spaces() {
        let input = "    ";
        let expected_result = " ";

        let result = fix_annotation_text(input);

        assert_eq!(result, expected_result);
    }

    #[test]
    fn test_fix_annotation_text_replace_br() {
        let input = "a<br>b";
        let expected_result = "a\nb";

        let result = fix_annotation_text(input);

        assert_eq!(result, expected_result);
    }

    #[test]
    fn test_fix_annotation_text_replace_nbsp() {
        let input = "a&nbsp;b";
        let expected_result = "a b";

        let result = fix_annotation_text(input);

        assert_eq!(result, expected_result);
    }

    #[test]
    fn test_fix_annotation_text_replace_unicode_nbsp() {
        let input = "a\u{00A0}b";
        let expected_result = "a b";

        let result = fix_annotation_text(input);

        assert_eq!(result, expected_result);
    }

    #[test]
    fn test_fix_annotation_text_extra_slashes() {
        let input = "a \\n b \\\"";
        let expected_result = "a \n b \"";

        let result = fix_annotation_text(input);

        assert_eq!(result, expected_result);
    }

    #[test]
    fn fix_annotation_text_collapses_double_escaped_crlf() {
        // Dump literal contains `\\r\\n` (doubled backslashes); one MySQL
        // unescape pass correctly yields the literal text `\r\n`, which
        // must then be folded to a real newline.
        let input = "Line1\\\\r\\\\nLine2";
        assert_eq!(fix_annotation_text(input), "Line1\nLine2");
    }

    #[test]
    fn fix_annotation_text_collapses_double_escaped_lone_r() {
        let input = "a\\\\rb";
        assert_eq!(fix_annotation_text(input), "a\nb");
    }

    #[test]
    fn fix_annotation_text_collapses_double_escaped_tab() {
        let input = "a\\\\tb";
        assert_eq!(fix_annotation_text(input), "a\tb");
    }

    #[test]
    fn fix_annotation_text_single_escaped_crlf_still_works() {
        // Regression guard: a normally single-escaped `\r\n` must still
        // become a real newline exactly as before this change.
        let input = "Line1\\r\\nLine2";
        assert_eq!(fix_annotation_text(input), "Line1\nLine2");
    }

    #[test]
    fn collapse_double_escaped_whitespace_leaves_plain_text_unchanged() {
        assert_eq!(
            collapse_double_escaped_whitespace("hello world"),
            "hello world"
        );
        assert!(matches!(
            collapse_double_escaped_whitespace("hello world"),
            Cow::Borrowed(_)
        ));
    }

    #[test]
    fn test_fix_annotation_text_large() {
        let input = "\n    <p class=book>Этот роман уже стал культовым.\n    <p class=book>Это — одна из самых читаемых книг русскоязычного Интернета, по количеству скачивании соперничающая с «Метро 2033» Глуховского и «Мародером» Беркема аль Атоми.\n    <p class=book>Это — лучшая антиутопия о надвигающейся гражданской войне.\n    <p class=book>Ближайшее будущее. Русофобская политика «оранжевых» разрывает Украину надвое. «Западенцы» при поддержке НАТО пытаются силой усмирить Левобережье. Восточная Малороссия отвечает оккупантам партизанской войной. Наступает беспощадная «эпоха мертворожденных»…\n   ";
        let expected_result = "\n Этот роман уже стал культовым.\n Это — одна из самых читаемых книг русскоязычного Интернета, по количеству скачивании соперничающая с «Метро 2033» Глуховского и «Мародером» Беркема аль Атоми.\n Это — лучшая антиутопия о надвигающейся гражданской войне.\n Ближайшее будущее. Русофобская политика «оранжевых» разрывает Украину надвое. «Западенцы» при поддержке НАТО пытаются силой усмирить Левобережье. Восточная Малороссия отвечает оккупантам партизанской войной. Наступает беспощадная «эпоха мертворожденных»…\n ";

        let result = fix_annotation_text(input);

        assert_eq!(result, expected_result);
    }
}
