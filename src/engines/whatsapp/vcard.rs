//! Turns a received contact card into the one line of text the rest of the
//! Relay (webhooks, history, MCP) carries:
//! `Name · +55 11 99999-0000, +55 11 3333-0000; Other name · +1 555 0100`.
//!
//! The card comes from a stranger, so everything is bounded and reduced to the
//! name and the phone numbers. Nothing else in the vCard is read. A number is
//! shown as written or not at all: it is never cut or partly dropped. When
//! WhatsApp's id for it (`waid`) is another number, both are shown.

use std::collections::HashSet;

const MAX_VCARD_BYTES: usize = 1024 * 1024;
const MAX_LINE_BYTES: usize = 4096;
const MAX_NAME_CHARS: usize = 80;
const MAX_PHONE_CHARS: usize = 30;
const MAX_PHONES: usize = 5;
const MAX_CONTACTS: usize = 10;

/// One card as sent by WhatsApp.
#[derive(Clone, Copy, Default)]
pub struct Card<'a> {
    pub display_name: Option<&'a str>,
    pub vcard: Option<&'a str>,
}

/// Text of a single card; `None` only when there is neither name nor phone.
pub fn card_text(card: Card<'_>) -> Option<String> {
    let parsed = parse(card.vcard.unwrap_or_default());
    let name = parsed
        .full_name
        .map(|n| clean_name(&n))
        .filter(|n| !n.is_empty())
        .or_else(|| card.display_name.map(clean_name))
        .filter(|n| !n.is_empty());
    let mut phones = parsed.phones;
    if parsed.more_phones > 0 {
        phones.push(format!("+{}", parsed.more_phones));
    }
    let phones = phones.join(", ");
    match (name, phones.is_empty()) {
        (Some(name), true) => Some(name),
        (Some(name), false) => Some(format!("{name} · {phones}")),
        (None, false) => Some(format!("· {phones}")),
        (None, true) => None,
    }
}

/// Text of a list of cards, separated by `; `, ending in `+N` when truncated.
/// `title` (WhatsApp's "2 contacts") is used when no card has anything to show.
pub fn cards_text(title: Option<&str>, cards: &[Card<'_>]) -> Option<String> {
    let mut parts: Vec<String> = cards
        .iter()
        .take(MAX_CONTACTS)
        .filter_map(|c| card_text(*c))
        .collect();
    if parts.is_empty() {
        return title.map(clean_name).filter(|t| !t.is_empty());
    }
    let left_out = cards.len().saturating_sub(MAX_CONTACTS);
    if left_out > 0 {
        parts.push(format!("+{left_out}"));
    }
    Some(parts.join("; "))
}

#[derive(Default)]
struct Parsed {
    full_name: Option<String>,
    phones: Vec<String>,
    /// Distinct numbers beyond [`MAX_PHONES`].
    more_phones: usize,
}

fn parse(vcard: &str) -> Parsed {
    let mut parsed = Parsed::default();
    let mut seen: HashSet<String> = HashSet::new();
    for line in unfold(vcard) {
        let Some((head, value)) = split_property(&line.text) else {
            continue;
        };
        let mut params = split_params(head).into_iter();
        let name = property_name(params.next().unwrap_or_default());
        if name.eq_ignore_ascii_case("END") && value.trim().eq_ignore_ascii_case("VCARD") {
            break;
        }
        let is_tel = name.eq_ignore_ascii_case("TEL");
        if !is_tel && !name.eq_ignore_ascii_case("FN") {
            continue;
        }

        let mut waid = None;
        let mut quoted_printable = false;
        let mut latin1 = false;
        for param in params {
            let (key, val) = match param.split_once('=') {
                Some((k, v)) => (k.trim(), v.trim().trim_matches('"')),
                None => ("", param.trim()),
            };
            if key.eq_ignore_ascii_case("waid") {
                let is_number =
                    (8..=15).contains(&val.len()) && val.bytes().all(|b| b.is_ascii_digit());
                waid = is_number.then(|| val.to_string());
            }
            quoted_printable |= val.eq_ignore_ascii_case("QUOTED-PRINTABLE");
            latin1 |= key.eq_ignore_ascii_case("CHARSET") && val.eq_ignore_ascii_case("ISO-8859-1");
        }

        let value = if quoted_printable {
            decode_quoted_printable(value, latin1)
        } else {
            value.to_string()
        };
        let value = unescape(&value);

        if !is_tel {
            parsed.full_name.get_or_insert(value);
            continue;
        }
        // A line that was cut short may have lost part of its number.
        let written = if line.cut {
            None
        } else {
            written_number(&value)
        };
        let Some(phone) = shown_phone(written, waid) else {
            continue;
        };
        // A bare id to be checked does not stand in for the same id written out.
        let key: String = phone
            .chars()
            .filter(|c| c.is_ascii_digit() || *c == '?')
            .collect();
        if !seen.insert(key) {
            continue;
        }
        if parsed.phones.len() < MAX_PHONES {
            parsed.phones.push(phone);
        } else {
            parsed.more_phones += 1;
        }
    }
    parsed
}

struct Number {
    /// As written, ready to show.
    text: String,
    /// Its digits, without the extension or the `00` international prefix.
    digits: String,
    /// The extension as written, or empty.
    extension: String,
    international: bool,
}

/// The number as written, or `None` when it cannot be shown unchanged: it has
/// letters or other text besides an extension, or it is too long.
fn written_number(value: &str) -> Option<Number> {
    let value = value.trim();
    // vCard 4.0: `tel:+55-11-...;ext=1`.
    let value = match value.get(..4) {
        Some(scheme) if scheme.eq_ignore_ascii_case("tel:") => {
            let mut parts = value[4..].split(';');
            let number = parts.next().unwrap_or_default();
            match parts.find_map(|p| p.strip_prefix("ext=")) {
                Some(ext) => format!("{number} ext {ext}"),
                None => number.to_string(),
            }
        }
        _ => value.to_string(),
    };
    let normal: String = value
        .chars()
        .filter(|c| c.is_whitespace() || (!c.is_control() && !is_hidden(*c)))
        .map(plain_phone_char)
        .collect();
    let text = collapse_spaces(&normal);
    if text.chars().count() > MAX_PHONE_CHARS {
        return None;
    }
    let lower = text.to_ascii_lowercase();
    let main_len = ["ext.", "ext", "ramal", "x"]
        .iter()
        .find_map(|mark| {
            let at = lower.find(mark)?;
            let ext = lower[at + mark.len()..].trim_start();
            (!ext.is_empty() && ext.bytes().all(|b| b.is_ascii_digit())).then_some(at)
        })
        .unwrap_or(text.len());
    let (main, extension) = text.split_at(main_len);
    if !main
        .chars()
        .all(|c| c.is_ascii_digit() || "+-(). *#".contains(c))
    {
        return None;
    }
    let all: String = main.chars().filter(char::is_ascii_digit).collect();
    // The sign or the `00` may come inside parentheses: `(+47) ...`.
    let prefixed = all.starts_with("00");
    let digits = if prefixed { all[2..].to_string() } else { all };
    let international = prefixed || main.contains('+');
    let extension = extension.to_string();
    (!digits.is_empty()).then_some(Number {
        digits,
        extension,
        international,
        text,
    })
}

/// What to show for one TEL, given WhatsApp's own id for it (`waid`).
fn shown_phone(written: Option<Number>, waid: Option<String>) -> Option<String> {
    let Some(waid) = waid else {
        return written.map(|number| number.text);
    };
    let Some(number) = written else {
        // Something was written that cannot be shown: the id may not be it.
        return Some(format!("(WhatsApp: +{waid}?)"));
    };
    Some(match compare(&number, &waid) {
        Match::Same if number.international => number.text,
        Match::Same | Match::NinthDigit => format!("+{waid} {}", number.extension)
            .trim_end()
            .to_string(),
        Match::Different => format!("{} (WhatsApp: +{waid})", number.text),
    })
}

enum Match {
    Same,
    /// Same Brazilian mobile, one side without the ninth digit: the id is right.
    NinthDigit,
    Different,
}

/// A closed rule: the numbers are the same only if the digits are equal (a
/// national one may lack Brazil's `55` and carry a trunk `0`), or differ by
/// Brazil's ninth digit alone. Anything else counts as two numbers.
fn compare(number: &Number, waid: &str) -> Match {
    let digits = number.digits.as_str();
    let mut full = vec![digits.to_string()];
    if !number.international {
        let area = digits.strip_prefix('0').unwrap_or(digits);
        if matches!(area.len(), 10 | 11) {
            full.push(format!("55{area}"));
        }
    }
    if full.iter().any(|n| n == waid) {
        Match::Same
    } else if full.iter().any(|n| ninth_digit_apart(n, waid)) {
        Match::NinthDigit
    } else {
        Match::Different
    }
}

/// Whether two full Brazilian numbers of the same area differ only by the `9`
/// added to mobiles (old mobiles start with 6 to 9; landlines never gained one).
fn ninth_digit_apart(a: &str, b: &str) -> bool {
    fn gained(long: &str, short: &str) -> bool {
        long.len() == 9
            && long.strip_prefix('9') == Some(short)
            && matches!(short.as_bytes().first(), Some(b'6'..=b'9'))
    }
    if !a.starts_with("55") || a.len() < 4 || b.len() < 4 || a[..4] != b[..4] {
        return false;
    }
    gained(&a[4..], &b[4..]) || gained(&b[4..], &a[4..])
}

/// Digits of other scripts become ASCII, as do the full-width plus and the
/// typographic dashes; anything else is left for the caller to judge.
fn plain_phone_char(c: char) -> char {
    // The zero of each run of ten decimal digits.
    const ZEROS: [u32; 37] = [
        0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6,
        0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0,
        0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xAA50,
        0xABF0, 0xFF10, 0x104A0, 0x10D30,
    ];
    let code = u32::from(c);
    let digit = if (0x1D7CE..=0x1D7FF).contains(&code) {
        Some((code - 0x1D7CE) % 10)
    } else {
        ZEROS
            .iter()
            .find_map(|zero| code.checked_sub(*zero).filter(|d| *d < 10))
    };
    match c {
        _ if digit.is_some() => char::from_digit(digit.unwrap_or_default(), 10).unwrap_or(c),
        '\u{FF0B}' => '+',
        '\u{FF08}' => '(',
        '\u{FF09}' => ')',
        '\u{2010}'..='\u{2015}' | '\u{2212}' | '\u{FF0D}' => '-',
        _ if c.is_whitespace() => ' ',
        _ => c,
    }
}

struct Line {
    text: String,
    /// Part of the line did not fit and was left out.
    cut: bool,
}

fn property_name(head: &str) -> &str {
    // `item1.TEL` is the property TEL in the group `item1`.
    head.rsplit('.').next().unwrap_or_default().trim()
}

/// Whether the line is one of the properties read here; `None` while its name
/// is still incomplete.
fn is_read(line: &str) -> Option<bool> {
    let end = line.find([':', ';'])?;
    let name = property_name(&line[..end]);
    Some(
        ["FN", "TEL", "END"]
            .iter()
            .any(|p| name.eq_ignore_ascii_case(p)),
    )
}

/// The FN, TEL and END lines, with folded lines (RFC 6350) and quoted-printable
/// soft breaks (vCard 2.1) joined. Other properties, such as a large PHOTO, are
/// passed over without being kept. Linear in the input, which is capped.
fn unfold(vcard: &str) -> Vec<Line> {
    struct Open {
        line: Line,
        read: Option<bool>,
        quoted_printable: bool,
        ends_with_equals: bool,
    }
    fn append(open: &mut Open, chunk: &str) {
        open.ends_with_equals = chunk.ends_with('=');
        if open.read == Some(false) {
            return;
        }
        let room = MAX_LINE_BYTES.saturating_sub(open.line.text.len());
        let fits = truncate_bytes(chunk, room);
        open.line.cut |= fits.len() < chunk.len();
        open.line.text.push_str(fits);
        if open.read.is_none() {
            open.read = is_read(&open.line.text);
        }
    }
    fn close(open: Option<Open>, lines: &mut Vec<Line>) {
        if let Some(open) = open
            && open.read != Some(false)
        {
            lines.push(open.line);
        }
    }

    let text = truncate_bytes(vcard, MAX_VCARD_BYTES);
    let mut lines = Vec::new();
    let mut open: Option<Open> = None;
    for raw in text.split(['\r', '\n']).filter(|l| !l.is_empty()) {
        if let Some(current) = open.as_mut() {
            let soft_break = current.quoted_printable && current.ends_with_equals;
            let folded = raw.starts_with([' ', '\t']);
            if soft_break || folded {
                if soft_break && current.line.text.ends_with('=') {
                    current.line.text.pop();
                }
                append(current, if folded { &raw[1..] } else { raw });
                continue;
            }
        }
        close(open.take(), &mut lines);
        let mut next = Open {
            line: Line {
                text: String::new(),
                cut: false,
            },
            read: None,
            quoted_printable: raw
                .as_bytes()
                .windows(16)
                .any(|w| w.eq_ignore_ascii_case(b"QUOTED-PRINTABLE")),
            ends_with_equals: false,
        };
        append(&mut next, raw);
        open = Some(next);
    }
    // The size cap may have cut the last line in the middle of a number.
    if text.len() < vcard.len()
        && let Some(current) = open.as_mut()
    {
        current.line.cut = true;
    }
    close(open, &mut lines);
    lines
}

/// Splits `NAME;params:value` at the first colon outside quotes.
fn split_property(line: &str) -> Option<(&str, &str)> {
    let mut quoted = false;
    for (i, c) in line.char_indices() {
        match c {
            '"' => quoted = !quoted,
            ':' if !quoted => return Some((&line[..i], &line[i + 1..])),
            _ => {}
        }
    }
    None
}

/// Splits `NAME;a=1;b="x;y"` at the semicolons outside quotes.
fn split_params(head: &str) -> Vec<&str> {
    let mut quoted = false;
    head.split(|c| {
        quoted ^= c == '"';
        c == ';' && !quoted
    })
    .collect()
}

fn decode_quoted_printable(value: &str, latin1: bool) -> String {
    let input = value.as_bytes();
    let hex = |b: u8| (b as char).to_digit(16);
    let mut out = Vec::with_capacity(input.len());
    let mut i = 0;
    while i < input.len() {
        if input[i] == b'='
            && let (Some(high), Some(low)) = (
                input.get(i + 1).copied().and_then(hex),
                input.get(i + 2).copied().and_then(hex),
            )
        {
            out.push((high * 16 + low) as u8);
            i += 3;
        } else {
            out.push(input[i]);
            i += 1;
        }
    }
    if latin1 {
        out.into_iter().map(char::from).collect()
    } else {
        String::from_utf8_lossy(&out).into_owned()
    }
}

fn unescape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n' | 'N') => out.push(' '),
            Some(escaped @ (',' | ';' | ':' | '\\')) => out.push(escaped),
            Some(other) => out.extend(['\\', other]),
            None => out.push('\\'),
        }
    }
    out
}

/// Invisible and text-direction characters, which can disguise what is shown.
fn is_hidden(c: char) -> bool {
    matches!(c,
        '\u{00AD}' | '\u{034F}' | '\u{061C}' | '\u{115F}' | '\u{1160}' | '\u{17B4}' | '\u{17B5}'
        | '\u{180B}'..='\u{180F}' | '\u{200B}'..='\u{200F}' | '\u{202A}'..='\u{202E}'
        | '\u{2060}'..='\u{206F}' | '\u{3164}' | '\u{FE00}'..='\u{FE0E}' | '\u{FEFF}'
        | '\u{FFA0}' | '\u{FFF0}'..='\u{FFFB}' | '\u{1D173}'..='\u{1D17A}'
        | '\u{E0000}'..='\u{E0FFF}')
}

/// Characters that separate the parts of the output, or quote text: a name must
/// not be able to pass for another card or for a number.
fn is_structural(c: char) -> bool {
    matches!(
        c,
        '·' | '\u{0387}'
            | '\u{037E}'
            | '\u{2022}'
            | '\u{2027}'
            | '\u{2219}'
            | '\u{22C5}'
            | '\u{2E31}'
            | '\u{30FB}'
            | '\u{A78F}'
            | '\u{FF1B}'
            | '\u{FF65}'
            | ';'
            | '['
            | ']'
            | '"'
            | '`'
    )
}

fn collapse_spaces(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn clean_name(name: &str) -> String {
    let visible: String = name
        .chars()
        .map(|c| {
            if c.is_whitespace() || is_structural(c) {
                ' '
            } else {
                c
            }
        })
        .filter(|c| !c.is_control() && !is_hidden(*c))
        .take(MAX_NAME_CHARS * 8)
        .collect();
    let short: String = collapse_spaces(&visible)
        .chars()
        .take(MAX_NAME_CHARS)
        .collect();
    short.trim_end().to_string()
}

fn truncate_bytes(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(display_name: &str, vcard: &str) -> Option<String> {
        card_text(Card {
            display_name: Some(display_name),
            vcard: Some(vcard),
        })
    }

    fn wrap(body: &str) -> String {
        format!("BEGIN:VCARD\r\nVERSION:3.0\r\n{body}\r\nEND:VCARD\r\n")
    }

    fn of(body: &str) -> String {
        text("Maria Souza", &wrap(body)).unwrap()
    }

    #[test]
    fn name_and_phone_from_a_whatsapp_card() {
        let card = wrap(
            "N:Souza;Maria;;;\r\nFN:Maria Souza\r\nitem1.TEL;waid=5511999990000:+55 11 99999-0000\r\nitem1.X-ABLabel:Celular",
        );
        assert_eq!(
            text("Maria", &card).as_deref(),
            Some("Maria Souza · +55 11 99999-0000")
        );
    }

    #[test]
    fn several_phones_each_once() {
        let body = "TEL;type=CELL;waid=5511999990000:+55 11 99999-0000\n\
                    TEL;TYPE=HOME:+55 11 99999-0001\n\
                    TEL;type=WORK:+5511999990000";
        assert_eq!(
            of(body),
            "Maria Souza · +55 11 99999-0000, +55 11 99999-0001"
        );
    }

    #[test]
    fn folded_lines_with_space_or_tab() {
        let body = "FN:Maria\r\n  Souza\r\nTE\r\n L;type=CELL;\r\n\twaid=5511999990000:+55 11 99999\r\n -0000";
        assert_eq!(of(body), "Maria Souza · +55 11 99999-0000");
    }

    #[test]
    fn written_number_against_the_whatsapp_id() {
        for (written, waid, shown) in [
            ("+55 11 99999-0000", "5511999990000", "+55 11 99999-0000"),
            ("0055 11 99999-0000", "5511999990000", "0055 11 99999-0000"),
            ("+1 415 555 0100", "14155550100", "+1 415 555 0100"),
            ("(11) 99999-0000", "5511999990000", "+5511999990000"),
            ("011 99999-0000", "5511999990000", "+5511999990000"),
            ("55 11 99999-0000", "5511999990000", "+5511999990000"),
            ("(11) 3333-0000", "551133330000", "+551133330000"),
            ("(11) 99999-0000", "551199990000", "+551199990000"),
            ("(11) 9999-0000", "5511999990000", "+5511999990000"),
            ("+55 11 99999-0000", "551199990000", "+551199990000"),
            ("+55 11 9999-0000", "5511999990000", "+5511999990000"),
            ("(11) 8888-0000", "5511988880000", "+5511988880000"),
            (
                "(11) 93333-0000",
                "551133330000",
                "(11) 93333-0000 (WhatsApp: +551133330000)",
            ),
            (
                "(11) 3333-0000",
                "5511933330000",
                "(11) 3333-0000 (WhatsApp: +5511933330000)",
            ),
            (
                "(11) 99999-0000",
                "5521999990000",
                "(11) 99999-0000 (WhatsApp: +5521999990000)",
            ),
            (
                "+55 11 99999-0000",
                "5521999990000",
                "+55 11 99999-0000 (WhatsApp: +5521999990000)",
            ),
            (
                "99999-0000",
                "5511999990000",
                "99999-0000 (WhatsApp: +5511999990000)",
            ),
            (
                "9999-0000",
                "5511999990000",
                "9999-0000 (WhatsApp: +5511999990000)",
            ),
            ("0000", "5511999990000", "0000 (WhatsApp: +5511999990000)"),
            (
                "(+47) 99999-0000",
                "5547999990000",
                "(+47) 99999-0000 (WhatsApp: +5547999990000)",
            ),
            (
                "(00 47) 99999-0000",
                "5547999990000",
                "(00 47) 99999-0000 (WhatsApp: +5547999990000)",
            ),
            (
                "(+55) 47 99999-0000",
                "5547999990000",
                "(+55) 47 99999-0000",
            ),
            (
                "+47 99999-0000",
                "5547999990000",
                "+47 99999-0000 (WhatsApp: +5547999990000)",
            ),
            (
                "+11 99999-0000",
                "5511999990000",
                "+11 99999-0000 (WhatsApp: +5511999990000)",
            ),
            (
                "(11) 99999-0000",
                "4911999990000",
                "(11) 99999-0000 (WhatsApp: +4911999990000)",
            ),
            (
                "(415) 555-0100",
                "14155550100",
                "(415) 555-0100 (WhatsApp: +14155550100)",
            ),
            (
                "+44 (0)20 7946 0000",
                "442079460000",
                "+44 (0)20 7946 0000 (WhatsApp: +442079460000)",
            ),
            (
                "(11) 99999-0000 ext 12",
                "5511999990000",
                "+5511999990000 ext 12",
            ),
            (
                "+55 11 3333-0000 ramal 12",
                "551133330000",
                "+55 11 3333-0000 ramal 12",
            ),
            (
                "(11) 99999-0000 x12",
                "5521888880000",
                "(11) 99999-0000 x12 (WhatsApp: +5521888880000)",
            ),
            (
                "+55 11 9\u{FF19}999-0000",
                "5511999990000",
                "+55 11 99999-0000",
            ),
            (
                "+1 800 FLOWERS",
                "5511999990000",
                "(WhatsApp: +5511999990000?)",
            ),
            (
                "+55 11 99999-0000 cel",
                "5511999990000",
                "(WhatsApp: +5511999990000?)",
            ),
            (
                "+5 5 1 1 9 9 9 9 9 0 0 0 0 1 2 3 4 5",
                "5511999990000",
                "(WhatsApp: +5511999990000?)",
            ),
            ("", "5511999990000", "(WhatsApp: +5511999990000?)"),
            ("(11) 99999-0000", "", "(11) 99999-0000"),
            ("+1 800 FLOWERS", "", ""),
        ] {
            let id = if waid.is_empty() {
                String::new()
            } else {
                format!(";waid={waid}")
            };
            let expected = match shown {
                "" => "Maria Souza".to_string(),
                shown => format!("Maria Souza · {shown}"),
            };
            assert_eq!(
                of(&format!("tel;TYPE=CELL{id}:{written}")),
                expected,
                "{written} / {waid}"
            );
        }
        assert_eq!(
            of("TEL;X=\"a;waid=5521888880000\":(11) 99999-0000"),
            "Maria Souza · (11) 99999-0000"
        );
    }

    #[test]
    fn a_number_is_never_altered() {
        assert_eq!(
            of("TEL:+55 11 9\u{FF19}999-0000"),
            "Maria Souza · +55 11 99999-0000"
        );
        assert_eq!(
            of("TEL:\u{202D}\u{FF0B}\u{665}\u{665} 11 3333\u{2011}0000\u{202C}"),
            "Maria Souza · +55 11 3333-0000"
        );
        for written in [
            "+1 800 FLOWERS",
            "+5 5 1 1 9 9 9 9 9 0 0 0 0 1 2 3 4 5",
            "3333-0000 / 4444-0000",
            "+55 11 \u{2460}333-0000",
        ] {
            assert_eq!(of(&format!("TEL:{written}")), "Maria Souza", "{written}");
            assert_eq!(
                of(&format!("TEL;waid=5521888880000:{written}")),
                "Maria Souza · (WhatsApp: +5521888880000?)",
                "{written}"
            );
        }
        for written in [
            "+55 11 3333-0000 ext 12",
            "+55 11 3333-0000 x12",
            "+55 11 3333-0000 ramal 12",
        ] {
            assert_eq!(
                of(&format!("TEL:{written}")),
                format!("Maria Souza · {written}")
            );
        }
        assert_eq!(
            of("TEL;VALUE=uri:tel:+55-11-99999-0000;ext=12"),
            "Maria Souza · +55-11-99999-0000 ext 12"
        );
        // A line too long to be read whole gives no partial number.
        let long = format!("TEL;X={}:+5511999990000", "a".repeat(MAX_LINE_BYTES - 15));
        assert_eq!(of(&long), "Maria Souza");
    }

    #[test]
    fn same_waid_with_different_numbers_shows_both() {
        let body = "TEL;waid=5521888880000:+55 11 99999-0000\n\
                    TEL;waid=5521888880000:+55 21 88888-0000";
        assert_eq!(
            of(body),
            "Maria Souza · +55 11 99999-0000 (WhatsApp: +5521888880000), +55 21 88888-0000"
        );
    }

    #[test]
    fn more_than_five_phones_are_counted() {
        let many: Vec<String> = (0..8).map(|i| format!("TEL:+551199999000{i}")).collect();
        let out = of(&many.join("\n"));
        assert_eq!(out.matches("+55").count(), 5);
        assert!(out.ends_with("+5511999990004, +3"));
    }

    #[test]
    fn a_large_photo_does_not_hide_the_phone() {
        let line = "A".repeat(70);
        for photo in ["A".repeat(200_000), format!("{line}\r\n ").repeat(3000)] {
            let body = format!("PHOTO;ENCODING=b:{photo}\r\nTEL:+5511999990000");
            assert_eq!(of(&body), "Maria Souza · +5511999990000");
        }
    }

    #[test]
    fn a_name_cannot_pass_for_a_number_or_another_card() {
        assert_eq!(
            of(
                "FN:Ana · \u{2022} \u{FF1B}\u{37E}\u{FF65}\u{2E31}\u{A78F} +5521888880000\\; [contato] \"\"\" ```Bia\r\nTEL:+5511999990000"
            ),
            "Ana +5521888880000 contato Bia · +5511999990000"
        );
    }

    #[test]
    fn vcard_4_uri_and_vcard_2_1_bare_params() {
        assert_eq!(
            of("TEL;VALUE=uri;TYPE=\"voice,cell\":tel:+55-11-99999-0000"),
            "Maria Souza · +55-11-99999-0000"
        );
        assert_eq!(
            of("TEL;CELL;PREF:+5511999990000"),
            "Maria Souza · +5511999990000"
        );
    }

    #[test]
    fn escapes_and_quoted_printable() {
        assert_eq!(of("FN:Souza\\, Maria\\nB"), "Souza, Maria B");
        assert_eq!(
            of("FN;CHARSET=UTF-8;ENCODING=QUOTED-PRINTABLE:Jo=C3=A3o da=\r\n =20Silva"),
            "João da Silva"
        );
        assert_eq!(of("FN;CHARSET=ISO-8859-1;QUOTED-PRINTABLE:Jo=E3o"), "João");
    }

    #[test]
    fn name_and_phone_fallbacks() {
        assert_eq!(of("TEL:+5511999990000"), "Maria Souza · +5511999990000");
        assert_eq!(of("EMAIL:maria@example.com\r\nADR:;;Rua A"), "Maria Souza");
        assert_eq!(
            text("", &wrap("TEL:+5511999990000")).as_deref(),
            Some("· +5511999990000")
        );
        assert_eq!(card_text(Card::default()), None);
        assert_eq!(text(" ", "not a card"), None);
    }

    #[test]
    fn one_clean_line_within_limits() {
        let out = of("FN:Maria\u{202E}\u{200B}\u{7}\u{2028}Souza\\nX");
        assert_eq!(out, "Maria Souza X");
        let long = of(&format!("FN:{}", "a".repeat(500)));
        assert_eq!(long.len(), 80);
        assert!(!of("TEL:+55\u{1b}[31m11").contains('\u{1b}'));
    }

    #[test]
    fn contact_lists_say_how_many_were_left_out() {
        let card = wrap("TEL:+5511999990000");
        let one = Card {
            display_name: Some("Maria Souza"),
            vcard: Some(&card),
        };
        assert_eq!(
            cards_text(Some("2 contacts"), &[one, one]).as_deref(),
            Some("Maria Souza · +5511999990000; Maria Souza · +5511999990000")
        );
        let out = cards_text(None, &[one; 13]).unwrap();
        assert_eq!(out.matches("Maria Souza").count(), 10);
        assert!(out.ends_with("; +3"));
        assert_eq!(
            cards_text(Some("2 contacts"), &[]).as_deref(),
            Some("2 contacts")
        );
    }

    #[test]
    fn malformed_or_huge_input_is_safe() {
        for junk in [
            "",
            ":",
            "TEL",
            "TEL:",
            "\r\n \t",
            " TEL:1",
            "TEL;waid=:x",
            "TEL:tel:",
            "TEL:té",
            "FN;QUOTED-PRINTABLE:=",
            "FN;QUOTED-PRINTABLE:=é=4",
            "FN:\\",
            "TEL;TYPE=\":+1",
        ] {
            let _ = text("x", junk);
        }
        let started = std::time::Instant::now();
        for huge in [
            format!("TEL:{}", "1".repeat(5_000_000)),
            "TEL:+5511999990000\n".repeat(200_000),
            format!("TEL{}:1", ";".repeat(1_000_000)),
            "TEL:+1\n".repeat(200_000),
            format!("FN;QUOTED-PRINTABLE:{}", "a=\n".repeat(500_000)),
            format!("FN:a{}", "\n é".repeat(500_000)),
            "é".repeat(1_000_000),
        ] {
            let out = text("Maria Souza", &huge).unwrap();
            assert!(out.len() < 400);
        }
        assert!(started.elapsed() < std::time::Duration::from_secs(20));
    }
}
