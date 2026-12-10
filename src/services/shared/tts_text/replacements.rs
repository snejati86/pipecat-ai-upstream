// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::future::{ready, Ready};

use fancy_regex::{Captures, CompileError, Error, Regex, RegexBuilder};

use super::TextTransformError;

enum Part {
    Literal(String),
    Group(usize),
}

fn template(pattern: &Regex, input: &str) -> Result<Vec<Part>, TextTransformError> {
    let mut parts = Vec::new();
    let mut text = String::new();
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            text.push(ch);
            continue;
        }
        let escaped = chars
            .next()
            .ok_or_else(|| TextTransformError::invalid("trailing backslash in replacement"))?;
        let group = match escaped {
            'g' => {
                if chars.next() != Some('<') {
                    return Err(TextTransformError::invalid("expected <group> after \\g"));
                }
                let mut name = String::new();
                loop {
                    match chars.next() {
                        Some('>') => break,
                        Some(c) => name.push(c),
                        None => {
                            return Err(TextTransformError::invalid(
                                "missing > in replacement group",
                            ))
                        }
                    }
                }
                name.parse::<usize>()
                    .ok()
                    .or_else(|| {
                        pattern
                            .capture_names()
                            .position(|n| n == Some(name.as_str()))
                    })
                    .ok_or_else(|| {
                        TextTransformError::invalid(format!("unknown replacement group {name}"))
                    })?
            }
            '0'..='9' => {
                let mut number = String::from(escaped);
                if escaped == '0' {
                    for _ in 0..2 {
                        if let Some(c) = chars.next_if(|c| matches!(c, '0'..='7')) {
                            number.push(c);
                        }
                    }
                    text.push(char::from(u8::from_str_radix(&number, 8).unwrap()));
                    continue;
                }
                if let Some(c) = chars.next_if(char::is_ascii_digit) {
                    number.push(c);
                    if escaped <= '7' && c <= '7' {
                        if let Some(c) = chars.next_if(|c| matches!(c, '0'..='7')) {
                            number.push(c);
                            let octal = u8::from_str_radix(&number, 8).map_err(|_| {
                                TextTransformError::OutOfRange(
                                    "replacement octal escape exceeds 0o377",
                                )
                            })?;
                            text.push(char::from(octal));
                            continue;
                        }
                    }
                }
                number.parse().unwrap()
            }
            _ => {
                let literal = match escaped {
                    'a' => '\x07',
                    'b' => '\x08',
                    'f' => '\x0c',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    'v' => '\x0b',
                    '\\' => '\\',
                    c if c.is_ascii_alphabetic() => {
                        return Err(TextTransformError::invalid(format!(
                            "unknown replacement escape \\{c}"
                        )))
                    }
                    other => {
                        text.push('\\');
                        other
                    }
                };
                text.push(literal);
                continue;
            }
        };
        if group >= pattern.captures_len() {
            return Err(TextTransformError::invalid(format!(
                "unknown replacement group {group}"
            )));
        }
        if !text.is_empty() {
            parts.push(Part::Literal(std::mem::take(&mut text)));
        }
        parts.push(Part::Group(group));
    }
    if !text.is_empty() {
        parts.push(Part::Literal(text));
    }
    Ok(parts)
}

struct Rule {
    pattern: Regex,
    nonempty: Option<Regex>,
    template: Vec<Part>,
}

impl Rule {
    fn new(pattern: &str, replacement: &str) -> Result<Self, TextTransformError> {
        let regex = Regex::new(pattern)?;
        let template = template(&regex, replacement)?;
        // After an empty match Python tries a nonempty alternative at the
        // same position before advancing to the next Unicode character.
        let nonempty = match RegexBuilder::new(&format!(r"\G(?:{pattern})"))
            .find_not_empty(true)
            .build()
        {
            Ok(re) => Some(re),
            Err(Error::CompileError(e)) if matches!(*e, CompileError::PatternCanNeverMatch) => None,
            Err(e) => return Err(e.into()),
        };
        Ok(Self {
            pattern: regex,
            nonempty,
            template,
        })
    }

    fn expand(&self, c: &Captures<'_, str>, output: &mut String) {
        for part in &self.template {
            match part {
                Part::Literal(text) => output.push_str(text),
                Part::Group(group) => {
                    if let Some(m) = c.get(*group) {
                        output.push_str(m.as_str());
                    }
                }
            }
        }
    }

    fn apply(&self, text: &str) -> Result<String, TextTransformError> {
        let mut output = String::with_capacity(text.len());
        let (mut start, mut cursor) = (0, 0);
        while let Some(c) = self.pattern.captures_from_pos(text, cursor)? {
            let matched = c.get(0).unwrap();
            output.push_str(&text[start..matched.start()]);
            self.expand(&c, &mut output);
            start = matched.end();
            cursor = start;
            if matched.as_str().is_empty() {
                if let Some(re) = &self.nonempty {
                    if let Some(c) = re.captures_from_pos(text, start)? {
                        self.expand(&c, &mut output);
                        start = c.get(0).unwrap().end();
                        cursor = start;
                        continue;
                    }
                }
                let Some(next) = text[cursor..].chars().next() else {
                    break;
                };
                cursor += next.len_utf8();
            }
        }
        output.push_str(&text[start..]);
        Ok(output)
    }
}

/// Compile ordered regex substitutions for a TTS registry. Patterns use
/// `fancy_regex` syntax. Templates support Python numbered and named group
/// references, octal escapes and escaped control characters.
pub fn replace_text(
    replacements: Vec<(String, String)>,
) -> Result<impl Fn(String, String) -> Ready<Result<String, TextTransformError>>, TextTransformError>
{
    let rules = replacements
        .into_iter()
        .map(|(pattern, replacement)| Rule::new(&pattern, &replacement))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(move |text: String, _: String| {
        ready(
            rules
                .iter()
                .try_fold(text, |text: String, rule| rule.apply(&text)),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn python_templates_and_substitution_order() {
        type Case = (Vec<(String, String)>, String, String);
        let cases: Vec<Case> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/pipecat_118_replacements.json"
        ))
        .unwrap();
        for (rules, source, expected) in cases {
            let transform = replace_text(rules).unwrap();
            assert_eq!(
                transform(source.clone(), "*".into()).await.unwrap(),
                expected,
                "{source}"
            );
        }
        for (pattern, replacement) in [
            ("[", ""),
            ("(ok)", r"\2"),
            ("x", r"\g<absent>"),
            ("x", r"\z"),
        ] {
            assert!(replace_text(vec![(pattern.into(), replacement.into())]).is_err());
        }
    }
}
