use crate::ids::TokenCount;

const BYTES_PER_TOKEN: usize = 4;

pub fn tokens_of(text: &str) -> TokenCount {
    TokenCount(i64::try_from(text.len().div_ceil(BYTES_PER_TOKEN)).unwrap_or(i64::MAX))
}

pub fn cut_to(text: &str, limit: TokenCount) -> String {
    if tokens_of(text) <= limit {
        return text.to_owned();
    }
    let half = usize::try_from(limit.0).unwrap_or(0) * BYTES_PER_TOKEN / 2;
    let mut head = half.min(text.len());
    while !text.is_char_boundary(head) {
        head -= 1;
    }
    let mut tail = text.len() - half.min(text.len() - head);
    while !text.is_char_boundary(tail) {
        tail += 1;
    }
    let cut = (tail - head).div_ceil(BYTES_PER_TOKEN);
    format!("{}…{cut} tokens truncated…{}", &text[..head], &text[tail..])
}

pub fn on_one_line(text: &str) -> String {
    let mut line = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '\n' => line.push_str("\\n"),
            '\r' => line.push_str("\\r"),
            other => line.push(other),
        }
    }
    line
}

#[cfg(test)]
mod tests;
