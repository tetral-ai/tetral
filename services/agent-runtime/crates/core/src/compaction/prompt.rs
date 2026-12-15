const FIRST_SUMMARY: &str = include_str!("prompt/first_summary.txt");
const LATER_SUMMARY: &str = include_str!("prompt/later_summary.txt");
const TEMPLATE_OPENS: &str = "<template>";
const TEMPLATE_CLOSES: &str = "</template>";
const HEADING_MARK: &str = "##";

pub const REMINDER: &str = "The previous response did not fill in the required summary template. Do not call tools. Return the summary as text using the exact section headings from the template.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checkpoint {
    Absent,
    Present,
}

pub fn summary_prompt(checkpoint: Checkpoint) -> &'static str {
    match checkpoint {
        Checkpoint::Absent => FIRST_SUMMARY,
        Checkpoint::Present => LATER_SUMMARY,
    }
    .trim_end_matches('\n')
}

fn headings() -> impl Iterator<Item = &'static str> {
    FIRST_SUMMARY
        .lines()
        .skip_while(|line| *line != TEMPLATE_OPENS)
        .take_while(|line| *line != TEMPLATE_CLOSES)
        .filter(|line| line.starts_with(HEADING_MARK))
}

pub fn is_usable(reply: &str) -> bool {
    reply
        .lines()
        .map(str::trim)
        .any(|line| headings().any(|heading| heading == line))
}

#[cfg(test)]
mod tests;
