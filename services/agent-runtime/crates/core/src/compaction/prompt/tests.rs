use super::*;

const HEADINGS: [&str; 10] = [
    "## Objective",
    "## Requirements",
    "## Decisions",
    "## Work State",
    "### Completed",
    "### Active",
    "### Blocked",
    "## Next Move",
    "## Relevant Files",
    "## Important Context",
];

#[test]
fn the_template_has_ten_headings_and_both_prompts_end_in_the_same_shared_paragraphs() {
    let first = summary_prompt(Checkpoint::Absent);
    let later = summary_prompt(Checkpoint::Present);
    let shared = "Summarize only what the user and the assistant said and did.";
    let tail = |prompt: &'static str| prompt.split_once(shared).map(|(_, tail)| tail);
    assert_eq!(
        (
            headings().collect::<Vec<_>>(),
            first.split_once("\n\n").map(|(opening, _)| opening),
            later.split_once("\n\n").map(|(opening, _)| opening),
            tail(first) == tail(later),
            tail(first).map(|tail| tail.ends_with(
                "\n\nDo not continue the task or call tools.\n\nReturn only the structured summary in the requested format. Do not include a preamble, explanation, or other commentary."
            )),
            later.matches(shared).count(),
        ),
        (
            HEADINGS.to_vec(),
            Some(
                "You MUST summarize the conversation above into a structured summary that will be given to another agent to resume the work."
            ),
            Some(
                "Update the existing checkpoint in the conversation above into one consolidated summary."
            ),
            true,
            Some(true),
            1,
        )
    );
}

#[test]
fn a_reply_is_usable_when_one_of_its_lines_is_a_heading_of_the_template() {
    let replies = [
        "## Objective\n- ship it",
        "Here is the summary.\n\n   ### Blocked  \n- (none)",
        "\t## Important Context",
        "## Next Move",
        "",
        "   \n\n",
        "The summary has an ## Objective section.",
        "## Objectives",
        "# Objective",
        "##Objective",
        "## objective",
        "<template>",
        "Break the objective into smaller goals and report which are completed, which are being worked on, and which are blocked.",
        "- `[file or directory path]`: [brief reason it matters]",
    ];
    assert_eq!(
        replies.map(is_usable),
        [
            true, true, true, true, false, false, false, false, false, false, false, false, false,
            false
        ]
    );
}
