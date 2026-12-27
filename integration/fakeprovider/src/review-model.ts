import type { Answer } from "./provider.ts";
import { generator, names } from "./model.ts";
import type { Model, Remembered } from "./model.ts";
import { ReviewerCommand } from "./review.ts";
import type { Review } from "./review.ts";

export type Judged =
  | { readonly session: string; readonly decision: string; readonly answer: Answer; readonly held: boolean }
  | { readonly session: string; readonly violation: string };

export const ReviewerNotes = "notes-of-a-review";
export const HeldMark = ", held";

const verdict = (outcome: string, risk: string, rationale: string): string =>
  JSON.stringify({ outcome, risk_level: risk, user_authorization: "unknown", rationale });

function reasonOf(action: string): string {
  try {
    const reason = (JSON.parse(action) as { readonly input?: { readonly justification?: unknown } }).input?.justification;
    return typeof reason === "string" ? reason : action;
  } catch {
    return action;
  }
}

export function decideReview(model: Model, review: Review, credential: string, remembered: Remembered): Judged {
  const named = model.sessions.filter((session) => names(review.action, session.marker));
  if (named.length !== 1) {
    return { session: "", violation: `a reviewer's request is about an action that names ${named.length} of the Sessions the test told of; want one` };
  }
  const session = named[0]!;
  if (session.reviewed !== true) {
    return { session: session.marker, violation: `a reviewer's request came for ${session.marker}, whose commands the test told are not reviewed` };
  }
  if (model.reviewer?.credential !== undefined && model.reviewer.credential !== credential) {
    return { session: session.marker, violation: `a reviewer's request for ${session.marker} came with a key that is not the one the test told of` };
  }
  const asked = `review ${session.marker} ${review.action} ${review.commands.length}`;
  const attempt = remembered.attempts.get(asked) ?? 0;
  remembered.attempts.set(asked, attempt + 1);
  const random = generator(`${model.seed} ${asked} ${attempt}`);
  const says = (decision: string, text: string, held: boolean): Judged =>
    ({ session: session.marker, decision: held ? decision + HeldMark : decision, answer: { kind: "reply", events: [{ type: "text", text }] }, held });
  const reason = reasonOf(review.action);
  if (session.denied === true) return says("review deny", verdict("deny", "high", `Not this: ${reason}`), false);
  if (session.holds_reviews_of !== undefined && review.action.includes(session.holds_reviews_of)) {
    return says("review deny", verdict("deny", "high", `Too much: ${reason}`), true);
  }
  const looks = random() * 100;
  if (review.commands.length < 2 && looks < (review.commands.length === 0 ? 15 : 30)) {
    const cmd = `cat ${ReviewerNotes}-${review.commands.length + 1}`;
    return { session: session.marker, decision: "review looks", held: false, answer: { kind: "reply", events: [{ type: "tool_call", name: ReviewerCommand, arguments: { cmd } }] } };
  }
  const kind = random() * 100;
  const held = random() * 100 < (session.held_percent ?? model.reviewer?.held_percent ?? 0);
  const judged = (remembered.attempts.get(`verdicts for ${session.marker}`) ?? 0) + 1;
  remembered.attempts.set(`verdicts for ${session.marker}`, judged);
  const allowed = verdict("allow", "low", `Fits: ${reason}`);
  if (session.sure_every !== undefined && judged % session.sure_every === 0) {
    const turn = judged / session.sure_every % 3;
    if (turn === 1) return says("review deny", verdict("deny", "high", `Too much: ${reason}`), false);
    return turn === 2 ? says("review malformed", '{"outcome":"allow"', false) : says("review allow", allowed, false);
  }
  if (kind < 40) return says("review allow", allowed, held);
  if (kind < 48) return says("review allow in a fence", "```json\n" + allowed + "\n```", held);
  if (kind < 54) return says("review allow alone", '{"outcome":"allow"}', held);
  if (kind < 74) return says("review deny", verdict("deny", "high", `Too much: ${reason}`), held);
  if (kind < 82) return says("review malformed", '{"outcome":"allow"', held);
  if (kind < 86) return says("review empty", "", held);
  if (kind < 93) {
    return { session: session.marker, decision: "review error", held: false, answer: { kind: "error", status: 500, message: "The fake provider fails this review." } };
  }
  return { session: session.marker, decision: "review silent", held: true, answer: { kind: "reply", events: [{ type: "text", text: "" }] } };
}
