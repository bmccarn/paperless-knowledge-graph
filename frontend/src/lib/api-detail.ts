/** Where FastAPI says a rejected value came from; the reason leads with the field, not this. */
const LOCATIONS = ["body", "query", "path", "header", "cookie"];

/** One reason per rejected field, e.g. "question: Field required". Never the submitted `input`. */
function validationReasons(items: unknown[]) {
  const reasons: string[] = [];
  for (const item of items) {
    const { loc, msg } = (item ?? {}) as { loc?: unknown; msg?: unknown };
    if (typeof msg !== "string" || !msg) continue;
    const path = Array.isArray(loc) ? loc.filter((part) => typeof part === "string" || typeof part === "number") : [];
    if (LOCATIONS.includes(path[0] as string)) path.shift();
    reasons.push(path.length ? `${path.join(".")}: ${msg}` : msg);
  }
  return reasons.join("; ");
}

/** The error response's `detail` as text (a string, or the reasons of a validation array), or "" when it has none. */
export async function rejectionDetail(res: Response) {
  try {
    const body = await res.json();
    const detail = typeof body?.detail === "string" ? body.detail : Array.isArray(body?.detail) ? validationReasons(body.detail) : "";
    return detail.slice(0, 1200);
  } catch {
    // Non-JSON upstream failures still retain their HTTP status.
  }
  return "";
}
