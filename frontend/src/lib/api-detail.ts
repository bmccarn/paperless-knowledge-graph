/** Where FastAPI says a rejected value came from; the reason leads with the field, not this. */
const LOCATIONS = ["body", "query", "path", "header", "cookie"];

/** One reason per rejected field, e.g. "question: Field required". Leaves out the item's `input`; the request models have no custom validators whose message could repeat it. */
function validationReasons(items: unknown[]) {
  const reasons: string[] = [];
  for (const item of items) {
    const { loc, msg: raw, type } = (item ?? {}) as { loc?: unknown; msg?: unknown; type?: unknown };
    if (typeof raw !== "string" || !raw) continue;
    // Pydantic's UUID message ends with the rejected character ("found `x` at 0"), so keep only the rule.
    const msg = type === "uuid_parsing" ? raw.split(",")[0] : raw;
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
    if (typeof body?.detail === "string") return body.detail.slice(0, 1200);
    if (Array.isArray(body?.detail)) return validationReasons(body.detail);
  } catch {
    // Non-JSON upstream failures still retain their HTTP status.
  }
  return "";
}

// trial
