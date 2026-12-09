interface FinishedTask {
  status: string;
  error?: string;
  errors?: number;
  result?: { errors?: unknown } | null;
}

/** What to tell the reader about a failed or cancelled task: its explicit error, then its recorded error count, then the status. */
export function taskFailureMessage(task: FinishedTask): string {
  if (task.error) return task.error;
  const count = [task.result?.errors, task.errors].find((n): n is number => typeof n === "number" && n > 0);
  if (task.status === "failed" && count) return `Task failed with ${count} error${count === 1 ? "" : "s"}`;
  return `Task ${task.status}`;
}
