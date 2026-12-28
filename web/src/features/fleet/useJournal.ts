import { useRequestJournal } from "../../composables/requestJournal";
import type { Request } from "../../request";
import { submitWrite } from "../../composables/workspaceActions";
import { identity, type Attempt } from "./submission";

export function useJournal(resource: string, api: Request, signal: AbortSignal) {
  const { entries, journal } = useRequestJournal<Attempt>("fleet-attempts", [resource], identity, a =>
    typeof a.hash === "string" && Number.isFinite(a.created) && typeof a.id === "string" &&
    (a.version === undefined || Number.isSafeInteger(a.version)));
  // Do not abort an issued write. Its acknowledgement belongs to the session
  // even after the view that sent it has gone away.
  const post = <T>(body: unknown) => submitWrite(() => api<T>(resource, "POST", body));
  return { entries, journal: Object.assign(journal, { post, signal }) };
}
