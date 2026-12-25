import { useRequestJournal } from "../../requestJournal";
import { identity, type Attempt } from "./submission";

export function useJournal(resource: string) {
  return useRequestJournal<Attempt>("fleet-attempts", [resource], identity, a =>
    typeof a.hash === "string" && Number.isFinite(a.created) && typeof a.id === "string" &&
    (a.version === undefined || Number.isSafeInteger(a.version)));
}
