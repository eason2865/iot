import catalog from "../../internal/iam/permissions.json" with { type: "json" };
import { locale } from "./i18n.ts";
import type { Grant } from "./workspace.ts";

export type Permission = keyof typeof catalog;
export type TenantRole = { name: string; revision: number; permissions: Permission[] };
export const ids = Object.keys(catalog) as Permission[];
export const label = (id: Permission) => catalog[id]?.[locale === "en" ? 2 : 1] ?? id;
export const dependencies = (id: Permission) => catalog[id].slice(3) as Permission[];
export const groups = ["read", "manage", "write", "diagnose", "ota"].map(group => ({
  group, actions: ids.filter(id => catalog[id][0] === group),
}));

// The session contains the union of direct and role permissions. The account
// editor works on the original assignments, never on the session projection.
export function can(grant: Grant | undefined, id: Permission): boolean {
  if (!grant) return false;
  if (grant.permissions || grant.roles) {
    return !!grant.permissions?.some(key => key === id || catalog[key]?.slice(3).includes(id));
  }
  switch (catalog[id][0]) {
    case "read": return true;
    case "write": return !!grant.write;
    case "manage": return !!grant.registerDevices;
    case "diagnose": return !!grant.diagnose;
    case "ota": return !!grant.registerDevices && !!grant.write;
    default: return false;
  }
}

const menus = { overview: "overview:view", devices: "device:view", commands: "command:view", fleet: "fleet:view" } as const;
export function menuAllowed(grant: Grant | undefined, key: string) {
  return !Object.hasOwn(menus, key) || can(grant, menus[key as keyof typeof menus]);
}
