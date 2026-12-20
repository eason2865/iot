import access from "./locales/access.ts";
import common from "./locales/common.ts";
import devices from "./locales/devices.ts";
import fleet from "./locales/fleet.ts";
import insights from "./locales/insights.ts";
import operations from "./locales/operations.ts";
import ota from "./locales/ota.ts";
import overview from "./locales/overview.ts";

// UI messages only. Never translate identifiers, payloads or editable customer data.
export const english: Readonly<Record<string, string>> = {
  ...access,
  ...common,
  ...devices,
  ...fleet,
  ...insights,
  ...operations,
  ...ota,
  ...overview,
};
