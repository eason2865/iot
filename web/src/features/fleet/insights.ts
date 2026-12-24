export type StorageSettings = {
  currency: string;
  batteryDevice: string;
  batteryPowerMetric: string;
  dischargeNegative: boolean;
  capacityKwh: number;
  initialPct: number;
  reservePct: number;
  maxPct: number;
  chargeKw: number;
  dischargeKw: number;
  chargeEfficiency: number;
  dischargeEfficiency: number;
  hourlyPrices: number[];
};
export type Profile = {
  revision: number;
  intervalMinutes: number;
  timeZone: string;
  provider: string;
  storage?: StorageSettings;
};
export type Summary = { id: string; date: string; createdAt: string };
export type InsightWorkspace = {
  profile: Profile;
  recent: Summary[];
  chatEnabled: boolean;
  externalEnabled: boolean;
};
export type Scenario = { reservePct?: number; shutdownHour?: number };
export type Run = {
  summary: Summary;
  profile: Profile;
  scenario: Scenario;
  unit: string;
  model: string;
  start: string;
  forecast: number[];
  baselineForecast: number[];
  powerKw: number[];
  fixedPowerKw: number[];
  socPct: number[];
  estimatedGain: number;
};
export type Review = {
  actual: number[];
  mae: number;
  baselineMae: number;
  planCost: number;
  fixedCost: number;
};
export function newStorage(currency = "USD"): StorageSettings {
  return {
    currency,
    batteryDevice: "",
    batteryPowerMetric: "",
    dischargeNegative: false,
    capacityKwh: 100,
    initialPct: 40,
    reservePct: 20,
    maxPct: 90,
    chargeKw: 50,
    dischargeKw: 50,
    chargeEfficiency: 0.95,
    dischargeEfficiency: 0.95,
    hourlyPrices: Array.from({ length: 24 }, (_, hour) =>
      hour < 7 ? 0.32 : hour >= 17 && hour < 21 ? 1.1 : 0.68,
    ),
  };
}
export const browserZone = Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
export const zones = [...new Set(["UTC",browserZone,...Intl.supportedValuesOf("timeZone")])];
export function siteDay(timeZone: string, days: number, now: number) {
  const localDate = new Intl.DateTimeFormat("sv-SE", { timeZone }).format(now);
  const day = new Date(localDate + "T00:00:00Z");
  day.setUTCDate(day.getUTCDate() + days);
  return day.toISOString().slice(0, 10);
}
export function slotTime(run: Run, slot: number) {
  return Date.parse(run.start) + slot * run.profile.intervalMinutes * 60_000;
}
export function slotLabel(slot: number, run: Run) {
  return new Intl.DateTimeFormat("en-GB", {
    timeZone: run.profile.timeZone, hour: "2-digit", minute: "2-digit",
    timeZoneName: "shortOffset",
  }).format(slotTime(run, slot));
}
