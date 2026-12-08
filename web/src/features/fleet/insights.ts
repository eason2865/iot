export type StorageSettings = {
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
  utcOffsetMinutes: number;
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
export function newStorage(): StorageSettings {
  return {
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
export function siteDay(offset: number, days: number) {
  return new Date(Date.now() + offset * 60000 + days * 86400000)
    .toISOString()
    .slice(0, 10);
}
export function slotLabel(slot: number, minutes: number) {
  const elapsed = slot * minutes;
  return (
    String(Math.floor(elapsed / 60)).padStart(2, "0") +
    ":" +
    String(elapsed % 60).padStart(2, "0")
  );
}
