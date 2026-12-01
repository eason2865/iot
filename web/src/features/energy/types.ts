export type Metric = {
  key: string;
  label: string;
  unit: string;
  min: number;
  max: number;
};

export type Model = {
  id: string;
  label: string;
  version: number;
  metrics: Metric[];
};

export type Device = {
  deviceId: string;
  productId: string;
  siteId: string;
  lifecycle: string;
  revoked: boolean;
  lastSeenAt?: string;
};

export type Site = {
  siteId: string;
  productId: string;
  devices: number;
  freshSamples: number;
  activePowerKw: number | null;
  availableEnergyKwh: number | null;
  availableUpKw: number | null;
  availableDownKw: number | null;
};

export type Shadow = {
  version: number;
  desired: { reportIntervalSeconds?: number };
  reportedVersion: number;
  reported: { reportIntervalSeconds?: number };
  inSync: boolean;
};

export type Rule = {
  id?: number;
  productId: string;
  metric: string;
  threshold: number;
  direction: string;
  durationSeconds: number;
};

export type Alarm = {
  id: number;
  deviceId: string;
  rule: Rule;
  openedAt: string;
  value?: number;
  confirmedAt?: string;
  confirmedBy?: string;
  note?: string;
  recoveredAt?: string;
};

export type EnergyPoint = { at: string; value: number; samples: number };

export type RegisterMapping = {
  metric: string;
  table: "holding" | "input";
  address: number;
  encoding: "uint16" | "int16";
  scale: number;
};

export type AccessProfile = {
  protocol: "mqtt" | "modbus-tcp";
  productId: string;
  unitId?: number;
  registers?: RegisterMapping[];
};
