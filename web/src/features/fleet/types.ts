export type Metric = {
  key: string;
  label: string;
  unit: string;
  min: number;
  max: number;
};

export type CommandParameter = { key: string; min?: number; max?: number; choices?: string[] };
export type ModelCommand = { name: string; parameters?: CommandParameter[] };
export type Model = {
  supportsOta?: boolean;
  commands?: ModelCommand[];
  id: string;
  label: string;
  version: number;
  metrics: Metric[];
};

export type ModelSummary = Pick<Model, "id" | "label" | "version" | "supportsOta"> & {metricLabels: Record<string,string>};

export type Device = {
  revision: number;
  deviceId: string;
  productId: string;
  siteId: string;
  modelVersion: number;
  lifecycle: string;
  revoked: boolean;
  lastSeenAt?: string;
};

export type Site = {
  siteId: string;
  productId: string;
  devices: number;
  metrics: Record<string, { value: number | null; freshDevices: number; staleDevices: number }>;
};

export type Shadow = {
  version: number;
  desired: { reportIntervalSeconds?: number };
  reportedVersion: number;
  reported: { reportIntervalSeconds?: number };
  inSync: boolean;
};

export type Rule = {
  id?: string;
  productId: string;
  modelVersion: number;
  metric: string;
  threshold: number;
  direction: string;
  durationSeconds: number;
};

export type Alarm = {
  id: string;
  deviceId: string;
  rule: Rule;
  openedAt: string;
  value?: number;
  confirmedAt?: string;
  confirmedBy?: string;
  note?: string;
  recoveredAt?: string;
  retiredAt?: string;
};

export type FleetPoint = { at: string; value: number; samples: number };

export type ArchiveEntry = {
  key: string; samples: string; bytes: string; firstAt: string; lastAt: string; verifiedAt: string;
};
