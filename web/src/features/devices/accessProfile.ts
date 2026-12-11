export type RegisterMapping = {
  metric: string;
  table: "holding" | "input";
  address: number;
  encoding: "uint16" | "int16";
  scale: number;
};

export type AccessProfile = {
  revision: number;
  protocol: "mqtt" | "modbus-tcp";
  productId: string;
  unitId?: number;
  registers?: RegisterMapping[];
};
