import type { ConfigForm, ConfigValues, ConfigStatus } from "./types";

export const needsConfig = (status: ConfigStatus) =>
  status === "PENDING" || status === "REMOVAL_PENDING";

export function draftValues(initial: ConfigValues): Record<string, string> {
  return Object.fromEntries(Object.entries(initial).map(([k, v]) => [k, String(v)]));
}

export function validateConfig(form: Pick<ConfigForm, "fields" | "initial_values">, draft: Record<string, string>) {
  const values: ConfigValues = {};
  const errors: Record<string, string> = Object.create(null);
  const changes: string[] = [];
  for (const { name, type } of form.fields) {
    const raw = Object.hasOwn(draft, name) ? draft[name] : undefined;
    if (raw === undefined || (type === "int" && raw === "")) {
      errors[name] = "请填写生产值";
    } else if (type === "int") {
      if (!/^-?\d+$/.test(raw) || !Number.isSafeInteger(Number(raw))) {
        errors[name] = "请输入 ±9007199254740991 范围内的整数";
      } else values[name] = Number(raw);
    } else if ([...raw].length > 4096 || raw.includes("\0")) {
      errors[name] = "最多 4096 个字符，不能含 NUL";
    } else values[name] = raw;
    if ((Object.hasOwn(form.initial_values, name) ? String(form.initial_values[name]) : undefined) !== raw)
      changes.push(name);
  }
  const bytes = new TextEncoder().encode(JSON.stringify(values)).length;
  if (bytes > 65536) errors.$ = "生产配置总大小不能超过 64 KiB";
  return { values, errors, changes, bytes, valid: Object.keys(errors).length === 0 };
}
