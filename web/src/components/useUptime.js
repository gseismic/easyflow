import { usePolling } from "../api";
import { uptimeUrl } from "../uptime";

export default function useUptime(dagIds, day, period = "day", hours = 24) {
  const path = uptimeUrl(dagIds, day, period, hours);
  const result = usePolling(path, 5000);
  if (!path && dagIds.length && period !== "recent")
    return { ...result, error: "日期超出支持范围，请重新选择日期。" };
  return result;
}
