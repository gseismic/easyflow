// 时间接口使用 Unix 微秒，Date 和显示控件使用毫秒。
export function displayDate(value) {
  return new Date(typeof value === "number" ? Math.floor(value / 1000) : value);
}

export function dateTimestamp(date, subMillisecond = 0) {
  const stamp = date.getTime() * 1000 + subMillisecond;
  if (!Number.isSafeInteger(stamp)) throw new RangeError("日期超出支持范围。");
  return stamp;
}

export function localTimestamp(value) {
  const match = /\.(\d+)$/.exec(value);
  const fraction = match?.[1] || "";
  if (fraction.length > 6) throw new RangeError("精确时间最多支持六位小数。");
  const milliseconds = fraction ? value.slice(0, -fraction.length) + fraction.padEnd(3, "0").slice(0, 3) : value;
  return dateTimestamp(new Date(milliseconds), Number(fraction.padEnd(6, "0").slice(3)));
}
