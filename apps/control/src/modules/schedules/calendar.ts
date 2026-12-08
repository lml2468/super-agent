import { Temporal } from "@js-temporal/polyfill";

export interface DailySchedule {
  zone: string;
  localTime: string;
}

function occurrence(date: Temporal.PlainDate, spec: DailySchedule): Temporal.Instant | undefined {
  const wall = date.toPlainDateTime(Temporal.PlainTime.from(spec.localTime));
  const earlier = wall.toZonedDateTime(spec.zone, { disambiguation: "earlier" });
  if (!earlier.toPlainDateTime().equals(wall)) return;
  return earlier.toInstant();
}

function daySearch(instant: Temporal.Instant, spec: DailySchedule, direction: 1 | -1) {
  const date = instant.toZonedDateTimeISO(spec.zone).toPlainDate();
  for (let offset = 0; offset < 8; offset++) {
    const candidate = occurrence(date.add({ days: offset * direction }), spec);
    if (!candidate) continue;
    const order = Temporal.Instant.compare(candidate, instant);
    if (direction === 1 ? order > 0 : order <= 0) return candidate;
  }
  throw new Error("Could not resolve a daily wall-clock occurrence");
}

export function nextDaily(after: Temporal.Instant, spec: DailySchedule) {
  return daySearch(after, spec, 1);
}

export function latestDaily(at: Temporal.Instant, spec: DailySchedule) {
  return daySearch(at, spec, -1);
}

export function toSqlTime(instant: Temporal.Instant): string {
  return instant.toString({ smallestUnit: "microsecond" }).replace("T", " ").slice(0, -1);
}

export function fromSqlTime(time: string): Temporal.Instant {
  return Temporal.Instant.from(time.replace(" ", "T") + "Z");
}
