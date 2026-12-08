export async function fairPass<T>(
  items: readonly T[], process: (item: T) => Promise<boolean>, signal: AbortSignal, batchSize = 8,
): Promise<boolean> {
  let progressed = false;
  for (const item of items) {
    for (let count = 0; count < batchSize; count++) {
      if (signal.aborted || !await process(item)) break;
      progressed = true;
    }
    if (signal.aborted) break;
  }
  return progressed;
}
