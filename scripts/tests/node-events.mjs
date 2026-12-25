// A file can "pass" even when every test in it was filtered out. Only
// individual tests registered inside a test entry file count as coverage.
export default async function* events(source) {
  for await (const { type, data } of source) {
    if (!["test:enqueue", "test:pass", "test:fail"].includes(type)) continue;
    const error = data.details?.error;
    if (error) console.error(data.name, error);
    if (!data.entryFile || (data.type ?? data.details?.type) !== "test") continue;
    const action = data.skip || data.todo ? "skip" : type.slice(5);
    yield JSON.stringify([action, data.entryFile, data.name]) + "\n";
  }
}
