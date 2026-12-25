// Count leaf cases, never file wrappers or successful suite containers.
// A skipped suite may emit no child events. An empty reason is still a skip.
export default async function* events(source) {
  for await (const { type, data } of source) {
    if (!["test:enqueue", "test:pass", "test:fail"].includes(type)) continue;
    if (data.details?.error) console.error(data.name, data.details.error);
    if (!data.entryFile) continue;
    const skipped = type !== "test:enqueue" && [data.skip, data.todo].some(
      reason => reason === true || typeof reason === "string",
    );
    if (!skipped && (data.type ?? data.details?.type) !== "test") continue;
    const action = skipped ? "skip" : type.slice(5);
    yield JSON.stringify([action, data.entryFile, data.name]) + "\n";
  }
}
