export const maxJsonBodyBytes = 1024 * 1024;

// A single accepted command can grow when JSON is re-encoded, for example 1e20.
export const maxAppendEntriesBodyBytes = 8 * maxJsonBodyBytes;
