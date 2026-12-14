export const maxJsonBodyBytes = 1024 * 1024;
export const maxQueryBodyBytes = 8 * maxJsonBodyBytes;

// A single accepted command can grow when JSON is re-encoded, for example 1e20.
export const maxAppendEntriesBodyBytes = 8 * maxQueryBodyBytes;
