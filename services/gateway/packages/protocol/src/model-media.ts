import ModelMediaTable from "./model-media.json";

export interface ModelMediaSupport {
	readonly exactMimes: readonly string[];
	readonly mimePrefixes: readonly string[];
}

const table: Readonly<Record<string, ModelMediaSupport>> = ModelMediaTable;

export const ModelMediaModelIds: readonly string[] = Object.keys(table);

export function modelMediaSupport(providerId: string, modelId: string): ModelMediaSupport {
	const support = table[`${providerId}/${modelId}`];
	if (support === undefined) {
		throw new Error(`the media table has no row for ${providerId}/${modelId}`);
	}
	return support;
}
