import type { ITtscPlugin, ITtscPluginFactoryContext } from 'ttsc';

declare function createAntiSlopTtscPlugin(context: ITtscPluginFactoryContext): ITtscPlugin;

export = createAntiSlopTtscPlugin;
